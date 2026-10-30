//! Test helper utilities for integration tests.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::coordinator::TestCoordinator;
use crate::protocol::{SerializableNodeConfig, SerializableTopology};

/// Default timeout for integration test operations.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Make a SerializableTopology with uniform workers per node.
pub fn uniform_topology(node_ids: &[&str], workers_per_node: usize) -> SerializableTopology {
    SerializableTopology {
        nodes: node_ids
            .iter()
            .map(|node_id| SerializableNodeConfig {
                node_id: (*node_id).to_string(),
                num_workers: workers_per_node,
            })
            .collect(),
    }
}

/// Make a SerializableTopology with per-node worker counts.
pub fn asymmetric_topology(nodes: &[(&str, usize)]) -> SerializableTopology {
    SerializableTopology {
        nodes: nodes
            .iter()
            .map(|(node_id, num_workers)| SerializableNodeConfig {
                node_id: (*node_id).to_string(),
                num_workers: *num_workers,
            })
            .collect(),
    }
}

/// Encode test data as bincode for FeedData commands.
pub fn encode_data<T: serde::Serialize>(data: &[T]) -> Vec<u8> {
    bincode::serialize(data).expect("failed to encode test data")
}

/// Decode output data from CollectOutput responses.
pub fn decode_data<T: serde::de::DeserializeOwned>(data: &[(u64, Vec<u8>)]) -> Vec<(u64, Vec<T>)> {
    data.iter()
        .map(|(timestamp, bytes)| {
            (
                *timestamp,
                bincode::deserialize(bytes).expect("failed to decode output data"),
            )
        })
        .collect()
}

/// Assert that collected output contains expected values (order-independent within each timestamp).
pub fn assert_output_matches<T: PartialEq + Ord + std::fmt::Debug>(
    actual: &[(u64, Vec<T>)],
    expected: &[(u64, Vec<T>)],
) {
    fn normalize<T: Ord>(data: &[(u64, Vec<T>)]) -> BTreeMap<u64, Vec<&T>> {
        let mut grouped = BTreeMap::new();
        for (timestamp, batch) in data {
            grouped
                .entry(*timestamp)
                .or_insert_with(Vec::new)
                .extend(batch.iter());
        }
        for batch in grouped.values_mut() {
            batch.sort();
        }
        grouped
    }

    assert_eq!(normalize(actual), normalize(expected));
}

/// Collect records without losing the worker or timestamp associated with them.
pub async fn collect_worker_records<T: serde::de::DeserializeOwned>(
    coord: &mut TestCoordinator,
    dataflow_id: &str,
    worker_counts: &HashMap<String, usize>,
) -> Vec<(String, usize, u64, T)> {
    let mut node_ids: Vec<_> = worker_counts.keys().collect();
    node_ids.sort();
    let mut records = Vec::new();
    for node_id in node_ids {
        for worker in 0..worker_counts[node_id] {
            let output = coord
                .collect_output(node_id, dataflow_id, worker, "results")
                .await;
            for (timestamp, batch) in decode_data::<T>(&output) {
                records.extend(
                    batch
                        .into_iter()
                        .map(|record| (node_id.clone(), worker, timestamp, record)),
                );
            }
        }
    }
    records
}

/// Check exchange destinations before combining records from different workers.
pub async fn collect_routed_records<T: serde::de::DeserializeOwned + std::fmt::Debug>(
    coord: &mut TestCoordinator,
    dataflow_id: &str,
    worker_counts: &HashMap<String, usize>,
    route: impl Fn(&T) -> u64,
) -> Vec<(u64, T)> {
    let mut node_ids: Vec<_> = worker_counts.keys().collect();
    node_ids.sort();
    let mut offset = 0;
    let mut offsets = HashMap::new();
    for node_id in node_ids {
        offsets.insert(node_id.clone(), offset);
        offset += worker_counts[node_id];
    }
    assert!(offset > 0, "dataflow must have at least one worker");
    collect_worker_records(coord, dataflow_id, worker_counts)
        .await
        .into_iter()
        .map(|(node_id, worker, timestamp, record)| {
            assert_eq!(
                offsets[&node_id] + worker,
                (route(&record) % offset as u64) as usize,
                "{dataflow_id}: record {record:?} at timestamp {timestamp} routed to {node_id}/{worker}"
            );
            (timestamp, record)
        })
        .collect()
}

/// Compare records exactly, including timestamps and duplicate multiplicities.
pub fn assert_records_match<T: Ord + std::fmt::Debug>(
    mut actual: Vec<(u64, T)>,
    mut expected: Vec<(u64, T)>,
) {
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
}

/// A live dedicated cluster dataflow must fail on an unclean peer disconnect.
pub fn assert_peer_transport_failure(error: &str, survivors: &[&str], peer: &str) {
    let failures: Vec<_> = error.lines().collect();
    assert_eq!(
        failures.len(),
        survivors.len(),
        "every survivor must report exactly one dataflow failure: {error}"
    );
    for survivor in survivors {
        let prefix = format!("Dataflow failed on {survivor}: ");
        let failure = failures
            .iter()
            .find_map(|failure| failure.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("missing dataflow failure from {survivor}: {error}"));
        assert!(
            failure.contains("network error:") && failure.contains(peer),
            "expected a peer transport failure on {survivor} involving {peer}, got: {failure}"
        );
    }
    assert!(
        !error.to_lowercase().contains("timeout") && !error.to_lowercase().contains("timed out"),
        "a coordinator timeout is not a fail-stop outcome: {error}"
    );
}

/// Cancellation may retain any subset of already delivered output, never extras.
pub fn assert_records_subset<T: Ord + std::fmt::Debug>(
    actual: Vec<(u64, T)>,
    mut expected: Vec<(u64, T)>,
) {
    expected.sort();
    for record in actual {
        let index = expected.binary_search(&record).unwrap_or_else(|_| {
            panic!("unexpected or duplicated record after cancellation: {record:?}")
        });
        expected.remove(index);
    }
}

/// Empty-input executions must not emit records on any worker.
pub async fn assert_empty_output(
    coord: &mut TestCoordinator,
    dataflow_id: &str,
    worker_counts: &HashMap<String, usize>,
) {
    for (node_id, workers) in worker_counts {
        for worker in 0..*workers {
            assert!(
                coord
                    .collect_output(node_id, dataflow_id, worker, "results")
                    .await
                    .is_empty(),
                "{dataflow_id}: unexpected output on {node_id}/{worker}"
            );
        }
    }
}
