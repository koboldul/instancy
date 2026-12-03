//! Cross-process integration tests for instancy.
//!
//! These tests start real OS processes (instancy-test-node) and coordinate
//! dataflow execution across them via the control protocol.
//!
//! Cargo supplies the built `instancy-test-node` binary to the coordinator.

use instancy_integration::coordinator::TestCoordinator;
use instancy_integration::protocol::*;
use instancy_integration::test_helpers::{
    assert_empty_output, assert_records_match, collect_routed_records, collect_worker_records,
};
use std::path::Path;

fn node_binary() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_instancy-test-node"))
}

fn make_topology(node_ids: &[&str], workers_per_node: usize) -> SerializableTopology {
    SerializableTopology {
        nodes: node_ids
            .iter()
            .map(|id| SerializableNodeConfig {
                node_id: id.to_string(),
                num_workers: workers_per_node,
            })
            .collect(),
    }
}

/// Two-node PassThrough: spawn, close inputs, wait for completion.
///
/// Verifies the full lifecycle of a cross-process cluster dataflow:
/// 1. Start 2 node processes
/// 2. Establish TCP connections between them
/// 3. Spawn a PassThrough dataflow (no exchange) across both nodes
/// 4. Close all inputs (signaling no more data)
/// 5. Wait for the dataflow to complete on both nodes
/// 6. Shut down cleanly
#[tokio::test]
async fn test_two_node_pass_through() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;

    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-passthrough", &topology, DataflowType::PassThrough)
        .await;

    assert_eq!(worker_counts["node-a"], 1);
    assert_eq!(worker_counts["node-b"], 1);

    // Close inputs on both nodes so the dataflow can complete.
    coord.close_all_inputs("df-passthrough").await;

    // Wait for the dataflow to finish on both nodes.
    coord.wait_for_completion("df-passthrough").await;
    assert_empty_output(&mut coord, "df-passthrough", &worker_counts).await;

    // Clean shutdown.
    coord.shutdown().await;
}

/// Two-node ExchangeRoundTrip: data is repartitioned across nodes.
///
/// This test verifies that data actually flows across the TCP connection
/// between nodes via the exchange operator. The exchange_by_hash operator
/// routes each (key, value) pair to the worker owning that key's hash,
/// which may be on a different node.
#[tokio::test]
async fn test_two_node_exchange() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;

    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-exchange", &topology, DataflowType::ExchangeRoundTrip)
        .await;

    assert_eq!(worker_counts["node-a"], 1);
    assert_eq!(worker_counts["node-b"], 1);

    // Close inputs immediately (no data fed — just verify the dataflow can
    // complete with exchange channels and no data).
    coord.close_all_inputs("df-exchange").await;

    // Wait for the dataflow to finish on both nodes.
    coord.wait_for_completion("df-exchange").await;
    assert_empty_output(&mut coord, "df-exchange", &worker_counts).await;

    coord.shutdown().await;
}

/// Three-node ExchangeRoundTrip: verifies peer-ID handshake works with 3+ nodes.
///
/// With 3 nodes, TCP connections are established in a mesh pattern:
/// - node-a (lowest) accepts from node-b and node-c
/// - node-b connects to node-a, accepts from node-c
/// - node-c (highest) connects to both node-a and node-b
///
/// The peer-ID handshake on accepted connections ensures each node correctly
/// identifies its peers regardless of arrival order.
#[tokio::test]
async fn test_three_node_exchange() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b", "node-c"], 1).await;

    let topology = make_topology(&["node-a", "node-b", "node-c"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-3node", &topology, DataflowType::ExchangeRoundTrip)
        .await;

    assert_eq!(worker_counts["node-a"], 1);
    assert_eq!(worker_counts["node-b"], 1);
    assert_eq!(worker_counts["node-c"], 1);

    coord.close_all_inputs("df-3node").await;
    coord.wait_for_completion("df-3node").await;
    assert_empty_output(&mut coord, "df-3node", &worker_counts).await;
    coord.shutdown().await;
}

/// Two-node MultiEpochExchange: verifies frontier propagation across epochs.
///
/// The MultiEpochExchange dataflow uses unary_notify with per-epoch
/// aggregation. Closing inputs should cause all epoch frontiers to advance
/// and the dataflow to complete. This tests that cross-process progress
/// tracking works correctly with multiple timestamps.
#[tokio::test]
async fn test_two_node_multi_epoch_exchange() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;

    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-epoch", &topology, DataflowType::MultiEpochExchange)
        .await;

    assert_eq!(worker_counts["node-a"], 1);
    assert_eq!(worker_counts["node-b"], 1);

    coord.close_all_inputs("df-epoch").await;
    coord.wait_for_completion("df-epoch").await;
    assert_empty_output(&mut coord, "df-epoch", &worker_counts).await;
    coord.shutdown().await;
}

/// Two-node DistributedWordCount: tests flat_map + exchange + unary_notify.
///
/// This dataflow splits sentences into words, exchanges by word (so all
/// occurrences of the same word go to the same worker), then counts them
/// per epoch with unary_notify. Exercises the full frontier-based
/// aggregation pipeline across processes.
#[tokio::test]
async fn test_two_node_word_count() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;

    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-wc", &topology, DataflowType::DistributedWordCount)
        .await;

    assert_eq!(worker_counts["node-a"], 1);
    assert_eq!(worker_counts["node-b"], 1);

    coord.close_all_inputs("df-wc").await;
    coord.wait_for_completion("df-wc").await;
    assert_empty_output(&mut coord, "df-wc", &worker_counts).await;
    coord.shutdown().await;
}

/// Two-node IterativeFilter: tests loop operator with exchange inside.
///
/// The IterativeFilter dataflow wraps a filter + exchange inside a loop
/// scope. Data circulates through the loop until a convergence condition
/// is met. This tests that cross-process progress tracking works with
/// nested timestamp scopes (Product<u64, u64>).
#[tokio::test]
async fn test_two_node_iterative_filter() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;

    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-iter", &topology, DataflowType::IterativeFilter)
        .await;

    assert_eq!(worker_counts["node-a"], 1);
    assert_eq!(worker_counts["node-b"], 1);

    coord.close_all_inputs("df-iter").await;
    coord.wait_for_completion("df-iter").await;
    assert_empty_output(&mut coord, "df-iter", &worker_counts).await;
    coord.shutdown().await;
}

/// Two-node with 2 workers per node: tests multi-worker cluster.
///
/// Each node has 2 local workers (4 total across the cluster). This tests
/// that the exchange operator correctly routes data among 4 workers across
/// 2 processes, and that all workers complete successfully.
#[tokio::test]
async fn test_two_node_multi_worker() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 2).await;

    let topology = make_topology(&["node-a", "node-b"], 2);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-multi", &topology, DataflowType::ExchangeRoundTrip)
        .await;

    // Each node should have 2 local workers
    assert_eq!(worker_counts["node-a"], 2);
    assert_eq!(worker_counts["node-b"], 2);

    coord.close_all_inputs("df-multi").await;
    coord.wait_for_completion("df-multi").await;
    assert_empty_output(&mut coord, "df-multi", &worker_counts).await;
    coord.shutdown().await;
}

/// Two-node cancellation: cancel a running dataflow before closing inputs.
///
/// Verifies that cancelling a cross-process dataflow works correctly:
/// the CancelDataflow command causes both nodes to cancel their local
/// workers, and both report the cancellation as the dataflow's completion.
#[tokio::test]
async fn test_two_node_cancellation() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;

    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-cancel", &topology, DataflowType::ExchangeRoundTrip)
        .await;

    // Cancel the dataflow without closing inputs
    coord.cancel_dataflow("df-cancel").await;

    // Wait — should complete with cancellation (not a panic-worthy failure)
    let success = coord.wait_for_completion_allow_cancel("df-cancel").await;
    assert!(!success, "cancelled dataflow should not report success");
    assert_empty_output(&mut coord, "df-cancel", &worker_counts).await;

    coord.shutdown().await;
}

/// Sequential dataflows: spawn and complete two dataflows one after another
/// on the same cluster of nodes.
///
/// Tests that node processes can handle multiple dataflow lifecycles
/// in sequence — the connection and resource cleanup from the first
/// dataflow doesn't interfere with the second.
#[tokio::test]
async fn test_sequential_dataflows() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;

    // First dataflow: PassThrough
    let topology = make_topology(&["node-a", "node-b"], 1);
    let wc1 = coord
        .setup_and_spawn_dataflow("df-first", &topology, DataflowType::PassThrough)
        .await;
    assert_eq!(wc1["node-a"], 1);
    assert_eq!(wc1["node-b"], 1);
    coord.close_all_inputs("df-first").await;
    coord.wait_for_completion("df-first").await;
    assert_empty_output(&mut coord, "df-first", &wc1).await;

    // Second dataflow: ExchangeRoundTrip on the same nodes
    let wc2 = coord
        .setup_and_spawn_dataflow("df-second", &topology, DataflowType::ExchangeRoundTrip)
        .await;
    assert_eq!(wc2["node-a"], 1);
    assert_eq!(wc2["node-b"], 1);
    coord.close_all_inputs("df-second").await;
    coord.wait_for_completion("df-second").await;
    assert_empty_output(&mut coord, "df-second", &wc2).await;

    coord.shutdown().await;
}

// ===========================================================================
// Data-driven tests (feed data → collect output → verify correctness)
// ===========================================================================

/// Two-node PassThrough with data verification.
///
/// Feeds data to node-a, collects output from node-a (since PassThrough has no
/// exchange, data stays on the originating node), and verifies the output matches.
/// More than 256 timestamped batches exercise continuous bounded-output draining.
#[tokio::test]
async fn test_pass_through_with_data() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;
    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-pt-data", &topology, DataflowType::PassThrough)
        .await;

    // Feed data to node-a at timestamp 0.
    let input_data: Vec<Vec<u8>> = vec![b"hello".to_vec(), b"world".to_vec()];
    let payload = bincode::serialize(&input_data).unwrap();
    coord
        .feed_data("node-a", "df-pt-data", 0, "data", 0, payload)
        .await;

    let mut expected: Vec<_> = input_data
        .into_iter()
        .map(|record| ("node-a".to_string(), 0, 0, record))
        .collect();
    for timestamp in 1..=300 {
        let record = format!("batch-{timestamp}").into_bytes();
        coord
            .feed_data(
                "node-a",
                "df-pt-data",
                0,
                "data",
                timestamp,
                bincode::serialize(&vec![record.clone()]).unwrap(),
            )
            .await;
        expected.push(("node-a".to_string(), 0, timestamp, record));
    }

    // Close inputs so the dataflow completes.
    coord.close_all_inputs("df-pt-data").await;
    coord.wait_for_completion("df-pt-data").await;

    let mut actual =
        collect_worker_records::<Vec<u8>>(&mut coord, "df-pt-data", &worker_counts).await;
    actual.sort();
    expected.sort();
    assert_eq!(
        actual, expected,
        "PassThrough must preserve source worker and timestamp"
    );

    coord.shutdown().await;
}

/// Two-node ExchangeRoundTrip with data verification.
///
/// Feeds keyed data to node-a, closes inputs, then collects output from both nodes.
/// The exchange operator partitions data by key hash across the 2 workers (one per node).
/// All input records should appear exactly once in the combined output.
#[tokio::test]
async fn test_exchange_with_data() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;
    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-ex-data", &topology, DataflowType::ExchangeRoundTrip)
        .await;

    // Feed 4 keyed records to node-a at timestamp 0.
    let input_data: Vec<(u64, String)> = vec![
        (1, "alpha".into()),
        (2, "beta".into()),
        (3, "gamma".into()),
        (4, "delta".into()),
    ];
    let payload = bincode::serialize(&input_data).unwrap();
    coord
        .feed_data("node-a", "df-ex-data", 0, "data", 0, payload)
        .await;

    coord.close_all_inputs("df-ex-data").await;
    coord.wait_for_completion("df-ex-data").await;

    assert_records_match(
        collect_routed_records(
            &mut coord,
            "df-ex-data",
            &worker_counts,
            |item: &(u64, String)| item.0,
        )
        .await,
        input_data.into_iter().map(|record| (0, record)).collect(),
    );

    coord.shutdown().await;
}

/// Two-node DistributedWordCount with data verification.
///
/// Feeds sentences to both nodes, collects word counts, and verifies
/// that all words are counted correctly across the cluster.
#[tokio::test]
async fn test_word_count_with_data() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;
    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-wc-data", &topology, DataflowType::DistributedWordCount)
        .await;

    // Feed sentences to node-a at timestamp 0.
    let sentences_a: Vec<String> = vec!["hello world hello".into()];
    let payload_a = bincode::serialize(&sentences_a).unwrap();
    coord
        .feed_data("node-a", "df-wc-data", 0, "sentences", 0, payload_a)
        .await;

    // Feed sentences to node-b at timestamp 0.
    let sentences_b: Vec<String> = vec!["world world rust".into()];
    let payload_b = bincode::serialize(&sentences_b).unwrap();
    coord
        .feed_data("node-b", "df-wc-data", 0, "sentences", 0, payload_b)
        .await;

    coord.close_all_inputs("df-wc-data").await;
    coord.wait_for_completion("df-wc-data").await;

    assert_records_match(
        collect_routed_records(
            &mut coord,
            "df-wc-data",
            &worker_counts,
            |item: &(String, u64)| instancy::hash::stable_hash(&item.0),
        )
        .await,
        vec![
            (0, ("hello".to_string(), 2)),
            (0, ("world".to_string(), 3)),
            (0, ("rust".to_string(), 1)),
        ],
    );

    coord.shutdown().await;
}

/// Two-node MultiEpochExchange with data verification.
///
/// Feeds data at two different timestamps (epochs 0 and 1), collects output,
/// and verifies that per-epoch per-key sums are correct across the cluster.
/// This exercises frontier propagation with real data across processes.
#[tokio::test]
async fn test_multi_epoch_with_data() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;
    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-me-data", &topology, DataflowType::MultiEpochExchange)
        .await;

    // Epoch 0: feed data to node-a. Key 1 gets value 10 and 20; key 2 gets 30.
    let epoch0_a: Vec<(u64, i64)> = vec![(1, 10), (2, 30), (1, 20)];
    coord
        .feed_data(
            "node-a",
            "df-me-data",
            0,
            "data",
            0,
            bincode::serialize(&epoch0_a).unwrap(),
        )
        .await;

    // Epoch 0: feed data to node-b. Key 1 gets value 5.
    let epoch0_b: Vec<(u64, i64)> = vec![(1, 5)];
    coord
        .feed_data(
            "node-b",
            "df-me-data",
            0,
            "data",
            0,
            bincode::serialize(&epoch0_b).unwrap(),
        )
        .await;

    // Epoch 1: feed data to node-a. Key 2 gets value 100.
    let epoch1_a: Vec<(u64, i64)> = vec![(2, 100)];
    coord
        .feed_data(
            "node-a",
            "df-me-data",
            0,
            "data",
            1,
            bincode::serialize(&epoch1_a).unwrap(),
        )
        .await;

    coord.close_all_inputs("df-me-data").await;
    coord.wait_for_completion("df-me-data").await;

    assert_records_match(
        collect_routed_records(
            &mut coord,
            "df-me-data",
            &worker_counts,
            |item: &(u64, i64)| item.0,
        )
        .await,
        vec![(0, (1, 35)), (0, (2, 30)), (1, (2, 100))],
    );

    coord.shutdown().await;
}

/// Two-node IterativeFilter with data verification.
///
/// Feeds `(key, value)` pairs where value determines how many iterations before
/// the item exits the loop. Each iteration decrements the value by 1; items exit
/// when value ≤ 1 (max 10 iterations). Verifies that all items eventually appear
/// in the output with decremented values.
#[tokio::test]
async fn test_iterative_filter_with_data() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;
    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-if-data", &topology, DataflowType::IterativeFilter)
        .await;

    // Feed items: value determines iterations before exit.
    // (key=1, val=1) → exits immediately (1-1=0 ≤ 1, output as (1, 0))
    // (key=2, val=3) → 2 iterations: 3→2→1, exits at val=1, output as (2, 1)
    // (key=3, val=5) → 4 iterations: 5→4→3→2→1, exits at val=1, output as (3, 1)
    let input: Vec<(u64, i64)> = vec![(1, 1), (2, 3), (3, 5)];
    coord
        .feed_data(
            "node-a",
            "df-if-data",
            0,
            "data",
            0,
            bincode::serialize(&input).unwrap(),
        )
        .await;

    coord.close_all_inputs("df-if-data").await;
    coord.wait_for_completion("df-if-data").await;

    assert_records_match(
        collect_routed_records(
            &mut coord,
            "df-if-data",
            &worker_counts,
            |item: &(u64, i64)| item.0,
        )
        .await,
        vec![(0, (1, 0)), (0, (2, 1)), (0, (3, 1))],
    );

    coord.shutdown().await;
}

/// Two-node DistributedJoin with data verification.
///
/// Feeds keyed data to two input ports (left and right), verifies that the
/// binary join produces correct results across the cluster. The join is on
/// the u64 key, producing (key, left_value, right_value) tuples.
#[tokio::test]
async fn test_distributed_join_with_data() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;
    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-join-data", &topology, DataflowType::DistributedJoin)
        .await;

    // Feed left input: (key, string_value)
    let left_data: Vec<(u64, String)> =
        vec![(1, "alice".into()), (2, "bob".into()), (3, "carol".into())];
    coord
        .feed_data(
            "node-a",
            "df-join-data",
            0,
            "left",
            0,
            bincode::serialize(&left_data).unwrap(),
        )
        .await;

    // Feed right input: (key, int_value)
    // Key 1 and 2 match left, key 4 has no left match.
    let right_data: Vec<(u64, i64)> = vec![(1, 100), (2, 200), (4, 400)];
    coord
        .feed_data(
            "node-a",
            "df-join-data",
            0,
            "right",
            0,
            bincode::serialize(&right_data).unwrap(),
        )
        .await;

    coord.close_all_inputs("df-join-data").await;
    coord.wait_for_completion("df-join-data").await;

    assert_records_match(
        collect_routed_records(
            &mut coord,
            "df-join-data",
            &worker_counts,
            |item: &(u64, String, i64)| item.0,
        )
        .await,
        vec![
            (0, (1, "alice".to_string(), 100)),
            (0, (2, "bob".to_string(), 200)),
        ],
    );

    coord.shutdown().await;
}

/// Two-node DistributedJoin with inputs split across both nodes.
///
/// Feeds left data from node-a and right data from node-b to exercise
/// cross-process input distribution. Also feeds data in multiple batches
/// to verify the binary join operator doesn't emit duplicates.
#[tokio::test]
async fn test_distributed_join_cross_node() {
    let mut coord =
        TestCoordinator::start_with_binary(node_binary(), &["node-a", "node-b"], 1).await;
    let topology = make_topology(&["node-a", "node-b"], 1);

    let worker_counts = coord
        .setup_and_spawn_dataflow("df-join-cross", &topology, DataflowType::DistributedJoin)
        .await;

    // Feed left input from BOTH nodes in separate batches.
    let left_batch1: Vec<(u64, String)> = vec![(1, "alice".into())];
    coord
        .feed_data(
            "node-a",
            "df-join-cross",
            0,
            "left",
            0,
            bincode::serialize(&left_batch1).unwrap(),
        )
        .await;
    let left_batch2: Vec<(u64, String)> = vec![(2, "bob".into())];
    coord
        .feed_data(
            "node-b",
            "df-join-cross",
            0,
            "left",
            0,
            bincode::serialize(&left_batch2).unwrap(),
        )
        .await;

    // Feed right input from node-b.
    let right_data: Vec<(u64, i64)> = vec![(1, 10), (2, 20), (3, 30)];
    coord
        .feed_data(
            "node-b",
            "df-join-cross",
            0,
            "right",
            0,
            bincode::serialize(&right_data).unwrap(),
        )
        .await;

    // Repeated identical records require Cartesian-product multiplicities,
    // including pairs whose matching side arrived in an earlier batch.
    for (node_id, port_name, payload) in [
        (
            "node-a",
            "left",
            bincode::serialize(&vec![(1u64, "alice".to_string()), (1, "alice".to_string())])
                .unwrap(),
        ),
        (
            "node-b",
            "right",
            bincode::serialize(&vec![(1u64, 10i64), (1, 11)]).unwrap(),
        ),
        (
            "node-b",
            "left",
            bincode::serialize(&vec![(1u64, "late".to_string())]).unwrap(),
        ),
        (
            "node-a",
            "right",
            bincode::serialize(&vec![(1u64, 12i64)]).unwrap(),
        ),
    ] {
        coord
            .feed_data(node_id, "df-join-cross", 0, port_name, 0, payload)
            .await;
    }

    coord.close_all_inputs("df-join-cross").await;
    coord.wait_for_completion("df-join-cross").await;

    assert_records_match(
        collect_routed_records(
            &mut coord,
            "df-join-cross",
            &worker_counts,
            |item: &(u64, String, i64)| item.0,
        )
        .await,
        {
            let mut expected = vec![(0, (2, "bob".to_string(), 20))];
            for name in ["alice", "alice", "alice", "late"] {
                for value in [10, 10, 11, 12] {
                    expected.push((0, (1, name.to_string(), value)));
                }
            }
            expected
        },
    );

    coord.shutdown().await;
}
