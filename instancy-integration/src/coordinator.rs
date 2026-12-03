//! TestCoordinator — orchestrates multi-process integration tests.
//!
//! Starts node processes, sends control commands, collects results.
//! Cleans up child processes on drop (even on panic).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::io::{BufReader, BufWriter};
use tokio::net::TcpListener;
use tokio::time::timeout;

use crate::protocol::*;

static NEXT_COORDINATOR: AtomicU64 = AtomicU64::new(0);

/// Manages node processes and control connections for a test.
///
/// Timeout for waiting on node responses (prevents hung CI on wedged nodes).
const WAIT_TIMEOUT: Duration = Duration::from_secs(60);
pub struct TestCoordinator {
    /// Node ID → child process.
    processes: HashMap<String, Child>,
    /// Node ID → (reader, writer) halves of control connection.
    connections: HashMap<String, ControlConn>,
    /// Next request ID for correlation.
    next_request_id: AtomicU64,
    diagnostics_dir: PathBuf,
}

struct ControlConn {
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    pending_request: Option<u64>,
}

impl TestCoordinator {
    /// Start a coordinator with N node processes.
    ///
    /// Each node connects back to the coordinator's control listener.
    pub async fn start(binary_path: &Path, node_ids: &[&str], worker_threads: usize) -> Self {
        let nodes: Vec<(&str, usize)> = node_ids
            .iter()
            .copied()
            .map(|node_id| (node_id, worker_threads))
            .collect();
        Self::start_asymmetric(binary_path, &nodes).await
    }

    /// Start node processes with per-node worker thread counts.
    ///
    /// `nodes` is a slice of `(node_id, worker_threads)` pairs, allowing
    /// asymmetric configurations (e.g., node-a with 4 threads, node-b with 1).
    pub async fn start_asymmetric(binary_path: &Path, nodes: &[(&str, usize)]) -> Self {
        assert!(!nodes.is_empty(), "at least one node is required");
        let diagnostics_dir = std::env::var_os("INSTANCY_INTEGRATION_LOG_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("instancy-integration"))
            .join(format!(
                "{}-{}",
                std::process::id(),
                NEXT_COORDINATOR.fetch_add(1, Ordering::Relaxed)
            ));
        std::fs::create_dir_all(&diagnostics_dir).expect("create node diagnostics directory");
        let mut coordinator = Self {
            processes: HashMap::new(),
            connections: HashMap::new(),
            next_request_id: AtomicU64::new(1),
            diagnostics_dir,
        };

        // Bind the coordinator's control listener
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind coordinator listener");
        let coord_addr = listener.local_addr().unwrap();

        // Start each node process
        for &(node_id, worker_threads) in nodes {
            assert!(
                !node_id.is_empty()
                    && node_id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                "invalid node id {node_id}"
            );
            assert!(
                !coordinator.processes.contains_key(node_id),
                "duplicate node {node_id}"
            );
            let stdout = std::fs::File::create(
                coordinator
                    .diagnostics_dir
                    .join(format!("{node_id}.stdout.log")),
            )
            .expect("create node stdout log");
            let stderr = std::fs::File::create(
                coordinator
                    .diagnostics_dir
                    .join(format!("{node_id}.stderr.log")),
            )
            .expect("create node stderr log");
            let child = Command::new(binary_path)
                .args([
                    "--node-id",
                    node_id,
                    "--coordinator",
                    &coord_addr.to_string(),
                    "--worker-threads",
                    &worker_threads.to_string(),
                ])
                .stdin(Stdio::null())
                .stdout(stdout)
                .stderr(stderr)
                .spawn()
                .unwrap_or_else(|e| panic!("failed to start node {node_id}: {e}"));

            coordinator.processes.insert(node_id.to_string(), child);
        }

        // Accept control connections from all nodes (with timeout)
        for _ in 0..nodes.len() {
            let (stream, _addr) = tokio::time::timeout(Duration::from_secs(30), listener.accept())
                .await
                .expect("timeout waiting for node connection")
                .expect("failed to accept node connection");

            let (reader, writer) = stream.into_split();
            let mut reader = BufReader::new(reader);
            let writer = BufWriter::new(writer);

            // First message from node is a handshake announcing its node_id.
            // Convention: node sends Response(Error { message: "<node_id>" }).
            let envelope = timeout(WAIT_TIMEOUT, read_envelope(&mut reader))
                .await
                .expect("timeout reading node announcement")
                .expect("failed to read node announcement")
                .expect("node closed connection before announcement");

            let node_id = match &envelope.kind {
                MessageKind::Response(NodeResponse::Error { message }) => message.clone(),
                other => panic!("unexpected first message from node: {other:?}"),
            };

            assert!(
                coordinator.processes.contains_key(&node_id),
                "unknown node announcement {node_id}"
            );
            assert_eq!(
                envelope.request_id, 0,
                "invalid node announcement request id"
            );
            assert!(
                !coordinator.connections.contains_key(&node_id),
                "duplicate node announcement {node_id}"
            );
            coordinator.connections.insert(
                node_id,
                ControlConn {
                    reader,
                    writer,
                    pending_request: None,
                },
            );
        }

        coordinator
    }

    /// Send a command to a node without waiting for the response.
    /// Returns the request_id for later correlation.
    async fn send_command_fire(&mut self, node_id: &str, cmd: NodeCommand) -> u64 {
        let conn = self
            .connections
            .get_mut(node_id)
            .unwrap_or_else(|| panic!("no connection to node {node_id}"));

        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        assert!(
            conn.pending_request.is_none(),
            "request already pending for {node_id}"
        );
        let envelope = command_envelope(request_id, cmd);
        timeout(WAIT_TIMEOUT, write_envelope(&mut conn.writer, &envelope))
            .await
            .unwrap_or_else(|_| panic!("timeout sending command to {node_id}"))
            .unwrap_or_else(|e| panic!("failed to send to {node_id}: {e}"));
        conn.pending_request = Some(request_id);
        request_id
    }

    /// Wait for a response from a specific node.
    /// Failures identify the retained node diagnostics.
    async fn recv_response(&mut self, node_id: &str) -> NodeResponse {
        self.recv_response_tolerant(node_id)
            .await
            .unwrap_or_else(|e| panic!("{e}"))
    }

    /// Wait for a response from a specific node without panicking on disconnects.
    async fn recv_response_tolerant(
        &mut self,
        node_id: &str,
    ) -> std::result::Result<NodeResponse, String> {
        self.recv_response_with_timeout(node_id, WAIT_TIMEOUT).await
    }

    async fn recv_response_with_timeout(
        &mut self,
        node_id: &str,
        limit: Duration,
    ) -> std::result::Result<NodeResponse, String> {
        let conn = self
            .connections
            .get_mut(node_id)
            .ok_or_else(|| format!("no connection to node {node_id}"))?;

        let response = timeout(limit, async {
          loop {
            match read_envelope(&mut conn.reader).await {
                Ok(Some(env)) => match env.kind {
                    MessageKind::Response(r) => {
                        if conn.pending_request != Some(env.request_id) {
                            return Err(format!("response request id mismatch from {node_id}: expected {:?}, got {}", conn.pending_request, env.request_id));
                        }
                        conn.pending_request = None;
                        return Ok(r);
                    }
                    MessageKind::Event(_) => continue,
                    MessageKind::Command(_) => {
                        return Err(format!("received command from node {node_id}"));
                    }
                },
                Ok(None) => return Err(format!("node {node_id} closed connection")),
                Err(e) => return Err(format!("failed to read from {node_id}: {e}")),
            }
          }
        }).await;
        match response {
            Ok(result) => {
                result.map_err(|e| format!("{e}; diagnostics: {}", self.diagnostics_dir.display()))
            }
            Err(_) => Err(format!(
                "timeout waiting for response from {node_id} ({limit:?}); diagnostics: {}",
                self.diagnostics_dir.display()
            )),
        }
    }

    /// Send a command to a specific node and wait for its response.
    pub async fn send_command(&mut self, node_id: &str, cmd: NodeCommand) -> NodeResponse {
        self.send_command_fire(node_id, cmd).await;
        self.recv_response(node_id).await
    }

    /// Phase 1-2-3: Set up connections and spawn a dataflow across all nodes.
    pub async fn setup_and_spawn_dataflow(
        &mut self,
        dataflow_id: &str,
        topology: &SerializableTopology,
        dataflow_type: DataflowType,
    ) -> HashMap<String, usize> {
        let node_ids: Vec<String> = topology.nodes.iter().map(|n| n.node_id.clone()).collect();

        // Phase 1: BindListener on all nodes
        let mut listen_addrs: HashMap<String, SocketAddr> = HashMap::new();
        for node_id in &node_ids {
            let resp = self
                .send_command(
                    node_id,
                    NodeCommand::BindListener {
                        dataflow_id: dataflow_id.into(),
                        topology: topology.clone(),
                    },
                )
                .await;
            match resp {
                NodeResponse::ListenerReady { listen_addr, .. } => {
                    listen_addrs.insert(node_id.clone(), listen_addr);
                }
                NodeResponse::Error { message } => {
                    panic!("BindListener failed on {node_id}: {message}");
                }
                _ => panic!("unexpected response from {node_id}"),
            }
        }

        // Phase 2: ConnectPeers on all nodes CONCURRENTLY.
        // We must send the command to ALL nodes before waiting for any response,
        // because nodes cooperate: lower node_id accepts, higher connects.
        // If we waited sequentially, the first node would timeout waiting for
        // a connection from a node that hasn't been told to connect yet.
        for node_id in &node_ids {
            let peer_addrs: HashMap<String, SocketAddr> = listen_addrs
                .iter()
                .filter(|(id, _)| *id != node_id)
                .map(|(id, addr)| (id.clone(), *addr))
                .collect();

            self.send_command_fire(
                node_id,
                NodeCommand::ConnectPeers {
                    dataflow_id: dataflow_id.into(),
                    peer_addresses: peer_addrs,
                },
            )
            .await;
        }
        // Now collect all responses
        for node_id in &node_ids {
            let resp = self.recv_response(node_id).await;
            match resp {
                NodeResponse::PeersConnected { .. } => {}
                NodeResponse::Error { message } => {
                    panic!("ConnectPeers failed on {node_id}: {message}");
                }
                _ => panic!("unexpected response from {node_id}"),
            }
        }

        // Phase 3: SpawnDataflow on all nodes CONCURRENTLY.
        // spawn_cluster performs a handshake + ready barrier between peers,
        // so all nodes must be in spawn_cluster simultaneously.
        for node_id in &node_ids {
            self.send_command_fire(
                node_id,
                NodeCommand::SpawnDataflow {
                    dataflow_id: dataflow_id.into(),
                    dataflow_type: dataflow_type.clone(),
                },
            )
            .await;
        }
        let mut worker_counts = HashMap::new();
        for node_id in &node_ids {
            let resp = self.recv_response(node_id).await;
            match resp {
                NodeResponse::DataflowSpawned {
                    num_local_workers, ..
                } => {
                    worker_counts.insert(node_id.clone(), num_local_workers);
                }
                NodeResponse::Error { message } => {
                    panic!("SpawnDataflow failed on {node_id}: {message}");
                }
                _ => panic!("unexpected response from {node_id}"),
            }
        }

        worker_counts
    }

    /// Feed data to a specific node's worker input port.
    ///
    /// `data` is bincode-serialized `Vec<T>` matching the dataflow type's input type.
    pub async fn feed_data(
        &mut self,
        node_id: &str,
        dataflow_id: &str,
        worker_idx: usize,
        port_name: &str,
        timestamp: u64,
        data: Vec<u8>,
    ) {
        let resp = self
            .send_command(
                node_id,
                NodeCommand::FeedData {
                    dataflow_id: dataflow_id.into(),
                    worker_idx,
                    port_name: port_name.into(),
                    timestamp,
                    data,
                },
            )
            .await;
        match resp {
            NodeResponse::DataFed => {}
            NodeResponse::Error { message } => {
                panic!("FeedData failed on {node_id}: {message}");
            }
            _ => panic!("unexpected response from {node_id}"),
        }
    }

    /// Collect output from a specific node's worker output port.
    ///
    /// Returns `(timestamp, bincode_bytes)` pairs. The caller must deserialize
    /// the bytes according to the dataflow type's output type.
    pub async fn collect_output(
        &mut self,
        node_id: &str,
        dataflow_id: &str,
        worker_idx: usize,
        port_name: &str,
    ) -> Vec<(u64, Vec<u8>)> {
        let resp = self
            .send_command(
                node_id,
                NodeCommand::CollectOutput {
                    dataflow_id: dataflow_id.into(),
                    worker_idx,
                    port_name: port_name.into(),
                },
            )
            .await;
        match resp {
            NodeResponse::OutputData { data } => data,
            NodeResponse::Error { message } => {
                panic!("CollectOutput failed on {node_id}: {message}");
            }
            _ => panic!("unexpected response from {node_id}"),
        }
    }

    /// Close inputs for all workers on all nodes for the given dataflow.
    pub async fn close_all_inputs(&mut self, dataflow_id: &str) {
        let node_ids: Vec<String> = self.connections.keys().cloned().collect();
        for node_id in &node_ids {
            let resp = self
                .send_command(
                    node_id,
                    NodeCommand::CloseInputs {
                        dataflow_id: dataflow_id.into(),
                        worker_idx: None,
                    },
                )
                .await;
            match resp {
                NodeResponse::InputsClosed => {}
                NodeResponse::Error { message } => {
                    panic!("CloseInputs failed on {node_id}: {message}");
                }
                _ => panic!("unexpected response from {node_id}"),
            }
        }
    }

    /// Wait for the dataflow to complete on all nodes.
    /// Sends WaitForCompletion concurrently (all nodes must join).
    pub async fn wait_for_completion(&mut self, dataflow_id: &str) {
        self.wait_for_completion_tolerant(dataflow_id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }

    /// Cancel a running dataflow on all nodes.
    ///
    /// Validates that each node acknowledged the cancellation. Panics if any
    /// node returns an unexpected response (e.g., "no active dataflow").
    pub async fn cancel_dataflow(&mut self, dataflow_id: &str) {
        let node_ids: Vec<String> = self.connections.keys().cloned().collect();
        for node_id in &node_ids {
            self.send_command_fire(
                node_id,
                NodeCommand::CancelDataflow {
                    dataflow_id: dataflow_id.into(),
                },
            )
            .await;
        }
        for node_id in &node_ids {
            let resp = self.recv_response(node_id).await;
            match resp {
                NodeResponse::Error { ref message }
                    if message.to_lowercase().contains("cancel") =>
                {
                    // Expected: node_actor returns Error with "cancelled <id>"
                }
                _ => panic!("Unexpected CancelDataflow response from {node_id}: {resp:?}"),
            }
        }
    }

    /// Wait for a dataflow to complete, accepting cancellation as a valid outcome.
    ///
    /// Returns `true` if all nodes completed successfully, `false` if any node
    /// reported cancellation. Panics on unexpected errors.
    pub async fn wait_for_completion_allow_cancel(&mut self, dataflow_id: &str) -> bool {
        let node_ids: Vec<String> = self.connections.keys().cloned().collect();
        for node_id in &node_ids {
            self.send_command_fire(
                node_id,
                NodeCommand::WaitForCompletion {
                    dataflow_id: dataflow_id.into(),
                },
            )
            .await;
        }
        let mut all_success = true;
        for node_id in &node_ids {
            let resp = timeout(WAIT_TIMEOUT, self.recv_response(node_id))
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "Timed out waiting for completion on {node_id} ({}s)",
                        WAIT_TIMEOUT.as_secs()
                    )
                });
            match resp {
                NodeResponse::DataflowCompleted { success, error, .. } => {
                    if !success {
                        let err_msg = error.unwrap_or_default();
                        // Cancellation is expected — not a test failure
                        if !err_msg.to_lowercase().contains("cancel") {
                            panic!("Dataflow failed on {node_id} (non-cancellation): {err_msg}");
                        }
                        all_success = false;
                    }
                }
                NodeResponse::Error { message } => {
                    panic!("WaitForCompletion failed on {node_id}: {message}");
                }
                _ => panic!("unexpected response from {node_id}"),
            }
        }
        all_success
    }

    /// Kill a specific node process (simulates node crash).
    /// Removes the process and connection, so subsequent commands to this node will fail.
    pub async fn kill_node(&mut self, node_id: &str) {
        let child = self
            .processes
            .get_mut(node_id)
            .unwrap_or_else(|| panic!("no process for node {node_id}"));
        child
            .kill()
            .unwrap_or_else(|e| panic!("kill node {node_id}: {e}"));
        child
            .wait()
            .unwrap_or_else(|e| panic!("reap node {node_id}: {e}"));
        self.processes.remove(node_id);
        self.connections.remove(node_id);
    }

    /// Wait for surviving nodes, preserving dataflow and harness failures.
    pub async fn wait_for_completion_tolerant(
        &mut self,
        dataflow_id: &str,
    ) -> std::result::Result<(), String> {
        let node_ids: Vec<String> = self.connections.keys().cloned().collect();
        for node_id in &node_ids {
            self.send_command_fire(
                node_id,
                NodeCommand::WaitForCompletion {
                    dataflow_id: dataflow_id.into(),
                },
            )
            .await;
        }

        let mut failures = Vec::new();
        for node_id in &node_ids {
            match self.recv_response_tolerant(node_id).await {
                Ok(NodeResponse::DataflowCompleted {
                    dataflow_id: completed_id,
                    success,
                    error,
                }) => {
                    if completed_id != dataflow_id {
                        failures.push(format!(
                            "completion dataflow id mismatch on {node_id}: {completed_id}"
                        ));
                    } else if !success {
                        failures.push(format!(
                            "Dataflow failed on {node_id}: {}",
                            error.unwrap_or_else(|| "missing failure reason".into())
                        ));
                    }
                }
                Ok(NodeResponse::Error { message }) => {
                    failures.push(format!("WaitForCompletion failed on {node_id}: {message}"));
                }
                Ok(other) => {
                    failures.push(format!(
                        "unexpected WaitForCompletion response from {node_id}: {other:?}"
                    ));
                }
                Err(error) => failures.push(error),
            }
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("\n"))
        }
    }

    /// Backward-compatible alias for tolerant completion waits that allow node errors.
    pub async fn wait_for_completion_allow_error(
        &mut self,
        dataflow_id: &str,
    ) -> std::result::Result<(), String> {
        self.wait_for_completion_tolerant(dataflow_id).await
    }

    /// Send shutdown to all nodes and wait for processes to exit.
    pub async fn shutdown(mut self) {
        let node_ids: Vec<String> = self.connections.keys().cloned().collect();
        for node_id in &node_ids {
            if let Some(conn) = self.connections.get_mut(node_id) {
                let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
                let envelope = command_envelope(request_id, NodeCommand::Shutdown);
                timeout(WAIT_TIMEOUT, write_envelope(&mut conn.writer, &envelope))
                    .await
                    .expect("timeout sending shutdown")
                    .unwrap_or_else(|e| panic!("send shutdown to {node_id}: {e}"));
            }
        }
        // Wait for processes to exit
        for (id, child) in &mut self.processes {
            let exited = timeout(Duration::from_secs(5), async {
                loop {
                    if let Some(status) = child.try_wait().expect("query node exit") {
                        assert!(status.success(), "node {id} exited with {status}");
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            if exited.is_err() {
                child
                    .kill()
                    .unwrap_or_else(|e| panic!("kill node {id}: {e}"));
                child
                    .wait()
                    .unwrap_or_else(|e| panic!("reap node {id}: {e}"));
                panic!("timeout shutting down node {id}");
            }
        }
        self.processes.clear();
    }
}

impl Drop for TestCoordinator {
    fn drop(&mut self) {
        // Kill all child processes on drop (even on panic)
        if !self.processes.is_empty() || std::thread::panicking() {
            eprintln!(
                "Node diagnostics retained at {}",
                self.diagnostics_dir.display()
            );
        }

        for (id, child) in &mut self.processes {
            match child.try_wait() {
                Ok(Some(_)) => continue,
                Ok(None) => {
                    if let Err(e) = child.kill() {
                        eprintln!("failed to kill node {id}: {e}");
                    }
                }
                Err(e) => eprintln!("failed to query node {id}: {e}"),
            }
            if let Err(e) = child.wait() {
                eprintln!("failed to reap node {id}: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpStream;

    async fn control_pair() -> (TestCoordinator, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, writer) = stream.into_split();
        let coordinator = TestCoordinator {
            processes: HashMap::new(),
            connections: HashMap::from([(
                "node".into(),
                ControlConn {
                    reader: BufReader::new(reader),
                    writer: BufWriter::new(writer),
                    pending_request: Some(7),
                },
            )]),
            next_request_id: AtomicU64::new(8),
            diagnostics_dir: std::env::temp_dir().join("instancy-integration-unit-test"),
        };
        (coordinator, peer)
    }

    #[tokio::test]
    async fn unresponsive_node_is_an_explicit_timeout() {
        let (mut coordinator, _peer) = control_pair().await;
        let error = coordinator
            .recv_response_with_timeout("node", Duration::from_millis(10))
            .await
            .unwrap_err();
        assert!(
            error.starts_with("timeout waiting for response from node"),
            "{error}"
        );
        assert!(error.contains("diagnostics:"), "{error}");
    }

    #[tokio::test]
    async fn response_must_match_the_pending_request() {
        let (mut coordinator, mut peer) = control_pair().await;
        write_envelope(&mut peer, &response_envelope(6, NodeResponse::DataFed))
            .await
            .unwrap();
        let error = coordinator
            .recv_response_tolerant("node")
            .await
            .unwrap_err();
        assert!(error.contains("response request id mismatch"), "{error}");
    }

    #[tokio::test]
    async fn completion_collects_every_surviving_nodes_failure() {
        let (mut coordinator, mut peer) = control_pair().await;
        let (mut second, mut second_peer) = control_pair().await;
        coordinator
            .connections
            .get_mut("node")
            .unwrap()
            .pending_request = None;
        let mut connection = second.connections.remove("node").unwrap();
        connection.pending_request = None;
        coordinator.connections.insert("other".into(), connection);
        async fn fail_completion(peer: &mut TcpStream) {
            let request = read_envelope(peer).await.unwrap().unwrap();
            write_envelope(
                peer,
                &response_envelope(
                    request.request_id,
                    NodeResponse::DataflowCompleted {
                        dataflow_id: "flow".into(),
                        success: false,
                        error: Some("Transport error: peer disconnected".into()),
                    },
                ),
            )
            .await
            .unwrap();
        }
        let (result, (), ()) = tokio::join!(
            coordinator.wait_for_completion_tolerant("flow"),
            fail_completion(&mut peer),
            fail_completion(&mut second_peer),
        );
        let error = result.unwrap_err();
        assert!(error.contains("Dataflow failed on node:"), "{error}");
        assert!(error.contains("Dataflow failed on other:"), "{error}");
        assert!(coordinator
            .connections
            .values()
            .all(|c| c.pending_request.is_none()));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn drop_kills_and_reaps_children_including_during_unwind() {
        for unwind in [false, true] {
            let (mut coordinator, _peer) = control_pair().await;
            let mut child = Command::new("sleep").arg("60").spawn().unwrap();
            let pid = child.id();
            assert!(child.try_wait().unwrap().is_none());
            coordinator.processes.insert("node".into(), child);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let _coordinator = coordinator;
                assert!(!unwind, "exercise coordinator cleanup during panic");
            }));
            assert_eq!(result.is_err(), unwind);
            assert!(
                !Path::new("/proc").join(pid.to_string()).exists(),
                "child {pid} is still running or unreaped"
            );
        }
    }
}
