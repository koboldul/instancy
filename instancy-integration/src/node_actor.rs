//! DataflowAgent — dactor actor that manages instancy runtimes in a node process.
//!
//! Handles control commands from the coordinator: binding listeners, connecting
//! to peers, spawning cluster dataflows, feeding data, collecting output.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dactor::message::Message;
use dactor::prelude::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use instancy::communication::transport_session::PeerConnection;
use instancy::communication::ClusterSpawnTransport;
use instancy::dataflow::id::DataflowId;
use instancy::runtime::{IoMode, RuntimeConfig, RuntimeHandle, SpawnOptions};
use instancy::{ClusterTopology, NodeConfig};

use crate::dataflows;
use crate::protocol::*;

// ---------------------------------------------------------------------------
// Messages for the actor
// ---------------------------------------------------------------------------

/// Wrapper message carrying a control command from the coordinator.
pub struct HandleCommand {
    pub envelope: Envelope,
}

impl Message for HandleCommand {
    type Reply = Envelope;
}

// ---------------------------------------------------------------------------
// Per-dataflow state
// ---------------------------------------------------------------------------

struct ListenerState {
    listener: TcpListener,
    topology: SerializableTopology,
}

/// Tracks peer connections established for a dataflow before spawn.
struct ConnectionState {
    topology: SerializableTopology,
    connections:
        Vec<PeerConnection<tokio::net::tcp::OwnedReadHalf, tokio::net::tcp::OwnedWriteHalf>>,
}

/// State for a running dataflow.
struct ActiveDataflow {
    /// The cluster handle — must be kept alive for transport session.
    /// Taken (consumed) by WaitForCompletion.
    cluster_handle: Option<instancy::runtime::ClusterSpawnedDataflow<u64>>,
    /// Input senders, keyed by (worker_local_index, port_name).
    input_senders: HashMap<(usize, String), Box<dyn std::any::Any + Send>>,
    /// Output collectors, keyed by (worker_local_index, port_name).
    output_collectors: HashMap<(usize, String), OutputCollector>,
    /// What type of dataflow this is (needed for type-aware I/O).
    dataflow_type: DataflowType,
}

type OutputBatches = Vec<(u64, Vec<u8>)>;

struct OutputCollector {
    batches: Arc<std::sync::Mutex<OutputBatches>>,
    task: Option<tokio::task::JoinHandle<std::result::Result<(), String>>>,
}

impl OutputCollector {
    fn start<D: serde::Serialize + Send + 'static>(
        receiver: instancy::dataflow::channel_operators::OutputReceiver<u64, D>,
    ) -> Self {
        let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
        let collected = Arc::clone(&batches);
        let task = tokio::task::spawn_blocking(move || {
            while let Some(event) = receiver.recv() {
                if let instancy::dataflow::OutputEvent::Data { time, data } = event {
                    let bytes =
                        bincode::serialize(&data).map_err(|e| format!("serialize output: {e}"))?;
                    collected.lock().unwrap().push((time, bytes));
                }
            }
            Ok(())
        });
        Self {
            batches,
            task: Some(task),
        }
    }

    fn take(&self) -> OutputBatches {
        std::mem::take(&mut *self.batches.lock().unwrap())
    }

    async fn finish(&mut self) -> std::result::Result<(), String> {
        if let Some(task) = self.task.take() {
            task.await
                .map_err(|e| format!("output collector panicked: {e}"))??;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Actor
// ---------------------------------------------------------------------------

pub struct DataflowAgent {
    node_id: String,
    runtime: Arc<std::sync::Mutex<RuntimeHandle>>,
    tokio_handle: tokio::runtime::Handle,
    listeners: HashMap<String, ListenerState>,
    connections: HashMap<String, ConnectionState>,
    active: HashMap<String, Arc<Mutex<ActiveDataflow>>>,
}

impl Actor for DataflowAgent {
    type Args = DataflowAgentArgs;
    type Deps = ();

    fn create(args: Self::Args, _deps: ()) -> Self {
        let config = RuntimeConfig {
            worker_threads: args.worker_threads,
            ..Default::default()
        };
        let runtime = RuntimeHandle::new(config).expect("failed to create instancy runtime");
        Self {
            node_id: args.node_id,
            runtime: Arc::new(std::sync::Mutex::new(runtime)),
            tokio_handle: args.tokio_handle,
            listeners: HashMap::new(),
            connections: HashMap::new(),
            active: HashMap::new(),
        }
    }
}

pub struct DataflowAgentArgs {
    pub node_id: String,
    pub worker_threads: usize,
    pub tokio_handle: tokio::runtime::Handle,
}

#[async_trait]
impl Handler<HandleCommand> for DataflowAgent {
    async fn handle(&mut self, msg: HandleCommand, _ctx: &mut ActorContext) -> Envelope {
        let request_id = msg.envelope.request_id;
        match msg.envelope.kind {
            MessageKind::Command(cmd) => {
                let resp = self.handle_command(cmd).await;
                response_envelope(request_id, resp)
            }
            _ => response_envelope(
                request_id,
                NodeResponse::Error {
                    message: "expected Command, got Response/Event".into(),
                },
            ),
        }
    }
}

impl DataflowAgent {
    async fn handle_command(&mut self, cmd: NodeCommand) -> NodeResponse {
        match cmd {
            NodeCommand::BindListener {
                dataflow_id,
                topology,
            } => self.handle_bind_listener(dataflow_id, topology).await,

            NodeCommand::ConnectPeers {
                dataflow_id,
                peer_addresses,
            } => self.handle_connect_peers(dataflow_id, peer_addresses).await,

            NodeCommand::SpawnDataflow {
                dataflow_id,
                dataflow_type,
            } => self.handle_spawn_dataflow(dataflow_id, dataflow_type).await,

            NodeCommand::FeedData {
                dataflow_id,
                worker_idx,
                port_name,
                timestamp,
                data,
            } => {
                self.handle_feed_data(dataflow_id, worker_idx, port_name, timestamp, data)
                    .await
            }

            NodeCommand::CloseInputs {
                dataflow_id,
                worker_idx,
            } => self.handle_close_inputs(dataflow_id, worker_idx).await,

            NodeCommand::CollectOutput {
                dataflow_id,
                worker_idx,
                port_name,
            } => {
                self.handle_collect_output(dataflow_id, worker_idx, port_name)
                    .await
            }

            NodeCommand::CancelDataflow { dataflow_id } => {
                self.handle_cancel_dataflow(dataflow_id).await
            }

            NodeCommand::WaitForCompletion { dataflow_id } => {
                self.handle_wait_for_completion(dataflow_id).await
            }

            NodeCommand::Shutdown => {
                self.runtime.lock().unwrap().shutdown();
                NodeResponse::Error {
                    message: "shutdown".into(),
                }
            }
        }
    }

    async fn handle_bind_listener(
        &mut self,
        dataflow_id: String,
        topology: SerializableTopology,
    ) -> NodeResponse {
        match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => {
                let addr = listener.local_addr().unwrap();
                self.listeners
                    .insert(dataflow_id.clone(), ListenerState { listener, topology });
                NodeResponse::ListenerReady {
                    dataflow_id,
                    listen_addr: addr,
                }
            }
            Err(e) => NodeResponse::Error {
                message: format!("bind failed: {e}"),
            },
        }
    }

    async fn handle_connect_peers(
        &mut self,
        dataflow_id: String,
        peer_addresses: HashMap<String, SocketAddr>,
    ) -> NodeResponse {
        let listener_state = match self.listeners.remove(&dataflow_id) {
            Some(s) => s,
            None => {
                return NodeResponse::Error {
                    message: format!("no listener for dataflow {dataflow_id}"),
                }
            }
        };

        let _topology = &listener_state.topology;
        let mut connections = Vec::new();

        // Determine which peers we accept (lower node_id) vs connect to (higher node_id).
        let mut accept_count = 0usize;
        let mut connect_to: Vec<(String, SocketAddr)> = Vec::new();

        for (peer_id, addr) in &peer_addresses {
            if peer_id.as_str() < self.node_id.as_str() {
                // We have the higher node_id — we connect to them
                connect_to.push((peer_id.clone(), *addr));
            } else {
                // We have the lower node_id — they will connect to us
                accept_count += 1;
            }
        }

        // Accept incoming connections. With 3+ nodes, connections can arrive
        // in any order, so we identify each peer via a lightweight handshake:
        // the connector writes its node_id (length-prefixed), the acceptor reads it.
        for _ in 0..accept_count {
            match tokio::time::timeout(Duration::from_secs(10), listener_state.listener.accept())
                .await
            {
                Ok(Ok((stream, _addr))) => {
                    let (mut reader, mut writer) = stream.into_split();
                    // Read peer's node_id (length-prefixed handshake)
                    let peer_id = match read_peer_id(&mut reader).await {
                        Ok(id) => id,
                        Err(e) => {
                            return NodeResponse::Error {
                                message: format!("peer handshake read failed: {e}"),
                            }
                        }
                    };
                    // Send our node_id back
                    if let Err(e) = write_peer_id(&mut writer, &self.node_id).await {
                        return NodeResponse::Error {
                            message: format!("peer handshake write failed: {e}"),
                        };
                    }
                    connections.push(PeerConnection {
                        node_id: peer_id,
                        reader,
                        writer,
                    });
                }
                Ok(Err(e)) => {
                    return NodeResponse::Error {
                        message: format!("accept failed: {e}"),
                    }
                }
                Err(_) => {
                    return NodeResponse::Error {
                        message: "timeout accepting peer connections".into(),
                    }
                }
            }
        }

        // Connect to peers with lower node_ids
        for (peer_id, addr) in &connect_to {
            match tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    let (mut reader, mut writer) = stream.into_split();
                    // Write our node_id so the acceptor can identify us
                    if let Err(e) = write_peer_id(&mut writer, &self.node_id).await {
                        return NodeResponse::Error {
                            message: format!("peer handshake write to {peer_id} failed: {e}"),
                        };
                    }
                    // Read their node_id back for verification
                    match read_peer_id(&mut reader).await {
                        Ok(remote_id) => {
                            if remote_id != *peer_id {
                                return NodeResponse::Error {
                                    message: format!(
                                        "peer ID mismatch: expected {peer_id}, got {remote_id}"
                                    ),
                                };
                            }
                        }
                        Err(e) => {
                            return NodeResponse::Error {
                                message: format!("peer handshake read from {peer_id} failed: {e}"),
                            }
                        }
                    }
                    connections.push(PeerConnection {
                        node_id: peer_id.clone(),
                        reader,
                        writer,
                    });
                }
                Ok(Err(e)) => {
                    return NodeResponse::Error {
                        message: format!("connect to {peer_id} at {addr} failed: {e}"),
                    }
                }
                Err(_) => {
                    return NodeResponse::Error {
                        message: format!("timeout connecting to {peer_id} at {addr}"),
                    }
                }
            }
        }

        self.connections.insert(
            dataflow_id.clone(),
            ConnectionState {
                topology: listener_state.topology,
                connections,
            },
        );

        NodeResponse::PeersConnected { dataflow_id }
    }

    async fn handle_spawn_dataflow(
        &mut self,
        dataflow_id: String,
        dataflow_type: DataflowType,
    ) -> NodeResponse {
        let conn_state = match self.connections.remove(&dataflow_id) {
            Some(s) => s,
            None => {
                return NodeResponse::Error {
                    message: format!("no connections for dataflow {dataflow_id}"),
                }
            }
        };

        let topo_nodes: Vec<NodeConfig> = conn_state
            .topology
            .nodes
            .iter()
            .map(|n| NodeConfig::new(&n.node_id, n.num_workers))
            .collect();

        let topology = match ClusterTopology::multi_node(topo_nodes) {
            Ok(t) => t,
            Err(e) => {
                return NodeResponse::Error {
                    message: format!("invalid topology: {e}"),
                }
            }
        };

        // spawn_cluster calls block_on() internally for the handshake,
        // which panics inside async context. Use spawn_blocking to run it
        // on a dedicated OS thread outside the tokio runtime.
        let rt_clone = Arc::clone(&self.runtime);
        let node_id = self.node_id.clone();
        let tokio_handle = self.tokio_handle.clone();
        let connections = conn_state.connections;
        let df_id_str = dataflow_id.clone();
        let build_dataflow_type = dataflow_type.clone();
        // Both nodes must use the same DataflowId for the transport session to
        // route messages correctly. Derive a deterministic UUID from the string name.
        let df_id = DataflowId::from_uuid(uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            dataflow_id.as_bytes(),
        ));

        let spawn_result = tokio::task::spawn_blocking(move || {
            let rt = rt_clone.lock().unwrap();
            rt.spawn_cluster(
                &df_id_str,
                topology,
                &node_id,
                df_id,
                ClusterSpawnTransport::dedicated(connections, 64),
                Duration::from_secs(15),
                move |builder| {
                    let (_inputs, _output) =
                        dataflows::build_dataflow(&build_dataflow_type, builder)?;
                    Ok(())
                },
                &tokio_handle,
                // Keep synchronous ports and explicit stage widths; the
                // supplied topology determines cluster worker placement.
                SpawnOptions::new()
                    .io_mode(IoMode::Sync)
                    .auto_parallelism(false)
                    .per_stage_parallelism(true),
            )
        })
        .await
        .unwrap_or_else(|e| {
            Err(instancy::error::RuntimeError::SpawnFailed {
                context: format!("spawn_blocking join: {e}"),
                source: Some(std::io::Error::other(e)),
            }
            .into())
        });

        match spawn_result {
            Ok(mut cluster_handle) => {
                let num_local = cluster_handle.num_local_workers();

                // Extract I/O handles based on dataflow type.
                let (input_names, output_name) = dataflows::port_names(&dataflow_type);
                let mut input_senders: HashMap<(usize, String), Box<dyn std::any::Any + Send>> =
                    HashMap::new();
                let mut output_collectors = HashMap::new();

                for local_idx in 0..num_local {
                    // Extract inputs based on DataflowType's concrete type.
                    for port in &input_names {
                        let sender = extract_input_sender(
                            &dataflow_type,
                            &mut cluster_handle,
                            local_idx,
                            port,
                        );
                        match sender {
                            Ok(s) => {
                                input_senders.insert((local_idx, port.clone()), s);
                            }
                            Err(message) => {
                                cluster_handle.cancel();
                                return NodeResponse::Error { message };
                            }
                        }
                    }
                    // Extract output.
                    let receiver = extract_output_receiver(
                        &dataflow_type,
                        &mut cluster_handle,
                        local_idx,
                        &output_name,
                    );
                    match receiver {
                        Ok(r) => {
                            output_collectors.insert((local_idx, output_name.clone()), r);
                        }
                        Err(message) => {
                            cluster_handle.cancel();
                            return NodeResponse::Error { message };
                        }
                    }
                }

                let active = ActiveDataflow {
                    cluster_handle: Some(cluster_handle),
                    input_senders,
                    output_collectors,
                    dataflow_type,
                };

                self.active
                    .insert(dataflow_id.clone(), Arc::new(Mutex::new(active)));

                NodeResponse::DataflowSpawned {
                    dataflow_id,
                    num_local_workers: num_local,
                }
            }
            Err(e) => NodeResponse::Error {
                message: format!("spawn_cluster failed: {e}"),
            },
        }
    }

    async fn handle_feed_data(
        &mut self,
        dataflow_id: String,
        worker_idx: usize,
        port_name: String,
        timestamp: u64,
        data: Vec<u8>,
    ) -> NodeResponse {
        let active = match self.active.get(&dataflow_id) {
            Some(a) => a.clone(),
            None => {
                return NodeResponse::Error {
                    message: format!("no active dataflow {dataflow_id}"),
                }
            }
        };
        let mut guard = active.lock().await;
        let key = (worker_idx, port_name.clone());
        let dataflow_type = guard.dataflow_type.clone();
        let result = feed_data_typed(
            &dataflow_type,
            &mut guard.input_senders,
            &key,
            timestamp,
            &data,
        );
        match result {
            Ok(()) => NodeResponse::DataFed,
            Err(e) => NodeResponse::Error { message: e },
        }
    }

    async fn handle_close_inputs(
        &mut self,
        dataflow_id: String,
        worker_idx: Option<usize>,
    ) -> NodeResponse {
        let active = match self.active.get(&dataflow_id) {
            Some(a) => a.clone(),
            None => {
                return NodeResponse::Error {
                    message: format!("no active dataflow {dataflow_id}"),
                }
            }
        };
        let mut guard = active.lock().await;
        match worker_idx {
            Some(idx) => {
                // Close all inputs for a specific worker.
                let keys: Vec<_> = guard
                    .input_senders
                    .keys()
                    .filter(|(w, _)| *w == idx)
                    .cloned()
                    .collect();
                for k in keys {
                    guard.input_senders.remove(&k);
                }
            }
            None => {
                // Close all inputs for all workers.
                guard.input_senders.clear();
            }
        }
        NodeResponse::InputsClosed
    }

    async fn handle_collect_output(
        &mut self,
        dataflow_id: String,
        worker_idx: usize,
        port_name: String,
    ) -> NodeResponse {
        let active = match self.active.get(&dataflow_id) {
            Some(a) => a.clone(),
            None => {
                return NodeResponse::Error {
                    message: format!("no active dataflow {dataflow_id}"),
                }
            }
        };
        let mut guard = active.lock().await;
        let key = (worker_idx, port_name.clone());
        match guard.output_collectors.get_mut(&key) {
            Some(collector) => NodeResponse::OutputData {
                data: collector.take(),
            },
            None => NodeResponse::Error {
                message: format!("no output collector for worker {} port '{}'", key.0, key.1),
            },
        }
    }

    async fn handle_cancel_dataflow(&mut self, dataflow_id: String) -> NodeResponse {
        if let Some(active) = self.active.get(&dataflow_id) {
            let guard = active.lock().await;
            if let Some(ref handle) = guard.cluster_handle {
                handle.cancel();
            }
            NodeResponse::Error {
                message: format!("cancelled {dataflow_id}"),
            }
        } else {
            NodeResponse::Error {
                message: format!("no active dataflow {dataflow_id}"),
            }
        }
    }

    async fn handle_wait_for_completion(&mut self, dataflow_id: String) -> NodeResponse {
        let active = match self.active.get(&dataflow_id) {
            Some(a) => a.clone(),
            None => {
                return NodeResponse::Error {
                    message: format!("no active dataflow {dataflow_id}"),
                }
            }
        };

        // Take the cluster handle out — join_blocking consumes it.
        let cluster_handle = {
            let mut guard = active.lock().await;
            guard.cluster_handle.take()
        };

        match cluster_handle {
            Some(handle) => {
                // join_blocking() blocks the current thread, so use spawn_blocking.
                let result = tokio::task::spawn_blocking(move || handle.join_blocking()).await;
                let mut guard = active.lock().await;
                for collector in guard.output_collectors.values_mut() {
                    if let Err(message) = collector.finish().await {
                        return NodeResponse::Error { message };
                    }
                }
                match result {
                    Ok(Ok(())) => NodeResponse::DataflowCompleted {
                        dataflow_id,
                        success: true,
                        error: None,
                    },
                    Ok(Err(e)) => NodeResponse::DataflowCompleted {
                        dataflow_id,
                        success: false,
                        error: Some(format!("{e}")),
                    },
                    Err(e) => NodeResponse::DataflowCompleted {
                        dataflow_id,
                        success: false,
                        error: Some(format!("join panicked: {e}")),
                    },
                }
            }
            None => NodeResponse::Error {
                message: format!("cluster handle already taken for {dataflow_id}"),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Type-aware I/O extraction helpers
// ---------------------------------------------------------------------------

/// Extract an input sender from a cluster handle based on the dataflow type.
/// Returns a type-erased Box<dyn Any + Send> wrapping the concrete InputSender.
/// Types MUST match those declared in dataflows::build_* functions.
fn extract_input_sender(
    dataflow_type: &DataflowType,
    handle: &mut instancy::runtime::ClusterSpawnedDataflow<u64>,
    local_idx: usize,
    port: &str,
) -> std::result::Result<Box<dyn std::any::Any + Send>, String> {
    let result = match dataflow_type {
        DataflowType::PassThrough => handle
            .take_input::<Vec<u8>>(local_idx, port)
            .map(|s| Box::new(s) as Box<dyn std::any::Any + Send>),
        DataflowType::ExchangeRoundTrip => handle
            .take_input::<(u64, String)>(local_idx, port)
            .map(|s| Box::new(s) as Box<dyn std::any::Any + Send>),
        DataflowType::MultiEpochExchange | DataflowType::IterativeFilter => handle
            .take_input::<(u64, i64)>(local_idx, port)
            .map(|s| Box::new(s) as Box<dyn std::any::Any + Send>),
        DataflowType::DistributedWordCount => handle
            .take_input::<String>(local_idx, port)
            .map(|s| Box::new(s) as Box<dyn std::any::Any + Send>),
        DataflowType::StagedFanOutFanIn { .. }
        | DataflowType::FilterAggregate { .. }
        | DataflowType::BranchMerge
        | DataflowType::DelayedAggregation { .. }
        | DataflowType::IterativeExchange { .. } => handle
            .take_input::<i64>(local_idx, port)
            .map(|s| Box::new(s) as Box<dyn std::any::Any + Send>),
        DataflowType::DistributedJoin => {
            if port == "left" {
                handle
                    .take_input::<(u64, String)>(local_idx, port)
                    .map(|s| Box::new(s) as Box<dyn std::any::Any + Send>)
            } else {
                handle
                    .take_input::<(u64, i64)>(local_idx, port)
                    .map(|s| Box::new(s) as Box<dyn std::any::Any + Send>)
            }
        }
    };
    result.map_err(|e| format!("extract input worker {local_idx} port '{port}': {e}"))
}

/// Extract an output receiver from a cluster handle based on the dataflow type.
/// Types MUST match those declared in dataflows::build_* functions.
fn extract_output_receiver(
    dataflow_type: &DataflowType,
    handle: &mut instancy::runtime::ClusterSpawnedDataflow<u64>,
    local_idx: usize,
    port: &str,
) -> std::result::Result<OutputCollector, String> {
    let result = match dataflow_type {
        DataflowType::PassThrough => handle
            .take_output::<Vec<u8>>(local_idx, port)
            .map(OutputCollector::start),
        DataflowType::ExchangeRoundTrip => handle
            .take_output::<(u64, String)>(local_idx, port)
            .map(OutputCollector::start),
        DataflowType::MultiEpochExchange | DataflowType::IterativeFilter => handle
            .take_output::<(u64, i64)>(local_idx, port)
            .map(OutputCollector::start),
        DataflowType::DistributedWordCount => handle
            .take_output::<(String, u64)>(local_idx, port)
            .map(OutputCollector::start),
        DataflowType::StagedFanOutFanIn { .. }
        | DataflowType::FilterAggregate { .. }
        | DataflowType::BranchMerge
        | DataflowType::DelayedAggregation { .. }
        | DataflowType::IterativeExchange { .. } => handle
            .take_output::<i64>(local_idx, port)
            .map(OutputCollector::start),
        DataflowType::DistributedJoin => handle
            .take_output::<(u64, String, i64)>(local_idx, port)
            .map(OutputCollector::start),
    };
    result.map_err(|e| format!("extract output worker {local_idx} port '{port}': {e}"))
}

// ---------------------------------------------------------------------------
// Type-aware FeedData / CollectOutput helpers
// ---------------------------------------------------------------------------

/// Feed data to a type-erased InputSender using dataflow_type to select concrete type.
fn feed_data_typed(
    dataflow_type: &DataflowType,
    senders: &mut HashMap<(usize, String), Box<dyn std::any::Any + Send>>,
    key: &(usize, String),
    timestamp: u64,
    data: &[u8],
) -> std::result::Result<(), String> {
    let sender = senders
        .get(key)
        .ok_or_else(|| format!("no input sender for worker {} port '{}'", key.0, key.1))?;

    match dataflow_type {
        DataflowType::PassThrough => {
            let s = sender
                .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, Vec<u8>>>()
                .ok_or("downcast failed for PassThrough input")?;
            let items: Vec<Vec<u8>> =
                bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
            s.send(timestamp, items).map_err(|e| format!("send: {e}"))
        }
        DataflowType::ExchangeRoundTrip => {
            let s = sender
                .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, (u64, String)>>()
                .ok_or("downcast failed for ExchangeRoundTrip input")?;
            let items: Vec<(u64, String)> =
                bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
            s.send(timestamp, items).map_err(|e| format!("send: {e}"))
        }
        DataflowType::MultiEpochExchange => {
            let s = sender
                .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, (u64, i64)>>()
                .ok_or("downcast failed for MultiEpochExchange input")?;
            let items: Vec<(u64, i64)> =
                bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
            s.send(timestamp, items).map_err(|e| format!("send: {e}"))
        }
        DataflowType::DistributedWordCount => {
            let s = sender
                .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, String>>()
                .ok_or("downcast failed for DistributedWordCount input")?;
            let items: Vec<String> =
                bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
            s.send(timestamp, items).map_err(|e| format!("send: {e}"))
        }
        DataflowType::IterativeFilter => {
            let s = sender
                .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, (u64, i64)>>()
                .ok_or("downcast failed for IterativeFilter input")?;
            let items: Vec<(u64, i64)> =
                bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
            s.send(timestamp, items).map_err(|e| format!("send: {e}"))
        }
        DataflowType::StagedFanOutFanIn { .. }
        | DataflowType::FilterAggregate { .. }
        | DataflowType::BranchMerge
        | DataflowType::DelayedAggregation { .. }
        | DataflowType::IterativeExchange { .. } => {
            let s = sender
                .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, i64>>()
                .ok_or("downcast failed for scalar-i64 input")?;
            let items: Vec<i64> =
                bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
            s.send(timestamp, items).map_err(|e| format!("send: {e}"))
        }
        DataflowType::DistributedJoin => {
            // Port "left" → (u64, String), port "right" → (u64, i64)
            if key.1 == "left" {
                let s = sender
                    .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, (u64, String)>>()
                    .ok_or("downcast failed for DistributedJoin left input")?;
                let items: Vec<(u64, String)> =
                    bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
                s.send(timestamp, items).map_err(|e| format!("send: {e}"))
            } else {
                let s = sender
                    .downcast_ref::<instancy::dataflow::channel_operators::InputSender<u64, (u64, i64)>>()
                    .ok_or("downcast failed for DistributedJoin right input")?;
                let items: Vec<(u64, i64)> =
                    bincode::deserialize(data).map_err(|e| format!("deserialize: {e}"))?;
                s.send(timestamp, items).map_err(|e| format!("send: {e}"))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Peer-ID handshake helpers for ConnectPeers
// ---------------------------------------------------------------------------

/// Write a node_id as a length-prefixed string (u16 big-endian + UTF-8 bytes).
async fn write_peer_id(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    node_id: &str,
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let bytes = node_id.as_bytes();
    let len = bytes.len() as u16;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(bytes).await?;
    writer.flush().await?;
    Ok(())
}

/// Read a node_id from a length-prefixed string (u16 big-endian + UTF-8 bytes).
async fn read_peer_id(reader: &mut tokio::net::tcp::OwnedReadHalf) -> std::io::Result<String> {
    use tokio::io::AsyncReadExt;
    let mut len_buf = [0u8; 2];
    reader.read_exact(&mut len_buf).await?;
    let len = u16::from_be_bytes(len_buf) as usize;
    if len > 1024 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "peer ID too long",
        ));
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    String::from_utf8(buf).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}
