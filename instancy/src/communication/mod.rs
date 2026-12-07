//! Communication infrastructure for instancy.
//!
//! This module provides channel allocation for intra-process communication
//! between operators, codec infrastructure for inter-process serialization,
//! connection pooling for managing peer-to-peer connections, multiplexed
//! framed transport for wire communication, and inter-process routing/encoding.

pub(crate) mod allocator;
#[cfg(feature = "transport")]
pub(crate) mod checked_budget;
#[cfg(feature = "transport")]
pub(crate) mod checked_tasks;
#[cfg(feature = "transport")]
pub(crate) mod checked_transport;
#[cfg(feature = "transport")]
pub mod cluster_transport;
pub mod codec;
pub mod connection;
pub(crate) mod control_protocol;
pub mod interprocess;
#[cfg(feature = "transport")]
pub(crate) mod peer_link;
pub(crate) mod probing;
pub mod progress_exchange;
pub mod remote_push;
pub(crate) mod sequencing;
pub mod session;
pub mod shared_pool;
#[cfg(feature = "transport")]
pub mod shared_transport;
pub mod transport;
pub mod transport_session;

pub use allocator::{AllocatorConfig, ChannelAllocator, DEFAULT_CHANNEL_CAPACITY};
pub use codec::{
    Codec, CodecError, Data, ExchangeData, FixedSizeCodec, MAX_MESSAGE_SIZE, RawBytesCodec,
    StringCodec,
};
pub use connection::{
    ConnectionManager, ConnectionPool, ConnectionRequest, PeerId, PoolConfig, PoolError, PoolGuard,
    PoolStats,
};
pub use interprocess::{
    ChannelId, DataBatch, PROGRESS_CHANNEL_ID, ProgressMessage, RemoteEndpoint, RoutingTable,
    decode_data_batch, decode_progress, encode_data_batch, encode_progress,
};
pub use probing::{
    PROBE_MESSAGE_SIZE, PROBE_REPLY_TYPE, PROBE_REQUEST_TYPE, ProbeCounter, ProbeKind,
    ProbeMessage, ProbeTimestamp, RttProber,
};
pub use progress_exchange::{PeerProgressSender, ProgressExchange, ProgressExchangeConfig};
pub use remote_push::{FrameReceiver, FrameSender, OutboundFrame, RemotePush, RemotePushConfig};
pub use sequencing::{
    SEQUENCED_HEADER_SIZE, SequenceCounter, SequencedFrame, decode_sequenced_header,
    encode_sequenced_header,
};
pub use session::{ChannelInfo, DataflowSession, DataflowSessionBuilder, SharedSession};
pub use shared_pool::{
    ConnectionMetrics, ConnectionMode, ConnectionSnapshot, RttTracker, SharedConnectionConfig,
};
pub use transport::{Frame, TransportError};

/// Version of the cluster wire protocol spoken by this build; nodes reject
/// peers that speak a different version during the cluster handshake.
pub use control_protocol::PROTOCOL_VERSION as CLUSTER_PROTOCOL_VERSION;

#[cfg(feature = "transport")]
pub use transport::{
    ChannelReceiver, DemuxConfig, Demuxer, FramedReader, FramedWriter, MuxConfig, Muxer,
    MuxerSender,
};

#[cfg(feature = "transport")]
pub use transport_session::{
    CHANNEL_NAMESPACE_SIZE, CONTROL_CHANNEL_ID, ChannelRegistration, DATA_CHANNEL_BASE, Delivery,
    PROGRESS_CHANNEL_BASE, PeerConnection, PeerIoEvent, PeerIoNotice, RESERVED_CHANNEL_BASE,
    TransportSession, data_channel_id, progress_channel_id,
};

#[cfg(feature = "transport")]
pub use shared_transport::{
    ConnectionFactory, DataframeSender, DynConnectionFactory, PROBE_CHANNEL_ID,
    PeerAddressResolver, SharedPeerManager, SharedTransportSession, TcpConnectionFactory,
};

#[cfg(feature = "transport")]
pub use cluster_transport::{ClusterSpawnTransport, ClusterTransport};
