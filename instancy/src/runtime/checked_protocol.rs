//! Checked controls use precharged slices, never growing encoding buffers.

use std::io::Write;

use crate::{dataflow::id::DataflowId, execute::ClusterTopology};

pub(super) const VERSION: u32 = 0x8000_0001;
pub(super) const PACKET_BYTES: usize = 76;
const HELLO_BASE_BYTES: usize = 65;
const HELLO_TAG: u8 = 0;
const PACKET_TAG: u8 = 0x80;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(super) enum ProtocolError {
    #[error("checked control buffer is truncated")]
    Truncated,
    #[error("checked control size overflows")]
    SizeOverflow,
    #[error("checked control checksum mismatch")]
    Checksum,
    #[error("unsupported checked protocol version {actual}")]
    Version { actual: u32 },
    #[error("unexpected checked control kind {actual}")]
    Kind { actual: u8 },
    #[error("checked control run mismatch")]
    Run,
    #[error("checked control graph fingerprint mismatch")]
    Fingerprint,
    #[error("checked control peer identity mismatch")]
    Peer,
    #[error("checked control nonce mismatch")]
    Nonce,
    #[error("checked control membership mismatch")]
    Membership,
    #[error("checked frame limit mismatch: expected {expected}, got {actual}")]
    FrameLimit { expected: u32, actual: u32 },
    #[error("checked control has trailing bytes")]
    TrailingBytes,
    #[error("positive checked control carries a refusal code")]
    RefusalCode,
}

type Result<T> = std::result::Result<T, ProtocolError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PeerIdentity {
    pub run: DataflowId,
    pub fingerprint: u64,
    pub source: u32,
    pub target: u32,
}

impl PeerIdentity {
    pub(super) fn reversed(self) -> Self {
        Self {
            source: self.target,
            target: self.source,
            ..self
        }
    }

    fn validate(self) -> Result<()> {
        if self.run.is_nil() {
            return Err(ProtocolError::Run);
        }
        if self.source == self.target {
            return Err(ProtocolError::Peer);
        }
        Ok(())
    }

    fn write(self, tag: u8, out: &mut &mut [u8]) -> Result<()> {
        self.validate()?;
        put(out, &[tag])?;
        put(out, &VERSION.to_le_bytes())?;
        put(out, &self.fingerprint.to_le_bytes())?;
        put(out, self.run.as_bytes())?;
        put(out, &self.source.to_le_bytes())?;
        put(out, &self.target.to_le_bytes())
    }

    fn read(input: &mut &[u8], tag: u8, expected: Self) -> Result<Self> {
        expected.validate()?;
        let actual_tag = read::<1>(input)?[0];
        if actual_tag != tag {
            return Err(ProtocolError::Kind { actual: actual_tag });
        }
        let version = u32::from_le_bytes(read(input)?);
        if version != VERSION {
            return Err(ProtocolError::Version { actual: version });
        }
        let actual = Self {
            fingerprint: u64::from_le_bytes(read(input)?),
            run: DataflowId::from_bytes(read(input)?),
            source: u32::from_le_bytes(read(input)?),
            target: u32::from_le_bytes(read(input)?),
        };
        if actual.run != expected.run {
            return Err(ProtocolError::Run);
        }
        if actual.fingerprint != expected.fingerprint {
            return Err(ProtocolError::Fingerprint);
        }
        if actual.source != expected.source || actual.target != expected.target {
            return Err(ProtocolError::Peer);
        }
        Ok(actual)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Hello {
    pub peer: PeerIdentity,
    pub nonce: DataflowId,
    pub frame_limit: u32,
}

impl Hello {
    pub(super) fn encoded_len(topology: &ClusterTopology) -> Result<usize> {
        if topology.nodes.is_empty() {
            return Err(ProtocolError::Membership);
        }
        u32::try_from(topology.nodes.len()).map_err(|_| ProtocolError::SizeOverflow)?;
        topology
            .nodes
            .iter()
            .try_fold(HELLO_BASE_BYTES, |size, node| {
                if node.node_id.is_empty() || node.logical_workers == 0 {
                    return Err(ProtocolError::Membership);
                }
                u32::try_from(node.node_id.len()).map_err(|_| ProtocolError::SizeOverflow)?;
                size.checked_add(20)
                    .and_then(|n| n.checked_add(node.node_id.len()))
                    .ok_or(ProtocolError::SizeOverflow)
            })
    }

    pub(super) fn encode(self, topology: &ClusterTopology, dst: &mut [u8]) -> Result<usize> {
        self.peer.validate()?;
        if self.nonce.is_nil() {
            return Err(ProtocolError::Nonce);
        }
        if self.frame_limit == 0 {
            return Err(ProtocolError::FrameLimit {
                expected: 1,
                actual: 0,
            });
        }
        validate_member_slots(self.peer, topology)?;
        encode_packet(dst, Self::encoded_len(topology)?, |out| {
            self.peer.write(HELLO_TAG, out)?;
            put(out, self.nonce.as_bytes())?;
            put(out, &self.frame_limit.to_le_bytes())?;
            let count =
                u32::try_from(topology.nodes.len()).map_err(|_| ProtocolError::SizeOverflow)?;
            put(out, &count.to_le_bytes())?;
            let mut start = 0u64;
            for node in &topology.nodes {
                let end = worker_end(start, node.logical_workers)?;
                let name = node.node_id.as_bytes();
                let len = u32::try_from(name.len()).map_err(|_| ProtocolError::SizeOverflow)?;
                put(out, &len.to_le_bytes())?;
                put(out, name)?;
                put(out, &start.to_le_bytes())?;
                put(out, &end.to_le_bytes())?;
                start = end;
            }
            Ok(())
        })
    }

    pub(super) fn decode_expected(
        bytes: &[u8],
        expected: PeerIdentity,
        topology: &ClusterTopology,
        frame_limit: u32,
    ) -> Result<Self> {
        let mut input = verified_body(bytes)?;
        let peer = PeerIdentity::read(&mut input, HELLO_TAG, expected)?;
        validate_member_slots(peer, topology)?;
        let nonce = DataflowId::from_bytes(read(&mut input)?);
        if nonce.is_nil() {
            return Err(ProtocolError::Nonce);
        }
        let actual_limit = u32::from_le_bytes(read(&mut input)?);
        if frame_limit == 0 || actual_limit != frame_limit {
            return Err(ProtocolError::FrameLimit {
                expected: frame_limit,
                actual: actual_limit,
            });
        }
        let count = u32::from_le_bytes(read(&mut input)?);
        if usize::try_from(count).ok() != Some(topology.nodes.len()) {
            return Err(ProtocolError::Membership);
        }
        let mut start = 0u64;
        for node in &topology.nodes {
            let len = usize::try_from(u32::from_le_bytes(read(&mut input)?))
                .map_err(|_| ProtocolError::SizeOverflow)?;
            let name = take(&mut input, len)?;
            let actual_start = u64::from_le_bytes(read(&mut input)?);
            let actual_end = u64::from_le_bytes(read(&mut input)?);
            let end = worker_end(start, node.logical_workers)?;
            if name != node.node_id.as_bytes() || actual_start != start || actual_end != end {
                return Err(ProtocolError::Membership);
            }
            start = end;
        }
        finish_read(input)?;
        Ok(Self {
            peer,
            nonce,
            frame_limit: actual_limit,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct LinkIdentity {
    pub peer: PeerIdentity,
    pub sender_nonce: DataflowId,
    pub receiver_nonce: DataflowId,
}

impl LinkIdentity {
    pub(super) fn reversed(self) -> Self {
        Self {
            peer: self.peer.reversed(),
            sender_nonce: self.receiver_nonce,
            receiver_nonce: self.sender_nonce,
        }
    }

    fn validate(self) -> Result<()> {
        self.peer.validate()?;
        if self.sender_nonce.is_nil() || self.receiver_nonce.is_nil() {
            return Err(ProtocolError::Nonce);
        }
        Ok(())
    }
}

pub(super) const REFUSAL_WORKERS: u16 = 1;
pub(super) const REFUSAL_CALLER: u16 = 2;
pub(super) const REFUSAL_OUTPUT_DROPPED: u16 = 3;
pub(super) const REFUSAL_CANCELLED: u16 = 4;
pub(super) const REFUSAL_TRANSPORT: u16 = 5;
pub(super) const REFUSAL_DEADLINE: u16 = 6;
pub(super) const REFUSAL_CLEANUP: u16 = 7;
pub(super) const REFUSAL_PEER_REFUSED: u16 = 8;
pub(super) const REFUSAL_PEER_DISCONNECTED: u16 = 9;
pub(super) const REFUSAL_PROTOCOL: u16 = 10;
pub(super) const REFUSAL_STARTUP: u16 = 11;

pub(super) fn refusal_code_label(code: u16) -> &'static str {
    match code {
        REFUSAL_WORKERS => "remote workers failed",
        REFUSAL_CALLER => "remote caller reported failure",
        REFUSAL_OUTPUT_DROPPED => "remote required output dropped before EOF",
        REFUSAL_CANCELLED => "remote run was cancelled",
        REFUSAL_TRANSPORT => "remote transport failed",
        REFUSAL_DEADLINE => "remote finish deadline expired",
        REFUSAL_CLEANUP => "remote cleanup failed",
        REFUSAL_PEER_REFUSED => "remote peer observed another peer refusal",
        REFUSAL_PEER_DISCONNECTED => "remote peer lost a cluster link",
        REFUSAL_PROTOCOL => "remote checked protocol violation",
        REFUSAL_STARTUP => "remote checked startup failed",
        _ => "remote peer refused with unknown code",
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PacketKind {
    StartReady,
    Ready,
    Yes,
    Receipt,
    Refused { code: u16 },
    FifoFence,
    FifoAck,
}

impl PacketKind {
    pub(super) fn encode(self, identity: LinkIdentity, dst: &mut [u8]) -> Result<usize> {
        identity.validate()?;
        let (tag, code) = match self {
            Self::StartReady => (0, 0),
            Self::Ready => (1, 0),
            Self::Yes => (2, 0),
            Self::Receipt => (3, 0),
            Self::Refused { code } => (4, code),
            Self::FifoFence => (5, 0),
            Self::FifoAck => (6, 0),
        };
        encode_packet(dst, PACKET_BYTES, |out| {
            identity.peer.write(PACKET_TAG, out)?;
            put(out, identity.sender_nonce.as_bytes())?;
            put(out, identity.receiver_nonce.as_bytes())?;
            put(out, &[tag])?;
            put(out, &code.to_le_bytes())
        })
    }

    pub(super) fn decode_expected(bytes: &[u8], expected: LinkIdentity) -> Result<Self> {
        expected.validate()?;
        let mut input = verified_body(bytes)?;
        PeerIdentity::read(&mut input, PACKET_TAG, expected.peer)?;
        let sender_nonce = DataflowId::from_bytes(read(&mut input)?);
        let receiver_nonce = DataflowId::from_bytes(read(&mut input)?);
        if sender_nonce != expected.sender_nonce || receiver_nonce != expected.receiver_nonce {
            return Err(ProtocolError::Nonce);
        }
        let tag = read::<1>(&mut input)?[0];
        let code = u16::from_le_bytes(read(&mut input)?);
        finish_read(input)?;
        if tag != 4 && code != 0 {
            return Err(ProtocolError::RefusalCode);
        }
        match tag {
            0 => Ok(Self::StartReady),
            1 => Ok(Self::Ready),
            2 => Ok(Self::Yes),
            3 => Ok(Self::Receipt),
            4 => Ok(Self::Refused { code }),
            5 => Ok(Self::FifoFence),
            6 => Ok(Self::FifoAck),
            _ => Err(ProtocolError::Kind { actual: tag }),
        }
    }
}

fn validate_member_slots(peer: PeerIdentity, topology: &ClusterTopology) -> Result<()> {
    if usize::try_from(peer.source)
        .ok()
        .is_none_or(|index| index >= topology.nodes.len())
        || usize::try_from(peer.target)
            .ok()
            .is_none_or(|index| index >= topology.nodes.len())
    {
        return Err(ProtocolError::Peer);
    }
    Ok(())
}

fn worker_end(start: u64, workers: usize) -> Result<u64> {
    if workers == 0 {
        return Err(ProtocolError::Membership);
    }
    let workers = u64::try_from(workers).map_err(|_| ProtocolError::SizeOverflow)?;
    start
        .checked_add(workers)
        .ok_or(ProtocolError::SizeOverflow)
}

fn encode_packet(
    dst: &mut [u8],
    size: usize,
    encode: impl FnOnce(&mut &mut [u8]) -> Result<()>,
) -> Result<usize> {
    let packet = dst.get_mut(..size).ok_or(ProtocolError::Truncated)?;
    let body_len = size.checked_sub(4).ok_or(ProtocolError::SizeOverflow)?;
    let (body, checksum) = packet.split_at_mut(body_len);
    let mut remaining = &mut *body;
    encode(&mut remaining)?;
    if !remaining.is_empty() {
        return Err(ProtocolError::TrailingBytes);
    }
    checksum.copy_from_slice(&crc32fast::hash(body).to_le_bytes());
    Ok(size)
}

fn verified_body(bytes: &[u8]) -> Result<&[u8]> {
    let body_len = bytes.len().checked_sub(4).ok_or(ProtocolError::Truncated)?;
    let (body, checksum) = bytes.split_at(body_len);
    let advertised = u32::from_le_bytes(checksum.try_into().map_err(|_| ProtocolError::Truncated)?);
    if crc32fast::hash(body) != advertised {
        return Err(ProtocolError::Checksum);
    }
    Ok(body)
}

fn put(dst: &mut &mut [u8], bytes: &[u8]) -> Result<()> {
    dst.write_all(bytes).map_err(|_| ProtocolError::Truncated)
}

fn take<'a>(input: &mut &'a [u8], size: usize) -> Result<&'a [u8]> {
    let bytes = *input;
    let (head, remaining) = bytes
        .split_at_checked(size)
        .ok_or(ProtocolError::Truncated)?;
    *input = remaining;
    Ok(head)
}

fn read<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    take(input, N)?
        .try_into()
        .map_err(|_| ProtocolError::Truncated)
}

fn finish_read(remaining: &[u8]) -> Result<()> {
    if remaining.is_empty() {
        Ok(())
    } else {
        Err(ProtocolError::TrailingBytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        communication::control_protocol::{
            ControlMessage, ControlProtocolError, decode_control_message, encode_control_message,
        },
        execute::NodeConfig,
    };

    fn topology() -> ClusterTopology {
        ClusterTopology::multi_node(vec![
            NodeConfig::new("alpha", 1),
            NodeConfig::new("beta", 2),
        ])
        .unwrap()
    }

    fn hello() -> Hello {
        Hello {
            peer: PeerIdentity {
                run: DataflowId::new(),
                fingerprint: 17,
                source: 0,
                target: 1,
            },
            nonce: DataflowId::new(),
            frame_limit: 8192,
        }
    }

    #[test]
    fn checked_and_legacy_handshakes_reject_each_other_without_downgrade() {
        let topology = topology();
        let hello = hello();
        let mut checked = vec![0; Hello::encoded_len(&topology).unwrap()];
        hello.encode(&topology, &mut checked).unwrap();
        assert!(matches!(
            decode_control_message(&checked),
            Err(ControlProtocolError::UnsupportedProtocolVersion { version }) if version == VERSION
        ));
        let legacy = encode_control_message(&ControlMessage::Handshake {
            protocol_version: crate::communication::control_protocol::PROTOCOL_VERSION,
            fingerprint: hello.peer.fingerprint,
            dataflow_id: hello.peer.run,
            node_id: "alpha".into(),
        });
        assert_eq!(
            Hello::decode_expected(&legacy, hello.peer, &topology, hello.frame_limit),
            Err(ProtocolError::Version { actual: 6 })
        );
    }

    #[test]
    fn hello_validates_exact_worker_ranges_and_physical_peer() {
        let topology = topology();
        let hello = hello();
        let mut bytes = vec![0; Hello::encoded_len(&topology).unwrap()];
        assert_eq!(hello.encode(&topology, &mut bytes).unwrap(), bytes.len());
        assert_eq!(
            Hello::decode_expected(&bytes, hello.peer, &topology, hello.frame_limit).unwrap(),
            hello
        );
        let mut changed = topology.clone();
        changed.nodes[0].logical_workers = 2;
        assert_eq!(
            Hello::decode_expected(&bytes, hello.peer, &changed, hello.frame_limit),
            Err(ProtocolError::Membership)
        );
        assert_eq!(
            Hello::decode_expected(&bytes, hello.peer.reversed(), &topology, hello.frame_limit),
            Err(ProtocolError::Peer)
        );
        assert_eq!(
            Hello::decode_expected(&bytes, hello.peer, &topology, hello.frame_limit / 2),
            Err(ProtocolError::FrameLimit {
                expected: hello.frame_limit / 2,
                actual: hello.frame_limit,
            })
        );
    }

    #[test]
    fn control_packets_bind_run_membership_and_both_link_nonces() {
        let hello = hello();
        let identity = LinkIdentity {
            peer: hello.peer,
            sender_nonce: hello.nonce,
            receiver_nonce: DataflowId::new(),
        };
        let mut bytes = [0; PACKET_BYTES];
        PacketKind::Receipt.encode(identity, &mut bytes).unwrap();
        assert_eq!(
            PacketKind::decode_expected(&bytes, identity).unwrap(),
            PacketKind::Receipt
        );
        assert_eq!(
            PacketKind::decode_expected(
                &bytes,
                LinkIdentity {
                    peer: PeerIdentity {
                        run: DataflowId::new(),
                        ..identity.peer
                    },
                    ..identity
                }
            ),
            Err(ProtocolError::Run)
        );
        assert_eq!(
            PacketKind::decode_expected(
                &bytes,
                LinkIdentity {
                    receiver_nonce: DataflowId::new(),
                    ..identity
                }
            ),
            Err(ProtocolError::Nonce)
        );
        assert_eq!(
            PacketKind::decode_expected(&bytes, identity.reversed()),
            Err(ProtocolError::Peer)
        );
        for kind in [PacketKind::FifoFence, PacketKind::FifoAck] {
            kind.encode(identity, &mut bytes).unwrap();
            assert_eq!(PacketKind::decode_expected(&bytes, identity).unwrap(), kind);
        }
    }

    #[test]
    fn short_encoding_and_corrupt_or_trailing_control_bytes_are_rejected() {
        let hello = hello();
        let identity = LinkIdentity {
            peer: hello.peer,
            sender_nonce: hello.nonce,
            receiver_nonce: DataflowId::new(),
        };
        let mut short = [0xA5; PACKET_BYTES - 1];
        assert_eq!(
            PacketKind::Ready.encode(identity, &mut short),
            Err(ProtocolError::Truncated)
        );
        assert_eq!(short, [0xA5; PACKET_BYTES - 1]);
        let mut bytes = [0; PACKET_BYTES];
        PacketKind::Ready.encode(identity, &mut bytes).unwrap();
        bytes[8] ^= 1;
        assert_eq!(
            PacketKind::decode_expected(&bytes, identity),
            Err(ProtocolError::Checksum)
        );
        PacketKind::Ready.encode(identity, &mut bytes).unwrap();
        let mut trailing = bytes[..PACKET_BYTES - 4].to_vec();
        trailing.push(0);
        let checksum = crc32fast::hash(&trailing);
        trailing.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(
            PacketKind::decode_expected(&trailing, identity),
            Err(ProtocolError::TrailingBytes)
        );
    }
}
