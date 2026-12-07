//! Network progress exchange: serialization, bridge tasks, and factory functions.
//!
//! This module provides the infrastructure for exchanging progress updates
//! across network nodes via [`TransportSession`](crate::communication::transport_session::TransportSession).
//!
//! # Architecture
//!
//! ```text
//! Send path:
//!   ProgressSender::send()
//!     → serialize Vec<ProgressChange<T>> into bytes
//!     → PeerOutbox (unbounded, ordered per peer; never fails)
//!     → [outbox forwarder task] awaits on the bounded transport payload channel
//!     → [TransportSession bridge] writes to TCP with priority ordering
//!
//! Receive path:
//!   TCP → [Demuxer] → tokio_mpsc::Receiver<Vec<u8>>
//!     → [recv bridge task] deserializes into Vec<ProgressChange<T>>
//!     → Arc<Mutex<SharedBuffer<T>>> + wake_handle.notify()
//!     → ProgressReceiver::drain_all() (same as local)
//! ```
//!
//! # Reliability
//!
//! Progress deltas are **non-idempotent** — losing a delta corrupts global
//! frontier state. The send path queues frames on the per-peer
//! [`PeerOutbox`](crate::communication::peer_link::PeerOutbox) lane, so
//! `ProgressSender::send()` never drops frames and the forwarder applies
//! backpressure to the bounded transport layer via async await. The lane is
//! drained even after the dataflow completes; it is never cut short by
//! cancellation.
//!
//! # End of stream
//!
//! When all local workers have finished successfully, the cluster lifecycle
//! coordinator sends one end-of-stream frame
//! ([`encode_progress_end_of_stream`]) on every progress channel to every
//! peer, behind everything else on the lane. A receive bridge that sees it
//! reports [`LinkEvent::ProgressEndOfStream`] and exits. The acknowledgement
//! of a peer's complete end-of-stream ([`encode_progress_ack`]) also travels
//! on a progress channel, so it is ordered behind the sender's data; the
//! receive bridge reports it as [`LinkEvent::AckReceived`]. A channel that
//! ends (EOF), or fails to decode, before its end-of-stream marker is reported
//! as [`LinkEvent::ProgressChannelEnded`]; the coordinator decides whether
//! that is benign (the link was already retired) or a failure.

#[cfg(feature = "transport")]
use std::collections::HashMap;
#[cfg(feature = "transport")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "transport")]
use std::sync::{Arc, Mutex};

#[cfg(feature = "transport")]
use futures_util::stream::{FuturesUnordered, StreamExt};
#[cfg(feature = "transport")]
use tokio::sync::mpsc as tokio_mpsc;
#[cfg(feature = "transport")]
use tokio::sync::watch;

#[cfg(feature = "transport")]
use crate::communication::codec::{Codec, CodecError, ExchangeData};
#[cfg(feature = "transport")]
use crate::communication::peer_link::{
    LifecycleEventSender, LinkEvent, LinkFailure, PeerOutbox, report_link_event,
};
#[cfg(feature = "transport")]
use crate::communication::transport::Frame;
#[cfg(feature = "transport")]
use crate::communication::{
    checked_budget::{BudgetClass, BudgetError, BudgetLease},
    checked_tasks::{CheckedFailure, CheckedTasks},
    checked_transport::{
        CheckedLane, CheckedReceiver, CheckedReceivers, CheckedSender, CheckedSession,
    },
};
#[cfg(feature = "transport")]
use crate::dataflow::channels::wake::WakeHandle;
#[cfg(feature = "transport")]
use crate::dataflow::id::DataflowId;
#[cfg(feature = "transport")]
use crate::error::LockResultExt;
#[cfg(feature = "transport")]
use crate::progress::progress_channel::{
    CheckedProgressCommit, ProgressBatch, ProgressChange, ProgressKind, ProgressReceiver,
    ProgressSender, SenderInner, SharedBuffer, WorkerProgressChannels,
};
#[cfg(feature = "transport")]
use crate::progress::timestamp::Timestamp;
#[cfg(feature = "transport")]
use crate::wire;

// ---------------------------------------------------------------------------
// Serialization: Vec<ProgressChange<T>> ↔ bytes
// ---------------------------------------------------------------------------

/// Default maximum number of progress changes per batch.
///
/// Both the encoder and decoder enforce this limit:
/// - The encoder splits large batches into multiple frames.
/// - The decoder rejects batches exceeding this limit to prevent OOM.
///
/// Override via the `max_batch_size` parameter of [`encode_progress_commit`],
/// [`decode_progress_commit`] and [`create_network_progress_channels`].
#[cfg(feature = "transport")]
pub const DEFAULT_MAX_BATCH_SIZE: usize = 1_000_000;

/// Encodes and decodes the times of one progress scope.
#[cfg(feature = "transport")]
pub(crate) trait TimeCodec<S>: Send + Sync {
    fn encode(&self, time: &S, buf: &mut Vec<u8>) -> Result<(), CodecError>;
    fn decode(&self, buf: &[u8]) -> Result<(S, usize), CodecError>;
    fn fixed_size(&self) -> Option<usize>;
    fn encode_fixed(&self, time: &S, dst: &mut [u8]) -> Result<usize, CodecError>;
}

#[cfg(feature = "transport")]
struct ExchangeTimeCodec<S: ExchangeData>(S::CodecType);

#[cfg(feature = "transport")]
impl<S: ExchangeData> TimeCodec<S> for ExchangeTimeCodec<S> {
    fn encode(&self, time: &S, buf: &mut Vec<u8>) -> Result<(), CodecError> {
        self.0.encode(time, buf)
    }
    fn decode(&self, buf: &[u8]) -> Result<(S, usize), CodecError> {
        self.0.decode(buf)
    }
    fn fixed_size(&self) -> Option<usize> {
        self.0.fixed_size()
    }
    fn encode_fixed(&self, time: &S, dst: &mut [u8]) -> Result<usize, CodecError> {
        self.0.encode_fixed(time, dst)
    }
}

/// The time codec of an exchangeable time (the root scope's).
#[cfg(feature = "transport")]
pub(crate) fn exchange_time_codec<S: ExchangeData>() -> Arc<dyn TimeCodec<S>> {
    Arc::new(ExchangeTimeCodec::<S>(S::codec()))
}

#[cfg(feature = "transport")]
struct ProductTimeCodec<P, I: ExchangeData> {
    outer: Arc<dyn TimeCodec<P>>,
    inner: I::CodecType,
}

#[cfg(feature = "transport")]
impl<P: 'static, I: ExchangeData> TimeCodec<crate::order::Product<P, I>>
    for ProductTimeCodec<P, I>
{
    fn encode(
        &self,
        time: &crate::order::Product<P, I>,
        buf: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        self.outer.encode(&time.outer, buf)?;
        self.inner.encode(&time.inner, buf)
    }
    fn decode(&self, buf: &[u8]) -> Result<(crate::order::Product<P, I>, usize), CodecError> {
        let (outer, used) = self.outer.decode(buf)?;
        let (inner, more) = self.inner.decode(&buf[used..])?;
        Ok((crate::order::Product::new(outer, inner), used + more))
    }
    fn fixed_size(&self) -> Option<usize> {
        self.outer
            .fixed_size()?
            .checked_add(self.inner.fixed_size()?)
    }
    fn encode_fixed(
        &self,
        time: &crate::order::Product<P, I>,
        dst: &mut [u8],
    ) -> Result<usize, CodecError> {
        let outer = self
            .outer
            .fixed_size()
            .ok_or_else(|| CodecError::InvalidData("variable checked outer time".into()))?;
        let inner = self
            .inner
            .fixed_size()
            .ok_or_else(|| CodecError::InvalidData("variable checked inner time".into()))?;
        let total = outer
            .checked_add(inner)
            .ok_or_else(|| CodecError::InvalidData("checked time width overflow".into()))?;
        if dst.len() < total {
            return Err(CodecError::InsufficientData {
                needed: total,
                available: dst.len(),
            });
        }
        let (outer_dst, inner_dst) = dst.split_at_mut(outer);
        if self.outer.encode_fixed(&time.outer, outer_dst)? != outer
            || self
                .inner
                .encode_fixed(&time.inner, &mut inner_dst[..inner])?
                != inner
        {
            return Err(CodecError::InvalidData(
                "checked product time width changed".into(),
            ));
        }
        Ok(total)
    }
}

/// The time codec of a loop scope (`Product<P, I>`), from its parent's.
#[cfg(feature = "transport")]
pub(crate) fn product_time_codec<P: Send + Sync + 'static, I: ExchangeData>(
    outer: Arc<dyn TimeCodec<P>>,
) -> Arc<dyn TimeCodec<crate::order::Product<P, I>>> {
    Arc::new(ProductTimeCodec::<P, I> {
        outer,
        inner: I::codec(),
    })
}

/// A nested scope's section codec, its time erased: a section is a
/// `Vec<ProgressChange<S>>` of the scope's time `S`.
#[cfg(feature = "transport")]
pub(crate) trait SectionCodec: Send + Sync {
    /// Encode each change of `section`: `(diff, bytes)` per change.
    fn encode(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
        out: &mut Vec<(i64, Vec<u8>)>,
    ) -> Result<(), CodecError>;
    /// Decode one change from `data` onto `section` (from
    /// [`new_section`](Self::new_section)); returns the bytes consumed.
    fn decode_into(
        &self,
        data: &[u8],
        section: &mut (dyn std::any::Any + Send + Sync),
    ) -> Result<usize, CodecError>;
    /// An empty section.
    fn new_section(&self) -> Box<dyn std::any::Any + Send + Sync>;
    /// Fixed timestamp and typed-change widths for checked progress.
    fn checked_widths(&self) -> Option<(usize, usize)>;
    fn checked_count(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
    ) -> Result<usize, CodecError>;
    fn checked_diff(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
        index: usize,
    ) -> Result<i64, CodecError>;
    fn checked_encode(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
        index: usize,
        dst: &mut [u8],
    ) -> Result<(), CodecError>;
    fn checked_section(
        &self,
        count: usize,
    ) -> Result<Box<dyn std::any::Any + Send + Sync>, CodecError>;
    fn checked_decode_into(
        &self,
        data: &[u8],
        section: &mut (dyn std::any::Any + Send + Sync),
    ) -> Result<(), CodecError>;
}

#[cfg(feature = "transport")]
struct TypedSection<S>(Arc<dyn TimeCodec<S>>);

#[cfg(feature = "transport")]
impl<S: Timestamp> SectionCodec for TypedSection<S> {
    fn encode(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
        out: &mut Vec<(i64, Vec<u8>)>,
    ) -> Result<(), CodecError> {
        let changes = section
            .downcast_ref::<Vec<ProgressChange<S>>>()
            .ok_or_else(|| CodecError::InvalidData("progress section of the wrong time".into()))?;
        for change in changes {
            let mut buf = Vec::new();
            encode_change(&*self.0, change, &mut buf)?;
            out.push((change.diff, buf));
        }
        Ok(())
    }

    fn decode_into(
        &self,
        data: &[u8],
        section: &mut (dyn std::any::Any + Send + Sync),
    ) -> Result<usize, CodecError> {
        let changes = section
            .downcast_mut::<Vec<ProgressChange<S>>>()
            .ok_or_else(|| CodecError::InvalidData("progress section of the wrong time".into()))?;
        let (change, used) = decode_change(&*self.0, data)?;
        changes.push(change);
        Ok(used)
    }

    fn new_section(&self) -> Box<dyn std::any::Any + Send + Sync> {
        Box::new(Vec::<ProgressChange<S>>::new())
    }

    fn checked_widths(&self) -> Option<(usize, usize)> {
        Some((
            self.0.fixed_size()?,
            std::mem::size_of::<ProgressChange<S>>(),
        ))
    }

    fn checked_count(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
    ) -> Result<usize, CodecError> {
        section
            .downcast_ref::<Vec<ProgressChange<S>>>()
            .map(Vec::len)
            .ok_or_else(|| CodecError::InvalidData("wrong checked progress section".into()))
    }

    fn checked_diff(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
        index: usize,
    ) -> Result<i64, CodecError> {
        section
            .downcast_ref::<Vec<ProgressChange<S>>>()
            .and_then(|changes| changes.get(index))
            .map(|change| change.diff)
            .ok_or_else(|| CodecError::InvalidData("wrong checked progress change".into()))
    }

    fn checked_encode(
        &self,
        section: &(dyn std::any::Any + Send + Sync),
        index: usize,
        dst: &mut [u8],
    ) -> Result<(), CodecError> {
        let change = section
            .downcast_ref::<Vec<ProgressChange<S>>>()
            .and_then(|changes| changes.get(index))
            .ok_or_else(|| CodecError::InvalidData("wrong checked progress change".into()))?;
        encode_checked_change(&*self.0, change, dst)
    }

    fn checked_section(
        &self,
        count: usize,
    ) -> Result<Box<dyn std::any::Any + Send + Sync>, CodecError> {
        let changes = Vec::<ProgressChange<S>>::with_capacity(count);
        if changes.capacity() != count {
            return Err(CodecError::InvalidData(
                "checked progress section capacity changed".into(),
            ));
        }
        Ok(Box::new(changes))
    }

    fn checked_decode_into(
        &self,
        data: &[u8],
        section: &mut (dyn std::any::Any + Send + Sync),
    ) -> Result<(), CodecError> {
        let changes = section
            .downcast_mut::<Vec<ProgressChange<S>>>()
            .ok_or_else(|| CodecError::InvalidData("wrong checked progress section".into()))?;
        if changes.len() == changes.capacity() {
            return Err(CodecError::InvalidData(
                "checked progress section exceeded its reservation".into(),
            ));
        }
        changes.push(decode_checked_change(&*self.0, data)?);
        Ok(())
    }
}

/// The section codec of a scope whose times `codec` encodes.
#[cfg(feature = "transport")]
pub(crate) fn section_codec<S: Timestamp>(codec: Arc<dyn TimeCodec<S>>) -> Arc<dyn SectionCodec> {
    Arc::new(TypedSection(codec))
}

/// Builds the section codecs of nested scopes from their parent scope's
/// time codec (see `Pipe::iterate`).
#[cfg(feature = "transport")]
pub(crate) type ScopeCodecMaker<T> =
    Arc<dyn Fn(&Arc<dyn TimeCodec<T>>, &mut HashMap<usize, Arc<dyn SectionCodec>>) + Send + Sync>;

/// The codecs of a dataflow's progress: the root time's and each nested
/// (loop) scope's, by scope id.
#[cfg(feature = "transport")]
pub(crate) struct ProgressCodecs<T> {
    root: Arc<dyn TimeCodec<T>>,
    scopes: HashMap<usize, Arc<dyn SectionCodec>>,
}

#[cfg(feature = "transport")]
impl<T> Clone for ProgressCodecs<T> {
    fn clone(&self) -> Self {
        Self {
            root: Arc::clone(&self.root),
            scopes: self.scopes.clone(),
        }
    }
}

#[cfg(feature = "transport")]
impl<T> ProgressCodecs<T> {
    /// Validate every erased scope before checked workers are activated.
    pub(crate) fn validate_checked(&self) -> Result<(), CodecError> {
        if self.root.fixed_size().is_none_or(|width| width == 0) {
            return Err(CodecError::InvalidData(
                "checked progress requires a fixed root timestamp".into(),
            ));
        }
        for (scope, codec) in &self.scopes {
            if *scope == 0
                || u32::try_from(*scope).is_err()
                || codec.checked_widths().is_none_or(|(width, _)| width == 0)
            {
                return Err(CodecError::InvalidData(
                    "checked progress requires fixed nested timestamps".into(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(feature = "transport")]
impl<T: Timestamp + ExchangeData> ProgressCodecs<T> {
    /// The codecs of a dataflow without loops.
    #[cfg(test)]
    pub(crate) fn flat() -> Self {
        Self::new(&[])
    }

    /// The codecs of a dataflow whose loops registered `makers`.
    pub(crate) fn new(makers: &[ScopeCodecMaker<T>]) -> Self {
        let root = exchange_time_codec::<T>();
        let mut scopes = HashMap::new();
        for make in makers {
            make(&root, &mut scopes);
        }
        Self { root, scopes }
    }
}

/// Encode one change: `[kind u8][node u64][port u64][time][diff i64]`.
#[cfg(feature = "transport")]
fn encode_change<S>(
    codec: &dyn TimeCodec<S>,
    change: &ProgressChange<S>,
    buf: &mut Vec<u8>,
) -> Result<(), CodecError> {
    buf.push(match change.kind {
        ProgressKind::Source => 0,
        ProgressKind::Target => 1,
    });
    buf.extend_from_slice(&(change.node as u64).to_le_bytes());
    buf.extend_from_slice(&(change.port as u64).to_le_bytes());
    codec.encode(&change.time, buf)?;
    buf.extend_from_slice(&change.diff.to_le_bytes());
    Ok(())
}

#[cfg(feature = "transport")]
fn encode_checked_change<S>(
    codec: &dyn TimeCodec<S>,
    change: &ProgressChange<S>,
    dst: &mut [u8],
) -> Result<(), CodecError> {
    let time_width = codec
        .fixed_size()
        .filter(|width| *width != 0)
        .ok_or_else(|| CodecError::InvalidData("variable checked progress time".into()))?;
    let total = 25usize
        .checked_add(time_width)
        .ok_or_else(|| CodecError::InvalidData("checked progress width overflow".into()))?;
    if dst.len() != total {
        return Err(CodecError::InvalidData(
            "checked progress destination width mismatch".into(),
        ));
    }
    dst[0] = match change.kind {
        ProgressKind::Source => 0,
        ProgressKind::Target => 1,
    };
    let node = u64::try_from(change.node)
        .map_err(|_| CodecError::InvalidData("checked progress node overflow".into()))?;
    let port = u64::try_from(change.port)
        .map_err(|_| CodecError::InvalidData("checked progress port overflow".into()))?;
    dst[1..9].copy_from_slice(&node.to_le_bytes());
    dst[9..17].copy_from_slice(&port.to_le_bytes());
    if codec.encode_fixed(&change.time, &mut dst[17..17 + time_width])? != time_width {
        return Err(CodecError::InvalidData(
            "checked progress time width changed".into(),
        ));
    }
    dst[17 + time_width..].copy_from_slice(&change.diff.to_le_bytes());
    Ok(())
}

#[cfg(feature = "transport")]
fn decode_checked_change<S>(
    codec: &dyn TimeCodec<S>,
    data: &[u8],
) -> Result<ProgressChange<S>, CodecError> {
    let width = codec
        .fixed_size()
        .filter(|width| *width != 0)
        .ok_or_else(|| CodecError::InvalidData("variable checked progress time".into()))?;
    if 25usize.checked_add(width) != Some(data.len()) {
        return Err(CodecError::InvalidData(
            "checked progress change width mismatch".into(),
        ));
    }
    let kind = match data[0] {
        0 => ProgressKind::Source,
        1 => ProgressKind::Target,
        _ => {
            return Err(CodecError::InvalidData(
                "invalid checked progress kind".into(),
            ));
        }
    };
    let node = usize::try_from(
        wire::read_u64(data, 1).map_err(|e| CodecError::InvalidData(e.to_string()))?,
    )
    .map_err(|_| CodecError::InvalidData("checked progress node overflow".into()))?;
    let port = usize::try_from(
        wire::read_u64(data, 9).map_err(|e| CodecError::InvalidData(e.to_string()))?,
    )
    .map_err(|_| CodecError::InvalidData("checked progress port overflow".into()))?;
    let (time, used) = codec.decode(&data[17..17 + width])?;
    if used != width {
        return Err(CodecError::InvalidData(
            "checked progress time width changed".into(),
        ));
    }
    let diff =
        wire::read_i64(data, 17 + width).map_err(|e| CodecError::InvalidData(e.to_string()))?;
    Ok(ProgressChange {
        kind,
        node,
        port,
        time,
        diff,
    })
}

/// Decode one change (see [`encode_change`]); returns the bytes consumed.
#[cfg(feature = "transport")]
fn decode_change<S>(
    codec: &dyn TimeCodec<S>,
    payload: &[u8],
) -> Result<(ProgressChange<S>, usize), CodecError> {
    let need = |offset: usize, n: usize| {
        if offset + n > payload.len() {
            Err(CodecError::InsufficientData {
                needed: offset + n,
                available: payload.len(),
            })
        } else {
            Ok(())
        }
    };
    need(0, 1)?;
    let kind = match payload[0] {
        0 => ProgressKind::Source,
        1 => ProgressKind::Target,
        other => {
            return Err(CodecError::InvalidData(format!(
                "invalid progress change kind byte: {other}"
            )));
        }
    };
    let mut offset = 1;
    need(offset, 8)?;
    let node = wire::read_u64(payload, offset)
        .map_err(|e| CodecError::InvalidData(e.to_string()))? as usize;
    offset += 8;
    need(offset, 8)?;
    let port = wire::read_u64(payload, offset)
        .map_err(|e| CodecError::InvalidData(e.to_string()))? as usize;
    offset += 8;
    let (time, used) = codec.decode(&payload[offset..])?;
    offset += used;
    need(offset, 8)?;
    let diff =
        wire::read_i64(payload, offset).map_err(|e| CodecError::InvalidData(e.to_string()))?;
    offset += 8;
    Ok((
        ProgressChange {
            kind,
            node,
            port,
            time,
            diff,
        },
        offset,
    ))
}

/// Encode one commit (every scope's section) into frames (wire format v5).
///
/// Wire format (per frame):
/// ```text
/// [count: u32]
/// for each change:
///   [scope: u32]  ← 0 = the root scope, else a loop scope's id
///   [kind: u8]    ← 0 = Source (capability), 1 = Target (records at an input)
///   [node: u64]
///   [port: u64]
///   [timestamp: the scope's time, encoded by its codec]
///   [diff: i64]
/// [crc32: u32]   ← CRC32 of all preceding bytes
/// ```
///
/// If the commit has more than `max_batch_size` changes, it is split into
/// several frames, each self-contained with its own CRC32. A split commit
/// sends every positive change, of every scope, before any negative one:
/// a receiver applies each frame as it arrives, and a capability released in
/// an earlier frame than the one that replaces it (or a record count) could
/// let a frontier advance too early. Positives first only ever hold
/// frontiers back.
#[cfg(feature = "transport")]
pub(crate) fn encode_progress_commit<T: Timestamp>(
    batch: &ProgressBatch<T>,
    codecs: &ProgressCodecs<T>,
    bufs: &mut Vec<Vec<u8>>,
    max_batch_size: usize,
) -> Result<(), CodecError> {
    // Cap below the reserved counts: the wire format uses a u32 count field,
    // and the top four values mark end-of-stream, acknowledgement, seal and
    // abandonment.
    let effective_max = max_batch_size
        .min(PROGRESS_ABANDON_COUNT as usize - 1)
        .max(1);

    let mut entries: Vec<(i64, Vec<u8>)> = Vec::new();
    for change in &batch.root {
        let mut buf = 0u32.to_le_bytes().to_vec();
        encode_change(&*codecs.root, change, &mut buf)?;
        entries.push((change.diff, buf));
    }
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    let mut sections = usize::from(!entries.is_empty());
    for (scope, section) in &batch.scopes {
        let codec = codecs.scopes.get(scope).ok_or_else(|| {
            CodecError::InvalidData(format!("no progress codec for loop scope {scope}"))
        })?;
        let mut encoded = Vec::new();
        codec.encode(section.as_ref(), &mut encoded)?;
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        {
            sections += usize::from(!encoded.is_empty());
        }
        let prefix = (*scope as u32).to_le_bytes();
        entries.extend(encoded.into_iter().map(|(diff, bytes)| {
            let mut buf = prefix.to_vec();
            buf.extend_from_slice(&bytes);
            (diff, buf)
        }));
    }

    // An empty commit is still one frame (count=0 + CRC).
    if entries.len() <= effective_max {
        bufs.push(encode_frame(entries.iter().map(|(_, bytes)| bytes)));
        return Ok(());
    }
    let mut ordered = entries
        .iter()
        .filter(|(diff, _)| *diff > 0)
        .chain(entries.iter().filter(|(diff, _)| *diff <= 0))
        .peekable();
    // V6: no fragment may carry a positive change after an earlier fragment
    // carried a negative one.
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    let mut negative_sent = false;
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    crate::progress::check::note_split_commit(sections);
    while ordered.peek().is_some() {
        let chunk: Vec<&(i64, Vec<u8>)> = ordered.by_ref().take(effective_max).collect();
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        {
            if negative_sent && chunk.iter().any(|(diff, _)| *diff > 0) {
                crate::progress::check::record(
                    crate::progress::check::Check::V6,
                    "fragment-order",
                    None,
                    None,
                    None,
                    format!(
                        "a progress commit of {} changes was split with a positive change \
                         after a fragment that carried a negative one",
                        entries.len()
                    ),
                );
            }
            negative_sent |= chunk.iter().any(|(diff, _)| *diff < 0);
        }
        bufs.push(encode_frame(chunk.into_iter().map(|(_, bytes)| bytes)));
    }
    Ok(())
}

/// Emit one already-sized progress frame into a leased slice.
#[cfg(feature = "transport")]
fn send_checked_progress_frame<F>(
    sender: &CheckedSender,
    channel_id: u64,
    count: u32,
    length: usize,
    typed_bytes: usize,
    fill: F,
) -> Result<(), CheckedFailure>
where
    F: FnOnce(&mut [u8]) -> Result<(), CodecError>,
{
    let limit = sender.max_progress_decoded()?;
    if typed_bytes > limit {
        return Err(CheckedFailure::Budget(BudgetError::TooLarge {
            requested: typed_bytes,
            limit,
        }));
    }
    let mut bytes = sender.try_bytes(length, CheckedLane::Progress)?;
    let dst = bytes.as_mut_slice();
    dst[..4].copy_from_slice(&count.to_le_bytes());
    fill(&mut dst[4..length - 4])
        .map_err(|_| CheckedFailure::Protocol("checked progress encoding failed"))?;
    let crc = crc32fast::hash(&dst[..length - 4]);
    dst[length - 4..].copy_from_slice(&crc.to_le_bytes());
    sender
        .enqueue(channel_id, bytes, CheckedLane::Progress, false)
        .map(|_| ())
}

#[cfg(feature = "transport")]
fn try_send_whole_checked_commit<T: Timestamp>(
    sender: &CheckedSender,
    channel_id: u64,
    batch: &ProgressBatch<T>,
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
) -> Result<bool, CheckedFailure> {
    let root_width = codecs
        .root
        .fixed_size()
        .and_then(|width| width.checked_add(29))
        .ok_or(CheckedFailure::Protocol("invalid checked root time width"))?;
    let mut count = batch.root.len();
    let mut typed_bytes = count
        .checked_mul(std::mem::size_of::<ProgressChange<T>>())
        .ok_or(CheckedFailure::Protocol(
            "checked progress decoded size overflow",
        ))?;
    let mut length = count
        .checked_mul(root_width)
        .and_then(|size| size.checked_add(8))
        .ok_or(CheckedFailure::Protocol("checked progress size overflow"))?;
    for (index, (scope, section)) in batch.scopes.iter().enumerate() {
        if batch.scopes[..index]
            .iter()
            .any(|(prior, _)| prior == scope)
        {
            return Err(CheckedFailure::Protocol("duplicate checked progress scope"));
        }
        let codec = codecs
            .scopes
            .get(scope)
            .ok_or(CheckedFailure::Protocol("unknown checked progress scope"))?;
        let (time_width, typed_width) = codec
            .checked_widths()
            .ok_or(CheckedFailure::Protocol("invalid checked scope time width"))?;
        let width = time_width
            .checked_add(29)
            .ok_or(CheckedFailure::Protocol("invalid checked scope time width"))?;
        let section_count = codec
            .checked_count(section.as_ref())
            .map_err(|_| CheckedFailure::Protocol("invalid checked progress section"))?;
        count = count
            .checked_add(section_count)
            .ok_or(CheckedFailure::Protocol("checked progress count overflow"))?;
        length = section_count
            .checked_mul(width)
            .and_then(|size| length.checked_add(size))
            .ok_or(CheckedFailure::Protocol("checked progress size overflow"))?;
        typed_bytes = section_count
            .checked_mul(typed_width)
            .and_then(|size| typed_bytes.checked_add(size))
            .ok_or(CheckedFailure::Protocol(
                "checked progress decoded size overflow",
            ))?;
    }
    typed_bytes = count
        .min(codecs.scopes.len())
        .checked_mul(512)
        .and_then(|overhead| typed_bytes.checked_add(overhead))
        .ok_or(CheckedFailure::Protocol(
            "checked progress decoded size overflow",
        ))?;
    let effective_max = max_batch_size
        .min(PROGRESS_ABANDON_COUNT as usize - 1)
        .max(1);
    if count <= effective_max
        && length <= sender.max_progress_frame()
        && typed_bytes <= sender.max_progress_decoded()?
    {
        send_checked_progress_frame(
            sender,
            channel_id,
            count as u32,
            length,
            typed_bytes,
            |dst| {
                let mut offset = 0;
                for change in &batch.root {
                    dst[offset..offset + 4].copy_from_slice(&0u32.to_le_bytes());
                    encode_checked_change(
                        &*codecs.root,
                        change,
                        &mut dst[offset + 4..offset + root_width],
                    )?;
                    offset += root_width;
                }
                for (scope, section) in &batch.scopes {
                    let codec = &codecs.scopes[scope];
                    let width = codec
                        .checked_widths()
                        .and_then(|(width, _)| width.checked_add(29))
                        .ok_or_else(|| {
                            CodecError::InvalidData("checked scope width changed".into())
                        })?;
                    let scope = u32::try_from(*scope)
                        .map_err(|_| CodecError::InvalidData("checked scope overflow".into()))?;
                    let section_count = codec.checked_count(section.as_ref())?;
                    for index in 0..section_count {
                        dst[offset..offset + 4].copy_from_slice(&scope.to_le_bytes());
                        codec.checked_encode(
                            section.as_ref(),
                            index,
                            &mut dst[offset + 4..offset + width],
                        )?;
                        offset += width;
                    }
                }
                Ok(())
            },
        )?;
        return Ok(true);
    }
    Ok(false)
}

#[cfg(feature = "transport")]
#[derive(Default)]
pub(crate) enum CheckedProgressCursor {
    #[default]
    Start,
    Fragment {
        positive: bool,
        section: usize,
        entry: usize,
    },
    Complete,
}

/// Keep the cursor at the first unaccepted frame if the shared FIFO is full.
#[cfg(feature = "transport")]
fn send_checked_progress_commit<T: Timestamp>(
    sender: &CheckedSender,
    channel_id: u64,
    batch: &ProgressBatch<T>,
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
    cursor: &mut CheckedProgressCursor,
) -> Result<(), CheckedFailure> {
    if matches!(cursor, CheckedProgressCursor::Start) {
        if batch.is_empty()
            || try_send_whole_checked_commit(sender, channel_id, batch, codecs, max_batch_size)?
        {
            *cursor = CheckedProgressCursor::Complete;
            return Ok(());
        }
        *cursor = CheckedProgressCursor::Fragment {
            positive: true,
            section: 0,
            entry: 0,
        };
    }

    while let CheckedProgressCursor::Fragment {
        positive,
        section,
        entry,
    } = cursor
    {
        if *section == 0 {
            let Some(change) = batch.root.get(*entry) else {
                *section += 1;
                *entry = 0;
                continue;
            };
            if (change.diff > 0) == *positive {
                let frame_len = codecs
                    .root
                    .fixed_size()
                    .and_then(|width| width.checked_add(37))
                    .ok_or(CheckedFailure::Protocol("checked progress frame overflow"))?;
                let typed_bytes = std::mem::size_of::<ProgressChange<T>>()
                    + if codecs.scopes.is_empty() { 0 } else { 512 };
                send_checked_progress_frame(
                    sender,
                    channel_id,
                    1,
                    frame_len,
                    typed_bytes,
                    |dst| {
                        dst[..4].copy_from_slice(&0u32.to_le_bytes());
                        encode_checked_change(&*codecs.root, change, &mut dst[4..])
                    },
                )?;
            }
        } else if let Some((scope, changes)) = batch.scopes.get(*section - 1) {
            let codec = &codecs.scopes[scope];
            let (time_width, typed_width) = codec
                .checked_widths()
                .ok_or(CheckedFailure::Protocol("checked scope width changed"))?;
            let count = codec
                .checked_count(changes.as_ref())
                .map_err(|_| CheckedFailure::Protocol("invalid checked progress section"))?;
            if *entry >= count {
                *section += 1;
                *entry = 0;
                continue;
            }
            let diff = codec
                .checked_diff(changes.as_ref(), *entry)
                .map_err(|_| CheckedFailure::Protocol("invalid checked progress change"))?;
            if (diff > 0) == *positive {
                let frame_len = time_width
                    .checked_add(37)
                    .ok_or(CheckedFailure::Protocol("checked progress frame overflow"))?;
                let typed_bytes = typed_width
                    .checked_add(512)
                    .ok_or(CheckedFailure::Protocol(
                        "checked progress decoded size overflow",
                    ))?;
                let scope = u32::try_from(*scope)
                    .map_err(|_| CheckedFailure::Protocol("checked scope overflow"))?;
                send_checked_progress_frame(
                    sender,
                    channel_id,
                    1,
                    frame_len,
                    typed_bytes,
                    |dst| {
                        dst[..4].copy_from_slice(&scope.to_le_bytes());
                        codec.checked_encode(changes.as_ref(), *entry, &mut dst[4..])
                    },
                )?;
            }
        } else if *positive {
            *positive = false;
            *section = 0;
            *entry = 0;
            continue;
        } else {
            break;
        }
        *entry += 1;
    }
    *cursor = CheckedProgressCursor::Complete;
    Ok(())
}

#[cfg(feature = "transport")]
fn send_checked_progress_marker(
    sender: &CheckedSender,
    channel_id: u64,
    count: u32,
) -> Result<(), CheckedFailure> {
    let mut bytes = sender.try_bytes(8, CheckedLane::FifoMarker)?;
    write_checked_progress_marker(bytes.as_mut_slice(), count);
    sender
        .enqueue(channel_id, bytes, CheckedLane::FifoMarker, false)
        .map(|_| ())
}

#[cfg(feature = "transport")]
fn write_checked_progress_marker(bytes: &mut [u8], count: u32) {
    bytes[..4].copy_from_slice(&count.to_le_bytes());
    let crc = crc32fast::hash(&bytes[..4]);
    bytes[4..].copy_from_slice(&crc.to_le_bytes());
}

/// One frame: `[count]` + the encoded entries + CRC32.
#[cfg(feature = "transport")]
fn encode_frame<'a>(entries: impl ExactSizeIterator<Item = &'a Vec<u8>>) -> Vec<u8> {
    // Callers cap the length below the reserved counts.
    let count = entries.len() as u32;
    let mut buf = count.to_le_bytes().to_vec();
    for entry in entries {
        buf.extend_from_slice(entry);
    }
    let crc = crc32fast::hash(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf
}

/// Decode one frame of a commit (see [`encode_progress_commit`]).
///
/// Verifies the trailing CRC32 checksum before parsing. Rejects frames with
/// `count > max_batch_size` to prevent OOM, and changes of a scope without
/// a codec.
#[cfg(feature = "transport")]
pub(crate) fn decode_progress_commit<T: Timestamp>(
    data: &[u8],
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
) -> Result<ProgressBatch<T>, CodecError> {
    // Minimum: 4 bytes count + 4 bytes CRC32.
    if data.len() < 8 {
        return Err(CodecError::InsufficientData {
            needed: 8,
            available: data.len(),
        });
    }

    // Verify CRC32: last 4 bytes are the checksum of everything before them.
    let (payload, crc_bytes) = data.split_at(data.len() - 4);
    let expected_crc =
        wire::read_u32(crc_bytes, 0).map_err(|e| CodecError::InvalidData(e.to_string()))?;
    let actual_crc = crc32fast::hash(payload);
    if actual_crc != expected_crc {
        return Err(CodecError::CrcMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }

    let count =
        wire::read_u32(payload, 0).map_err(|e| CodecError::InvalidData(e.to_string()))? as usize;
    if count > max_batch_size {
        return Err(CodecError::InvalidData(format!(
            "progress batch count {count} exceeds maximum {max_batch_size}"
        )));
    }

    let mut root = Vec::with_capacity(count);
    let mut sections: Vec<(usize, Box<dyn std::any::Any + Send + Sync>)> = Vec::new();
    let mut offset = 4;
    for _ in 0..count {
        if offset + 4 > payload.len() {
            return Err(CodecError::InsufficientData {
                needed: offset + 4,
                available: payload.len(),
            });
        }
        let scope = wire::read_u32(payload, offset)
            .map_err(|e| CodecError::InvalidData(e.to_string()))? as usize;
        offset += 4;
        if scope == 0 {
            let (change, used) = decode_change(&*codecs.root, &payload[offset..])?;
            root.push(change);
            offset += used;
            continue;
        }
        let codec = codecs.scopes.get(&scope).ok_or_else(|| {
            CodecError::InvalidData(format!("progress change for unknown loop scope {scope}"))
        })?;
        let index = match sections.iter().position(|(s, _)| *s == scope) {
            Some(index) => index,
            None => {
                sections.push((scope, codec.new_section()));
                sections.len() - 1
            }
        };
        offset += codec.decode_into(&payload[offset..], sections[index].1.as_mut())?;
    }

    // Reject trailing bytes (before the CRC32 that we already stripped).
    if offset != payload.len() {
        return Err(CodecError::InvalidData(format!(
            "trailing bytes: consumed {offset} of {} payload bytes",
            payload.len()
        )));
    }

    Ok(ProgressBatch {
        root,
        scopes: sections
            .into_iter()
            .map(|(scope, section)| (scope, Arc::from(section)))
            .collect(),
    })
}

#[cfg(feature = "transport")]
struct CheckedProgressLayout {
    root_count: usize,
    scope_capacity: usize,
    typed_bytes: usize,
}

/// Walk a fixed-width progress frame without allocating or decoding records.
#[cfg(feature = "transport")]
fn walk_checked_progress<T, F>(
    payload: &[u8],
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
    mut visit: F,
) -> Result<usize, CodecError>
where
    F: FnMut(usize, &[u8]) -> Result<(), CodecError>,
{
    if payload.len() < 4 {
        return Err(CodecError::InvalidData(
            "checked progress count is missing".into(),
        ));
    }
    let count =
        wire::read_u32(payload, 0).map_err(|e| CodecError::InvalidData(e.to_string()))? as usize;
    if count > max_batch_size || count >= PROGRESS_ABANDON_COUNT as usize {
        return Err(CodecError::InvalidData(
            "checked progress count exceeds its limit".into(),
        ));
    }
    let mut offset = 4usize;
    for _ in 0..count {
        let scope_end = offset
            .checked_add(4)
            .filter(|end| *end <= payload.len())
            .ok_or_else(|| CodecError::InvalidData("truncated checked scope".into()))?;
        let scope = wire::read_u32(payload, offset)
            .map_err(|e| CodecError::InvalidData(e.to_string()))? as usize;
        let width = if scope == 0 {
            codecs.root.fixed_size()
        } else {
            codecs
                .scopes
                .get(&scope)
                .and_then(|codec| codec.checked_widths().map(|widths| widths.0))
        }
        .filter(|width| *width != 0)
        .ok_or_else(|| CodecError::InvalidData("unknown checked progress scope".into()))?;
        let end = width
            .checked_add(25)
            .and_then(|length| scope_end.checked_add(length))
            .filter(|end| *end <= payload.len())
            .ok_or_else(|| CodecError::InvalidData("truncated checked progress change".into()))?;
        visit(scope, &payload[scope_end..end])?;
        offset = end;
    }
    if offset != payload.len() {
        return Err(CodecError::InvalidData(
            "trailing checked progress bytes".into(),
        ));
    }
    Ok(count)
}

#[cfg(feature = "transport")]
fn checked_progress_layout<T>(
    data: &[u8],
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
) -> Result<CheckedProgressLayout, CodecError> {
    if data.len() < 8 {
        return Err(CodecError::InvalidData(
            "short checked progress frame".into(),
        ));
    }
    let (payload, trailer) = data.split_at(data.len() - 4);
    let expected =
        wire::read_u32(trailer, 0).map_err(|e| CodecError::InvalidData(e.to_string()))?;
    let actual = crc32fast::hash(payload);
    if expected != actual {
        return Err(CodecError::CrcMismatch { expected, actual });
    }
    let mut root_count = 0usize;
    let mut typed_bytes = 0usize;
    let count = walk_checked_progress(payload, codecs, max_batch_size, |scope, _| {
        let size = if scope == 0 {
            root_count += 1;
            std::mem::size_of::<ProgressChange<T>>()
        } else {
            codecs.scopes[&scope]
                .checked_widths()
                .ok_or_else(|| CodecError::InvalidData("checked scope width changed".into()))?
                .1
        };
        typed_bytes = typed_bytes
            .checked_add(size)
            .ok_or_else(|| CodecError::InvalidData("checked progress size overflow".into()))?;
        Ok(())
    })?;
    let scope_capacity = count.min(codecs.scopes.len());
    typed_bytes = scope_capacity
        .checked_mul(512)
        .and_then(|overhead| typed_bytes.checked_add(overhead))
        .ok_or_else(|| CodecError::InvalidData("checked progress metadata overflow".into()))?;
    Ok(CheckedProgressLayout {
        root_count,
        scope_capacity,
        typed_bytes,
    })
}

/// Decode after the complete typed and section reservation is held.
#[cfg(feature = "transport")]
fn decode_checked_progress<T: Timestamp>(
    data: &[u8],
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
    layout: &CheckedProgressLayout,
) -> Result<ProgressBatch<T>, CodecError> {
    let payload = &data[..data.len() - 4];
    let mut root = Vec::with_capacity(layout.root_count);
    if root.capacity() != layout.root_count {
        return Err(CodecError::InvalidData(
            "checked root progress capacity changed".into(),
        ));
    }
    walk_checked_progress(payload, codecs, max_batch_size, |scope, bytes| {
        if scope == 0 {
            root.push(decode_checked_change(&*codecs.root, bytes)?);
        }
        Ok(())
    })?;
    let mut scopes = Vec::with_capacity(layout.scope_capacity);
    if scopes.capacity() != layout.scope_capacity {
        return Err(CodecError::InvalidData(
            "checked scope progress capacity changed".into(),
        ));
    }
    for (scope, codec) in &codecs.scopes {
        let mut count = 0usize;
        walk_checked_progress(payload, codecs, max_batch_size, |entry_scope, _| {
            if entry_scope == *scope {
                count += 1;
            }
            Ok(())
        })?;
        if count == 0 {
            continue;
        }
        let mut section = codec.checked_section(count)?;
        walk_checked_progress(payload, codecs, max_batch_size, |entry_scope, bytes| {
            if entry_scope == *scope {
                codec.checked_decode_into(bytes, section.as_mut())?;
            }
            Ok(())
        })?;
        scopes.push((*scope, Arc::from(section)));
    }
    Ok(ProgressBatch { root, scopes })
}

#[cfg(all(test, feature = "transport"))]
mod checked_progress_regressions {
    use super::*;

    #[test]
    fn fixed_progress_roundtrips_and_validates_the_count() {
        let codecs = ProgressCodecs::<u64>::flat();
        let change = ProgressChange {
            kind: ProgressKind::Source,
            node: 1,
            port: 2,
            time: 3,
            diff: -1,
        };
        let mut frame = vec![0; 8 + 4 + 25 + 8];
        frame[..4].copy_from_slice(&1u32.to_le_bytes());
        let end = frame.len() - 4;
        encode_checked_change(&*codecs.root, &change, &mut frame[8..end]).unwrap();
        let crc = crc32fast::hash(&frame[..end]);
        frame[end..].copy_from_slice(&crc.to_le_bytes());
        let layout = checked_progress_layout(&frame, &codecs, 10).unwrap();
        let batch = decode_checked_progress(&frame, &codecs, 10, &layout).unwrap();
        assert_eq!(batch.root, vec![change]);
        assert!(batch.scopes.is_empty());

        frame[..4].copy_from_slice(&11u32.to_le_bytes());
        let crc = crc32fast::hash(&frame[..end]);
        frame[end..].copy_from_slice(&crc.to_le_bytes());
        assert!(checked_progress_layout(&frame, &codecs, 10).is_err());
    }
}

/// Encode a batch of root-scope progress changes (a dataflow without loops)
/// into frames; see [`encode_progress_commit`].
#[cfg(all(test, feature = "transport"))]
pub fn encode_progress_batch<T: Timestamp + ExchangeData>(
    changes: &[ProgressChange<T>],
    bufs: &mut Vec<Vec<u8>>,
    max_batch_size: usize,
) -> Result<(), CodecError> {
    encode_progress_commit(
        &ProgressBatch::flat(changes.to_vec()),
        &ProgressCodecs::flat(),
        bufs,
        max_batch_size,
    )
}

/// Decode a frame of root-scope progress changes (a dataflow without loops);
/// see [`decode_progress_commit`].
#[cfg(all(test, feature = "transport"))]
pub fn decode_progress_batch<T: Timestamp + ExchangeData>(
    data: &[u8],
    max_batch_size: usize,
) -> Result<Vec<ProgressChange<T>>, CodecError> {
    decode_progress_commit(data, &ProgressCodecs::<T>::flat(), max_batch_size).map(|b| b.root)
}

/// Count value reserved for the progress end-of-stream marker.
#[cfg(feature = "transport")]
pub(crate) const PROGRESS_END_OF_STREAM_COUNT: u32 = u32::MAX;

/// Count value reserved for the end-of-stream acknowledgement.
#[cfg(feature = "transport")]
pub(crate) const PROGRESS_ACK_COUNT: u32 = u32::MAX - 1;

/// Count value reserved for the seal marker: the sender will produce no
/// further progress updates (design §2.2).
#[cfg(feature = "transport")]
pub(crate) const PROGRESS_SEAL_COUNT: u32 = u32::MAX - 2;

/// Encode a marker frame: `[count][crc32]` with a reserved count.
#[cfg(feature = "transport")]
fn encode_progress_marker(count: u32) -> Vec<u8> {
    let mut buf = count.to_le_bytes().to_vec();
    let crc = crc32fast::hash(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf
}

/// Encode the end-of-stream marker for a progress channel.
///
/// Wire format: `[count = u32::MAX][crc32]`. Real batches never use this
/// count (the encoder caps batches below the reserved counts), so the marker
/// is unambiguous. It is the last frame a node sends on a progress channel
/// during a clean shutdown.
#[cfg(feature = "transport")]
pub(crate) fn encode_progress_end_of_stream() -> Vec<u8> {
    encode_progress_marker(PROGRESS_END_OF_STREAM_COUNT)
}

/// Encode the acknowledgement of a peer's complete end-of-stream.
///
/// Wire format: `[count = u32::MAX - 1][crc32]`. It travels on the sender's
/// payload lane, so the receiver sees it only after every data frame the
/// sender queued before it.
#[cfg(feature = "transport")]
pub(crate) fn encode_progress_ack() -> Vec<u8> {
    encode_progress_marker(PROGRESS_ACK_COUNT)
}

/// Count value reserved for the abandon marker: the sender's stream ended
/// without a seal (its worker failed, or stopped without finishing its part).
#[cfg(feature = "transport")]
pub(crate) const PROGRESS_ABANDON_COUNT: u32 = u32::MAX - 3;

/// Encode the abandon marker of a worker's progress stream.
///
/// Wire format: `[count = u32::MAX - 3][crc32]`. It travels in order behind
/// the worker's last batch, when the worker stops without sealing.
#[cfg(feature = "transport")]
pub(crate) fn encode_progress_abandon() -> Vec<u8> {
    encode_progress_marker(PROGRESS_ABANDON_COUNT)
}

/// Encode the seal marker of a worker's progress stream.
///
/// Wire format: `[count = u32::MAX - 2][crc32]`. It travels in order behind
/// the worker's last batch and ahead of the end-of-stream.
#[cfg(feature = "transport")]
pub(crate) fn encode_progress_seal() -> Vec<u8> {
    encode_progress_marker(PROGRESS_SEAL_COUNT)
}

/// A decoded progress-channel frame.
#[cfg(feature = "transport")]
#[derive(Debug)]
pub(crate) enum ProgressFrame<T> {
    /// A batch of progress changes (a whole commit, or a fragment of one).
    Batch(ProgressBatch<T>),
    /// The sender sealed its stream: no further progress updates follow.
    Seal,
    /// The sender's stream ended without a seal: its worker stopped
    /// unfinished.
    Abandon,
    /// The sender will send nothing more on this channel.
    EndOfStream,
    /// The sender has received our complete end-of-stream.
    Ack,
}

/// Decode a progress-channel frame: a batch, or the seal, end-of-stream or
/// acknowledgement marker.
#[cfg(feature = "transport")]
pub(crate) fn decode_progress_frame_with<T: Timestamp>(
    data: &[u8],
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
) -> Result<ProgressFrame<T>, CodecError> {
    let marker = |count: u32| data.len() == 8 && data[..4] == count.to_le_bytes();
    let frame = if marker(PROGRESS_END_OF_STREAM_COUNT) {
        Some(ProgressFrame::EndOfStream)
    } else if marker(PROGRESS_ACK_COUNT) {
        Some(ProgressFrame::Ack)
    } else if marker(PROGRESS_SEAL_COUNT) {
        Some(ProgressFrame::Seal)
    } else if marker(PROGRESS_ABANDON_COUNT) {
        Some(ProgressFrame::Abandon)
    } else {
        None
    };
    if let Some(frame) = frame {
        let expected_crc =
            wire::read_u32(data, 4).map_err(|e| CodecError::InvalidData(e.to_string()))?;
        let actual_crc = crc32fast::hash(&data[..4]);
        if actual_crc != expected_crc {
            return Err(CodecError::CrcMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }
        return Ok(frame);
    }
    decode_progress_commit(data, codecs, max_batch_size).map(ProgressFrame::Batch)
}

/// [`decode_progress_frame_with`] for a dataflow without loops.
#[cfg(all(test, feature = "transport"))]
pub(crate) fn decode_progress_frame<T: Timestamp + ExchangeData>(
    data: &[u8],
    max_batch_size: usize,
) -> Result<ProgressFrame<T>, CodecError> {
    decode_progress_frame_with(data, &ProgressCodecs::<T>::flat(), max_batch_size)
}

// ---------------------------------------------------------------------------
// Bridge tasks
// ---------------------------------------------------------------------------

/// Bridge task: reads serialized progress frames from a Demuxer channel,
/// deserializes them, and pushes into the local SharedBuffer for the
/// target worker's ProgressReceiver.
///
/// Wakes the target worker on each received batch so the executor
/// processes the incoming progress updates promptly.
///
/// Reports [`LinkEvent::ProgressEndOfStream`] on the end-of-stream marker and
/// then keeps reading until the channel closes: the peer may still
/// acknowledge our end-of-stream on it, but any other frame after the marker
/// breaks the protocol ([`LinkEvent::ProgressChannelEnded`] with
/// `ProtocolViolation` or `Decode`, reported once). If the channel closes, a frame fails
/// to decode, or the buffer lock is poisoned before that marker, the bridge
/// reports [`LinkEvent::ProgressChannelEnded`] and exits; the lifecycle
/// coordinator decides whether that is a failure. `cancel` stops the bridge
/// during teardown. `lane_close` (the peer stopped without finishing its
/// part) records the lane as closed once every frame that already arrived is
/// queued, and the bridge keeps reading as before.
#[cfg(feature = "transport")]
#[allow(clippy::too_many_arguments)]
async fn progress_recv_bridge<T: Timestamp + ExchangeData>(
    mut rx: tokio_mpsc::Receiver<Vec<u8>>,
    buffer: Arc<Mutex<SharedBuffer<T>>>,
    wake_handle: WakeHandle,
    cancel: tokio_util::sync::CancellationToken,
    lane_close: tokio_util::sync::CancellationToken,
    peer_id: String,
    channel_id: u64,
    max_batch_size: usize,
    events: LifecycleEventSender,
    codecs: ProgressCodecs<T>,
    #[cfg_attr(
        not(any(debug_assertions, feature = "progress-check", feature = "test-utils")),
        allow(unused_variables)
    )]
    trace: crate::progress::TraceHandle,
) {
    // The flight recorder: every frame of this lane, with the lane position
    // of each batch (see `trace::Kind::ProgressIn`).
    #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
    let mut lane_frames = 0u64;
    #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
    let record = |frame: usize, changes: usize, lane_frames: u64| {
        if let Some(recorder) = &trace {
            recorder.record(
                crate::progress::trace::Ev::new(crate::progress::trace::Kind::ProgressIn)
                    .a(frame)
                    .b(changes)
                    .w(0, channel_id)
                    .w(1, lane_frames),
            );
        }
    };
    // Records how the lane ended for the worker (`LaneState`), after the
    // batches before it: a seal, then the end-of-stream or a failure.
    let mark = |sealed: bool| match buffer.lock().or_poison("progress buffer") {
        Ok(mut buf) => {
            if sealed {
                buf.sealed = true;
            } else {
                buf.closed = true;
            }
            wake_handle.notify();
            true
        }
        Err(_) => false,
    };
    let mut sealed = false;
    // `lane_close` fired: frames that already arrived are queued first.
    let mut closing = false;
    let mut closed = false;
    let failure = loop {
        let data = if closing {
            match rx.try_recv() {
                Ok(bytes) => Some(bytes),
                Err(tokio_mpsc::error::TryRecvError::Empty) => {
                    closing = false;
                    if !mark(false) {
                        break LinkFailure::LockPoisoned;
                    }
                    continue;
                }
                Err(tokio_mpsc::error::TryRecvError::Disconnected) => None,
            }
        } else {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = lane_close.cancelled(), if !closed => {
                    closed = true;
                    closing = true;
                    continue;
                }
                data = rx.recv() => data,
            }
        };
        {
            match data {
                Some(bytes) => {
                    match decode_progress_frame_with::<T>(&bytes, &codecs, max_batch_size) {
                        Ok(ProgressFrame::Batch(batch)) => {
                            if sealed {
                                traced! {
                                    record(crate::progress::trace::frame::VIOLATION, 0, lane_frames);
                                }
                                break LinkFailure::ProtocolViolation(format!(
                                    "progress batch on channel {channel_id} after the sender's seal"
                                ));
                            }
                            traced! {
                                let changes = bytes
                                    .get(..4)
                                    .and_then(|b| b.try_into().ok())
                                    .map_or(0, u32::from_le_bytes) as usize;
                                if !batch.is_empty() {
                                    lane_frames += 1;
                                }
                                record(crate::progress::trace::frame::BATCH, changes, lane_frames);
                            }
                            if !batch.is_empty() {
                                match buffer.lock().or_poison("progress buffer") {
                                    Ok(mut buf) => buf.queue.push_back(batch),
                                    Err(_) => break LinkFailure::LockPoisoned,
                                }
                                wake_handle.notify();
                            }
                        }
                        Ok(ProgressFrame::Abandon) => {
                            traced! {
                                record(crate::progress::trace::frame::ABANDON, 0, lane_frames);
                            }
                            // The peer's worker stopped unfinished: nothing more
                            // comes on this lane, and the lane was never sealed.
                            if !mark(false) {
                                break LinkFailure::LockPoisoned;
                            }
                        }
                        Ok(ProgressFrame::Seal) => {
                            traced! {
                                record(crate::progress::trace::frame::SEAL, 0, lane_frames);
                            }
                            if sealed {
                                break LinkFailure::ProtocolViolation(format!(
                                    "second seal on progress channel {channel_id}"
                                ));
                            }
                            sealed = true;
                            if !mark(true) {
                                break LinkFailure::LockPoisoned;
                            }
                        }
                        Ok(ProgressFrame::EndOfStream) => {
                            traced! {
                                record(crate::progress::trace::frame::END_OF_STREAM, 0, lane_frames);
                            }
                            mark(false);
                            report_link_event(&events, &peer_id, LinkEvent::ProgressEndOfStream);
                            watch_after_end_of_stream::<T>(
                                &mut rx,
                                &cancel,
                                &peer_id,
                                channel_id,
                                max_batch_size,
                                &events,
                                &codecs,
                            )
                            .await;
                            return;
                        }
                        Ok(ProgressFrame::Ack) => {
                            traced! {
                                record(crate::progress::trace::frame::ACK, 0, lane_frames);
                            }
                            report_link_event(&events, &peer_id, LinkEvent::AckReceived);
                        }
                        Err(e) => {
                            traced! {
                                record(crate::progress::trace::frame::DECODE_ERROR, 0, lane_frames);
                            }
                            #[cfg(feature = "tracing")]
                            tracing::error!(
                                %peer_id,
                                channel_id,
                                "progress recv bridge: decode error: {e}"
                            );
                            break LinkFailure::Decode(e.to_string());
                        }
                    }
                }
                None => break LinkFailure::ChannelClosed,
            }
        }
    };
    traced! {
        record(crate::progress::trace::frame::ENDED, 0, lane_frames);
    }
    mark(false);
    report_link_event(&events, &peer_id, LinkEvent::ProgressChannelEnded(failure));
}

/// After a progress channel's end-of-stream, wait for the channel to close
/// (or teardown). The peer's acknowledgement of our end-of-stream may still
/// arrive on it; the first other frame is reported as a protocol violation.
#[cfg(feature = "transport")]
async fn watch_after_end_of_stream<T: Timestamp + ExchangeData>(
    rx: &mut tokio_mpsc::Receiver<Vec<u8>>,
    cancel: &tokio_util::sync::CancellationToken,
    peer_id: &str,
    channel_id: u64,
    max_batch_size: usize,
    events: &LifecycleEventSender,
    codecs: &ProgressCodecs<T>,
) {
    let mut reported = false;
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            data = rx.recv() => match data {
                Some(bytes) => {
                    let failure = match decode_progress_frame_with::<T>(&bytes, codecs, max_batch_size) {
                        Ok(ProgressFrame::Ack) => {
                            report_link_event(events, peer_id, LinkEvent::AckReceived);
                            continue;
                        }
                        // Both kinds: the channel was already counted at its
                        // end-of-stream.
                        Ok(frame) => {
                            #[cfg(any(debug_assertions, feature = "progress-check"))]
                            if matches!(frame, ProgressFrame::Batch(_)) {
                                crate::progress::check::record(
                                    crate::progress::check::Check::V6,
                                    "batch-after-end-of-stream",
                                    None,
                                    None, None,
                                    format!(
                                        "peer {peer_id} sent a progress batch on channel \
                                         {channel_id} after its end-of-stream"
                                    ),
                                );
                            }
                            #[cfg(not(any(debug_assertions, feature = "progress-check")))]
                            let _ = frame;
                            LinkFailure::ProtocolViolation(format!(
                                "frame on progress channel {channel_id} after its end-of-stream"
                            ))
                        }
                        Err(e) => LinkFailure::ProtocolViolation(format!(
                            "undecodable frame on progress channel {channel_id} after its \
                             end-of-stream: {e}"
                        )),
                    };
                    if !reported {
                        reported = true;
                        report_link_event(
                            events,
                            peer_id,
                            LinkEvent::ProgressChannelEnded(failure),
                        );
                    }
                }
                None => return,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Progress channel ID helpers
// ---------------------------------------------------------------------------

/// Compute the progress channel ID for a (source, target) worker pair.
///
/// Delegates to the public
/// [`transport_session::progress_channel_id`](crate::communication::transport_session::progress_channel_id):
/// `PROGRESS_CHANNEL_BASE + source * num_workers + target`, overflow-checked
/// and confined to the progress namespace.
#[cfg(feature = "transport")]
pub fn progress_channel_id(
    source: usize,
    target: usize,
    num_workers: usize,
) -> Result<u64, crate::Error> {
    crate::communication::transport_session::progress_channel_id(source, target, num_workers)
}

// ---------------------------------------------------------------------------
// Factory: create network progress channels
// ---------------------------------------------------------------------------

/// Holds background task handles for network progress receive bridges.
///
/// On drop, cancels the shared `CancellationToken` (signalling all bridges
/// to stop) and then aborts any remaining tasks. Send-side forwarding lives
/// in the per-peer [`PeerOutbox`] forwarders, which are owned separately so
/// that they can drain after the receive side is torn down.
///
/// # Important
///
/// Callers must keep this struct alive for the lifetime of the dataflow.
/// Dropping it prematurely will cancel progress exchange.
#[cfg(feature = "transport")]
#[must_use = "dropping NetworkProgressHandles cancels progress exchange"]
pub struct NetworkProgressHandles {
    cancel: tokio_util::sync::CancellationToken,
    recv_handles: Vec<tokio::task::JoinHandle<()>>,
    /// Per peer, the tokens that close the progress lanes from it (see
    /// [`close_peer`](Self::close_peer)).
    peer_lanes: HashMap<String, Vec<tokio_util::sync::CancellationToken>>,
}

#[cfg(feature = "transport")]
impl NetworkProgressHandles {
    /// The peer stopped without finishing its part: its progress lanes close
    /// once their bridges have queued every frame that already arrived.
    /// Frames still on their way (the stop is announced on the control path,
    /// which can overtake them) are applied all the same when they arrive: a
    /// closed lane only lets a draining worker conclude, after a quiet grace,
    /// that its drain waits for the peer (R48). Idempotent.
    pub(crate) fn close_peer(&self, peer: &str) {
        for lane in self.peer_lanes.get(peer).into_iter().flatten() {
            lane.cancel();
        }
    }
}

#[cfg(feature = "transport")]
impl Drop for NetworkProgressHandles {
    fn drop(&mut self) {
        // Signal all bridges to shut down gracefully first.
        self.cancel.cancel();
        // Then abort any that haven't exited yet.
        for h in &self.recv_handles {
            h.abort();
        }
    }
}

/// Create network progress senders and receiver bridges for cross-node
/// progress exchange.
///
/// This function creates:
/// - **Network senders** for each `(local_worker, remote_worker)` pair. They
///   queue frames on the peer's [`PeerOutbox`] (shared by all local workers
///   sending to that peer), so data, close sentinels and progress to a peer
///   stay in one ordered lane.
/// - **Receiver bridges** for each `(remote_worker, local_worker)` pair,
///   reading from TransportSession's Demuxer channels, deserializing, and
///   pushing into SharedBuffers with wake notification.
///
/// Returns updated `WorkerProgressChannels` (with network senders/receivers
/// merged into the existing local channels) and handle holder for bridge tasks.
///
/// # Arguments
///
/// - `local_channels`: Existing local progress channels (from `create_progress_channels`).
/// - `outboxes`: Per-peer ordered outbound lanes (keyed by peer node ID).
/// - `receivers`: Per-peer channel receivers from `TransportSession::new()`.
/// - `dataflow_id`: Dataflow ID for frame construction.
/// - `local_worker_range`: `(start, end)` of local worker indices.
/// - `remote_peers`: List of `(peer_node_id, worker_start, worker_end)`.
/// - `num_workers`: Total worker count across all nodes.
/// - `wake_handles`: Wake handles for ALL workers (indexed by global worker ID).
///   Only local workers' handles are used for receiver bridges.
/// - `cancel`: Stops receive bridges at teardown.
/// - `events`: Lifecycle events (end-of-stream, channel failures).
/// - `max_batch_size`: Maximum number of progress changes per serialized
///   batch. The encoder splits larger batches into multiple frames; the
///   decoder rejects batches exceeding this limit. Use
///   [`DEFAULT_MAX_BATCH_SIZE`] for the default (1,000,000).
/// - `runtime_handle`: Tokio runtime for spawning bridge tasks.
/// - `codecs`: the time codecs of the dataflow's progress scopes.
///
/// # Errors
///
/// Returns an error if expected receiver channels are missing from the
/// TransportSession (indicating misconfigured channel registrations).
#[cfg(feature = "transport")]
#[allow(clippy::too_many_arguments, clippy::needless_range_loop)]
pub(crate) fn create_network_progress_channels<T: Timestamp + ExchangeData>(
    mut local_channels: Vec<WorkerProgressChannels<T>>,
    outboxes: &HashMap<String, PeerOutbox>,
    mut receivers: HashMap<String, HashMap<u64, tokio_mpsc::Receiver<Vec<u8>>>>,
    dataflow_id: DataflowId,
    local_worker_range: (usize, usize),
    remote_peers: &[(String, usize, usize)],
    num_workers: usize,
    wake_handles: &[WakeHandle],
    cancel: tokio_util::sync::CancellationToken,
    events: LifecycleEventSender,
    max_batch_size: usize,
    runtime_handle: &tokio::runtime::Handle,
    codecs: ProgressCodecs<T>,
) -> Result<
    (Vec<WorkerProgressChannels<T>>, NetworkProgressHandles),
    crate::error::CommunicationError,
> {
    let (local_start, local_end) = local_worker_range;

    // --- Input validation ---
    if local_start > local_end {
        return Err(crate::error::CommunicationError::InvalidSetup(format!(
            "invalid local_worker_range: start ({local_start}) > end ({local_end})"
        )));
    }
    if local_end > num_workers {
        return Err(crate::error::CommunicationError::InvalidSetup(format!(
            "local_worker_range end ({local_end}) exceeds num_workers ({num_workers})"
        )));
    }
    let expected_local = local_end - local_start;
    if local_channels.len() != expected_local {
        return Err(crate::error::CommunicationError::InvalidSetup(format!(
            "local_channels.len() ({}) != local_worker_range size ({expected_local})",
            local_channels.len()
        )));
    }
    if wake_handles.len() < num_workers {
        return Err(crate::error::CommunicationError::InvalidSetup(format!(
            "wake_handles.len() ({}) < num_workers ({num_workers})",
            wake_handles.len()
        )));
    }
    for (peer_id, peer_start, peer_end) in remote_peers {
        if *peer_start > *peer_end || *peer_end > num_workers {
            return Err(crate::error::CommunicationError::InvalidSetup(format!(
                "invalid peer range for {peer_id}: ({peer_start}, {peer_end}), num_workers={num_workers}"
            )));
        }
    }

    let mut recv_handles = Vec::new();

    // --- Send side: the peer's ordered outbox, shared by all local workers ---
    for (peer_id, peer_start, peer_end) in remote_peers {
        let outbox = outboxes.get(peer_id.as_str()).ok_or_else(|| {
            crate::error::CommunicationError::InvalidSetup(format!(
                "missing outbox for peer {peer_id}"
            ))
        })?;

        // Create network senders for each (local_worker → remote_worker) pair.
        for local_w in local_start..local_end {
            let local_idx = local_w - local_start;
            for remote_w in *peer_start..*peer_end {
                let ch_id = progress_channel_id(local_w, remote_w, num_workers)
                    .map_err(|e| crate::error::CommunicationError::InvalidSetup(e.to_string()))?;
                let df_id = dataflow_id;
                let outbox = outbox.clone();

                let seal_outbox = outbox.clone();
                let send_codecs = codecs.clone();
                let send = move |batch: ProgressBatch<T>| {
                    // A retired peer has finished or already holds everything
                    // it needs from us; deltas to it are irrelevant.
                    if outbox.is_retired() {
                        traced! {
                            trace_lane_dropped(0, remote_w, 1);
                        }
                        return;
                    }
                    let mut bufs = Vec::new();
                    if let Err(e) =
                        encode_progress_commit::<T>(&batch, &send_codecs, &mut bufs, max_batch_size)
                    {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            peer = %outbox.peer(),
                            channel_id = ch_id,
                            "progress send: encode error {e}"
                        );
                        traced! {
                            trace_lane_dropped(0, remote_w, 2);
                        }
                        outbox.report(LinkEvent::OutboundFailed(LinkFailure::Encode(
                            e.to_string(),
                        )));
                        return;
                    }
                    // The receiver queues every frame that carries a change
                    // as its own batch.
                    traced! {
                        crate::progress::trace::note_frames(
                            bufs.iter()
                                .filter(|b| b.get(..4) != Some(&[0u8; 4][..]))
                                .count() as u64,
                        );
                    }
                    for buf in bufs {
                        let frame = Frame {
                            dataflow_id: df_id,
                            channel_id: ch_id,
                            payload: buf,
                        };
                        // The lane only closes after its forwarder reported a
                        // transport failure, or after teardown.
                        if outbox.send(frame).is_err() {
                            traced! {
                                trace_lane_dropped(0, remote_w, 3);
                            }
                            return;
                        }
                    }
                };
                // The seal (and the abandon marker) travel on the same ordered
                // lane, behind every batch this worker sent to the peer.
                let abandon_outbox = seal_outbox.clone();
                let seal = move || {
                    if seal_outbox.is_retired() {
                        traced! {
                            trace_lane_dropped(1, remote_w, 1);
                        }
                        return;
                    }
                    let _ = seal_outbox.send(Frame {
                        dataflow_id: df_id,
                        channel_id: ch_id,
                        payload: encode_progress_seal(),
                    });
                };
                // A worker that stops without sealing (it failed, or was
                // cancelled without draining) says so on the same lane.
                let abandon = move || {
                    if abandon_outbox.is_retired() {
                        traced! {
                            trace_lane_dropped(2, remote_w, 1);
                        }
                        return;
                    }
                    let _ = abandon_outbox.send(Frame {
                        dataflow_id: df_id,
                        channel_id: ch_id,
                        payload: encode_progress_abandon(),
                    });
                };
                let sender = ProgressSender::network(send, seal, abandon);

                local_channels[local_idx].senders[remote_w] = Some(sender);
            }
        }
    }

    // --- Receive side: one bridge task per (remote_src, local_dst) pair ---
    let mut peer_lanes: HashMap<String, Vec<tokio_util::sync::CancellationToken>> = HashMap::new();
    for (peer_id, peer_start, peer_end) in remote_peers {
        let peer_map = receivers.get_mut(peer_id.as_str()).ok_or_else(|| {
            crate::error::CommunicationError::InvalidSetup(format!(
                "missing receiver map for peer {peer_id}"
            ))
        })?;

        for remote_w in *peer_start..*peer_end {
            for local_w in local_start..local_end {
                let local_idx = local_w - local_start;
                let ch_id = progress_channel_id(remote_w, local_w, num_workers)
                    .map_err(|e| crate::error::CommunicationError::InvalidSetup(e.to_string()))?;

                let rx = peer_map.remove(&ch_id).ok_or_else(|| {
                    crate::error::CommunicationError::InvalidSetup(format!(
                        "missing receiver for peer {peer_id}, channel {ch_id} \
                         (remote_worker={remote_w} → local_worker={local_w})"
                    ))
                })?;

                // Create shared buffer + receiver for this (remote→local) pair.
                let shared = Arc::new(Mutex::new(SharedBuffer::new()));
                let receiver = ProgressReceiver::new(Arc::clone(&shared));
                let lane_close = tokio_util::sync::CancellationToken::new();
                peer_lanes
                    .entry(peer_id.clone())
                    .or_default()
                    .push(lane_close.clone());

                // Spawn receive bridge task.
                let wake = wake_handles[local_w].clone();
                let cancel_clone = cancel.clone();
                let peer_id_clone = peer_id.clone();
                let handle = runtime_handle.spawn(progress_recv_bridge::<T>(
                    rx,
                    shared,
                    wake,
                    cancel_clone,
                    lane_close,
                    peer_id_clone,
                    ch_id,
                    max_batch_size,
                    events.clone(),
                    codecs.clone(),
                    outboxes
                        .get(peer_id.as_str())
                        .map(|outbox| outbox.link().trace_handle())
                        .unwrap_or_default(),
                ));
                recv_handles.push(handle);

                local_channels[local_idx].receivers[remote_w] = Some(receiver);
            }
        }
    }

    let handles = NetworkProgressHandles {
        cancel: cancel.clone(),
        recv_handles,
        peer_lanes,
    };

    Ok((local_channels, handles))
}

#[cfg(feature = "transport")]
struct CheckedProgressStorage {
    _metadata: BudgetLease,
    _session: Arc<CheckedSession>,
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedNetworkProgress<T> {
    sender: CheckedSender,
    channel: u64,
    codecs: Arc<ProgressCodecs<T>>,
    max_batch_size: usize,
    tasks: CheckedTasks,
    seals: watch::Sender<usize>,
    sealed: AtomicBool,
    _storage: Arc<CheckedProgressStorage>,
}

#[cfg(feature = "transport")]
impl<T: Timestamp> CheckedNetworkProgress<T> {
    pub(crate) fn try_send(
        &self,
        commit: &CheckedProgressCommit<T>,
        cursor: &mut CheckedProgressCursor,
    ) -> Result<bool, CheckedFailure> {
        if let Some(failure) = self.tasks.failure() {
            return Err((*failure).clone());
        }
        let result = if self.sealed.load(Ordering::Acquire) {
            Err(CheckedFailure::Protocol(
                "checked progress was sent after its seal",
            ))
        } else if !commit.belongs_to(&self.tasks) {
            Err(CheckedFailure::Protocol(
                "checked progress commit is not prepaid",
            ))
        } else {
            send_checked_progress_commit(
                &self.sender,
                self.channel,
                &commit.batch,
                &self.codecs,
                self.max_batch_size,
                cursor,
            )
        };
        match result {
            Ok(()) => Ok(true),
            Err(CheckedFailure::Budget(BudgetError::Exhausted)) => Ok(false),
            Err(error) => {
                self.fail(error.clone());
                Err(error)
            }
        }
    }

    pub(crate) fn seal(&self) {
        if self.sealed.swap(true, Ordering::AcqRel) {
            self.fail(CheckedFailure::Protocol(
                "checked progress was sealed twice",
            ));
            return;
        }
        match send_checked_progress_marker(&self.sender, self.channel, PROGRESS_SEAL_COUNT) {
            Ok(()) => self.seals.send_modify(|count| *count += 1),
            Err(error) => self.fail(error),
        }
    }

    pub(crate) fn fail(&self, error: CheckedFailure) {
        self.tasks.fail(error);
    }
}

#[cfg(feature = "transport")]
impl<T> Drop for CheckedNetworkProgress<T> {
    fn drop(&mut self) {
        if !self.sealed.load(Ordering::Acquire) {
            let reason = match send_checked_progress_marker(
                &self.sender,
                self.channel,
                PROGRESS_ABANDON_COUNT,
            ) {
                Ok(()) => CheckedFailure::Protocol("checked progress producer was abandoned"),
                Err(error) => error,
            };
            self.tasks.fail(reason);
        }
    }
}

/// Keeps checked progress route metadata charged while any endpoint or
/// receiver bridge can still retain it. Task handles belong to `CheckedTasks`.
#[cfg(feature = "transport")]
pub(crate) struct CheckedProgressHandles {
    _storage: Arc<CheckedProgressStorage>,
    tasks: CheckedTasks,
    sealed: watch::Receiver<usize>,
    outbound: Vec<(CheckedSender, u64)>,
    eos_enqueued: usize,
}

#[cfg(feature = "transport")]
impl CheckedProgressHandles {
    /// True only once every producer has placed its seal on the FIFO lane.
    pub(crate) fn outbound_seals_enqueued(&self) -> bool {
        *self.sealed.borrow() == self.outbound.len()
    }

    /// True only after every seal and end-of-stream marker was enqueued.
    pub(crate) fn outbound_complete(&self) -> bool {
        self.outbound_seals_enqueued() && self.eos_enqueued == self.outbound.len()
    }

    /// Wait for producer seals, then put every EOS behind them on the FIFO.
    /// The caller must await this before sealing ordinary admission or
    /// enqueueing the per-peer delivery fence.
    pub(crate) async fn enqueue_end_of_streams(&mut self) -> Result<(), CheckedFailure> {
        let cancel = self.tasks.cancellation();
        loop {
            if let Some(failure) = self.tasks.failure() {
                return Err((*failure).clone());
            }
            if *self.sealed.borrow_and_update() == self.outbound.len() {
                break;
            }
            tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(self.tasks.failure().map_or(
                        CheckedFailure::Protocol("checked progress was cancelled"),
                        |failure| (*failure).clone(),
                    ));
                }
                changed = self.sealed.changed() => {
                    if changed.is_err() {
                        return Err(CheckedFailure::Protocol(
                            "checked progress producers ended without sealing",
                        ));
                    }
                }
            }
        }

        while self.eos_enqueued < self.outbound.len() {
            let mut bytes = self
                .tasks
                .budget()
                .bytes(8, BudgetClass::Essential, &cancel)
                .await?;
            write_checked_progress_marker(bytes.as_mut_slice(), PROGRESS_END_OF_STREAM_COUNT);
            let (sender, channel) = &self.outbound[self.eos_enqueued];
            if let Err(error) = sender.enqueue(*channel, bytes, CheckedLane::FifoMarker, false) {
                self.tasks.fail(error.clone());
                return Err(error);
            }
            self.eos_enqueued += 1;
        }
        Ok(())
    }
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedProgressParams<'a> {
    pub(crate) session: Arc<CheckedSession>,
    pub(crate) tasks: CheckedTasks,
    pub(crate) receivers: &'a mut CheckedReceivers,
    pub(crate) local_worker_range: (usize, usize),
    pub(crate) remote_peers: &'a [(String, usize, usize)],
    pub(crate) num_workers: usize,
    pub(crate) wakes: &'a [WakeHandle],
    pub(crate) max_batch_size: usize,
    pub(crate) runtime: &'a tokio::runtime::Handle,
}

/// Build checked progress endpoints and register the original receive tasks.
#[cfg(feature = "transport")]
pub(crate) fn create_checked_network_progress_channels<T: Timestamp + ExchangeData>(
    params: CheckedProgressParams<'_>,
    codecs: ProgressCodecs<T>,
) -> Result<
    (Vec<WorkerProgressChannels<T>>, CheckedProgressHandles),
    crate::error::CommunicationError,
> {
    let CheckedProgressParams {
        session,
        tasks,
        receivers,
        local_worker_range,
        remote_peers,
        num_workers,
        wakes,
        max_batch_size,
        runtime,
    } = params;
    let invalid = |message: &str| {
        crate::error::CommunicationError::InvalidSetup(format!("checked progress: {message}"))
    };
    codecs
        .validate_checked()
        .map_err(|error| invalid(&error.to_string()))?;
    let (local_start, local_end) = local_worker_range;
    if local_start > local_end
        || local_end > num_workers
        || wakes.len() < num_workers
        || max_batch_size == 0
    {
        return Err(invalid("invalid worker range, wake count or batch limit"));
    }
    for (index, (peer, start, end)) in remote_peers.iter().enumerate() {
        if start >= end
            || *end > num_workers
            || (*start < local_end && local_start < *end)
            || remote_peers[..index]
                .iter()
                .any(|(other, other_start, other_end)| {
                    other == peer || (*start < *other_end && *other_start < *end)
                })
        {
            return Err(invalid("duplicate or overlapping remote worker range"));
        }
    }
    let remote_workers = remote_peers
        .iter()
        .try_fold(0usize, |total, (_, start, end)| {
            if start > end || *end > num_workers {
                None
            } else {
                total.checked_add(*end - *start)
            }
        });
    let local_count = local_end - local_start;
    if remote_workers != Some(num_workers - local_count) {
        return Err(invalid("remote ranges do not cover the configured workers"));
    }
    let pair_count = (num_workers - local_count)
        .checked_mul(local_count)
        .ok_or_else(|| invalid("remote progress route count overflow"))?;
    let arc_header = 2 * std::mem::size_of::<usize>();
    let mailbox_bytes = std::mem::size_of::<Mutex<SharedBuffer<T>>>()
        + arc_header
        + std::mem::align_of::<Mutex<SharedBuffer<T>>>()
        - 1;
    let signal_bytes = std::mem::size_of::<super::checked_delivery::ProgressApplySignal>()
        + arc_header
        + std::mem::align_of::<super::checked_delivery::ProgressApplySignal>()
        - 1;
    let pair_bytes = std::mem::size_of::<CheckedNetworkProgress<T>>()
        + std::mem::size_of::<(CheckedSender, u64)>()
        + mailbox_bytes
        + signal_bytes;
    let slots_per_worker = num_workers.checked_mul(
        std::mem::size_of::<Option<ProgressSender<T>>>()
            + std::mem::size_of::<Option<ProgressReceiver<T>>>(),
    );
    let metadata_bytes = pair_count
        .checked_mul(pair_bytes)
        .and_then(|bytes| {
            local_count
                .checked_mul(local_count.saturating_sub(1))?
                .checked_mul(mailbox_bytes)?
                .checked_add(bytes)
        })
        .and_then(|bytes| {
            let worker_bytes =
                slots_per_worker?.checked_add(std::mem::size_of::<WorkerProgressChannels<T>>())?;
            local_count.checked_mul(worker_bytes)?.checked_add(bytes)
        })
        .and_then(|bytes| {
            bytes.checked_add(
                std::mem::size_of::<CheckedProgressStorage>()
                    + std::mem::size_of::<ProgressCodecs<T>>()
                    + 2 * arc_header
                    + 256,
            )
        })
        .ok_or_else(|| invalid("metadata size overflow"))?;
    let metadata = tasks
        .budget()
        .try_reserve(metadata_bytes, BudgetClass::Metadata)
        .map_err(|error| invalid(&error.to_string()))?;
    let storage = Arc::new(CheckedProgressStorage {
        _metadata: metadata,
        _session: Arc::clone(&session),
    });
    let codecs = Arc::new(codecs);
    let (seals, sealed) = watch::channel(0usize);
    let mut outbound = Vec::with_capacity(pair_count);
    let mut local_channels: Vec<_> = (0..local_count)
        .map(|_| WorkerProgressChannels {
            senders: (0..num_workers).map(|_| None).collect(),
            receivers: (0..num_workers).map(|_| None).collect(),
        })
        .collect();

    for (source, source_wake) in wakes.iter().enumerate().take(local_end).skip(local_start) {
        for (target, target_wake) in wakes.iter().enumerate().take(local_end).skip(local_start) {
            if source != target {
                let (sender, receiver) = ProgressSender::checked_local_pair(
                    &tasks,
                    source_wake.clone(),
                    target_wake.clone(),
                    storage.clone(),
                );
                local_channels[source - local_start].senders[target] = Some(sender);
                local_channels[target - local_start].receivers[source] = Some(receiver);
            }
        }
    }
    for (peer, start, end) in remote_peers {
        let sender = session
            .sender(peer)
            .ok_or_else(|| invalid("missing peer sender"))?;
        for local in local_start..local_end {
            for remote in *start..*end {
                let channel = progress_channel_id(local, remote, num_workers)
                    .map_err(|error| invalid(&error.to_string()))?;
                let route = CheckedNetworkProgress {
                    sender: sender.clone(),
                    channel,
                    codecs: Arc::clone(&codecs),
                    max_batch_size,
                    tasks: tasks.clone(),
                    seals: seals.clone(),
                    sealed: AtomicBool::new(false),
                    _storage: Arc::clone(&storage),
                };
                local_channels[local - local_start].senders[remote] = Some(ProgressSender {
                    inner: SenderInner::CheckedNetwork(Box::new(route)),
                });
                outbound.push((sender.clone(), channel));
            }
        }
    }

    for (peer, start, end) in remote_peers {
        let peer_receivers = receivers
            .get_mut(peer)
            .ok_or_else(|| invalid("missing peer receiver map"))?;
        if local_count == 0 {
            continue;
        }
        let bridges = FuturesUnordered::new();
        let mut bridges_bytes = 0usize;
        for remote in *start..*end {
            for local in local_start..local_end {
                let channel = progress_channel_id(remote, local, num_workers)
                    .map_err(|error| invalid(&error.to_string()))?;
                let receiver = peer_receivers
                    .remove(&channel)
                    .ok_or_else(|| invalid("missing progress receiver"))?;
                let shared = Arc::new(Mutex::new(SharedBuffer::new_checked(
                    tasks.clone(),
                    storage.clone(),
                )));
                let progress_receiver = ProgressReceiver::new_checked(Arc::clone(&shared));
                let future = checked_progress_recv_bridge(
                    receiver,
                    shared,
                    wakes[local].clone(),
                    tasks.clone(),
                    Arc::clone(&codecs),
                    Arc::clone(&storage),
                    max_batch_size,
                );
                let lane_bytes = std::mem::size_of_val(&future)
                    .checked_add(128)
                    .ok_or_else(|| invalid("progress receive task storage overflow"))?;
                bridges_bytes = bridges_bytes
                    .checked_add(lane_bytes)
                    .ok_or_else(|| invalid("progress receive task storage overflow"))?;
                bridges.push(future);
                local_channels[local - local_start].receivers[remote] = Some(progress_receiver);
            }
        }
        let bridges_lease = tasks
            .budget()
            .try_reserve(bridges_bytes, BudgetClass::Metadata)
            .map_err(|error| invalid(&error.to_string()))?;
        // Poll lanes independently: a worker waiting to apply a batch must
        // not block the other worker's lane on this peer.
        let bridge_tasks = tasks.clone();
        tasks
            .spawn(runtime, "checked peer progress receiver", async move {
                let _bridges_lease = bridges_lease;
                let mut bridges = bridges;
                while let Some(outcome) = bridges.next().await {
                    if let Err(failure) = outcome {
                        bridge_tasks.fail(failure.clone());
                        return Err(failure);
                    }
                }
                Ok(())
            })
            .map_err(|error| invalid(&error.to_string()))?;
    }
    Ok((
        local_channels,
        CheckedProgressHandles {
            _storage: storage,
            tasks,
            sealed,
            outbound,
            eos_enqueued: 0,
        },
    ))
}

/// A stopped bridge abandons only the item still in its mailbox. A tracker
/// that already took the item continues owning its storage and reservations.
#[cfg(feature = "transport")]
struct CheckedMailboxGuard<'a, T> {
    buffer: &'a Mutex<SharedBuffer<T>>,
}

#[cfg(feature = "transport")]
impl<T> Drop for CheckedMailboxGuard<'_, T> {
    fn drop(&mut self) {
        let pending = self
            .buffer
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .checked
            .as_mut()
            .and_then(|mailbox| mailbox.batch.take());
        drop(pending);
    }
}

#[cfg(feature = "transport")]
fn apply_checked_progress_marker<T: Timestamp + ExchangeData>(
    bytes: &[u8],
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
    buffer: &Mutex<SharedBuffer<T>>,
    wake: &WakeHandle,
    sealed: &mut bool,
    ended: &mut bool,
) -> Result<(), CheckedFailure> {
    let frame = decode_progress_frame_with(bytes, codecs, max_batch_size)
        .map_err(|_| CheckedFailure::Protocol("invalid checked progress marker"))?;
    match frame {
        ProgressFrame::Seal if !*sealed && !*ended => {
            *sealed = true;
            buffer
                .lock()
                .map_err(|_| CheckedFailure::Protocol("checked progress lock poisoned"))?
                .sealed = true;
            wake.notify();
        }
        ProgressFrame::EndOfStream if *sealed && !*ended => {
            *ended = true;
            buffer
                .lock()
                .map_err(|_| CheckedFailure::Protocol("checked progress lock poisoned"))?
                .closed = true;
            wake.notify();
        }
        ProgressFrame::Ack => {}
        ProgressFrame::Abandon => {
            return Err(CheckedFailure::Protocol("checked progress was abandoned"));
        }
        _ => {
            return Err(CheckedFailure::Protocol(
                "unexpected checked progress marker",
            ));
        }
    }
    Ok(())
}

#[cfg(feature = "transport")]
#[allow(clippy::too_many_arguments)]
fn decode_and_enqueue_checked_progress<T: Timestamp + ExchangeData>(
    payload: crate::communication::checked_transport::CheckedPayload,
    decoded: crate::communication::checked_budget::BudgetLease,
    layout: &CheckedProgressLayout,
    codecs: &ProgressCodecs<T>,
    max_batch_size: usize,
    buffer: &Mutex<SharedBuffer<T>>,
    signal: &Arc<super::checked_delivery::ProgressApplySignal>,
    generation: &mut std::num::NonZeroU64,
    wake: &WakeHandle,
) -> Result<Option<super::checked_delivery::ProgressApplied>, CheckedFailure> {
    let batch = decode_checked_progress(payload.as_slice(), codecs, max_batch_size, layout)
        .map_err(|_| CheckedFailure::Protocol("checked progress decode failed"))?;
    if batch.is_empty() {
        drop(decoded);
        drop(payload);
        return Ok(None);
    }
    let current_generation = *generation;
    *generation = generation.checked_add(1).ok_or(CheckedFailure::Protocol(
        "checked progress generation overflow",
    ))?;
    let delivery = super::checked_delivery::CheckedProgressDelivery::new(
        batch,
        payload,
        decoded,
        Arc::clone(signal),
        current_generation,
    );
    let applied = delivery.receipt();
    {
        let mut shared = buffer
            .lock()
            .map_err(|_| CheckedFailure::Protocol("checked progress lock poisoned"))?;
        let mailbox = shared
            .checked
            .as_mut()
            .ok_or(CheckedFailure::Protocol("missing checked progress mailbox"))?;
        if mailbox.batch.is_some() {
            return Err(CheckedFailure::Protocol(
                "checked progress batch was not applied",
            ));
        }
        mailbox.batch = Some(delivery);
    }
    wake.notify();
    Ok(Some(applied))
}

#[cfg(feature = "transport")]
async fn checked_progress_recv_bridge<T: Timestamp + ExchangeData>(
    mut receiver: CheckedReceiver,
    buffer: Arc<Mutex<SharedBuffer<T>>>,
    wake: WakeHandle,
    tasks: CheckedTasks,
    codecs: Arc<ProgressCodecs<T>>,
    _storage: Arc<CheckedProgressStorage>,
    max_batch_size: usize,
) -> Result<(), CheckedFailure> {
    let cancel = tasks.cancellation();
    let _mailbox_guard = CheckedMailboxGuard { buffer: &buffer };
    let signal = buffer
        .lock()
        .map_err(|_| CheckedFailure::Protocol("checked progress lock poisoned"))?
        .checked
        .as_ref()
        .map(|mailbox| Arc::clone(&mailbox.signal))
        .ok_or(CheckedFailure::Protocol("missing checked progress mailbox"))?;
    let mut generation = std::num::NonZeroU64::MIN;
    let mut sealed = false;
    let mut ended = false;
    while let Some(payload) = receiver.recv().await {
        let marker = payload.as_slice().len() == 8
            && wire::read_u32(payload.as_slice(), 0)
                .is_ok_and(|count| count >= PROGRESS_ABANDON_COUNT);
        if marker {
            apply_checked_progress_marker(
                payload.as_slice(),
                &codecs,
                max_batch_size,
                &buffer,
                &wake,
                &mut sealed,
                &mut ended,
            )?;
            continue;
        }
        if sealed || ended {
            return Err(CheckedFailure::Protocol("checked progress after seal"));
        }
        let layout = checked_progress_layout(payload.as_slice(), &codecs, max_batch_size)
            .map_err(|_| CheckedFailure::Protocol("invalid checked progress frame"))?;
        if layout.typed_bytes > tasks.budget().maximum(BudgetClass::ProgressDecoded) {
            return Err(CheckedFailure::Protocol(
                "checked progress decode cannot fit the run budget",
            ));
        }
        let decoded = tasks
            .budget()
            .reserve(layout.typed_bytes, BudgetClass::ProgressDecoded, &cancel)
            .await?;
        let Some(applied) = decode_and_enqueue_checked_progress(
            payload,
            decoded,
            &layout,
            &codecs,
            max_batch_size,
            &buffer,
            &signal,
            &mut generation,
            &wake,
        )?
        else {
            continue;
        };
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            result = applied.wait() => result?,
        }
    }
    if ended || cancel.is_cancelled() {
        Ok(())
    } else {
        Err(CheckedFailure::PeerClosed)
    }
}

// ---------------------------------------------------------------------------
// ProgressSender::network constructor (cfg-gated)
// ---------------------------------------------------------------------------

/// The flight recorder: a network lane to worker `to` dropped what (0: a
/// commit, 1: the seal, 2: the abandon marker), why (1: the link is
/// retired, 2: it did not encode, 3: the outbox closed).
#[cfg(all(
    feature = "transport",
    any(debug_assertions, feature = "progress-check", feature = "test-utils")
))]
fn trace_lane_dropped(what: usize, to: usize, why: u64) {
    use crate::progress::trace::{self, Ev, Kind, Site};
    trace::with(Site::ProgressSend, |recorder| {
        recorder.lane_dropped(
            Ev::new(Kind::LaneDropped)
                .a(what)
                .b(to)
                .w(0, trace::sending())
                .w(1, why),
        );
    });
}

#[cfg(feature = "transport")]
impl<T: Timestamp> ProgressSender<T> {
    /// Create a network progress sender with a type-erased send function.
    ///
    /// The closure captures the codec, channel ID, and unbounded sender
    /// at construction time. This allows `ProgressSender<T>` to work
    /// without requiring `T: ExchangeData` on the struct itself.
    pub(crate) fn network<F, S, A>(send_fn: F, seal_fn: S, abandon_fn: A) -> Self
    where
        F: Fn(super::progress_channel::ProgressBatch<T>) + Send + Sync + 'static,
        S: Fn() + Send + Sync + 'static,
        A: Fn() + Send + Sync + 'static,
    {
        Self {
            inner: super::progress_channel::SenderInner::Network {
                send_fn: Box::new(send_fn),
                seal_fn: Box::new(seal_fn),
                abandon_fn: Box::new(abandon_fn),
                sealed: std::sync::atomic::AtomicBool::new(false),
            },
        }
    }
}

#[cfg(all(test, feature = "transport"))]
mod checked_progress_seal_regressions {
    use std::num::NonZeroUsize;
    use std::time::Duration;

    use super::*;
    use crate::communication::checked_budget::CheckedBudget;
    use crate::communication::checked_tasks::CheckedTaskOwner;
    use crate::communication::transport_session::{ChannelRegistration, PeerConnection};
    use crate::progress::progress_channel::CheckedCommitSlot;

    async fn next(receiver: &mut CheckedReceiver) -> ProgressFrame<u64> {
        let frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        decode_progress_frame::<u64>(frame.as_slice(), 16).unwrap()
    }

    #[tokio::test]
    async fn all_producers_seal_before_eos_and_eos_is_not_replayed() {
        let runtime = tokio::runtime::Handle::current();
        let reserve = CheckedSession::essential_reserve(1, 2, 128).unwrap();
        let budget = || CheckedBudget::new(NonZeroUsize::new(1 << 20).unwrap(), reserve).unwrap();
        let owner_a = CheckedTaskOwner::new(budget(), 4).unwrap();
        let owner_b = CheckedTaskOwner::new(budget(), 2).unwrap();
        let tasks_a = owner_a.tasks();
        let tasks_b = owner_b.tasks();
        let id = DataflowId::new();
        let (a, b) = tokio::io::duplex(8192);
        let (a_read, a_write) = tokio::io::split(a);
        let (b_read, b_write) = tokio::io::split(b);
        let registrations_a: Vec<_> = (1..3)
            .map(|remote| ChannelRegistration {
                peer_node_id: "b".into(),
                channel_id: progress_channel_id(remote, 0, 3).unwrap(),
            })
            .collect();
        let registrations_b: Vec<_> = (1..3)
            .map(|remote| ChannelRegistration {
                peer_node_id: "a".into(),
                channel_id: progress_channel_id(0, remote, 3).unwrap(),
            })
            .collect();
        let (session_a, mut receivers_a) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "b".into(),
                reader: a_read,
                writer: a_write,
            }],
            &registrations_a,
            1024,
            128,
            &tasks_a,
            &runtime,
        )
        .unwrap();
        let (session_b, mut receivers_b) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "a".into(),
                reader: b_read,
                writer: b_write,
            }],
            &registrations_b,
            1024,
            128,
            &tasks_b,
            &runtime,
        )
        .unwrap();
        let mut first = receivers_b
            .get_mut("a")
            .unwrap()
            .remove(&progress_channel_id(0, 1, 3).unwrap())
            .unwrap();
        let mut second = receivers_b
            .get_mut("a")
            .unwrap()
            .remove(&progress_channel_id(0, 2, 3).unwrap())
            .unwrap();
        let wakes: Vec<_> = (0..3).map(|_| WakeHandle::new()).collect();
        let peers = vec![("b".to_string(), 1, 3)];
        let session_a = Arc::new(session_a);
        let (channels, mut handles) = create_checked_network_progress_channels(
            CheckedProgressParams {
                session: Arc::clone(&session_a),
                tasks: tasks_a.clone(),
                receivers: &mut receivers_a,
                local_worker_range: (0, 1),
                remote_peers: &peers,
                num_workers: 3,
                wakes: &wakes,
                max_batch_size: 1,
                runtime: &runtime,
            },
            ProgressCodecs::<u64>::flat(),
        )
        .unwrap();
        let slot = CheckedCommitSlot::new::<u64>(
            &tasks_a,
            wakes[0].clone(),
            2 * std::mem::size_of::<ProgressChange<u64>>(),
        )
        .unwrap();
        session_a.initialize_receive_windows().unwrap();
        session_b.initialize_receive_windows().unwrap();
        tokio::try_join!(
            session_a.receive_windows_ready(),
            session_b.receive_windows_ready()
        )
        .unwrap();
        let first_sender = channels[0].senders[1].as_ref().unwrap();
        let second_sender = channels[0].senders[2].as_ref().unwrap();
        let commit = slot.try_begin().unwrap().finish(|| {
            ProgressBatch::flat(vec![
                ProgressChange::source(0, 0, 6, -1),
                ProgressChange::source(0, 0, 7, 1),
            ])
        });
        let class = BudgetClass::Progress;
        let frame_bytes = 45 + crate::communication::checked_budget::FRAME_SLOT_BYTES;
        let pressure = tasks_a
            .budget()
            .try_reserve(tasks_a.budget().maximum(class) - frame_bytes, class)
            .unwrap();
        let mut cursor = CheckedProgressCursor::default();
        assert!(!first_sender.try_send_checked(&commit, &mut cursor).unwrap());
        drop(pressure);
        assert!(first_sender.try_send_checked(&commit, &mut cursor).unwrap());
        assert!(first_sender.try_send_checked(&commit, &mut cursor).unwrap());
        first_sender.seal();
        assert!(!handles.outbound_seals_enqueued());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), handles.enqueue_end_of_streams())
                .await
                .is_err()
        );
        second_sender.seal();
        assert!(handles.outbound_seals_enqueued());
        assert!(!handles.outbound_complete());
        handles.enqueue_end_of_streams().await.unwrap();
        handles.enqueue_end_of_streams().await.unwrap();
        assert!(handles.outbound_complete());

        assert!(matches!(
            next(&mut first).await,
            ProgressFrame::Batch(batch) if batch.root == [ProgressChange::source(0, 0, 7, 1)]
        ));
        assert!(matches!(
            next(&mut first).await,
            ProgressFrame::Batch(batch) if batch.root == [ProgressChange::source(0, 0, 6, -1)]
        ));
        assert!(matches!(next(&mut first).await, ProgressFrame::Seal));
        assert!(matches!(next(&mut first).await, ProgressFrame::EndOfStream));
        assert!(matches!(next(&mut second).await, ProgressFrame::Seal));
        assert!(matches!(
            next(&mut second).await,
            ProgressFrame::EndOfStream
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), first.recv())
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), second.recv())
                .await
                .is_err()
        );

        tasks_a.fail(CheckedFailure::Protocol("test teardown"));
        tasks_b.fail(CheckedFailure::Protocol("test teardown"));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        assert!(owner_a.join_until(deadline).await.is_err());
        assert!(owner_b.join_until(deadline).await.is_err());
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[cfg(feature = "transport")]
mod tests {
    use super::*;
    use crate::communication::transport_session::PROGRESS_CHANNEL_BASE;

    #[test]
    fn encode_decode_roundtrip_u64() {
        let changes: Vec<ProgressChange<u64>> = vec![
            ProgressChange::source(0, 0, 42u64, 1),
            ProgressChange::target(1, 2, 100u64, -1),
            ProgressChange::source(3, 0, 0u64, 5),
        ];

        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        assert_eq!(bufs.len(), 1);

        let decoded = decode_progress_batch::<u64>(&bufs[0], DEFAULT_MAX_BATCH_SIZE).unwrap();
        assert_eq!(decoded, changes);
    }

    #[test]
    fn encode_decode_empty_batch() {
        let changes: Vec<ProgressChange<u64>> = vec![];
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        assert_eq!(bufs.len(), 1);

        let decoded = decode_progress_batch::<u64>(&bufs[0], DEFAULT_MAX_BATCH_SIZE).unwrap();
        assert!(decoded.is_empty());
    }

    #[test]
    fn decode_rejects_truncated_data() {
        let changes: Vec<ProgressChange<u64>> = vec![ProgressChange::source(0, 0, 42u64, 1)];
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();

        // Truncate the buffer (removes part of CRC or payload).
        let buf = &bufs[0];
        let result = decode_progress_batch::<u64>(&buf[..buf.len() - 2], DEFAULT_MAX_BATCH_SIZE);
        assert!(result.is_err());
    }

    #[test]
    fn decode_rejects_trailing_bytes() {
        let changes: Vec<ProgressChange<u64>> = vec![ProgressChange::source(0, 0, 42u64, 1)];
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        let mut buf = bufs.into_iter().next().unwrap();
        buf.push(0xFF); // trailing byte after CRC

        let result = decode_progress_batch::<u64>(&buf, DEFAULT_MAX_BATCH_SIZE);
        assert!(result.is_err());
    }

    #[test]
    fn decode_rejects_too_short() {
        let result = decode_progress_batch::<u64>(&[1, 2], DEFAULT_MAX_BATCH_SIZE);
        assert!(result.is_err());
    }

    #[test]
    fn decode_detects_crc32_corruption() {
        let changes: Vec<ProgressChange<u64>> = vec![
            ProgressChange::source(0, 0, 42u64, 1),
            ProgressChange::source(1, 0, 100u64, -1),
        ];
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        let mut buf = bufs.into_iter().next().unwrap();

        // Flip a bit in the payload (not the CRC).
        buf[8] ^= 0x01;

        let result = decode_progress_batch::<u64>(&buf, DEFAULT_MAX_BATCH_SIZE);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("CRC32 mismatch"),
            "expected 'CRC32 mismatch' in error, got: {err}"
        );
    }

    #[test]
    fn encode_splits_large_batches() {
        let changes: Vec<ProgressChange<u64>> = (0..5)
            .map(|i| ProgressChange::source(i, 0, i as u64, 1))
            .collect();

        // max_batch_size=2 → should produce 3 frames (2+2+1).
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, 2).unwrap();
        assert_eq!(bufs.len(), 3);

        // Decode each and reassemble.
        let mut all = Vec::new();
        for buf in &bufs {
            let decoded = decode_progress_batch::<u64>(buf, 2).unwrap();
            all.extend(decoded);
        }
        assert_eq!(all, changes);
    }

    /// A split batch sends its positive changes first, otherwise in order, so
    /// a receiver applying the frames one by one never releases a capability
    /// (or an in-flight count) before what replaces it. An unsplit batch is
    /// sent as is.
    #[test]
    fn split_batches_send_positive_changes_first() {
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        let mark = crate::progress::check::mark();
        let changes: Vec<ProgressChange<u64>> = vec![
            ProgressChange::source(0, 0, 0, -1),
            ProgressChange::source(0, 0, 1, 1),
            ProgressChange::target(1, 0, 0, -1),
            ProgressChange::target(1, 0, 1, 2),
            ProgressChange::source(2, 0, 3, 1),
        ];
        let decode = |bufs: &[Vec<u8>], max| -> Vec<Vec<ProgressChange<u64>>> {
            bufs.iter()
                .map(|buf| decode_progress_batch::<u64>(buf, max).unwrap())
                .collect()
        };
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, 2).unwrap();
        let frames = decode(&bufs, 2);
        assert_eq!(
            frames,
            vec![
                vec![changes[1].clone(), changes[3].clone()],
                vec![changes[4].clone(), changes[0].clone()],
                vec![changes[2].clone()],
            ]
        );
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, 5).unwrap();
        assert_eq!(decode(&bufs, 5), vec![changes.clone()]);
        // The checker's V6 agrees: no fragment carried a positive change
        // after a negative one.
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        assert!(
            !crate::progress::check::violations_since(mark)
                .iter()
                .any(|v| v.kind == "fragment-order"),
            "V6 flagged a positives-first split"
        );
    }

    #[test]
    fn progress_channel_id_formula() {
        // 4 workers total, src=1, dst=3 → PROGRESS_CHANNEL_BASE + 1*4 + 3
        assert_eq!(
            progress_channel_id(1, 3, 4).unwrap(),
            PROGRESS_CHANNEL_BASE + 7
        );
        assert_eq!(progress_channel_id(0, 0, 4).unwrap(), PROGRESS_CHANNEL_BASE);
    }

    #[test]
    fn end_of_stream_roundtrip_and_is_distinct_from_batches() {
        let eos = encode_progress_end_of_stream();
        assert!(matches!(
            decode_progress_frame::<u64>(&eos, DEFAULT_MAX_BATCH_SIZE).unwrap(),
            ProgressFrame::EndOfStream
        ));
        let ack = encode_progress_ack();
        assert!(matches!(
            decode_progress_frame::<u64>(&ack, DEFAULT_MAX_BATCH_SIZE).unwrap(),
            ProgressFrame::Ack
        ));
        let seal = encode_progress_seal();
        assert!(matches!(
            decode_progress_frame::<u64>(&seal, DEFAULT_MAX_BATCH_SIZE).unwrap(),
            ProgressFrame::Seal
        ));
        assert!(decode_progress_batch::<u64>(&seal, DEFAULT_MAX_BATCH_SIZE).is_err());
        // Legacy batch decoding never accepts the markers as batches.
        assert!(decode_progress_batch::<u64>(&eos, DEFAULT_MAX_BATCH_SIZE).is_err());
        assert!(decode_progress_batch::<u64>(&ack, DEFAULT_MAX_BATCH_SIZE).is_err());

        for marker in [&eos, &ack, &seal] {
            let mut corrupted = marker.clone();
            corrupted[5] ^= 0x01;
            assert!(decode_progress_frame::<u64>(&corrupted, DEFAULT_MAX_BATCH_SIZE).is_err());
        }

        let mut bufs = Vec::new();
        encode_progress_batch(
            &[ProgressChange::source(0, 0, 1u64, 1)],
            &mut bufs,
            DEFAULT_MAX_BATCH_SIZE,
        )
        .unwrap();
        match decode_progress_frame::<u64>(&bufs[0], DEFAULT_MAX_BATCH_SIZE).unwrap() {
            ProgressFrame::Batch(batch) => {
                assert_eq!(batch.root, vec![ProgressChange::source(0, 0, 1u64, 1)]);
                assert!(batch.scopes.is_empty());
            }
            other => panic!("expected a batch, got {other:?}"),
        }
    }

    #[test]
    fn encoder_never_emits_a_reserved_count() {
        // Even with an unbounded batch limit, the count field stays below the
        // reserved marker values.
        let changes = vec![ProgressChange::source(0, 0, 1u64, 1); 3];
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, usize::MAX).unwrap();
        for buf in bufs {
            assert_ne!(buf[..4], PROGRESS_END_OF_STREAM_COUNT.to_le_bytes());
            assert_ne!(buf[..4], PROGRESS_ACK_COUNT.to_le_bytes());
        }
    }

    fn spawn_recv_bridge(
        rx: tokio_mpsc::Receiver<Vec<u8>>,
        shared: &Arc<Mutex<SharedBuffer<u64>>>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> (
        tokio::task::JoinHandle<()>,
        tokio_mpsc::UnboundedReceiver<crate::communication::peer_link::LifecycleEvent>,
    ) {
        let (events, events_rx) = tokio_mpsc::unbounded_channel();
        let handle = tokio::spawn(progress_recv_bridge::<u64>(
            rx,
            Arc::clone(shared),
            WakeHandle::new(),
            cancel.clone(),
            tokio_util::sync::CancellationToken::new(),
            "test-peer".into(),
            42,
            DEFAULT_MAX_BATCH_SIZE,
            events,
            ProgressCodecs::flat(),
            Default::default(),
        ));
        (handle, events_rx)
    }

    fn new_shared() -> Arc<Mutex<SharedBuffer<u64>>> {
        Arc::new(Mutex::new(SharedBuffer::<u64>::new()))
    }

    type Inner = crate::order::Product<u64, u32>;
    type Nested = crate::order::Product<Inner, u64>;

    /// Codecs of a dataflow with a loop (scope 1, `Product<u64, u32>`) and a
    /// loop nested in it (scope 2).
    fn loop_codecs() -> ProgressCodecs<u64> {
        let root = exchange_time_codec::<u64>();
        let inner = product_time_codec::<u64, u32>(Arc::clone(&root));
        let nested = product_time_codec::<Inner, u64>(Arc::clone(&inner));
        let mut scopes = HashMap::new();
        scopes.insert(1, section_codec(inner));
        scopes.insert(2, section_codec(nested));
        ProgressCodecs { root, scopes }
    }

    fn section<S: Clone + 'static>(
        batch: &ProgressBatch<u64>,
        scope: usize,
    ) -> Vec<ProgressChange<S>> {
        batch
            .scopes
            .iter()
            .filter(|(id, _)| *id == scope)
            .flat_map(|(_, section)| {
                section
                    .downcast_ref::<Vec<ProgressChange<S>>>()
                    .expect("a section of the scope's time")
                    .clone()
            })
            .collect()
    }

    /// A commit carries each loop scope's section in the scope's own time,
    /// nested scopes included.
    #[test]
    fn commit_with_loop_sections_roundtrips() {
        let codecs = loop_codecs();
        let root = vec![ProgressChange::source(0, 0, 1u64, -1)];
        let inner = vec![
            ProgressChange::source(1, 0, Inner::new(3, 7), 1),
            ProgressChange::target(2, 1, Inner::new(4, 0), -2),
        ];
        let nested = vec![ProgressChange::target(
            1,
            0,
            Nested::new(Inner::new(5, 1), 9),
            3,
        )];
        let batch = ProgressBatch {
            root: root.clone(),
            scopes: vec![
                (
                    1,
                    Arc::new(inner.clone()) as Arc<dyn std::any::Any + Send + Sync>,
                ),
                (2, Arc::new(nested.clone())),
            ],
        };
        let mut bufs = Vec::new();
        encode_progress_commit(&batch, &codecs, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        assert_eq!(bufs.len(), 1);
        let decoded = decode_progress_commit(&bufs[0], &codecs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        assert_eq!(decoded.root, root);
        assert_eq!(section::<Inner>(&decoded, 1), inner);
        assert_eq!(section::<Nested>(&decoded, 2), nested);

        // A scope without a codec fails loudly on either side.
        let flat = ProgressCodecs::<u64>::flat();
        assert!(encode_progress_commit(&batch, &flat, &mut Vec::new(), 64).is_err());
        assert!(decode_progress_commit(&bufs[0], &flat, 64).is_err());
    }

    /// A split commit sends the positive changes of every scope before any
    /// negative one, whichever section they belong to.
    #[test]
    fn split_commit_sends_positives_first_across_sections() {
        let codecs = loop_codecs();
        let batch = ProgressBatch {
            root: vec![
                ProgressChange::source(0, 0, 1u64, -1),
                ProgressChange::source(0, 0, 2u64, 1),
            ],
            scopes: vec![
                (
                    1,
                    Arc::new(vec![
                        ProgressChange::target(1, 0, Inner::new(1, 0), -1),
                        ProgressChange::target(1, 0, Inner::new(1, 1), 1),
                    ]) as Arc<dyn std::any::Any + Send + Sync>,
                ),
                (
                    2,
                    Arc::new(vec![
                        ProgressChange::source(1, 0, Nested::new(Inner::new(1, 1), 0), -1),
                        ProgressChange::source(1, 0, Nested::new(Inner::new(1, 1), 1), 1),
                    ]),
                ),
            ],
        };
        let mut bufs = Vec::new();
        encode_progress_commit(&batch, &codecs, &mut bufs, 2).unwrap();
        assert_eq!(bufs.len(), 3);
        // Each frame applies as a whole: no frame may carry a positive change
        // after one that carried a negative.
        let mut negative_seen = false;
        let mut total = 0;
        for buf in &bufs {
            let frame = decode_progress_commit(buf, &codecs, 2).unwrap();
            let mut diffs: Vec<i64> = frame.root.iter().map(|c| c.diff).collect();
            diffs.extend(section::<Inner>(&frame, 1).iter().map(|c| c.diff));
            diffs.extend(section::<Nested>(&frame, 2).iter().map(|c| c.diff));
            assert!(
                !(negative_seen && diffs.iter().any(|&d| d > 0)),
                "a positive change after a negative one: {diffs:?}"
            );
            negative_seen |= diffs.iter().any(|&d| d < 0);
            total += diffs.len();
        }
        assert_eq!(total, 6);
    }

    /// The seal and abandonment markers decode as such and never collide with
    /// a batch.
    #[test]
    fn seal_and_abandon_markers_roundtrip() {
        let codecs = ProgressCodecs::<u64>::flat();
        assert!(matches!(
            decode_progress_frame_with(&encode_progress_seal(), &codecs, 64),
            Ok(ProgressFrame::Seal)
        ));
        assert!(matches!(
            decode_progress_frame_with(&encode_progress_abandon(), &codecs, 64),
            Ok(ProgressFrame::Abandon)
        ));
        let mut seal = encode_progress_seal();
        seal[5] ^= 1;
        assert!(decode_progress_frame_with(&seal, &codecs, 64).is_err());
    }

    /// A seal records the lane as sealed behind the batches before it; any
    /// batch after it breaks the protocol. An abandonment closes the lane
    /// unsealed.
    #[tokio::test]
    async fn recv_bridge_records_seal_and_abandonment() {
        use crate::communication::peer_link::LifecycleEvent;

        let mut bufs = Vec::new();
        encode_progress_batch(
            &[ProgressChange::source(0, 0, 1u64, -1)],
            &mut bufs,
            DEFAULT_MAX_BATCH_SIZE,
        )
        .unwrap();
        let batch = bufs.remove(0);

        let (tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let cancel = tokio_util::sync::CancellationToken::new();
        let (handle, mut events_rx) = spawn_recv_bridge(rx, &shared, &cancel);
        tx.send(batch.clone()).await.unwrap();
        tx.send(encode_progress_seal()).await.unwrap();
        tx.send(batch.clone()).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("the bridge stops on the batch after the seal")
            .unwrap();
        assert!(matches!(
            events_rx.try_recv(),
            Ok(LifecycleEvent::Link {
                event: LinkEvent::ProgressChannelEnded(LinkFailure::ProtocolViolation(_)),
                ..
            })
        ));
        {
            let buf = shared.lock().unwrap();
            assert_eq!(buf.queue.len(), 1, "only the batch before the seal");
            assert!(buf.sealed);
        }

        let (tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let (handle, _events_rx) = spawn_recv_bridge(rx, &shared, &cancel_fresh());
        tx.send(batch).await.unwrap();
        tx.send(encode_progress_abandon()).await.unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            {
                let buf = shared.lock().unwrap();
                if buf.closed {
                    assert_eq!(buf.queue.len(), 1);
                    assert!(!buf.sealed);
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the lane never closed"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        drop(tx);
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("the bridge exits once the channel closes")
            .unwrap();
    }

    fn cancel_fresh() -> tokio_util::sync::CancellationToken {
        tokio_util::sync::CancellationToken::new()
    }
    /// Closing a lane (its peer stopped without finishing its part) records
    /// it as closed, unsealed, behind the frames that had already arrived;
    /// the bridge keeps running until teardown.
    #[tokio::test]
    async fn recv_bridge_closes_a_lane_behind_frames_already_received() {
        let (tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let cancel = tokio_util::sync::CancellationToken::new();
        let lane_close = tokio_util::sync::CancellationToken::new();
        let mut bufs = Vec::new();
        encode_progress_batch(
            &[ProgressChange::source(0, 0, 7u64, 1)],
            &mut bufs,
            DEFAULT_MAX_BATCH_SIZE,
        )
        .unwrap();
        for buf in bufs {
            tx.send(buf).await.unwrap();
        }
        lane_close.cancel();
        let (events, _events_rx) = tokio_mpsc::unbounded_channel();
        let handle = tokio::spawn(progress_recv_bridge::<u64>(
            rx,
            Arc::clone(&shared),
            WakeHandle::new(),
            cancel.clone(),
            lane_close,
            "test-peer".into(),
            42,
            DEFAULT_MAX_BATCH_SIZE,
            events,
            ProgressCodecs::flat(),
            Default::default(),
        ));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            {
                let buf = shared.lock().unwrap();
                if buf.closed {
                    assert_eq!(buf.queue.len(), 1, "the frame before the close is queued");
                    assert!(!buf.sealed);
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the lane never closed"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(!handle.is_finished(), "the bridge keeps reading");
        cancel.cancel();
        handle.await.unwrap();
        drop(tx);
    }

    #[tokio::test]
    async fn recv_bridge_deserializes_and_wakes() {
        use crate::communication::peer_link::LifecycleEvent;

        let (tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let wake = WakeHandle::new();
        let cancel = tokio_util::sync::CancellationToken::new();
        let (events, mut events_rx) = tokio_mpsc::unbounded_channel::<LifecycleEvent>();

        let handle = tokio::spawn(progress_recv_bridge::<u64>(
            rx,
            Arc::clone(&shared),
            wake.clone(),
            cancel.clone(),
            tokio_util::sync::CancellationToken::new(),
            "test-peer".into(),
            42,
            DEFAULT_MAX_BATCH_SIZE,
            events,
            ProgressCodecs::flat(),
            Default::default(),
        ));

        // Serialize a batch and send it, followed by the end-of-stream marker.
        let changes: Vec<ProgressChange<u64>> = vec![
            ProgressChange::source(0, 0, 42u64, 1),
            ProgressChange::source(1, 0, 100u64, -1),
        ];
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        tx.send(encode_progress_ack()).await.unwrap();
        tx.send(bufs.into_iter().next().unwrap()).await.unwrap();
        tx.send(encode_progress_end_of_stream()).await.unwrap();
        // The bridge keeps watching the channel after its end-of-stream and
        // exits once the channel closes.
        drop(tx);

        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("bridge exits when the channel closes after end-of-stream")
            .unwrap();

        let receiver = ProgressReceiver::<u64>::new(Arc::clone(&shared));
        let batches = receiver.drain_all().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].root, changes);
        // The ack does not end the channel.
        assert!(matches!(
            events_rx.recv().await,
            Some(LifecycleEvent::Link {
                event: LinkEvent::AckReceived,
                ..
            })
        ));
        assert!(matches!(
            events_rx.recv().await,
            Some(LifecycleEvent::Link {
                event: LinkEvent::ProgressEndOfStream,
                ..
            })
        ));
        assert!(!cancel.is_cancelled(), "bridge never cancels on its own");
    }

    #[tokio::test]
    async fn recv_bridge_reports_frame_after_end_of_stream_once() {
        // The batch after end-of-stream is a V6 violation on purpose (the
        // bridge runs on this thread).
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        let _expect = crate::progress::check::expect_violations();
        use crate::communication::peer_link::LifecycleEvent;

        let (tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let cancel = tokio_util::sync::CancellationToken::new();
        let (handle, mut events_rx) = spawn_recv_bridge(rx, &shared, &cancel);

        #[cfg(any(debug_assertions, feature = "progress-check"))]
        let mark = crate::progress::check::mark();
        let changes = vec![ProgressChange::source(0, 0, 1u64, 1)];
        let mut bufs = Vec::new();
        encode_progress_batch(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
        tx.send(encode_progress_end_of_stream()).await.unwrap();
        tx.send(bufs[0].clone()).await.unwrap();
        tx.send(bufs[0].clone()).await.unwrap();
        drop(tx);
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("bridge exits when the channel closes")
            .unwrap();
        let mut events = Vec::new();
        while let Ok(LifecycleEvent::Link { event, .. }) = events_rx.try_recv() {
            events.push(event);
        }
        assert!(
            matches!(
                events.as_slice(),
                [
                    LinkEvent::ProgressEndOfStream,
                    LinkEvent::ProgressChannelEnded(LinkFailure::ProtocolViolation(_))
                ]
            ),
            "{events:?}"
        );
        let receiver = ProgressReceiver::<u64>::new(Arc::clone(&shared));
        assert!(
            receiver.drain_all().unwrap().is_empty(),
            "frames after end-of-stream are not applied"
        );
        // The checker's V6 recorded the batch after end-of-stream.
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        assert!(
            crate::progress::check::violations_since(mark)
                .iter()
                .any(|v| v.check == crate::progress::check::Check::V6
                    && v.kind == "batch-after-end-of-stream"),
            "V6 missed a progress batch after end-of-stream"
        );
    }

    #[tokio::test]
    async fn recv_bridge_reports_decode_error() {
        use crate::communication::peer_link::LifecycleEvent;

        let (tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let cancel = tokio_util::sync::CancellationToken::new();
        let (handle, mut events_rx) = spawn_recv_bridge(rx, &shared, &cancel);

        tx.send(vec![0xFF, 0xFF]).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("bridge should exit promptly")
            .unwrap();
        assert!(matches!(
            events_rx.recv().await,
            Some(LifecycleEvent::Link {
                event: LinkEvent::ProgressChannelEnded(LinkFailure::Decode(_)),
                ..
            })
        ));
        assert!(!cancel.is_cancelled());
    }

    #[tokio::test]
    async fn recv_bridge_reports_connection_drop_before_end_of_stream() {
        use crate::communication::peer_link::LifecycleEvent;

        let (tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let cancel = tokio_util::sync::CancellationToken::new();
        let (handle, mut events_rx) = spawn_recv_bridge(rx, &shared, &cancel);

        drop(tx);
        tokio::time::timeout(std::time::Duration::from_secs(2), handle)
            .await
            .expect("bridge should exit promptly")
            .unwrap();
        assert!(matches!(
            events_rx.recv().await,
            Some(LifecycleEvent::Link {
                event: LinkEvent::ProgressChannelEnded(LinkFailure::ChannelClosed),
                ..
            })
        ));
    }

    #[tokio::test]
    async fn recv_bridge_exits_silently_on_cancel() {
        let (_tx, rx) = tokio_mpsc::channel::<Vec<u8>>(16);
        let shared = new_shared();
        let cancel = tokio_util::sync::CancellationToken::new();
        let (handle, mut events_rx) = spawn_recv_bridge(rx, &shared, &cancel);

        cancel.cancel();
        handle.await.unwrap();
        assert!(events_rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn network_sender_serializes_and_sends() {
        let (unbounded_tx, mut unbounded_rx) = tokio_mpsc::unbounded_channel::<Frame>();
        let df_id = DataflowId::new();
        let ch_id = PROGRESS_CHANNEL_BASE + 5;

        let tx_clone = unbounded_tx.clone();
        let sender = ProgressSender::<u64>::network(
            move |batch: ProgressBatch<u64>| {
                let changes = batch.root;
                let mut bufs = Vec::new();
                encode_progress_batch::<u64>(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
                for buf in bufs {
                    let frame = Frame {
                        dataflow_id: df_id,
                        channel_id: ch_id,
                        payload: buf,
                    };
                    let _ = tx_clone.send(frame);
                }
            },
            || {},
            || {},
        );

        sender.send(vec![ProgressChange::source(0, 0, 99u64, 1)]);

        let frame = unbounded_rx.recv().await.unwrap();
        assert_eq!(frame.channel_id, ch_id);
        let decoded = decode_progress_batch::<u64>(&frame.payload, DEFAULT_MAX_BATCH_SIZE).unwrap();
        assert_eq!(decoded, vec![ProgressChange::source(0, 0, 99u64, 1)]);
    }

    #[tokio::test]
    async fn network_sender_skips_empty_batch() {
        let (unbounded_tx, mut unbounded_rx) = tokio_mpsc::unbounded_channel::<Frame>();

        let tx_clone = unbounded_tx.clone();
        let sender = ProgressSender::<u64>::network(
            move |batch: ProgressBatch<u64>| {
                let changes = batch.root;
                let mut bufs = Vec::new();
                encode_progress_batch::<u64>(&changes, &mut bufs, DEFAULT_MAX_BATCH_SIZE).unwrap();
                for buf in bufs {
                    let frame = Frame {
                        dataflow_id: DataflowId::new(),
                        channel_id: 0,
                        payload: buf,
                    };
                    let _ = tx_clone.send(frame);
                }
            },
            || {},
            || {},
        );

        // Empty batch — should not send (ProgressSender::send filters empty).
        sender.send(vec![]);

        // Verify no frame was sent.
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(50), unbounded_rx.recv()).await;
        assert!(result.is_err(), "no frame should be sent for empty batch");
    }

    /// End-to-end test: progress exchange over a simulated network connection
    /// using TransportSession + bridge tasks.
    #[tokio::test]
    async fn end_to_end_network_progress() {
        use crate::communication::cluster_transport::ClusterTransport;
        use crate::communication::transport_session::{
            ChannelRegistration, PeerConnection, TransportSession,
        };

        let df_id = DataflowId::new();
        let rt = tokio::runtime::Handle::current();

        // Simulated network: two nodes, 2 workers each (4 total).
        // Node A: workers 0, 1. Node B: workers 2, 3.
        let num_workers = 4;

        // Set up duplex connections.
        let (a_to_b, b_from_a) = tokio::io::duplex(64 * 1024);
        let (b_to_a, a_from_b) = tokio::io::duplex(64 * 1024);

        // Progress channel registrations: node-B receives progress from node-A workers.
        let mut b_progress_regs = Vec::new();
        for src in 0..2 {
            for dst in 2..4 {
                b_progress_regs.push(ChannelRegistration {
                    peer_node_id: "node-a".into(),
                    channel_id: progress_channel_id(src, dst, num_workers).unwrap(),
                });
            }
        }

        let mut a_progress_regs = Vec::new();
        for src in 2..4 {
            for dst in 0..2 {
                a_progress_regs.push(ChannelRegistration {
                    peer_node_id: "node-b".into(),
                    channel_id: progress_channel_id(src, dst, num_workers).unwrap(),
                });
            }
        }

        // Create transport sessions.
        let (session_a, recv_a) = TransportSession::new(
            df_id,
            vec![PeerConnection {
                node_id: "node-b".into(),
                reader: a_from_b,
                writer: a_to_b,
            }],
            &[],
            &a_progress_regs,
            16,
            &rt,
        )
        .unwrap();

        let (session_b, recv_b) = TransportSession::new(
            df_id,
            vec![PeerConnection {
                node_id: "node-a".into(),
                reader: b_from_a,
                writer: b_to_a,
            }],
            &[],
            &b_progress_regs,
            16,
            &rt,
        )
        .unwrap();

        let transport_a = ClusterTransport::Dedicated(std::sync::Arc::new(session_a));
        let transport_b = ClusterTransport::Dedicated(std::sync::Arc::new(session_b));

        // Create local-only progress channels (we only need the structure;
        // local pairs won't be used in this cross-node test).
        let wake_handles: Vec<WakeHandle> = (0..num_workers).map(|_| WakeHandle::new()).collect();

        let cancel = tokio_util::sync::CancellationToken::new();
        let (events, mut events_rx) = tokio_mpsc::unbounded_channel();
        let outbox = |transport: &ClusterTransport, peer: &str| {
            let (outbox, _forwarder) = crate::communication::peer_link::spawn_peer_outbox(
                peer,
                transport.progress_sender(peer).unwrap(),
                events.clone(),
                &rt,
            );
            HashMap::from([(peer.to_string(), outbox)])
        };
        let outboxes_a = outbox(&transport_a, "node-b");
        let outboxes_b = outbox(&transport_b, "node-a");

        // --- Node A setup: workers 0,1 ---
        let local_a = crate::progress::progress_channel::create_progress_channels::<u64>(
            num_workers,
            &wake_handles,
        )
        .unwrap();
        // Take only node-A's workers (0 and 1).
        let a_worker_channels: Vec<WorkerProgressChannels<u64>> =
            local_a.into_iter().take(2).collect();

        let (a_channels, _handles_a) = create_network_progress_channels::<u64>(
            a_worker_channels,
            &outboxes_a,
            recv_a,
            df_id,
            (0, 2),
            &[("node-b".to_string(), 2, 4)],
            num_workers,
            &wake_handles,
            cancel.clone(),
            events.clone(),
            DEFAULT_MAX_BATCH_SIZE,
            &rt,
            ProgressCodecs::flat(),
        )
        .expect("node-A progress channel setup should succeed");

        // --- Node B setup: workers 2,3 ---
        let local_b = crate::progress::progress_channel::create_progress_channels::<u64>(
            num_workers,
            &wake_handles,
        )
        .unwrap();
        let b_worker_channels: Vec<WorkerProgressChannels<u64>> =
            local_b.into_iter().skip(2).take(2).collect();

        let (b_channels, _handles_b) = create_network_progress_channels::<u64>(
            b_worker_channels,
            &outboxes_b,
            recv_b,
            df_id,
            (2, 4),
            &[("node-a".to_string(), 0, 2)],
            num_workers,
            &wake_handles,
            cancel.clone(),
            events.clone(),
            DEFAULT_MAX_BATCH_SIZE,
            &rt,
            ProgressCodecs::flat(),
        )
        .expect("node-B progress channel setup should succeed");

        // Node-A worker 0 sends progress to node-B worker 2.
        let sender = a_channels[0].senders[2]
            .as_ref()
            .expect("should have network sender for remote worker 2");
        sender.send(vec![
            ProgressChange::source(0, 0, 42u64, 1),
            ProgressChange::source(1, 0, 100u64, -1),
        ]);

        // Allow bridge + transport to process.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // Node-B worker 2 (index 0 in b_channels) should have received
        // progress from node-A worker 0.
        let receiver = b_channels[0].receivers[0]
            .as_ref()
            .expect("should have network receiver for worker 0");
        let batches = receiver.drain_all().unwrap();
        assert_eq!(batches.len(), 1, "expected 1 batch, got {}", batches.len());
        assert_eq!(
            batches[0].root,
            vec![
                ProgressChange::source(0, 0, 42u64, 1),
                ProgressChange::source(1, 0, 100u64, -1),
            ]
        );

        // Verify no spurious failure events.
        assert!(events_rx.try_recv().is_err());
        assert!(!cancel.is_cancelled());

        drop(transport_a);
        drop(transport_b);
    }

    #[test]
    fn decode_rejects_exceeding_max_changes() {
        // Craft a frame with count=100 but max_batch_size=10.
        // We need a valid CRC for the count header.
        let count: u32 = 100;
        let mut payload = count.to_le_bytes().to_vec();
        let crc = crc32fast::hash(&payload);
        payload.extend_from_slice(&crc.to_le_bytes());

        let result = decode_progress_batch::<u64>(&payload, 10);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("exceeds maximum"),
            "expected 'exceeds maximum' in error, got: {err}"
        );
    }

    #[tokio::test]
    async fn network_sender_discards_progress_for_retired_peer() {
        let (tx, mut rx) = tokio_mpsc::channel::<Frame>(16);
        let (events, _events_rx) = tokio_mpsc::unbounded_channel();
        let (outbox, _forwarder) = crate::communication::peer_link::spawn_peer_outbox(
            "node-b",
            crate::communication::cluster_transport::FrameSender::Direct(tx),
            events.clone(),
            &tokio::runtime::Handle::current(),
        );
        let wake_handles: Vec<WakeHandle> = (0..2).map(|_| WakeHandle::new()).collect();
        let local =
            crate::progress::progress_channel::create_progress_channels::<u64>(2, &wake_handles)
                .unwrap();
        let (channels, _handles) = create_network_progress_channels::<u64>(
            local.into_iter().take(1).collect(),
            &HashMap::from([("node-b".to_string(), outbox.clone())]),
            HashMap::from([(
                "node-b".to_string(),
                HashMap::from([(progress_channel_id(1, 0, 2).unwrap(), {
                    let (_tx, rx) = tokio_mpsc::channel(1);
                    rx
                })]),
            )]),
            DataflowId::new(),
            (0, 1),
            &[("node-b".to_string(), 1, 2)],
            2,
            &wake_handles,
            tokio_util::sync::CancellationToken::new(),
            events,
            DEFAULT_MAX_BATCH_SIZE,
            &tokio::runtime::Handle::current(),
            ProgressCodecs::flat(),
        )
        .unwrap();
        let sender = channels[0].senders[1].as_ref().unwrap();

        sender.send(vec![ProgressChange::source(0, 0, 1u64, 1)]);
        let first = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.channel_id, progress_channel_id(0, 1, 2).unwrap());

        outbox.link().retire();
        sender.send(vec![ProgressChange::source(0, 0, 1u64, -1)]);
        let second = tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv()).await;
        assert!(second.is_err(), "no progress to a retired peer");
    }
}
