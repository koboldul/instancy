//! Pluggable serialization for inter-process data exchange.
//!
//! This module defines the [`Codec`] trait for encoding/decoding typed data to/from
//! bytes, enabling customized serialization strategies for network transport.
//!
//! # Design
//!
//! - [`Codec<T>`] is the core trait: `encode` serializes a value into a byte buffer,
//!   `decode` deserializes from a byte slice.
//! - `BincodeCodec` provides a default implementation using the `bincode` + `serde`
//!   ecosystem (behind the `bincode-codec` feature flag).
//! - Users can implement custom codecs for domain-specific formats (protobuf,
//!   flatbuffers, zero-copy, etc.).
//!
//! # Data traits
//!
//! - [`Data`] — the minimum bound for intra-process data: `Clone + Send + 'static`.
//! - [`ExchangeData`] — data that can cross process boundaries: `Data + Codec support`.
//!
//! # Example: Custom codec
//!
//! ```
//! use instancy::communication::codec::{Codec, CodecError};
//!
//! struct LengthPrefixedStringCodec;
//!
//! impl Codec<String> for LengthPrefixedStringCodec {
//!     fn encode(&self, value: &String, buf: &mut Vec<u8>) -> Result<(), CodecError> {
//!         let len = value.len() as u32;
//!         buf.extend_from_slice(&len.to_le_bytes());
//!         buf.extend_from_slice(value.as_bytes());
//!         Ok(())
//!     }
//!
//!     fn decode(&self, buf: &[u8]) -> Result<(String, usize), CodecError> {
//!         if buf.len() < 4 {
//!             return Err(CodecError::InsufficientData {
//!                 needed: 4,
//!                 available: buf.len(),
//!             });
//!         }
//!         let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
//!         if buf.len() < 4 + len {
//!             return Err(CodecError::InsufficientData {
//!                 needed: 4 + len,
//!                 available: buf.len(),
//!             });
//!         }
//!         let s = String::from_utf8(buf[4..4 + len].to_vec())
//!             .map_err(|e| CodecError::InvalidData(e.to_string()))?;
//!         Ok((s, 4 + len))
//!     }
//! }
//! ```

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

/// Maximum allowed message size (256 MB). Prevents allocation-based DoS from
/// malicious or corrupted length prefixes.
pub const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;

/// Errors that can occur during encoding or decoding.
#[derive(Debug, Clone)]
pub enum CodecError {
    /// Not enough bytes available to decode a value.
    InsufficientData {
        /// Minimum bytes needed.
        needed: usize,
        /// Bytes actually available.
        available: usize,
    },
    /// The data is malformed or cannot be interpreted.
    InvalidData(String),
    /// A custom error from a user-defined codec.
    Custom(String),
    /// CRC32 integrity check failed.
    CrcMismatch {
        /// The CRC32 value read from the data.
        expected: u32,
        /// The CRC32 value computed from the payload.
        actual: u32,
    },
    /// Payload exceeds the maximum allowed size.
    PayloadTooLarge {
        /// Actual payload size in bytes.
        size: usize,
        /// Maximum allowed size in bytes.
        max: usize,
    },
    /// An error from an external codec library (e.g., bincode, protobuf).
    ///
    /// Wrapped in `Arc` to preserve `Clone` on `CodecError`.
    External(Arc<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InsufficientData { needed, available } => {
                write!(
                    f,
                    "insufficient data: need {needed} bytes, have {available}"
                )
            }
            Self::InvalidData(msg) => write!(f, "invalid data: {msg}"),
            Self::Custom(msg) => write!(f, "codec error: {msg}"),
            Self::CrcMismatch { expected, actual } => {
                write!(
                    f,
                    "CRC32 mismatch: expected {expected:#010x}, got {actual:#010x}"
                )
            }
            Self::PayloadTooLarge { size, max } => {
                write!(f, "payload too large: {size} bytes exceeds maximum {max}")
            }
            Self::External(err) => write!(f, "external codec error: {err}"),
        }
    }
}

impl std::error::Error for CodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::External(err) => Some(err.as_ref()),
            _ => None,
        }
    }
}

impl PartialEq for CodecError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::InsufficientData {
                    needed: n1,
                    available: a1,
                },
                Self::InsufficientData {
                    needed: n2,
                    available: a2,
                },
            ) => n1 == n2 && a1 == a2,
            (Self::InvalidData(a), Self::InvalidData(b)) => a == b,
            (Self::Custom(a), Self::Custom(b)) => a == b,
            (
                Self::CrcMismatch {
                    expected: e1,
                    actual: a1,
                },
                Self::CrcMismatch {
                    expected: e2,
                    actual: a2,
                },
            ) => e1 == e2 && a1 == a2,
            (
                Self::PayloadTooLarge { size: s1, max: m1 },
                Self::PayloadTooLarge { size: s2, max: m2 },
            ) => s1 == s2 && m1 == m2,
            // External errors wrap trait objects — equality is not meaningful.
            // Two External values are equal only if they point to the same Arc.
            (Self::External(a), Self::External(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl Eq for CodecError {}

/// Encode a length as a 4-byte little-endian prefix. Returns error if value exceeds u32 or MAX_MESSAGE_SIZE.
fn encode_length_prefix(len: usize, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    if len > MAX_MESSAGE_SIZE {
        return Err(CodecError::PayloadTooLarge {
            size: len,
            max: MAX_MESSAGE_SIZE,
        });
    }
    let len_u32 = u32::try_from(len).map_err(|_| CodecError::PayloadTooLarge {
        size: len,
        max: u32::MAX as usize,
    })?;
    buf.extend_from_slice(&len_u32.to_le_bytes());
    Ok(())
}

/// Decode a 4-byte little-endian length prefix. Validates against MAX_MESSAGE_SIZE.
fn decode_length_prefix(buf: &[u8]) -> Result<usize, CodecError> {
    if buf.len() < 4 {
        return Err(CodecError::InsufficientData {
            needed: 4,
            available: buf.len(),
        });
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > MAX_MESSAGE_SIZE {
        return Err(CodecError::PayloadTooLarge {
            size: len,
            max: MAX_MESSAGE_SIZE,
        });
    }
    Ok(len)
}

/// Trait for encoding and decoding typed values to/from byte buffers.
///
/// A codec is stateless and reusable — it can encode/decode many values.
/// Decoding a value must not depend on values encoded or decoded before it:
/// network channels encode and decode every frame independently, with codec
/// instances obtained separately from [`ExchangeData::codec`] (the cluster
/// runtime also uses fresh instances to validate frames an operator never
/// decodes itself).
/// Implementations must be `Send + Sync` to allow sharing across threads.
///
/// # Protocol
///
/// - `encode` appends the serialized representation to the provided `Vec<u8>`.
///   It must not clear or truncate the buffer (caller may be batching multiple values).
/// - `decode` reads from the beginning of the slice and returns the decoded value
///   plus the number of bytes consumed. This allows the caller to advance through
///   a buffer containing multiple encoded values.
pub trait Codec<T>: Send + Sync {
    /// Encode a value, appending bytes to `buf`.
    fn encode(&self, value: &T, buf: &mut Vec<u8>) -> Result<(), CodecError>;

    /// Decode a value from the beginning of `buf`.
    ///
    /// Returns the decoded value and the number of bytes consumed.
    fn decode(&self, buf: &[u8]) -> Result<(T, usize), CodecError>;

    /// Opt into checked transport with a fixed encoded width.
    ///
    /// Return `Some` only when every decoded value owns no heap allocations
    /// and [`encode_fixed`](Self::encode_fixed) writes exactly this many bytes.
    /// Checked transport rejects codecs that return `None` before activation.
    fn fixed_size(&self) -> Option<usize> {
        None
    }

    /// Encode into caller-reserved storage without growing it.
    ///
    /// The returned byte count must equal [`fixed_size`](Self::fixed_size).
    /// Existing variable-width codecs need not implement this opt-in method.
    fn encode_fixed(&self, _value: &T, _dst: &mut [u8]) -> Result<usize, CodecError> {
        Err(CodecError::Custom(
            "codec does not support fixed-size bounded encoding".into(),
        ))
    }
}

/// Marker trait for data types that can be used within a single process.
///
/// This is the minimum bound for data flowing between operators on the same node.
/// No serialization is required — data is passed by cloning through in-process channels.
pub trait Data: Clone + Send + 'static {}

/// Blanket implementation: any type that is `Clone + Send + 'static` is `Data`.
impl<T: Clone + Send + 'static> Data for T {}

/// Trait for data types that can cross process boundaries via serialization.
///
/// `ExchangeData` extends [`Data`] with an associated codec type. Any type that
/// needs to be sent over the network must implement this trait (or use the
/// blanket implementation provided by the `bincode-codec` feature).
///
/// # Example
///
/// A record type becomes exchangeable once it has a codec:
///
/// ```
/// use instancy::DataflowBuilder;
/// use instancy::communication::codec::{Codec, CodecError, ExchangeData};
///
/// #[derive(Clone, Debug, PartialEq)]
/// struct Point {
///     x: u64,
///     y: u64,
/// }
///
/// struct PointCodec;
///
/// impl Codec<Point> for PointCodec {
///     fn encode(&self, p: &Point, buf: &mut Vec<u8>) -> Result<(), CodecError> {
///         buf.extend_from_slice(&p.x.to_le_bytes());
///         buf.extend_from_slice(&p.y.to_le_bytes());
///         Ok(())
///     }
///
///     fn decode(&self, buf: &[u8]) -> Result<(Point, usize), CodecError> {
///         if buf.len() < 16 {
///             return Err(CodecError::InsufficientData { needed: 16, available: buf.len() });
///         }
///         let x = u64::from_le_bytes(buf[..8].try_into().unwrap());
///         let y = u64::from_le_bytes(buf[8..16].try_into().unwrap());
///         Ok((Point { x, y }, 16))
///     }
/// }
///
/// impl ExchangeData for Point {
///     type CodecType = PointCodec;
///     fn codec() -> PointCodec {
///         PointCodec
///     }
/// }
///
/// // The codec round-trips a point.
/// let p = Point { x: 1, y: 2 };
/// let mut buf = Vec::new();
/// Point::codec().encode(&p, &mut buf).unwrap();
/// assert_eq!(Point::codec().decode(&buf).unwrap(), (p.clone(), 16));
///
/// // And points can now be exchanged.
/// let builder = DataflowBuilder::<u64>::new("points");
/// builder
///     .source("points", vec![(0u64, vec![p])])
///     .exchange("by-x", |p: &Point| p.x)
///     .output("out")
///     .unwrap();
/// builder.build().unwrap();
/// ```
pub trait ExchangeData: Data {
    /// The codec type used to serialize/deserialize this data.
    type CodecType: Codec<Self>;

    /// Create a new codec instance for this type.
    fn codec() -> Self::CodecType;
}

// =============================================================================
// Bincode codec (behind feature flag)
// =============================================================================

/// A codec implementation using `bincode` serialization.
///
/// Available when the `bincode-codec` feature is enabled. Works with any type
/// that implements `serde::Serialize + serde::DeserializeOwned`.
#[cfg(feature = "bincode-codec")]
pub struct BincodeCodec<T> {
    _phantom: PhantomData<T>,
}

#[cfg(feature = "bincode-codec")]
impl<T> BincodeCodec<T> {
    /// Create a new BincodeCodec instance.
    pub fn new() -> Self {
        Self {
            _phantom: PhantomData,
        }
    }
}

#[cfg(feature = "bincode-codec")]
impl<T> Default for BincodeCodec<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "bincode-codec")]
impl<T> fmt::Debug for BincodeCodec<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BincodeCodec").finish()
    }
}

#[cfg(feature = "bincode-codec")]
impl<T> Clone for BincodeCodec<T> {
    fn clone(&self) -> Self {
        Self::new()
    }
}

#[cfg(feature = "bincode-codec")]
impl<T> Codec<T> for BincodeCodec<T>
where
    T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
{
    fn encode(&self, value: &T, buf: &mut Vec<u8>) -> Result<(), CodecError> {
        let payload = bincode::serialize(value).map_err(|e| {
            CodecError::External(Arc::from(e as Box<dyn std::error::Error + Send + Sync>))
        })?;
        encode_length_prefix(payload.len(), buf)?;
        buf.extend_from_slice(&payload);
        Ok(())
    }

    fn decode(&self, buf: &[u8]) -> Result<(T, usize), CodecError> {
        let len = decode_length_prefix(buf)?;
        let total = 4 + len;
        if buf.len() < total {
            return Err(CodecError::InsufficientData {
                needed: total,
                available: buf.len(),
            });
        }
        let value = bincode::deserialize(&buf[4..total]).map_err(|e| {
            CodecError::External(Arc::from(e as Box<dyn std::error::Error + Send + Sync>))
        })?;
        Ok((value, total))
    }
}

// =============================================================================
// Identity codec (for types that are already byte buffers)
// =============================================================================

/// A no-op codec for `Vec<u8>` — stores raw bytes with a length prefix.
///
/// Useful for pre-serialized data or opaque binary payloads.
#[derive(Debug, Clone, Copy)]
pub struct RawBytesCodec;

impl Codec<Vec<u8>> for RawBytesCodec {
    fn encode(&self, value: &Vec<u8>, buf: &mut Vec<u8>) -> Result<(), CodecError> {
        encode_length_prefix(value.len(), buf)?;
        buf.extend_from_slice(value);
        Ok(())
    }

    fn decode(&self, buf: &[u8]) -> Result<(Vec<u8>, usize), CodecError> {
        let len = decode_length_prefix(buf)?;
        let total = 4 + len;
        if buf.len() < total {
            return Err(CodecError::InsufficientData {
                needed: total,
                available: buf.len(),
            });
        }
        Ok((buf[4..total].to_vec(), total))
    }
}

/// Implement `ExchangeData` for `Vec<u8>` using `RawBytesCodec`.
impl ExchangeData for Vec<u8> {
    type CodecType = RawBytesCodec;
    fn codec() -> Self::CodecType {
        RawBytesCodec
    }
}

// =============================================================================
// Fixed-size codec for primitives
// =============================================================================

/// A codec for fixed-size types that are `Copy` and have a known byte representation.
///
/// Uses native-endian (little-endian on most platforms) encoding with no length prefix
/// since the size is known at compile time.
#[derive(Debug, Clone, Copy, Default)]
pub struct FixedSizeCodec<T: Copy> {
    _phantom: PhantomData<T>,
}

impl<T: Copy> FixedSizeCodec<T> {
    /// Create a new FixedSizeCodec.
    pub const fn new() -> Self {
        Self {
            _phantom: PhantomData,
        }
    }
}

macro_rules! impl_fixed_codec {
    ($($ty:ty),+) => {
        $(
            impl Codec<$ty> for FixedSizeCodec<$ty> {
                fn encode(&self, value: &$ty, buf: &mut Vec<u8>) -> Result<(), CodecError> {
                    buf.extend_from_slice(&value.to_le_bytes());
                    Ok(())
                }

                fn decode(&self, buf: &[u8]) -> Result<($ty, usize), CodecError> {
                    const SIZE: usize = std::mem::size_of::<$ty>();
                    if buf.len() < SIZE {
                        return Err(CodecError::InsufficientData {
                            needed: SIZE,
                            available: buf.len(),
                        });
                    }
                    // Length validated above; map_err handles the impossible case defensively.
                    let bytes: [u8; SIZE] = buf[..SIZE].try_into()
                        .map_err(|_| CodecError::InvalidData("slice length mismatch".into()))?;
                    let value = <$ty>::from_le_bytes(bytes);
                    Ok((value, SIZE))
                }

                fn fixed_size(&self) -> Option<usize> {
                    Some(std::mem::size_of::<$ty>())
                }

                fn encode_fixed(&self, value: &$ty, dst: &mut [u8]) -> Result<usize, CodecError> {
                    let bytes = value.to_le_bytes();
                    let available = dst.len();
                    let target = dst.get_mut(..bytes.len()).ok_or(CodecError::InsufficientData {
                        needed: bytes.len(),
                        available,
                    })?;
                    target.copy_from_slice(&bytes);
                    Ok(bytes.len())
                }
            }

            impl ExchangeData for $ty {
                type CodecType = FixedSizeCodec<$ty>;
                fn codec() -> Self::CodecType {
                    FixedSizeCodec::new()
                }
            }
        )+
    };
}

impl_fixed_codec!(u8, u16, u32, u64, u128, i8, i16, i32, i64, i128, f32, f64);

// =============================================================================
// String codec (length-prefixed UTF-8)
// =============================================================================

/// A codec for `String` values using length-prefixed UTF-8 encoding.
#[derive(Debug, Clone, Copy)]
pub struct StringCodec;

impl Codec<String> for StringCodec {
    fn encode(&self, value: &String, buf: &mut Vec<u8>) -> Result<(), CodecError> {
        encode_length_prefix(value.len(), buf)?;
        buf.extend_from_slice(value.as_bytes());
        Ok(())
    }

    fn decode(&self, buf: &[u8]) -> Result<(String, usize), CodecError> {
        let len = decode_length_prefix(buf)?;
        let total = 4 + len;
        if buf.len() < total {
            return Err(CodecError::InsufficientData {
                needed: total,
                available: buf.len(),
            });
        }
        let s = String::from_utf8(buf[4..total].to_vec())
            .map_err(|e| CodecError::InvalidData(format!("invalid UTF-8: {e}")))?;
        Ok((s, total))
    }
}

impl ExchangeData for String {
    type CodecType = StringCodec;
    fn codec() -> Self::CodecType {
        StringCodec
    }
}

// =============================================================================
// Tuple codec (pairs of ExchangeData)
// =============================================================================

/// A codec for 2-tuples `(A, B)` where both components are ExchangeData.
///
/// Encodes by concatenating: `A_encoded ++ B_encoded`.
/// Decodes sequentially: decode A, then decode B from the remainder.
#[derive(Debug)]
pub struct TupleCodec<CA, CB> {
    a_codec: CA,
    b_codec: CB,
}

fn fixed_pair_size<A, B, CA: Codec<A>, CB: Codec<B>>(a: &CA, b: &CB) -> Option<usize> {
    a.fixed_size()?.checked_add(b.fixed_size()?)
}

fn encode_fixed_pair<A, B, CA: Codec<A>, CB: Codec<B>>(
    a_codec: &CA,
    b_codec: &CB,
    values: (&A, &B),
    dst: &mut [u8],
) -> Result<usize, CodecError> {
    let unsupported =
        || CodecError::Custom("codec does not support fixed-size bounded encoding".into());
    let a_size = a_codec.fixed_size().ok_or_else(unsupported)?;
    let size = a_size
        .checked_add(b_codec.fixed_size().ok_or_else(unsupported)?)
        .ok_or_else(|| CodecError::InvalidData("fixed codec width overflow".into()))?;
    let available = dst.len();
    let target = dst.get_mut(..size).ok_or(CodecError::InsufficientData {
        needed: size,
        available,
    })?;
    let (a_dst, b_dst) = target.split_at_mut(a_size);
    if a_codec.encode_fixed(values.0, a_dst)? != a_dst.len()
        || b_codec.encode_fixed(values.1, b_dst)? != b_dst.len()
    {
        return Err(CodecError::InvalidData(
            "fixed codec wrote a different byte count".into(),
        ));
    }
    Ok(size)
}

impl<A, B, CA, CB> Codec<(A, B)> for TupleCodec<CA, CB>
where
    CA: Codec<A>,
    CB: Codec<B>,
{
    fn encode(&self, value: &(A, B), buf: &mut Vec<u8>) -> Result<(), CodecError> {
        self.a_codec.encode(&value.0, buf)?;
        self.b_codec.encode(&value.1, buf)?;
        Ok(())
    }

    fn decode(&self, buf: &[u8]) -> Result<((A, B), usize), CodecError> {
        let (a, a_len) = self.a_codec.decode(buf)?;
        let (b, b_len) = self.b_codec.decode(&buf[a_len..])?;
        Ok(((a, b), a_len + b_len))
    }

    fn fixed_size(&self) -> Option<usize> {
        fixed_pair_size::<A, B, CA, CB>(&self.a_codec, &self.b_codec)
    }

    fn encode_fixed(&self, value: &(A, B), dst: &mut [u8]) -> Result<usize, CodecError> {
        encode_fixed_pair(&self.a_codec, &self.b_codec, (&value.0, &value.1), dst)
    }
}

impl<A, B> ExchangeData for (A, B)
where
    A: ExchangeData,
    B: ExchangeData,
{
    type CodecType = TupleCodec<A::CodecType, B::CodecType>;
    fn codec() -> Self::CodecType {
        TupleCodec {
            a_codec: A::codec(),
            b_codec: B::codec(),
        }
    }
}

// =============================================================================
// Product codec (for nested-scope timestamps used by iterate)
// =============================================================================

impl<TOuter, TInner> ExchangeData for crate::order::Product<TOuter, TInner>
where
    TOuter: ExchangeData + crate::order::PartialOrder + Ord + Default + Copy,
    TInner: ExchangeData + crate::order::PartialOrder + Ord + Default + Copy,
{
    type CodecType = TupleCodec<TOuter::CodecType, TInner::CodecType>;
    fn codec() -> Self::CodecType {
        TupleCodec {
            a_codec: TOuter::codec(),
            b_codec: TInner::codec(),
        }
    }
}

// Provide Codec<Product<A,B>> for TupleCodec so encoding/decoding works.
impl<A, B, CA, CB> Codec<crate::order::Product<A, B>> for TupleCodec<CA, CB>
where
    A: ExchangeData<CodecType = CA>,
    B: ExchangeData<CodecType = CB>,
    CA: Codec<A>,
    CB: Codec<B>,
{
    fn encode(
        &self,
        value: &crate::order::Product<A, B>,
        buf: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        self.a_codec.encode(&value.outer, buf)?;
        self.b_codec.encode(&value.inner, buf)?;
        Ok(())
    }

    fn decode(&self, buf: &[u8]) -> Result<(crate::order::Product<A, B>, usize), CodecError> {
        let (outer, a_len) = self.a_codec.decode(buf)?;
        let (inner, b_len) = self.b_codec.decode(&buf[a_len..])?;
        Ok((crate::order::Product { outer, inner }, a_len + b_len))
    }

    fn fixed_size(&self) -> Option<usize> {
        fixed_pair_size::<A, B, CA, CB>(&self.a_codec, &self.b_codec)
    }

    fn encode_fixed(
        &self,
        value: &crate::order::Product<A, B>,
        dst: &mut [u8],
    ) -> Result<usize, CodecError> {
        encode_fixed_pair(
            &self.a_codec,
            &self.b_codec,
            (&value.outer, &value.inner),
            dst,
        )
    }
}

#[cfg(test)]
mod checked_tests {
    use super::*;

    #[test]
    fn fixed_nested_tuple_matches_legacy_wire_without_growing_destination() {
        type NestedTuple = (i128, (i64, (u8, f64)));
        let value = (17i128, (23i64, (1u8, 2.5f64)));
        let codec = NestedTuple::codec();
        let size = <_ as Codec<NestedTuple>>::fixed_size(&codec).expect("fixed tuple");
        let mut destination = vec![0xA5; size + 8];
        let written = codec
            .encode_fixed(&value, &mut destination[..size])
            .expect("bounded encode");
        let mut legacy = Vec::new();
        codec.encode(&value, &mut legacy).expect("legacy encode");
        assert_eq!(written, size);
        assert_eq!(&destination[..size], legacy);
        assert_eq!(&destination[size..], &[0xA5; 8]);
        let decoded: (NestedTuple, usize) = codec.decode(&destination[..size]).unwrap();
        assert_eq!(decoded, (value, size));
    }

    #[test]
    fn short_fixed_destination_is_rejected_before_writing() {
        let codec = <(u64, u16)>::codec();
        let mut destination = [0xA5; 9];
        assert!(matches!(
            codec.encode_fixed(&(7, 9), &mut destination),
            Err(CodecError::InsufficientData {
                needed: 10,
                available: 9,
            })
        ));
        assert_eq!(destination, [0xA5; 9]);
    }

    #[test]
    fn variable_width_member_does_not_fall_back_to_unbounded_encoding() {
        let codec = <(u64, String)>::codec();
        let mut destination = [0xA5; 32];
        assert_eq!(<_ as Codec<(u64, String)>>::fixed_size(&codec), None);
        assert!(
            codec
                .encode_fixed(&(7, "hello".to_owned()), &mut destination)
                .is_err()
        );
        assert_eq!(destination, [0xA5; 32]);
    }

    #[test]
    fn product_timestamp_uses_bounded_component_encoding() {
        type Time = crate::order::Product<u64, u32>;
        let value = crate::order::Product {
            outer: 7u64,
            inner: 11u32,
        };
        let codec = Time::codec();
        let mut destination = [0; 12];
        assert_eq!(
            <_ as Codec<Time>>::fixed_size(&codec),
            Some(destination.len())
        );
        assert_eq!(
            codec.encode_fixed(&value, &mut destination).unwrap(),
            destination.len()
        );
        let decoded: (Time, usize) = codec.decode(&destination).unwrap();
        assert_eq!(decoded, (value, 12));
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    // --- CodecError tests ---

    #[test]
    fn codec_error_display() {
        let e = CodecError::InsufficientData {
            needed: 10,
            available: 3,
        };
        assert_eq!(e.to_string(), "insufficient data: need 10 bytes, have 3");

        let e = CodecError::InvalidData("bad utf8".into());
        assert_eq!(e.to_string(), "invalid data: bad utf8");

        let e = CodecError::Custom("something broke".into());
        assert_eq!(e.to_string(), "codec error: something broke");
    }

    // --- FixedSizeCodec tests ---

    #[test]
    fn fixed_codec_u32_roundtrip() {
        let codec = FixedSizeCodec::<u32>::new();
        let mut buf = Vec::new();
        codec.encode(&42u32, &mut buf).unwrap();
        assert_eq!(buf.len(), 4);
        let (val, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(val, 42u32);
        assert_eq!(consumed, 4);
    }

    #[test]
    fn fixed_codec_u64_roundtrip() {
        let codec = FixedSizeCodec::<u64>::new();
        let mut buf = Vec::new();
        codec.encode(&123456789u64, &mut buf).unwrap();
        let (val, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(val, 123456789u64);
        assert_eq!(consumed, 8);
    }

    #[test]
    fn fixed_codec_f64_roundtrip() {
        let codec = FixedSizeCodec::<f64>::new();
        let mut buf = Vec::new();
        codec.encode(&std::f64::consts::PI, &mut buf).unwrap();
        let (val, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(val, std::f64::consts::PI);
        assert_eq!(consumed, 8);
    }

    #[test]
    fn fixed_codec_i32_negative() {
        let codec = FixedSizeCodec::<i32>::new();
        let mut buf = Vec::new();
        codec.encode(&-999i32, &mut buf).unwrap();
        let (val, _) = codec.decode(&buf).unwrap();
        assert_eq!(val, -999i32);
    }

    #[test]
    fn fixed_codec_insufficient_data() {
        let codec = FixedSizeCodec::<u64>::new();
        let buf = vec![1, 2, 3]; // only 3 bytes, need 8
        let err = codec.decode(&buf).unwrap_err();
        assert_eq!(
            err,
            CodecError::InsufficientData {
                needed: 8,
                available: 3
            }
        );
    }

    #[test]
    fn fixed_codec_multiple_values_in_buffer() {
        let codec = FixedSizeCodec::<u32>::new();
        let mut buf = Vec::new();
        codec.encode(&10u32, &mut buf).unwrap();
        codec.encode(&20u32, &mut buf).unwrap();
        codec.encode(&30u32, &mut buf).unwrap();

        assert_eq!(buf.len(), 12);

        let (v1, c1) = codec.decode(&buf).unwrap();
        let (v2, c2) = codec.decode(&buf[c1..]).unwrap();
        let (v3, c3) = codec.decode(&buf[c1 + c2..]).unwrap();

        assert_eq!((v1, v2, v3), (10, 20, 30));
        assert_eq!(c1 + c2 + c3, 12);
    }

    // --- StringCodec tests ---

    #[test]
    fn string_codec_roundtrip() {
        let codec = StringCodec;
        let mut buf = Vec::new();
        let original = String::from("hello world");
        codec.encode(&original, &mut buf).unwrap();
        let (decoded, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(decoded, original);
        assert_eq!(consumed, 4 + 11); // 4-byte length + 11 chars
    }

    #[test]
    fn string_codec_empty_string() {
        let codec = StringCodec;
        let mut buf = Vec::new();
        let original = String::new();
        codec.encode(&original, &mut buf).unwrap();
        let (decoded, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(decoded, "");
        assert_eq!(consumed, 4); // just the length prefix
    }

    #[test]
    fn string_codec_unicode() {
        let codec = StringCodec;
        let mut buf = Vec::new();
        let original = String::from("日本語テスト 🎉");
        codec.encode(&original, &mut buf).unwrap();
        let (decoded, _) = codec.decode(&buf).unwrap();
        assert_eq!(decoded, original);
    }

    #[test]
    fn string_codec_insufficient_data_header() {
        let codec = StringCodec;
        let buf = vec![1, 2]; // only 2 bytes, need 4 for length prefix
        let err = codec.decode(&buf).unwrap_err();
        assert_eq!(
            err,
            CodecError::InsufficientData {
                needed: 4,
                available: 2
            }
        );
    }

    #[test]
    fn string_codec_insufficient_data_body() {
        let codec = StringCodec;
        // Length says 100 bytes, but we only have 10 total
        let mut buf = Vec::new();
        buf.extend_from_slice(&100u32.to_le_bytes());
        buf.extend_from_slice(&[0u8; 6]); // only 6 payload bytes
        let err = codec.decode(&buf).unwrap_err();
        assert_eq!(
            err,
            CodecError::InsufficientData {
                needed: 104,
                available: 10
            }
        );
    }

    #[test]
    fn string_codec_invalid_utf8() {
        let codec = StringCodec;
        // Craft a buffer with valid length but invalid UTF-8
        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_le_bytes());
        buf.extend_from_slice(&[0xFF, 0xFE, 0xFD]); // invalid UTF-8
        let err = codec.decode(&buf).unwrap_err();
        match err {
            CodecError::InvalidData(msg) => assert!(msg.contains("invalid UTF-8")),
            other => panic!("expected InvalidData, got {other:?}"),
        }
    }

    // --- RawBytesCodec tests ---

    #[test]
    fn raw_bytes_codec_roundtrip() {
        let codec = RawBytesCodec;
        let mut buf = Vec::new();
        let original = vec![1u8, 2, 3, 4, 5];
        codec.encode(&original, &mut buf).unwrap();
        let (decoded, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(decoded, original);
        assert_eq!(consumed, 4 + 5);
    }

    #[test]
    fn raw_bytes_codec_empty() {
        let codec = RawBytesCodec;
        let mut buf = Vec::new();
        let original: Vec<u8> = vec![];
        codec.encode(&original, &mut buf).unwrap();
        let (decoded, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(decoded, original);
        assert_eq!(consumed, 4);
    }

    // --- ExchangeData trait tests ---

    #[test]
    fn exchange_data_u32() {
        let codec = u32::codec();
        let mut buf = Vec::new();
        codec.encode(&42u32, &mut buf).unwrap();
        let (val, _) = codec.decode(&buf).unwrap();
        assert_eq!(val, 42u32);
    }

    #[test]
    fn exchange_data_string() {
        let codec = String::codec();
        let mut buf = Vec::new();
        let s = String::from("exchange test");
        codec.encode(&s, &mut buf).unwrap();
        let (val, _) = codec.decode(&buf).unwrap();
        assert_eq!(val, s);
    }

    #[test]
    fn exchange_data_vec_u8() {
        let codec = Vec::<u8>::codec();
        let mut buf = Vec::new();
        let data = vec![10u8, 20, 30];
        codec.encode(&data, &mut buf).unwrap();
        let (val, _) = codec.decode(&buf).unwrap();
        assert_eq!(val, data);
    }

    // --- Custom codec test ---

    struct LengthPrefixedU16Codec;

    impl Codec<Vec<u16>> for LengthPrefixedU16Codec {
        fn encode(&self, value: &Vec<u16>, buf: &mut Vec<u8>) -> Result<(), CodecError> {
            let count = value.len() as u32;
            buf.extend_from_slice(&count.to_le_bytes());
            for &item in value {
                buf.extend_from_slice(&item.to_le_bytes());
            }
            Ok(())
        }

        fn decode(&self, buf: &[u8]) -> Result<(Vec<u16>, usize), CodecError> {
            if buf.len() < 4 {
                return Err(CodecError::InsufficientData {
                    needed: 4,
                    available: buf.len(),
                });
            }
            let count = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
            let total = 4 + count * 2;
            if buf.len() < total {
                return Err(CodecError::InsufficientData {
                    needed: total,
                    available: buf.len(),
                });
            }
            let mut values = Vec::with_capacity(count);
            for i in 0..count {
                let offset = 4 + i * 2;
                let v = u16::from_le_bytes([buf[offset], buf[offset + 1]]);
                values.push(v);
            }
            Ok((values, total))
        }
    }

    #[test]
    fn custom_codec_roundtrip() {
        let codec = LengthPrefixedU16Codec;
        let mut buf = Vec::new();
        let original = vec![100u16, 200, 300, 400];
        codec.encode(&original, &mut buf).unwrap();
        let (decoded, consumed) = codec.decode(&buf).unwrap();
        assert_eq!(decoded, original);
        assert_eq!(consumed, 4 + 4 * 2); // 4-byte count + 4 * 2-byte values
    }

    #[test]
    fn custom_codec_error_handling() {
        let codec = LengthPrefixedU16Codec;
        // Says 10 items but only has space for 2
        let mut buf = Vec::new();
        buf.extend_from_slice(&10u32.to_le_bytes());
        buf.extend_from_slice(&[1, 0, 2, 0]); // only 2 items
        let err = codec.decode(&buf).unwrap_err();
        assert_eq!(
            err,
            CodecError::InsufficientData {
                needed: 4 + 10 * 2, // 24
                available: 8
            }
        );
    }

    // --- Codec trait object tests ---

    #[test]
    fn codec_is_object_safe() {
        // Verify Codec can be used as a trait object
        let codec: Box<dyn Codec<u32>> = Box::new(FixedSizeCodec::<u32>::new());
        let mut buf = Vec::new();
        codec.encode(&99u32, &mut buf).unwrap();
        let (val, _) = codec.decode(&buf).unwrap();
        assert_eq!(val, 99u32);
    }

    #[test]
    fn codec_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<FixedSizeCodec<u32>>();
        assert_send_sync::<StringCodec>();
        assert_send_sync::<RawBytesCodec>();
    }

    // --- Multiple values in stream ---

    #[test]
    fn decode_stream_of_values() {
        let codec = StringCodec;
        let mut buf = Vec::new();
        let strings = vec!["alpha", "beta", "gamma"];
        for s in &strings {
            codec.encode(&s.to_string(), &mut buf).unwrap();
        }

        let mut offset = 0;
        let mut decoded = Vec::new();
        while offset < buf.len() {
            let (val, consumed) = codec.decode(&buf[offset..]).unwrap();
            decoded.push(val);
            offset += consumed;
        }
        assert_eq!(
            decoded,
            strings.iter().map(|s| s.to_string()).collect::<Vec<_>>()
        );
    }

    // --- MAX_MESSAGE_SIZE guard tests ---

    #[test]
    fn decode_rejects_oversized_length_prefix() {
        // Craft a buffer with a length prefix exceeding MAX_MESSAGE_SIZE
        let huge_len = (MAX_MESSAGE_SIZE + 1) as u32;
        let mut buf = Vec::new();
        buf.extend_from_slice(&huge_len.to_le_bytes());
        buf.extend_from_slice(&[0u8; 100]); // some payload (not enough, but error fires first)

        let codec = StringCodec;
        let err = codec.decode(&buf).unwrap_err();
        match err {
            CodecError::PayloadTooLarge { size, max } => {
                assert_eq!(size, MAX_MESSAGE_SIZE + 1);
                assert_eq!(max, MAX_MESSAGE_SIZE);
            }
            other => panic!("expected PayloadTooLarge, got {other:?}"),
        }

        let raw_codec = RawBytesCodec;
        let err = raw_codec.decode(&buf).unwrap_err();
        match err {
            CodecError::PayloadTooLarge { size, max } => {
                assert_eq!(size, MAX_MESSAGE_SIZE + 1);
                assert_eq!(max, MAX_MESSAGE_SIZE);
            }
            other => panic!("expected PayloadTooLarge, got {other:?}"),
        }
    }

    // --- Product codec tests ---

    #[test]
    fn product_codec_roundtrip() {
        use crate::order::Product;

        let product = Product::new(42u64, 7u32);
        let codec = <Product<u64, u32> as ExchangeData>::codec();
        let mut buf = Vec::new();
        codec.encode(&product, &mut buf).unwrap();
        assert_eq!(buf.len(), 12); // 8 (u64) + 4 (u32)
        let (decoded, consumed): (Product<u64, u32>, usize) = codec.decode(&buf).unwrap();
        assert_eq!(decoded, product);
        assert_eq!(consumed, 12);
    }
}
