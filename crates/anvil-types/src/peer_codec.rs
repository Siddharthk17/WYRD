use crate::codec::{
    CodecError, MAX_FRAME_PAYLOAD_LEN, decode_u16_le, decode_u64_le, encode_u16_le, encode_u32_le,
    encode_u64_le,
};
use crate::ids::{ClusterId, GroupId, NodeId};
use bytes::{Buf, Bytes};

/// Magic 4-byte marker for peer transport frames: `"ANVP"`.
pub const PEER_FRAME_MAGIC: [u8; 4] = *b"ANVP";

/// Current peer transport protocol version.
pub const PEER_PROTOCOL_VERSION_1: u16 = 1;

/// Fixed 24-byte peer frame header carrying a `GroupId` for multi-group routing.
pub const PEER_FRAME_HEADER_LEN: usize = 24;

/// Hard upper bound on group IDs advertised in a single `PeerHello`.
pub const MAX_PEER_HELLO_GROUPS: usize = 256;

/// Hard upper bound on messages packed into one batched peer frame.
pub const MAX_PEER_BATCH_MESSAGES: usize = 4096;

/// Physical TCP connection class between a pair of peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum PeerChannelKind {
    /// Votes, heartbeats, and log replication frames.
    Priority = 1,
    /// Snapshot streaming frames, isolated from priority traffic.
    Bulk = 2,
}

impl PeerChannelKind {
    /// Converts a wire byte into a [`PeerChannelKind`].
    #[must_use]
    pub const fn from_u8(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(Self::Priority),
            2 => Some(Self::Bulk),
            _ => None,
        }
    }

    /// Returns the wire tag byte.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Discriminant for frames sent over a peer TCP connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u16)]
pub enum PeerFrameKind {
    /// Connection handshake identifying cluster, node, protocol version, and groups.
    Hello = 1,
    /// One or more Raft peer messages belonging to the header's `group_id`.
    MessageBatch = 2,
}

impl PeerFrameKind {
    /// Converts a wire `u16` tag into a [`PeerFrameKind`].
    #[must_use]
    pub const fn from_u16(tag: u16) -> Option<Self> {
        match tag {
            1 => Some(Self::Hello),
            2 => Some(Self::MessageBatch),
            _ => None,
        }
    }

    /// Returns the wire `u16` tag.
    #[must_use]
    pub const fn as_u16(self) -> u16 {
        self as u16
    }
}

/// Fixed 24-byte peer frame header.
///
/// Wire layout (little-endian):
/// - `[0..4]`: Magic (`b"ANVP"`)
/// - `[4..6]`: Protocol version (`u16`)
/// - `[6..8]`: Frame kind (`u16`)
/// - `[8..16]`: Replication group ID (`u64`)
/// - `[16..20]`: Payload length in bytes (`u32`)
/// - `[20..24]`: CRC32C over `[0..20]` and the payload (`u32`)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerFrameHeader {
    /// Wire protocol version.
    pub version: u16,
    /// Frame kind tag.
    pub frame_kind: u16,
    /// Target Raft group ID (only group `0` is active in single-group clusters).
    pub group_id: GroupId,
    /// Payload length in bytes, bounded by [`MAX_FRAME_PAYLOAD_LEN`].
    pub payload_len: u32,
    /// CRC32C over the header prefix and payload bytes.
    pub checksum: u32,
}

impl PeerFrameHeader {
    /// Encodes this header into `buf`.
    pub fn encode(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&PEER_FRAME_MAGIC);
        encode_u16_le(self.version, buf);
        encode_u16_le(self.frame_kind, buf);
        encode_u64_le(self.group_id.as_u64(), buf);
        encode_u32_le(self.payload_len, buf);
        encode_u32_le(self.checksum, buf);
    }

    /// Decodes a 24-byte header from `buf`, advancing it past the header.
    ///
    /// # Errors
    /// Returns [`CodecError`] on truncated input, bad magic, unsupported
    /// version, unknown frame kind, or oversized payload length.
    pub fn decode(buf: &mut &[u8]) -> Result<Self, CodecError> {
        let header_bytes = buf
            .get(..PEER_FRAME_HEADER_LEN)
            .ok_or(CodecError::UnexpectedEof {
                needed: PEER_FRAME_HEADER_LEN,
                available: buf.len(),
            })?;

        let magic = [
            header_bytes[0],
            header_bytes[1],
            header_bytes[2],
            header_bytes[3],
        ];
        if magic != PEER_FRAME_MAGIC {
            return Err(CodecError::InvalidMagic {
                expected: PEER_FRAME_MAGIC,
                found: magic,
            });
        }

        let version = u16::from_le_bytes([header_bytes[4], header_bytes[5]]);
        if version != PEER_PROTOCOL_VERSION_1 {
            return Err(CodecError::UnsupportedVersion(version));
        }

        let frame_kind = u16::from_le_bytes([header_bytes[6], header_bytes[7]]);
        if PeerFrameKind::from_u16(frame_kind).is_none() {
            return Err(CodecError::UnknownFrameType(frame_kind));
        }

        let group_raw = u64::from_le_bytes([
            header_bytes[8],
            header_bytes[9],
            header_bytes[10],
            header_bytes[11],
            header_bytes[12],
            header_bytes[13],
            header_bytes[14],
            header_bytes[15],
        ]);
        let payload_len = u32::from_le_bytes([
            header_bytes[16],
            header_bytes[17],
            header_bytes[18],
            header_bytes[19],
        ]);
        if payload_len > MAX_FRAME_PAYLOAD_LEN {
            return Err(CodecError::PayloadTooLarge {
                length: u64::from(payload_len),
                limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
            });
        }

        let checksum = u32::from_le_bytes([
            header_bytes[20],
            header_bytes[21],
            header_bytes[22],
            header_bytes[23],
        ]);
        *buf = &buf[PEER_FRAME_HEADER_LEN..];

        Ok(Self {
            version,
            frame_kind,
            group_id: GroupId::from_raw(group_raw),
            payload_len,
            checksum,
        })
    }
}

fn compute_peer_frame_crc(
    version: u16,
    frame_kind: u16,
    group_id: GroupId,
    payload_len: u32,
    payload: &[u8],
) -> u32 {
    let mut crc = crc32c::crc32c(&PEER_FRAME_MAGIC);
    crc = crc32c::crc32c_append(crc, &version.to_le_bytes());
    crc = crc32c::crc32c_append(crc, &frame_kind.to_le_bytes());
    crc = crc32c::crc32c_append(crc, &group_id.as_u64().to_le_bytes());
    crc = crc32c::crc32c_append(crc, &payload_len.to_le_bytes());
    crc32c::crc32c_append(crc, payload)
}

/// Validated peer frame with zero-copy sliced `Bytes` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerFrame {
    /// Decoded and verified header.
    pub header: PeerFrameHeader,
    /// Frame payload slice.
    pub payload: Bytes,
}

impl PeerFrame {
    /// Encodes a peer frame into `buf` with CRC32C covering header and payload.
    ///
    /// # Errors
    /// Returns [`CodecError::PayloadTooLarge`] when `payload` exceeds [`MAX_FRAME_PAYLOAD_LEN`].
    pub fn encode(
        frame_kind: PeerFrameKind,
        group_id: GroupId,
        payload: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        let payload_len_u64 = u64::try_from(payload.len()).unwrap_or(u64::MAX);
        if payload_len_u64 > u64::from(MAX_FRAME_PAYLOAD_LEN) {
            return Err(CodecError::PayloadTooLarge {
                length: payload_len_u64,
                limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
            });
        }
        let payload_len =
            u32::try_from(payload_len_u64).map_err(|_| CodecError::PayloadTooLarge {
                length: payload_len_u64,
                limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
            })?;
        let checksum = compute_peer_frame_crc(
            PEER_PROTOCOL_VERSION_1,
            frame_kind.as_u16(),
            group_id,
            payload_len,
            payload,
        );
        let header = PeerFrameHeader {
            version: PEER_PROTOCOL_VERSION_1,
            frame_kind: frame_kind.as_u16(),
            group_id,
            payload_len,
            checksum,
        };
        header.encode(buf);
        buf.extend_from_slice(payload);
        Ok(())
    }

    /// Decodes a peer frame zero-copy from `buf`.
    ///
    /// # Errors
    /// Returns [`CodecError`] when `buf` is incomplete, corrupt, or invalid.
    pub fn decode_from_bytes(buf: &mut Bytes) -> Result<Self, CodecError> {
        if buf.len() < PEER_FRAME_HEADER_LEN {
            return Err(CodecError::UnexpectedEof {
                needed: PEER_FRAME_HEADER_LEN,
                available: buf.len(),
            });
        }
        let mut header_slice = &buf[..PEER_FRAME_HEADER_LEN];
        let header = PeerFrameHeader::decode(&mut header_slice)?;
        let payload_len = header.payload_len as usize;
        let total_len = PEER_FRAME_HEADER_LEN + payload_len;
        if buf.len() < total_len {
            return Err(CodecError::UnexpectedEof {
                needed: total_len,
                available: buf.len(),
            });
        }
        let payload_slice = &buf[PEER_FRAME_HEADER_LEN..total_len];
        let computed = compute_peer_frame_crc(
            header.version,
            header.frame_kind,
            header.group_id,
            header.payload_len,
            payload_slice,
        );
        if computed != header.checksum {
            return Err(CodecError::ChecksumMismatch {
                expected: header.checksum,
                computed,
            });
        }
        buf.advance(PEER_FRAME_HEADER_LEN);
        let payload = buf.split_to(payload_len);
        Ok(Self { header, payload })
    }

    /// Decodes a peer frame from a byte slice.
    ///
    /// # Errors
    /// Returns [`CodecError`] when `buf` is incomplete, corrupt, or invalid.
    pub fn decode_from_slice(buf: &mut &[u8]) -> Result<Self, CodecError> {
        let mut cursor = *buf;
        let header = PeerFrameHeader::decode(&mut cursor)?;
        let payload_len = header.payload_len as usize;
        if cursor.len() < payload_len {
            return Err(CodecError::UnexpectedEof {
                needed: payload_len,
                available: cursor.len(),
            });
        }
        let (payload_slice, rest) = cursor.split_at(payload_len);
        let computed = compute_peer_frame_crc(
            header.version,
            header.frame_kind,
            header.group_id,
            header.payload_len,
            payload_slice,
        );
        if computed != header.checksum {
            return Err(CodecError::ChecksumMismatch {
                expected: header.checksum,
                computed,
            });
        }
        *buf = rest;
        Ok(Self {
            header,
            payload: Bytes::copy_from_slice(payload_slice),
        })
    }
}

/// Handshake payload sent immediately after TLS session establishment on both
/// priority and bulk peer connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerHello {
    /// Cluster identifier; mismatches are rejected.
    pub cluster_id: ClusterId,
    /// Sender node identifier; must match the peer endpoint/certificate identity.
    pub node_id: NodeId,
    /// Wire protocol version offered by the sender.
    pub protocol_version: u16,
    /// Connection channel class (`Priority` or `Bulk`).
    pub channel_kind: PeerChannelKind,
    /// Raft replication groups served over this link (currently `[GroupId(0)]`).
    pub group_ids: Vec<GroupId>,
}

impl PeerHello {
    /// Encodes the `PeerHello` payload into `buf`.
    ///
    /// # Errors
    /// Returns [`CodecError::PayloadTooLarge`] if `group_ids.len()` exceeds [`MAX_PEER_HELLO_GROUPS`].
    pub fn encode(&self, buf: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.group_ids.len() > MAX_PEER_HELLO_GROUPS {
            return Err(CodecError::PayloadTooLarge {
                length: self.group_ids.len() as u64,
                limit: MAX_PEER_HELLO_GROUPS as u64,
            });
        }
        let count = u16::try_from(self.group_ids.len()).unwrap_or(u16::MAX);
        encode_u64_le(self.cluster_id.as_u64(), buf);
        encode_u64_le(self.node_id.get(), buf);
        encode_u16_le(self.protocol_version, buf);
        buf.push(self.channel_kind.as_u8());
        encode_u16_le(count, buf);
        for &group in &self.group_ids {
            encode_u64_le(group.as_u64(), buf);
        }
        Ok(())
    }

    /// Decodes a `PeerHello` payload, rejecting trailing bytes and oversized group lists.
    ///
    /// # Errors
    /// Returns [`CodecError`] on truncated, invalid, or oversized fields.
    pub fn decode(buf: &mut &[u8]) -> Result<Self, CodecError> {
        let cluster_id = ClusterId::from_raw(decode_u64_le(buf)?);
        let node_raw = decode_u64_le(buf)?;
        let node_id = NodeId::new(node_raw).ok_or(CodecError::ZeroNodeId)?;
        let protocol_version = decode_u16_le(buf)?;
        if buf.is_empty() {
            return Err(CodecError::UnexpectedEof {
                needed: 1,
                available: 0,
            });
        }
        let channel_byte = buf[0];
        *buf = &buf[1..];
        let channel_kind = PeerChannelKind::from_u8(channel_byte)
            .ok_or(CodecError::UnknownChannelKind(channel_byte))?;
        let group_count = usize::from(decode_u16_le(buf)?);
        if group_count > MAX_PEER_HELLO_GROUPS {
            return Err(CodecError::PayloadTooLarge {
                length: group_count as u64,
                limit: MAX_PEER_HELLO_GROUPS as u64,
            });
        }
        let needed_bytes = group_count * 8;
        if buf.len() < needed_bytes {
            return Err(CodecError::UnexpectedEof {
                needed: needed_bytes,
                available: buf.len(),
            });
        }
        let mut group_ids = Vec::with_capacity(group_count);
        for _ in 0..group_count {
            group_ids.push(GroupId::from_raw(decode_u64_le(buf)?));
        }
        if !buf.is_empty() {
            return Err(CodecError::TrailingData(buf.len()));
        }
        Ok(Self {
            cluster_id,
            node_id,
            protocol_version,
            channel_kind,
            group_ids,
        })
    }
}

/// Encodes a batch of already-encoded message byte slices into `buf` as a
/// length-prefixed multi-message batch payload.
///
/// # Errors
/// Returns [`CodecError::PayloadTooLarge`] if message count exceeds
/// [`MAX_PEER_BATCH_MESSAGES`] or total encoded size exceeds [`MAX_FRAME_PAYLOAD_LEN`].
pub fn encode_message_batch<T: AsRef<[u8]>>(
    messages: &[T],
    buf: &mut Vec<u8>,
) -> Result<(), CodecError> {
    if messages.len() > MAX_PEER_BATCH_MESSAGES {
        return Err(CodecError::PayloadTooLarge {
            length: messages.len() as u64,
            limit: MAX_PEER_BATCH_MESSAGES as u64,
        });
    }
    let count = u32::try_from(messages.len()).unwrap_or(u32::MAX);
    let mut total_bytes: u64 = 4;
    for msg in messages {
        let len = msg.as_ref().len() as u64;
        total_bytes = total_bytes.saturating_add(4).saturating_add(len);
        if total_bytes > u64::from(MAX_FRAME_PAYLOAD_LEN) {
            return Err(CodecError::PayloadTooLarge {
                length: total_bytes,
                limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
            });
        }
    }
    encode_u32_le(count, buf);
    for msg in messages {
        let slice = msg.as_ref();
        let len = u32::try_from(slice.len()).unwrap_or(u32::MAX);
        encode_u32_le(len, buf);
        buf.extend_from_slice(slice);
    }
    Ok(())
}

/// Decodes a multi-message batch payload zero-copy into `out`, clearing `out`
/// first while retaining its allocated capacity.
///
/// # Errors
/// Returns [`CodecError`] on count overflow, truncated slices, or trailing bytes.
pub fn decode_message_batch(mut payload: Bytes, out: &mut Vec<Bytes>) -> Result<(), CodecError> {
    out.clear();
    if payload.len() < 4 {
        return Err(CodecError::UnexpectedEof {
            needed: 4,
            available: payload.len(),
        });
    }
    let count = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    payload.advance(4);
    if count > MAX_PEER_BATCH_MESSAGES {
        return Err(CodecError::PayloadTooLarge {
            length: count as u64,
            limit: MAX_PEER_BATCH_MESSAGES as u64,
        });
    }
    let min_bytes = count.saturating_mul(4);
    if payload.len() < min_bytes {
        return Err(CodecError::UnexpectedEof {
            needed: min_bytes,
            available: payload.len(),
        });
    }
    out.reserve(count);
    for _ in 0..count {
        if payload.len() < 4 {
            return Err(CodecError::UnexpectedEof {
                needed: 4,
                available: payload.len(),
            });
        }
        let len = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
        payload.advance(4);
        if payload.len() < len {
            return Err(CodecError::UnexpectedEof {
                needed: len,
                available: payload.len(),
            });
        }
        out.push(payload.split_to(len));
    }
    if !payload.is_empty() {
        return Err(CodecError::TrailingData(payload.len()));
    }
    Ok(())
}
