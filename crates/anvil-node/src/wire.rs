use anvil_types::{
    CodecError, Entry, LogIndex, MAX_FRAME_PAYLOAD_LEN, MAX_PEER_BATCH_MESSAGES, NodeId, Term,
    decode_u32_le, decode_varint_u64, encode_u32_le, encode_varint_u64,
};
use bytes::{Buf, Bytes};

pub use anvil_raft::{
    ConfigReject, MembershipEvent, Message as PeerMessage, OutboundMessage as OutboundPeerMessage,
    PersistOp, PersistToken, RaftConfig, ReadIndexResult, ReceivedSnapshot, RecoveredState, Role,
    RoleChangeEvent, SnapshotChunkData, SnapshotRequest,
};

const TAG_PRE_VOTE_REQ: u8 = 1;
const TAG_PRE_VOTE_RESP: u8 = 2;
const TAG_REQ_VOTE_REQ: u8 = 3;
const TAG_REQ_VOTE_RESP: u8 = 4;
const TAG_APPEND_REQ: u8 = 5;
const TAG_APPEND_RESP: u8 = 6;
const TAG_HEARTBEAT_REQ: u8 = 7;
const TAG_HEARTBEAT_RESP: u8 = 8;
const TAG_TIMEOUT_NOW: u8 = 9;
const TAG_INSTALL_SNAPSHOT_REQ: u8 = 10;
const TAG_INSTALL_SNAPSHOT_RESP: u8 = 11;

/// Returns `true` when `message` carries bulk snapshot payload and belongs on
/// the bulk peer connection rather than the priority connection.
#[must_use]
pub const fn is_bulk_peer_message(message: &PeerMessage) -> bool {
    matches!(
        message,
        PeerMessage::InstallSnapshotRequest { .. } | PeerMessage::InstallSnapshotResponse { .. }
    )
}

/// Returns `true` when `message` is a periodic `HeartbeatRequest` (without an
/// attached `ReadIndex` context) that can be superseded by a newer heartbeat in
/// a full outbound queue.
#[must_use]
pub const fn is_supersedable_heartbeat(message: &PeerMessage) -> bool {
    matches!(
        message,
        PeerMessage::HeartbeatRequest {
            read_context: None,
            ..
        }
    )
}

fn encode_opt_bytes(opt: Option<&Bytes>, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    match opt {
        None => buf.push(0),
        Some(bytes) => {
            let len_u64 = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if len_u64 > u64::from(MAX_FRAME_PAYLOAD_LEN) {
                return Err(CodecError::PayloadTooLarge {
                    length: len_u64,
                    limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
                });
            }
            buf.push(1);
            let len = u32::try_from(len_u64).unwrap_or(u32::MAX);
            encode_u32_le(len, buf);
            buf.extend_from_slice(bytes);
        }
    }
    Ok(())
}

fn decode_opt_bytes(buf: &mut Bytes) -> Result<Option<Bytes>, CodecError> {
    if buf.is_empty() {
        return Err(CodecError::UnexpectedEof {
            needed: 1,
            available: 0,
        });
    }
    let tag = buf[0];
    buf.advance(1);
    match tag {
        0 => Ok(None),
        1 => Ok(Some(decode_len_bytes(buf)?)),
        other => Err(CodecError::UnknownEntryKind(other)),
    }
}

fn encode_len_bytes(bytes: &Bytes, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    let len_u64 = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if len_u64 > u64::from(MAX_FRAME_PAYLOAD_LEN) {
        return Err(CodecError::PayloadTooLarge {
            length: len_u64,
            limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
        });
    }
    let len = u32::try_from(len_u64).unwrap_or(u32::MAX);
    encode_u32_le(len, buf);
    buf.extend_from_slice(bytes);
    Ok(())
}

fn decode_len_bytes(buf: &mut Bytes) -> Result<Bytes, CodecError> {
    if buf.len() < 4 {
        return Err(CodecError::UnexpectedEof {
            needed: 4,
            available: buf.len(),
        });
    }
    let len_u32 = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if len_u32 > MAX_FRAME_PAYLOAD_LEN {
        return Err(CodecError::PayloadTooLarge {
            length: u64::from(len_u32),
            limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
        });
    }
    let len = len_u32 as usize;
    buf.advance(4);
    if buf.len() < len {
        return Err(CodecError::UnexpectedEof {
            needed: len,
            available: buf.len(),
        });
    }
    Ok(buf.split_to(len))
}

fn decode_varint_from_bytes(buf: &mut Bytes) -> Result<u64, CodecError> {
    let mut slice: &[u8] = buf;
    let before = slice.len();
    let value = decode_varint_u64(&mut slice)?;
    let consumed = before - slice.len();
    buf.advance(consumed);
    Ok(value)
}

fn decode_node_id_from_bytes(buf: &mut Bytes) -> Result<NodeId, CodecError> {
    let raw = decode_varint_from_bytes(buf)?;
    NodeId::new(raw).ok_or(CodecError::ZeroNodeId)
}

fn decode_u32_from_bytes(buf: &mut Bytes) -> Result<u32, CodecError> {
    let mut slice: &[u8] = buf;
    let value = decode_u32_le(&mut slice)?;
    buf.advance(4);
    Ok(value)
}

fn decode_u64_from_bytes(buf: &mut Bytes) -> Result<u64, CodecError> {
    let slice: &[u8] = buf;
    if slice.len() < 8 {
        return Err(CodecError::UnexpectedEof {
            needed: 8,
            available: slice.len(),
        });
    }
    let value = u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]);
    buf.advance(8);
    Ok(value)
}

/// Encodes one [`PeerMessage`] into `buf`.
///
/// # Errors
/// Returns [`CodecError::PayloadTooLarge`] when an entry batch or embedded
/// slice exceeds the protocol bounds.
pub fn encode_peer_message(message: &PeerMessage, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    match message {
        PeerMessage::PreVoteRequest { .. }
        | PeerMessage::PreVoteResponse { .. }
        | PeerMessage::RequestVoteRequest { .. }
        | PeerMessage::RequestVoteResponse { .. }
        | PeerMessage::TimeoutNow { .. } => {
            encode_election_message(message, buf);
            Ok(())
        }
        PeerMessage::AppendEntriesRequest { .. }
        | PeerMessage::AppendEntriesResponse { .. }
        | PeerMessage::HeartbeatRequest { .. }
        | PeerMessage::HeartbeatResponse { .. } => encode_replication_message(message, buf),
        PeerMessage::InstallSnapshotRequest { .. }
        | PeerMessage::InstallSnapshotResponse { .. } => encode_snapshot_message(message, buf),
    }
}

fn encode_election_message(message: &PeerMessage, buf: &mut Vec<u8>) {
    match message {
        PeerMessage::PreVoteRequest {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            buf.push(TAG_PRE_VOTE_REQ);
            term.encode(buf);
            candidate_id.encode(buf);
            last_log_index.encode(buf);
            last_log_term.encode(buf);
        }
        PeerMessage::PreVoteResponse {
            term,
            vote_granted,
            from,
        } => {
            buf.push(TAG_PRE_VOTE_RESP);
            term.encode(buf);
            buf.push(u8::from(*vote_granted));
            from.encode(buf);
        }
        PeerMessage::RequestVoteRequest {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            buf.push(TAG_REQ_VOTE_REQ);
            term.encode(buf);
            candidate_id.encode(buf);
            last_log_index.encode(buf);
            last_log_term.encode(buf);
        }
        PeerMessage::RequestVoteResponse {
            term,
            vote_granted,
            from,
        } => {
            buf.push(TAG_REQ_VOTE_RESP);
            term.encode(buf);
            buf.push(u8::from(*vote_granted));
            from.encode(buf);
        }
        PeerMessage::TimeoutNow { term, leader_id } => {
            buf.push(TAG_TIMEOUT_NOW);
            term.encode(buf);
            leader_id.encode(buf);
        }
        _ => unreachable!(),
    }
}

fn encode_replication_message(message: &PeerMessage, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    match message {
        PeerMessage::AppendEntriesRequest {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } => {
            if entries.len() > MAX_PEER_BATCH_MESSAGES {
                return Err(CodecError::PayloadTooLarge {
                    length: entries.len() as u64,
                    limit: MAX_PEER_BATCH_MESSAGES as u64,
                });
            }
            buf.push(TAG_APPEND_REQ);
            term.encode(buf);
            leader_id.encode(buf);
            prev_log_index.encode(buf);
            prev_log_term.encode(buf);
            leader_commit.encode(buf);
            encode_varint_u64(entries.len() as u64, buf);
            for entry in entries {
                entry.encode(buf)?;
            }
        }
        PeerMessage::AppendEntriesResponse {
            term,
            success,
            match_index,
            conflict_term,
            conflict_index,
            from,
        } => {
            buf.push(TAG_APPEND_RESP);
            term.encode(buf);
            buf.push(u8::from(*success));
            match_index.encode(buf);
            match conflict_term {
                None => buf.push(0),
                Some(ct) => {
                    buf.push(1);
                    ct.encode(buf);
                }
            }
            match conflict_index {
                None => buf.push(0),
                Some(ci) => {
                    buf.push(1);
                    ci.encode(buf);
                }
            }
            from.encode(buf);
        }
        PeerMessage::HeartbeatRequest {
            term,
            leader_id,
            commit_index,
            read_context,
        } => {
            buf.push(TAG_HEARTBEAT_REQ);
            term.encode(buf);
            leader_id.encode(buf);
            commit_index.encode(buf);
            encode_opt_bytes(read_context.as_ref(), buf)?;
        }
        PeerMessage::HeartbeatResponse {
            term,
            from,
            read_context,
        } => {
            buf.push(TAG_HEARTBEAT_RESP);
            term.encode(buf);
            from.encode(buf);
            encode_opt_bytes(read_context.as_ref(), buf)?;
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn encode_snapshot_message(message: &PeerMessage, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    match message {
        PeerMessage::InstallSnapshotRequest {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            chunk_index,
            total_chunks,
            chunk,
            chunk_crc,
            snapshot_digest,
            snapshot_bytes,
        } => {
            buf.push(TAG_INSTALL_SNAPSHOT_REQ);
            term.encode(buf);
            leader_id.encode(buf);
            last_included_index.encode(buf);
            last_included_term.encode(buf);
            encode_u32_le(*chunk_index, buf);
            encode_u32_le(*total_chunks, buf);
            encode_u32_le(*chunk_crc, buf);
            buf.extend_from_slice(snapshot_digest);
            buf.extend_from_slice(&snapshot_bytes.to_le_bytes());
            encode_len_bytes(chunk, buf)?;
        }
        PeerMessage::InstallSnapshotResponse {
            term,
            success,
            match_index,
            next_chunk,
            from,
        } => {
            buf.push(TAG_INSTALL_SNAPSHOT_RESP);
            term.encode(buf);
            buf.push(u8::from(*success));
            match_index.encode(buf);
            encode_u32_le(*next_chunk, buf);
            from.encode(buf);
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn decode_bool_from_bytes(buf: &mut Bytes) -> Result<bool, CodecError> {
    if buf.is_empty() {
        return Err(CodecError::UnexpectedEof {
            needed: 1,
            available: 0,
        });
    }
    let byte = buf[0];
    buf.advance(1);
    match byte {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(CodecError::UnknownEntryKind(other)),
    }
}

/// Decodes one [`PeerMessage`] zero-copy from `buf`, rejecting trailing bytes.
///
/// # Errors
/// Returns [`CodecError`] on malformed, truncated, or oversized payloads.
#[allow(clippy::too_many_lines)]
pub fn decode_peer_message(buf: &mut Bytes) -> Result<PeerMessage, CodecError> {
    if buf.is_empty() {
        return Err(CodecError::UnexpectedEof {
            needed: 1,
            available: 0,
        });
    }
    let tag = buf[0];
    buf.advance(1);
    let message = match tag {
        TAG_PRE_VOTE_REQ => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let candidate_id = decode_node_id_from_bytes(buf)?;
            let last_log_index = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let last_log_term = Term::from_raw(decode_varint_from_bytes(buf)?);
            PeerMessage::PreVoteRequest {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            }
        }
        TAG_PRE_VOTE_RESP => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let vote_granted = decode_bool_from_bytes(buf)?;
            let from = decode_node_id_from_bytes(buf)?;
            PeerMessage::PreVoteResponse {
                term,
                vote_granted,
                from,
            }
        }
        TAG_REQ_VOTE_REQ => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let candidate_id = decode_node_id_from_bytes(buf)?;
            let last_log_index = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let last_log_term = Term::from_raw(decode_varint_from_bytes(buf)?);
            PeerMessage::RequestVoteRequest {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            }
        }
        TAG_REQ_VOTE_RESP => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let vote_granted = decode_bool_from_bytes(buf)?;
            let from = decode_node_id_from_bytes(buf)?;
            PeerMessage::RequestVoteResponse {
                term,
                vote_granted,
                from,
            }
        }
        TAG_APPEND_REQ => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let leader_id = decode_node_id_from_bytes(buf)?;
            let prev_log_index = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let prev_log_term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let leader_commit = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let count_raw = decode_varint_from_bytes(buf)?;
            let count = usize::try_from(count_raw).map_err(|_| CodecError::PayloadTooLarge {
                length: count_raw,
                limit: MAX_PEER_BATCH_MESSAGES as u64,
            })?;
            if count > MAX_PEER_BATCH_MESSAGES {
                return Err(CodecError::PayloadTooLarge {
                    length: count_raw,
                    limit: MAX_PEER_BATCH_MESSAGES as u64,
                });
            }
            // Each encoded Entry carries at least a 16-byte frame header.
            let min_needed = count.saturating_mul(anvil_types::FrameHeader::HEADER_LEN);
            if buf.len() < min_needed {
                return Err(CodecError::UnexpectedEof {
                    needed: min_needed,
                    available: buf.len(),
                });
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(Entry::decode_from_bytes(buf)?);
            }
            PeerMessage::AppendEntriesRequest {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            }
        }
        TAG_APPEND_RESP => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let success = decode_bool_from_bytes(buf)?;
            let match_index = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let conflict_term = if decode_bool_from_bytes(buf)? {
                Some(Term::from_raw(decode_varint_from_bytes(buf)?))
            } else {
                None
            };
            let conflict_index = if decode_bool_from_bytes(buf)? {
                Some(LogIndex::from_raw(decode_varint_from_bytes(buf)?))
            } else {
                None
            };
            let from = decode_node_id_from_bytes(buf)?;
            PeerMessage::AppendEntriesResponse {
                term,
                success,
                match_index,
                conflict_term,
                conflict_index,
                from,
            }
        }
        TAG_HEARTBEAT_REQ => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let leader_id = decode_node_id_from_bytes(buf)?;
            let commit_index = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let read_context = decode_opt_bytes(buf)?;
            PeerMessage::HeartbeatRequest {
                term,
                leader_id,
                commit_index,
                read_context,
            }
        }
        TAG_HEARTBEAT_RESP => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let from = decode_node_id_from_bytes(buf)?;
            let read_context = decode_opt_bytes(buf)?;
            PeerMessage::HeartbeatResponse {
                term,
                from,
                read_context,
            }
        }
        TAG_TIMEOUT_NOW => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let leader_id = decode_node_id_from_bytes(buf)?;
            PeerMessage::TimeoutNow { term, leader_id }
        }
        TAG_INSTALL_SNAPSHOT_REQ => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let leader_id = decode_node_id_from_bytes(buf)?;
            let last_included_index = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let last_included_term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let chunk_index = decode_u32_from_bytes(buf)?;
            let total_chunks = decode_u32_from_bytes(buf)?;
            let chunk_crc = decode_u32_from_bytes(buf)?;
            if buf.len() < 32 {
                return Err(CodecError::UnexpectedEof {
                    needed: 32,
                    available: buf.len(),
                });
            }
            let mut snapshot_digest = [0u8; 32];
            snapshot_digest.copy_from_slice(&buf[..32]);
            buf.advance(32);
            let snapshot_bytes = decode_u64_from_bytes(buf)?;
            let chunk = decode_len_bytes(buf)?;
            PeerMessage::InstallSnapshotRequest {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                chunk_index,
                total_chunks,
                chunk,
                chunk_crc,
                snapshot_digest,
                snapshot_bytes,
            }
        }
        TAG_INSTALL_SNAPSHOT_RESP => {
            let term = Term::from_raw(decode_varint_from_bytes(buf)?);
            let success = decode_bool_from_bytes(buf)?;
            let match_index = LogIndex::from_raw(decode_varint_from_bytes(buf)?);
            let next_chunk = decode_u32_from_bytes(buf)?;
            let from = decode_node_id_from_bytes(buf)?;
            PeerMessage::InstallSnapshotResponse {
                term,
                success,
                match_index,
                next_chunk,
                from,
            }
        }
        other => return Err(CodecError::UnknownEntryKind(other)),
    };

    if !buf.is_empty() {
        return Err(CodecError::TrailingData(buf.len()));
    }
    Ok(message)
}
