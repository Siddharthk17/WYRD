use crate::NodeConfig;
use crate::runtime::ConsensusInput;
use crate::wire::{
    OutboundPeerMessage, PersistOp, PersistToken, RaftConfig, RecoveredState, SnapshotChunkData,
    decode_peer_message, encode_peer_message,
};
use anvil_kv::{KvConfig, SnapshotPolicy};
use anvil_types::{
    ClusterId, CodecError, Entry, Frame, FrameType, LogIndex, MAX_FRAME_PAYLOAD_LEN,
    MAX_PEER_BATCH_MESSAGES, MembershipSnapshot, NodeId, Term, decode_u32_le, encode_u32_le,
    encode_varint_u64,
};
use bytes::{Buf, Bytes};
use std::collections::BTreeSet;

/// Magic bytes for recorded consensus input streams (`"ANVR"`).
pub const RECORD_MAGIC: [u8; 4] = *b"ANVR";

/// Format version for recorded consensus input streams.
pub const RECORD_VERSION_1: u16 = 1;

const MAX_RECOVERED_ENTRIES: usize = 1_048_576;
const MAX_SNAPSHOT_CHUNKS_RECORD: usize = 65_536;

/// Initial constructor parameters captured once at the start of `--record-inputs`.
#[derive(Debug, Clone)]
pub struct RecordedInit {
    /// Raft consensus configuration.
    pub raft_config: RaftConfig,
    /// Node state machine and snapshot configuration.
    pub node_config: NodeConfig,
    /// Recovered durable consensus state at node start.
    pub recovered: RecoveredState,
    /// Exact 32-byte RNG seed supplied to `ConsensusNode`.
    pub rng_seed: [u8; 32],
}

/// One recorded `ConsensusNode::step` invocation and its expected outputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedStep {
    /// Input fed into `ConsensusNode::step`.
    pub input: ConsensusInput,
    /// Exact outbound peer messages produced by that step.
    pub expected_messages: Vec<OutboundPeerMessage>,
    /// Exact storage persistence operations produced by that step.
    pub expected_persist_ops: Vec<PersistOp>,
}

const INPUT_TICK: u8 = 1;
const INPUT_RECV: u8 = 2;
const INPUT_PROPOSE: u8 = 3;
const INPUT_PROPOSE_CONFIG: u8 = 4;
const INPUT_PROPOSE_PROMOTE: u8 = 5;
const INPUT_READ_INDEX: u8 = 6;
const INPUT_PERSISTED: u8 = 7;
const INPUT_APPLIED: u8 = 8;
const INPUT_COMPACT_LOG: u8 = 9;
const INPUT_TRANSFER_LEADER: u8 = 10;
const INPUT_RESTORE_MEMBERSHIP: u8 = 11;
const INPUT_SET_NEEDS_REPAIR: u8 = 12;
const INPUT_CLEAR_NEEDS_REPAIR: u8 = 13;
const INPUT_SNAPSHOT_READY: u8 = 14;

const PERSIST_HARD_STATE: u8 = 1;
const PERSIST_APPEND: u8 = 2;
const PERSIST_TRUNCATE_APPEND: u8 = 3;

impl RecordedInit {
    /// Encodes the stream header (`RECORD_MAGIC`, version, configs, recovery
    /// state, and RNG seed) as a CRC32C-framed record.
    ///
    /// # Errors
    /// Returns [`CodecError`] when bounded payload limits are exceeded.
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let mut body = Vec::new();
        body.extend_from_slice(&RECORD_MAGIC);
        body.extend_from_slice(&RECORD_VERSION_1.to_le_bytes());
        self.raft_config.node_id.encode(&mut body);
        self.raft_config.cluster_id.encode(&mut body);
        encode_node_set(&self.raft_config.peers, &mut body);
        encode_node_set(&self.raft_config.learners, &mut body);
        encode_varint_u64(self.raft_config.election_timeout_ticks, &mut body);
        encode_varint_u64(self.raft_config.heartbeat_interval_ticks, &mut body);
        encode_varint_u64(self.raft_config.max_inflight_messages as u64, &mut body);
        encode_varint_u64(self.raft_config.max_bytes_per_message as u64, &mut body);
        body.push(u8::from(self.raft_config.pre_vote_enabled));
        body.push(u8::from(self.raft_config.check_quorum));

        encode_varint_u64(self.node_config.kv.max_key_bytes as u64, &mut body);
        encode_varint_u64(self.node_config.kv.max_value_bytes as u64, &mut body);
        encode_varint_u64(self.node_config.kv.session_idle_ticks, &mut body);
        encode_varint_u64(self.node_config.kv.max_sessions as u64, &mut body);
        encode_varint_u64(
            self.node_config.kv.max_responses_per_session as u64,
            &mut body,
        );
        encode_varint_u64(
            self.node_config.snapshot_policy.max_entries_since_snapshot,
            &mut body,
        );
        encode_varint_u64(
            self.node_config.snapshot_policy.max_bytes_since_snapshot,
            &mut body,
        );
        encode_varint_u64(self.node_config.snapshot_policy.retain_entries, &mut body);
        encode_varint_u64(
            self.node_config.snapshot_policy.chunk_bytes as u64,
            &mut body,
        );
        body.push(u8::from(self.node_config.lease_enabled));
        encode_varint_u64(self.node_config.lease_ticks, &mut body);
        encode_varint_u64(self.node_config.drift_bound_ticks, &mut body);
        body.push(u8::from(self.node_config.skip_read_confirmation));
        encode_varint_u64(self.node_config.max_pending_reads as u64, &mut body);

        self.recovered.current_term.encode(&mut body);
        encode_opt_node(self.recovered.voted_for, &mut body);
        self.recovered.commit_index.encode(&mut body);
        if self.recovered.entries.len() > MAX_RECOVERED_ENTRIES {
            return Err(CodecError::PayloadTooLarge {
                length: self.recovered.entries.len() as u64,
                limit: MAX_RECOVERED_ENTRIES as u64,
            });
        }
        encode_varint_u64(self.recovered.entries.len() as u64, &mut body);
        for entry in &self.recovered.entries {
            entry.encode(&mut body)?;
        }
        body.extend_from_slice(&self.rng_seed);

        Frame::encode(FrameType::Message, &body, out)
    }

    /// Decodes a [`RecordedInit`] from a framed byte stream, advancing `buf`.
    ///
    /// # Errors
    /// Returns [`CodecError`] on truncated, corrupt, or invalid records.
    pub fn decode_from_bytes(buf: &mut Bytes) -> Result<Self, CodecError> {
        let frame = Frame::decode_from_bytes(buf)?;
        let mut cursor = frame.payload;
        decode_record_header(&mut cursor)?;
        let raft_config = decode_raft_config(&mut cursor)?;
        let node_config = decode_node_config(&mut cursor)?;
        let recovered = decode_recovered_state(&mut cursor)?;
        if cursor.len() < 32 {
            return Err(CodecError::UnexpectedEof {
                needed: 32,
                available: cursor.len(),
            });
        }
        let mut rng_seed = [0u8; 32];
        rng_seed.copy_from_slice(&cursor[..32]);
        cursor.advance(32);
        if !cursor.is_empty() {
            return Err(CodecError::TrailingData(cursor.len()));
        }

        Ok(Self {
            raft_config,
            node_config,
            recovered,
            rng_seed,
        })
    }
}

fn decode_record_header(cursor: &mut Bytes) -> Result<(), CodecError> {
    if cursor.len() < 6 {
        return Err(CodecError::UnexpectedEof {
            needed: 6,
            available: cursor.len(),
        });
    }
    let magic = [cursor[0], cursor[1], cursor[2], cursor[3]];
    if magic != RECORD_MAGIC {
        return Err(CodecError::InvalidMagic {
            expected: RECORD_MAGIC,
            found: magic,
        });
    }
    let version = u16::from_le_bytes([cursor[4], cursor[5]]);
    if version != RECORD_VERSION_1 {
        return Err(CodecError::UnsupportedVersion(version));
    }
    cursor.advance(6);
    Ok(())
}

fn decode_raft_config(cursor: &mut Bytes) -> Result<RaftConfig, CodecError> {
    Ok(RaftConfig {
        node_id: decode_node(cursor)?,
        cluster_id: ClusterId::from_raw(decode_varint(cursor)?),
        peers: decode_node_set(cursor)?,
        learners: decode_node_set(cursor)?,
        election_timeout_ticks: decode_varint(cursor)?,
        heartbeat_interval_ticks: decode_varint(cursor)?,
        max_inflight_messages: decode_usize_bounded(cursor, MAX_RECOVERED_ENTRIES)?,
        max_bytes_per_message: decode_usize_bounded(cursor, usize::MAX)?,
        pre_vote_enabled: decode_bool(cursor)?,
        check_quorum: decode_bool(cursor)?,
    })
}

fn decode_node_config(cursor: &mut Bytes) -> Result<NodeConfig, CodecError> {
    let kv = KvConfig {
        max_key_bytes: decode_usize_bounded(cursor, usize::MAX)?,
        max_value_bytes: decode_usize_bounded(cursor, usize::MAX)?,
        session_idle_ticks: decode_varint(cursor)?,
        max_sessions: decode_usize_bounded(cursor, usize::MAX)?,
        max_responses_per_session: decode_usize_bounded(cursor, usize::MAX)?,
    };
    let snapshot_policy = SnapshotPolicy {
        max_entries_since_snapshot: decode_varint(cursor)?,
        max_bytes_since_snapshot: decode_varint(cursor)?,
        retain_entries: decode_varint(cursor)?,
        chunk_bytes: decode_usize_bounded(cursor, usize::MAX)?,
    };
    Ok(NodeConfig {
        kv,
        snapshot_policy,
        lease_enabled: decode_bool(cursor)?,
        lease_ticks: decode_varint(cursor)?,
        drift_bound_ticks: decode_varint(cursor)?,
        skip_read_confirmation: decode_bool(cursor)?,
        max_pending_reads: decode_usize_bounded(cursor, usize::MAX)?,
    })
}

fn decode_recovered_state(cursor: &mut Bytes) -> Result<RecoveredState, CodecError> {
    let current_term = Term::from_raw(decode_varint(cursor)?);
    let voted_for = decode_opt_node(cursor)?;
    let commit_index = LogIndex::from_raw(decode_varint(cursor)?);
    let entry_count = decode_usize_bounded(cursor, MAX_RECOVERED_ENTRIES)?;
    let min_entry_bytes = entry_count.saturating_mul(anvil_types::FrameHeader::HEADER_LEN);
    if cursor.len() < min_entry_bytes {
        return Err(CodecError::UnexpectedEof {
            needed: min_entry_bytes,
            available: cursor.len(),
        });
    }
    let mut entries = Vec::with_capacity(entry_count);
    for _ in 0..entry_count {
        entries.push(Entry::decode_from_bytes(cursor)?);
    }
    Ok(RecoveredState {
        current_term,
        voted_for,
        commit_index,
        entries,
    })
}

impl RecordedStep {
    /// Encodes one recorded step into a CRC32C-framed record.
    ///
    /// # Errors
    /// Returns [`CodecError`] when bounded payload limits are exceeded.
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let mut body = Vec::new();
        encode_input(&self.input, &mut body)?;
        if self.expected_messages.len() > MAX_PEER_BATCH_MESSAGES {
            return Err(CodecError::PayloadTooLarge {
                length: self.expected_messages.len() as u64,
                limit: MAX_PEER_BATCH_MESSAGES as u64,
            });
        }
        encode_varint_u64(self.expected_messages.len() as u64, &mut body);
        for msg in &self.expected_messages {
            msg.to.encode(&mut body);
            let mut msg_bytes = Vec::new();
            encode_peer_message(&msg.message, &mut msg_bytes)?;
            encode_bytes_slice(&msg_bytes, &mut body)?;
        }
        if self.expected_persist_ops.len() > MAX_PEER_BATCH_MESSAGES {
            return Err(CodecError::PayloadTooLarge {
                length: self.expected_persist_ops.len() as u64,
                limit: MAX_PEER_BATCH_MESSAGES as u64,
            });
        }
        encode_varint_u64(self.expected_persist_ops.len() as u64, &mut body);
        for op in &self.expected_persist_ops {
            encode_persist_op(op, &mut body)?;
        }
        Frame::encode(FrameType::Message, &body, out)
    }

    /// Decodes one [`RecordedStep`] from a framed byte stream, advancing `buf`.
    ///
    /// # Errors
    /// Returns [`CodecError`] on truncated, corrupt, or invalid records.
    pub fn decode_from_bytes(buf: &mut Bytes) -> Result<Self, CodecError> {
        let frame = Frame::decode_from_bytes(buf)?;
        let mut cursor = frame.payload;
        let input = decode_input(&mut cursor)?;
        let msg_count = decode_usize_bounded(&mut cursor, MAX_PEER_BATCH_MESSAGES)?;
        let mut expected_messages = Vec::with_capacity(msg_count);
        for _ in 0..msg_count {
            let to = decode_node(&mut cursor)?;
            let mut msg_bytes = decode_bytes_slice(&mut cursor)?;
            let message = decode_peer_message(&mut msg_bytes)?;
            expected_messages.push(OutboundPeerMessage { to, message });
        }
        let op_count = decode_usize_bounded(&mut cursor, MAX_PEER_BATCH_MESSAGES)?;
        let mut expected_persist_ops = Vec::with_capacity(op_count);
        for _ in 0..op_count {
            expected_persist_ops.push(decode_persist_op(&mut cursor)?);
        }
        if !cursor.is_empty() {
            return Err(CodecError::TrailingData(cursor.len()));
        }
        Ok(Self {
            input,
            expected_messages,
            expected_persist_ops,
        })
    }
}

fn encode_input(input: &ConsensusInput, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    match input {
        ConsensusInput::Tick => buf.push(INPUT_TICK),
        ConsensusInput::Recv {
            from,
            cluster_id,
            message,
        } => {
            buf.push(INPUT_RECV);
            from.encode(buf);
            cluster_id.encode(buf);
            let mut msg_buf = Vec::new();
            encode_peer_message(message, &mut msg_buf)?;
            encode_bytes_slice(&msg_buf, buf)?;
        }
        ConsensusInput::Propose { payload } => {
            buf.push(INPUT_PROPOSE);
            encode_bytes_slice(payload, buf)?;
        }
        ConsensusInput::ProposeConfig { voters, learners } => {
            buf.push(INPUT_PROPOSE_CONFIG);
            encode_node_vec(voters, buf);
            encode_node_vec(learners, buf);
        }
        ConsensusInput::ProposePromote { target } => {
            buf.push(INPUT_PROPOSE_PROMOTE);
            target.encode(buf);
        }
        ConsensusInput::ReadIndex { context } => {
            buf.push(INPUT_READ_INDEX);
            encode_bytes_slice(context, buf)?;
        }
        ConsensusInput::Persisted { token } => {
            buf.push(INPUT_PERSISTED);
            encode_varint_u64(token.0, buf);
        }
        ConsensusInput::Applied { index } => {
            buf.push(INPUT_APPLIED);
            index.encode(buf);
        }
        ConsensusInput::CompactLog { up_to } => {
            buf.push(INPUT_COMPACT_LOG);
            up_to.encode(buf);
        }
        ConsensusInput::TransferLeader { to } => {
            buf.push(INPUT_TRANSFER_LEADER);
            to.encode(buf);
        }
        ConsensusInput::RestoreMembership { base, membership } => {
            buf.push(INPUT_RESTORE_MEMBERSHIP);
            base.encode(buf);
            let mut m_buf = Vec::new();
            membership.encode(&mut m_buf);
            encode_bytes_slice(&m_buf, buf)?;
        }
        ConsensusInput::SetNeedsRepair { from_index } => {
            buf.push(INPUT_SET_NEEDS_REPAIR);
            from_index.encode(buf);
        }
        ConsensusInput::ClearNeedsRepair => buf.push(INPUT_CLEAR_NEEDS_REPAIR),
        ConsensusInput::SnapshotReady {
            last_included_index,
            last_included_term,
            snapshot_bytes,
            snapshot_digest,
            chunks,
        } => {
            if chunks.len() > MAX_SNAPSHOT_CHUNKS_RECORD {
                return Err(CodecError::PayloadTooLarge {
                    length: chunks.len() as u64,
                    limit: MAX_SNAPSHOT_CHUNKS_RECORD as u64,
                });
            }
            buf.push(INPUT_SNAPSHOT_READY);
            last_included_index.encode(buf);
            last_included_term.encode(buf);
            encode_varint_u64(*snapshot_bytes, buf);
            buf.extend_from_slice(snapshot_digest);
            encode_varint_u64(chunks.len() as u64, buf);
            for chunk in chunks {
                encode_u32_le(chunk.chunk_crc, buf);
                encode_bytes_slice(&chunk.chunk, buf)?;
            }
        }
    }
    Ok(())
}

fn decode_input(cursor: &mut Bytes) -> Result<ConsensusInput, CodecError> {
    if cursor.is_empty() {
        return Err(CodecError::UnexpectedEof {
            needed: 1,
            available: 0,
        });
    }
    let tag = cursor[0];
    cursor.advance(1);
    match tag {
        INPUT_TICK => Ok(ConsensusInput::Tick),
        INPUT_RECV => {
            let from = decode_node(cursor)?;
            let cluster_id = ClusterId::from_raw(decode_varint(cursor)?);
            let mut msg_bytes = decode_bytes_slice(cursor)?;
            let message = decode_peer_message(&mut msg_bytes)?;
            Ok(ConsensusInput::Recv {
                from,
                cluster_id,
                message,
            })
        }
        INPUT_PROPOSE => Ok(ConsensusInput::Propose {
            payload: decode_bytes_slice(cursor)?,
        }),
        INPUT_PROPOSE_CONFIG => Ok(ConsensusInput::ProposeConfig {
            voters: decode_node_vec(cursor)?,
            learners: decode_node_vec(cursor)?,
        }),
        INPUT_PROPOSE_PROMOTE => Ok(ConsensusInput::ProposePromote {
            target: decode_node(cursor)?,
        }),
        INPUT_READ_INDEX => Ok(ConsensusInput::ReadIndex {
            context: decode_bytes_slice(cursor)?,
        }),
        INPUT_PERSISTED => Ok(ConsensusInput::Persisted {
            token: PersistToken(decode_varint(cursor)?),
        }),
        INPUT_APPLIED => Ok(ConsensusInput::Applied {
            index: LogIndex::from_raw(decode_varint(cursor)?),
        }),
        INPUT_COMPACT_LOG => Ok(ConsensusInput::CompactLog {
            up_to: LogIndex::from_raw(decode_varint(cursor)?),
        }),
        INPUT_TRANSFER_LEADER => Ok(ConsensusInput::TransferLeader {
            to: decode_node(cursor)?,
        }),
        INPUT_RESTORE_MEMBERSHIP => {
            let base = LogIndex::from_raw(decode_varint(cursor)?);
            let m_bytes = decode_bytes_slice(cursor)?;
            let mut slice: &[u8] = &m_bytes;
            let membership =
                MembershipSnapshot::decode(&mut slice).map_err(|_| CodecError::UnexpectedEof {
                    needed: 1,
                    available: 0,
                })?;
            Ok(ConsensusInput::RestoreMembership { base, membership })
        }
        INPUT_SET_NEEDS_REPAIR => Ok(ConsensusInput::SetNeedsRepair {
            from_index: LogIndex::from_raw(decode_varint(cursor)?),
        }),
        INPUT_CLEAR_NEEDS_REPAIR => Ok(ConsensusInput::ClearNeedsRepair),
        INPUT_SNAPSHOT_READY => {
            let last_included_index = LogIndex::from_raw(decode_varint(cursor)?);
            let last_included_term = Term::from_raw(decode_varint(cursor)?);
            let snapshot_bytes = decode_varint(cursor)?;
            if cursor.len() < 32 {
                return Err(CodecError::UnexpectedEof {
                    needed: 32,
                    available: cursor.len(),
                });
            }
            let mut snapshot_digest = [0u8; 32];
            snapshot_digest.copy_from_slice(&cursor[..32]);
            cursor.advance(32);
            let chunk_count = decode_usize_bounded(cursor, MAX_SNAPSHOT_CHUNKS_RECORD)?;
            let mut chunks = Vec::with_capacity(chunk_count);
            for _ in 0..chunk_count {
                let mut crc_slice: &[u8] = cursor;
                let chunk_crc = decode_u32_le(&mut crc_slice)?;
                cursor.advance(4);
                let chunk = decode_bytes_slice(cursor)?;
                chunks.push(SnapshotChunkData { chunk, chunk_crc });
            }
            Ok(ConsensusInput::SnapshotReady {
                last_included_index,
                last_included_term,
                snapshot_bytes,
                snapshot_digest,
                chunks,
            })
        }
        other => Err(CodecError::UnknownEntryKind(other)),
    }
}

fn encode_persist_op(op: &PersistOp, buf: &mut Vec<u8>) -> Result<(), CodecError> {
    match op {
        PersistOp::HardState { term, vote, token } => {
            buf.push(PERSIST_HARD_STATE);
            term.encode(buf);
            encode_opt_node(*vote, buf);
            encode_varint_u64(token.0, buf);
        }
        PersistOp::AppendEntries {
            prev_index,
            entries,
            token,
        } => {
            buf.push(PERSIST_APPEND);
            prev_index.encode(buf);
            encode_varint_u64(token.0, buf);
            encode_varint_u64(entries.len() as u64, buf);
            for entry in entries {
                entry.encode(buf)?;
            }
        }
        PersistOp::TruncateAndAppend {
            from_index,
            entries,
            token,
        } => {
            buf.push(PERSIST_TRUNCATE_APPEND);
            from_index.encode(buf);
            encode_varint_u64(token.0, buf);
            encode_varint_u64(entries.len() as u64, buf);
            for entry in entries {
                entry.encode(buf)?;
            }
        }
    }
    Ok(())
}

fn decode_persist_op(cursor: &mut Bytes) -> Result<PersistOp, CodecError> {
    if cursor.is_empty() {
        return Err(CodecError::UnexpectedEof {
            needed: 1,
            available: 0,
        });
    }
    let tag = cursor[0];
    cursor.advance(1);
    match tag {
        PERSIST_HARD_STATE => {
            let term = Term::from_raw(decode_varint(cursor)?);
            let vote = decode_opt_node(cursor)?;
            let token = PersistToken(decode_varint(cursor)?);
            Ok(PersistOp::HardState { term, vote, token })
        }
        PERSIST_APPEND => {
            let prev_index = LogIndex::from_raw(decode_varint(cursor)?);
            let token = PersistToken(decode_varint(cursor)?);
            let count = decode_usize_bounded(cursor, MAX_PEER_BATCH_MESSAGES)?;
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(Entry::decode_from_bytes(cursor)?);
            }
            Ok(PersistOp::AppendEntries {
                prev_index,
                entries,
                token,
            })
        }
        PERSIST_TRUNCATE_APPEND => {
            let from_index = LogIndex::from_raw(decode_varint(cursor)?);
            let token = PersistToken(decode_varint(cursor)?);
            let count = decode_usize_bounded(cursor, MAX_PEER_BATCH_MESSAGES)?;
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                entries.push(Entry::decode_from_bytes(cursor)?);
            }
            Ok(PersistOp::TruncateAndAppend {
                from_index,
                entries,
                token,
            })
        }
        other => Err(CodecError::UnknownEntryKind(other)),
    }
}

fn encode_node_set(set: &BTreeSet<NodeId>, buf: &mut Vec<u8>) {
    encode_varint_u64(set.len() as u64, buf);
    for id in set {
        id.encode(buf);
    }
}

fn encode_node_vec(vec: &[NodeId], buf: &mut Vec<u8>) {
    encode_varint_u64(vec.len() as u64, buf);
    for id in vec {
        id.encode(buf);
    }
}

fn decode_node_set(cursor: &mut Bytes) -> Result<BTreeSet<NodeId>, CodecError> {
    let count = decode_usize_bounded(cursor, 1024)?;
    let mut set = BTreeSet::new();
    for _ in 0..count {
        set.insert(decode_node(cursor)?);
    }
    Ok(set)
}

fn decode_node_vec(cursor: &mut Bytes) -> Result<Vec<NodeId>, CodecError> {
    let count = decode_usize_bounded(cursor, 1024)?;
    let mut vec = Vec::with_capacity(count);
    for _ in 0..count {
        vec.push(decode_node(cursor)?);
    }
    Ok(vec)
}

fn encode_opt_node(node: Option<NodeId>, buf: &mut Vec<u8>) {
    match node {
        None => buf.push(0),
        Some(id) => {
            buf.push(1);
            id.encode(buf);
        }
    }
}

fn decode_opt_node(cursor: &mut Bytes) -> Result<Option<NodeId>, CodecError> {
    if decode_bool(cursor)? {
        Ok(Some(decode_node(cursor)?))
    } else {
        Ok(None)
    }
}

fn encode_bytes_slice(bytes: &[u8], buf: &mut Vec<u8>) -> Result<(), CodecError> {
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

fn decode_bytes_slice(cursor: &mut Bytes) -> Result<Bytes, CodecError> {
    if cursor.len() < 4 {
        return Err(CodecError::UnexpectedEof {
            needed: 4,
            available: cursor.len(),
        });
    }
    let len_u32 = u32::from_le_bytes([cursor[0], cursor[1], cursor[2], cursor[3]]);
    if len_u32 > MAX_FRAME_PAYLOAD_LEN {
        return Err(CodecError::PayloadTooLarge {
            length: u64::from(len_u32),
            limit: u64::from(MAX_FRAME_PAYLOAD_LEN),
        });
    }
    let len = len_u32 as usize;
    cursor.advance(4);
    if cursor.len() < len {
        return Err(CodecError::UnexpectedEof {
            needed: len,
            available: cursor.len(),
        });
    }
    Ok(cursor.split_to(len))
}

fn decode_varint(cursor: &mut Bytes) -> Result<u64, CodecError> {
    let mut slice: &[u8] = cursor;
    let before = slice.len();
    let val = anvil_types::decode_varint_u64(&mut slice)?;
    cursor.advance(before - slice.len());
    Ok(val)
}

fn decode_node(cursor: &mut Bytes) -> Result<NodeId, CodecError> {
    let raw = decode_varint(cursor)?;
    NodeId::new(raw).ok_or(CodecError::ZeroNodeId)
}

fn decode_bool(cursor: &mut Bytes) -> Result<bool, CodecError> {
    if cursor.is_empty() {
        return Err(CodecError::UnexpectedEof {
            needed: 1,
            available: 0,
        });
    }
    let b = cursor[0];
    cursor.advance(1);
    match b {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(CodecError::UnknownEntryKind(other)),
    }
}

fn decode_usize_bounded(cursor: &mut Bytes, limit: usize) -> Result<usize, CodecError> {
    let raw = decode_varint(cursor)?;
    let val = usize::try_from(raw).map_err(|_| CodecError::PayloadTooLarge {
        length: raw,
        limit: limit as u64,
    })?;
    if val > limit {
        return Err(CodecError::PayloadTooLarge {
            length: raw,
            limit: limit as u64,
        });
    }
    Ok(val)
}
