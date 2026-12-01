use crate::wire::{
    MembershipEvent, OutboundPeerMessage, PeerMessage, PersistOp, PersistToken, RaftConfig,
    ReadIndexResult, ReceivedSnapshot, RecoveredState, Role, RoleChangeEvent, SnapshotChunkData,
    SnapshotRequest,
};
use crate::{NodeConfig, NodeRead, NodeWrite};
use anvil_kv::{KvCommand, KvResponse, KvStore};
use anvil_raft::{Input, Output, RaftCore};
use anvil_types::{
    ClusterId, Entry, EntryKind, LogIndex, MembershipSnapshot, NodeId, Term, bootstrap_config_entry,
};
use bytes::Bytes;
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::SeedableRng;

/// Host environment abstraction supplied to `anvil-node` by the runtime
/// (monotonic clock ticks and OS entropy in `anvild`, deterministic clock and
/// `DetRng` in tests/sim).
pub trait NodeEnv {
    /// Returns the current monotonic logical tick.
    fn monotonic_tick(&self) -> u64;

    /// Generates a fresh 256-bit seed for initializing the node's RNG stream.
    fn random_seed(&mut self) -> [u8; 32];
}

/// Derives a `ChaCha8Rng` from a [`NodeEnv`] entropy source.
#[must_use]
pub fn rng_from_env<E: NodeEnv + ?Sized>(env: &mut E) -> ChaCha8Rng {
    ChaCha8Rng::from_seed(env.random_seed())
}

/// Encodes a [`NodeWrite`] into its replicated `KvCommand` log payload.
#[must_use]
pub fn encode_kv_command(write: &NodeWrite) -> Vec<u8> {
    let mut buf = Vec::new();
    let cmd = match write {
        NodeWrite::RegisterSession => KvCommand::RegisterSession,
        NodeWrite::ExpireSessions { up_to_tick } => KvCommand::ExpireSessions {
            up_to_tick: *up_to_tick,
        },
        NodeWrite::Put {
            session,
            seq,
            acked,
            key,
            value,
        } => KvCommand::Put {
            session: *session,
            seq: *seq,
            acked: *acked,
            key: key.clone(),
            value: value.clone(),
        },
        NodeWrite::Delete {
            session,
            seq,
            acked,
            key,
        } => KvCommand::Delete {
            session: *session,
            seq: *seq,
            acked: *acked,
            key: key.clone(),
        },
        NodeWrite::Cas {
            session,
            seq,
            acked,
            key,
            expected_version,
            value,
        } => KvCommand::Cas {
            session: *session,
            seq: *seq,
            acked: *acked,
            key: key.clone(),
            expected_version: *expected_version,
            value: value.clone(),
        },
        NodeWrite::Append {
            session,
            seq,
            acked,
            key,
            value,
        } => KvCommand::Append {
            session: *session,
            seq: *seq,
            acked: *acked,
            key: key.clone(),
            value: value.clone(),
        },
    };
    cmd.encode(&mut buf);
    buf
}

/// Discrete input fed to [`ConsensusNode::step`] on the consensus thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsensusInput {
    /// Logical clock tick.
    Tick,
    /// Inbound Raft message from a peer carrying its claimed `cluster_id`.
    Recv {
        from: NodeId,
        cluster_id: ClusterId,
        message: PeerMessage,
    },
    /// Client write command payload.
    Propose { payload: Bytes },
    /// Membership change proposal.
    ProposeConfig {
        voters: Vec<NodeId>,
        learners: Vec<NodeId>,
    },
    /// Promote an existing learner to voter.
    ProposePromote { target: NodeId },
    /// Linearizable `ReadIndex` confirmation request.
    ReadIndex { context: Bytes },
    /// Storage persistence completion token.
    Persisted { token: PersistToken },
    /// Apply thread confirmation that entries through `index` are applied.
    Applied { index: LogIndex },
    /// Apply thread request to compact log prefix covered by durable snapshot.
    CompactLog { up_to: LogIndex },
    /// Administrative leader transfer request.
    TransferLeader { to: NodeId },
    /// Apply thread notification of membership restored from installed snapshot.
    RestoreMembership {
        base: LogIndex,
        membership: MembershipSnapshot,
    },
    /// Mark node as requiring peer repair from `from_index`.
    SetNeedsRepair { from_index: LogIndex },
    /// Clear the `NeedsRepair` state once log integrity is verified.
    ClearNeedsRepair,
    /// Apply thread notification that a chunked snapshot is ready to stream.
    SnapshotReady {
        last_included_index: LogIndex,
        last_included_term: Term,
        snapshot_bytes: u64,
        snapshot_digest: [u8; 32],
        chunks: Vec<SnapshotChunkData>,
    },
}

/// Batched side effects emitted by [`ConsensusNode::step`].
#[derive(Debug, Default)]
pub struct ConsensusOutput {
    /// Outbound peer Raft messages.
    pub messages: Vec<OutboundPeerMessage>,
    /// Storage persistence operations.
    pub persist_ops: Vec<PersistOp>,
    /// Committed log entries for the apply thread.
    pub committed_entries: Vec<Entry>,
    /// Confirmed `ReadIndex` barriers for the apply thread.
    pub completed_reads: Vec<ReadIndexResult>,
    /// Snapshot generation requests from the core when a follower needs a snapshot.
    pub snapshot_requests: Vec<SnapshotRequest>,
    /// Verified snapshots received from the leader for the apply thread to install.
    pub ready_snapshots: Vec<ReceivedSnapshot>,
    /// Role transition events.
    pub role_changes: Vec<RoleChangeEvent>,
    /// Membership lifecycle events.
    pub membership_events: Vec<MembershipEvent>,
}

impl ConsensusOutput {
    /// Clears all output vectors while preserving allocated capacity.
    pub fn clear(&mut self) {
        self.messages.clear();
        self.persist_ops.clear();
        self.committed_entries.clear();
        self.completed_reads.clear();
        self.snapshot_requests.clear();
        self.ready_snapshots.clear();
        self.role_changes.clear();
        self.membership_events.clear();
    }
}

/// Non-blocking consensus-thread state machine wrapping `RaftCore`.
///
/// Owns no state machine (`KvStore`) and performs no I/O or allocation-heavy
/// snapshot serialization. All inputs and outputs cross bounded channels to the
/// storage, apply, and network actors.
pub struct ConsensusNode {
    id: NodeId,
    cluster_id: ClusterId,
    raft: RaftCore,
    raft_output: Output,
    cluster_rejects: u64,
}

impl ConsensusNode {
    /// Constructs a `ConsensusNode` from recovered state and an isolated RNG.
    #[must_use]
    pub fn new(
        node_id: NodeId,
        raft_config: RaftConfig,
        recovered: RecoveredState,
        rng: ChaCha8Rng,
    ) -> Self {
        assert_eq!(
            node_id, raft_config.node_id,
            "node id must match the Raft config"
        );
        Self {
            id: node_id,
            cluster_id: raft_config.cluster_id,
            raft: RaftCore::new(raft_config, recovered, rng),
            raft_output: Output::new(),
            cluster_rejects: 0,
        }
    }

    /// Creates a founding consensus node with the deterministic index-1
    /// bootstrap config entry.
    #[must_use]
    pub fn bootstrap(raft_config: RaftConfig, rng: ChaCha8Rng) -> Self {
        let node_id = raft_config.node_id;
        let voters = raft_config.initial_voters();
        let learners: Vec<NodeId> = raft_config.learners.iter().copied().collect();
        let bootstrap = bootstrap_config_entry(&voters, &learners);
        let recovered = RecoveredState {
            current_term: Term::from_raw(0),
            voted_for: None,
            commit_index: LogIndex::from_raw(0),
            entries: vec![bootstrap],
        };
        Self::new(node_id, raft_config, recovered, rng)
    }

    /// Creates a joining consensus node with empty state waiting to be added
    /// via log replication or snapshot install.
    #[must_use]
    pub fn joining(raft_config: RaftConfig, rng: ChaCha8Rng) -> Self {
        assert!(
            raft_config.initial_voters().is_empty(),
            "a joining node starts with no voters"
        );
        let node_id = raft_config.node_id;
        Self::new(node_id, raft_config, RecoveredState::default(), rng)
    }

    /// Drives one discrete consensus transition and appends effects into `out`.
    pub fn step(&mut self, input: ConsensusInput, out: &mut ConsensusOutput) {
        self.raft_output.clear();
        if let Some(core_input) = self.translate_input(input) {
            self.raft.step(core_input, &mut self.raft_output);
            self.drain_to(out);
        }
    }

    fn translate_input(&mut self, input: ConsensusInput) -> Option<Input> {
        match input {
            ConsensusInput::Tick => Some(Input::Tick),
            ConsensusInput::Recv {
                from,
                cluster_id,
                message,
            } => {
                if cluster_id != self.cluster_id {
                    self.cluster_rejects = self.cluster_rejects.saturating_add(1);
                    return None;
                }
                Some(Input::Recv { from, message })
            }
            ConsensusInput::Propose { payload } => Some(Input::Propose { payload }),
            ConsensusInput::ProposeConfig { voters, learners } => {
                Some(Input::ProposeConfig { voters, learners })
            }
            ConsensusInput::ProposePromote { target } => self.promote_input(target),
            ConsensusInput::ReadIndex { context } => Some(Input::ReadIndex { context }),
            ConsensusInput::Persisted { token } => Some(Input::Persisted { token }),
            ConsensusInput::Applied { index } => Some(Input::Applied { index }),
            ConsensusInput::CompactLog { up_to } => Some(Input::CompactLog { up_to }),
            ConsensusInput::TransferLeader { to } => Some(Input::TransferLeader { to }),
            ConsensusInput::RestoreMembership { base, membership } => {
                Some(Input::RestoreMembership { base, membership })
            }
            ConsensusInput::SetNeedsRepair { from_index } => {
                Some(Input::SetNeedsRepair { from_index })
            }
            ConsensusInput::ClearNeedsRepair => Some(Input::ClearNeedsRepair),
            ConsensusInput::SnapshotReady {
                last_included_index,
                last_included_term,
                snapshot_bytes,
                snapshot_digest,
                chunks,
            } => Some(Input::SnapshotReady {
                last_included_index,
                last_included_term,
                snapshot_bytes,
                snapshot_digest,
                chunks,
            }),
        }
    }

    fn promote_input(&self, target: NodeId) -> Option<Input> {
        if self.raft.role() != Role::Leader {
            return None;
        }
        let membership = self.raft.membership_snapshot();
        if !membership.learners.contains(&target) || membership.voters.contains(&target) {
            return None;
        }
        let mut voters = membership.voters;
        voters.push(target);
        let learners = membership
            .learners
            .into_iter()
            .filter(|learner| *learner != target)
            .collect();
        Some(Input::ProposeConfig { voters, learners })
    }

    fn drain_to(&mut self, out: &mut ConsensusOutput) {
        out.messages.append(&mut self.raft_output.messages);
        out.persist_ops.append(&mut self.raft_output.persist_ops);
        out.committed_entries
            .append(&mut self.raft_output.committed_entries);
        out.completed_reads
            .append(&mut self.raft_output.completed_reads);
        out.snapshot_requests
            .append(&mut self.raft_output.snapshot_requests);
        out.ready_snapshots
            .append(&mut self.raft_output.ready_snapshots);
        out.role_changes.append(&mut self.raft_output.role_changes);
        out.membership_events
            .append(&mut self.raft_output.membership_events);
        self.raft_output.clear();
    }

    /// Returns the local node ID.
    #[must_use]
    pub const fn node_id(&self) -> NodeId {
        self.id
    }

    /// Returns the cluster ID.
    #[must_use]
    pub const fn cluster_id(&self) -> ClusterId {
        self.cluster_id
    }

    /// Returns the current Raft role.
    #[must_use]
    pub const fn role(&self) -> Role {
        self.raft.role()
    }

    /// Returns the current Raft term.
    #[must_use]
    pub const fn term(&self) -> Term {
        self.raft.term()
    }

    /// Returns the current commit index.
    #[must_use]
    pub const fn commit_index(&self) -> LogIndex {
        self.raft.commit_index()
    }

    /// Returns the core's recorded applied index.
    #[must_use]
    pub const fn applied_index(&self) -> LogIndex {
        self.raft.applied_index()
    }

    /// Returns the highest log index currently present in the Raft log.
    #[must_use]
    pub fn last_log_index(&self) -> LogIndex {
        self.raft.last_log_index()
    }

    /// Returns the term of `index` if still in the uncompacted log.
    #[must_use]
    pub fn log_term_at(&self, index: LogIndex) -> Option<Term> {
        self.raft.log().term_at(index)
    }

    /// Returns the log entry at `index` if present.
    #[must_use]
    pub fn log_entry(&self, index: LogIndex) -> Option<Entry> {
        self.raft.log().entry_at(index).cloned()
    }

    /// Returns current effective voters.
    #[must_use]
    pub fn membership_voters(&self) -> Vec<NodeId> {
        self.raft.membership_voters()
    }

    /// Returns current effective learners.
    #[must_use]
    pub fn membership_learners(&self) -> std::collections::BTreeSet<NodeId> {
        self.raft.membership_learners()
    }

    /// Returns a snapshot of the current cluster membership.
    #[must_use]
    pub fn membership_snapshot(&self) -> MembershipSnapshot {
        self.raft.membership_snapshot()
    }

    /// Returns `true` while joint consensus is active.
    #[must_use]
    pub const fn in_joint(&self) -> bool {
        self.raft.in_joint()
    }

    /// Returns the leader's known match index for `peer`.
    #[must_use]
    pub fn replication_match(&self, peer: NodeId) -> Option<LogIndex> {
        self.raft
            .progress()
            .get(&peer)
            .map(|progress| progress.match_index)
    }

    /// Returns count of peer messages dropped due to foreign cluster ID.
    #[must_use]
    pub const fn cluster_rejects(&self) -> u64 {
        self.cluster_rejects
    }
}

/// Chunked snapshot prepared on the apply thread ready to hand back to
/// [`ConsensusNode`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedSnapshot {
    /// Highest log index reflected in the snapshot.
    pub last_included_index: LogIndex,
    /// Raft term of `last_included_index`.
    pub last_included_term: Term,
    /// Total encoded snapshot byte length.
    pub snapshot_bytes: u64,
    /// Whole-image BLAKE3 digest.
    pub snapshot_digest: [u8; 32],
    /// Chunk slices with per-chunk CRC32C.
    pub chunks: Vec<SnapshotChunkData>,
    /// Optional log compaction watermark derived from the snapshot policy.
    pub compact_up_to: Option<LogIndex>,
}

/// Apply-thread state machine and snapshot builder.
///
/// Runs off the consensus thread so `KvStore::apply`, `read_range`, and
/// `encode_snapshot_chunked` never delay Raft heartbeats or elections.
pub struct ApplyEngine {
    kv: KvStore,
    config: NodeConfig,
    applied: LogIndex,
    applied_term: Term,
    entries_since_snapshot: u64,
    bytes_since_snapshot: u64,
    last_snapshot_index: LogIndex,
    expired_sessions_total: u64,
}

impl ApplyEngine {
    /// Creates an empty [`ApplyEngine`] configured with `config`.
    #[must_use]
    pub fn new(config: NodeConfig) -> Self {
        Self {
            kv: KvStore::new(config.kv),
            config,
            applied: LogIndex::from_raw(0),
            applied_term: Term::from_raw(0),
            entries_since_snapshot: 0,
            bytes_since_snapshot: 0,
            last_snapshot_index: LogIndex::from_raw(0),
            expired_sessions_total: 0,
        }
    }

    /// Returns the highest applied log index.
    #[must_use]
    pub const fn applied_index(&self) -> LogIndex {
        self.applied
    }

    /// Returns the Raft term of the last applied entry.
    #[must_use]
    pub const fn applied_term(&self) -> Term {
        self.applied_term
    }

    /// Returns the state machine's rolling BLAKE3 state hash.
    #[must_use]
    pub const fn state_hash(&self) -> [u8; 32] {
        self.kv.state_hash()
    }

    /// Returns total expired client sessions observed across applied entries.
    #[must_use]
    pub const fn expired_sessions_total(&self) -> u64 {
        self.expired_sessions_total
    }

    /// Returns the last snapshot index created or installed.
    #[must_use]
    pub const fn last_snapshot_index(&self) -> LogIndex {
        self.last_snapshot_index
    }

    /// Applies committed entries in order, returning `(index, Some(response))`
    /// for client commands and `(index, None)` for no-op or config entries.
    pub fn apply_entries(&mut self, entries: &[Entry]) -> Vec<(LogIndex, Option<KvResponse>)> {
        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            if entry.index <= self.applied {
                continue;
            }
            self.entries_since_snapshot = self.entries_since_snapshot.saturating_add(1);
            self.bytes_since_snapshot = self
                .bytes_since_snapshot
                .saturating_add(entry.payload.len() as u64);
            self.applied = entry.index;
            self.applied_term = entry.term;
            if entry.kind == EntryKind::NoOp || entry.kind.is_config_change() {
                results.push((entry.index, None));
                continue;
            }
            let response = self
                .kv
                .apply(entry.index, &entry.payload)
                .unwrap_or(KvResponse::Ok);
            if let KvResponse::SessionsExpired { removed } = response {
                self.expired_sessions_total = self.expired_sessions_total.saturating_add(removed);
            }
            results.push((entry.index, Some(response)));
        }
        results
    }

    /// Evaluates a read against the current applied state machine.
    #[must_use]
    pub fn eval_read(&self, read: &NodeRead) -> KvResponse {
        match read {
            NodeRead::Get { key } => self.kv.read_register(key),
            NodeRead::List { key } => self.kv.read_list(key),
            NodeRead::Range { start, end, limit } => self.kv.read_range(start, end, *limit),
        }
    }

    /// Returns `true` when snapshot thresholds have been reached.
    #[must_use]
    pub const fn should_snapshot(&self) -> bool {
        self.config
            .snapshot_policy
            .should_snapshot(self.entries_since_snapshot, self.bytes_since_snapshot)
    }

    /// Takes an O(1) `KvStore` snapshot handle and encodes chunked v04 bytes
    /// carrying `membership`.
    #[must_use]
    pub fn prepare_snapshot(&mut self, membership: &MembershipSnapshot) -> PreparedSnapshot {
        let handle = self.kv.snapshot_handle();
        let applied = self.applied;
        let term = self.applied_term;
        let (chunks, digest) =
            handle.encode_snapshot_chunked(self.config.snapshot_policy.chunk_bytes, membership);
        let mut total: u64 = 0;
        let mut data = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            total = total.saturating_add(chunk.payload.len() as u64);
            data.push(SnapshotChunkData {
                chunk: chunk.payload,
                chunk_crc: chunk.crc,
            });
        }
        self.entries_since_snapshot = 0;
        self.bytes_since_snapshot = 0;
        self.last_snapshot_index = applied;
        let compact_up_to = self
            .config
            .snapshot_policy
            .compaction_index(applied, applied, true);
        PreparedSnapshot {
            last_included_index: applied,
            last_included_term: term,
            snapshot_bytes: total,
            snapshot_digest: digest,
            chunks: data,
            compact_up_to,
        }
    }

    /// Atomically verifies and installs a received snapshot, returning the
    /// `(applied_index, restored_membership)` pair for the consensus thread.
    pub fn install_snapshot(
        &mut self,
        snap: &ReceivedSnapshot,
    ) -> Option<(LogIndex, MembershipSnapshot)> {
        if snap.last_included_index <= self.applied {
            return None;
        }
        if anvil_kv::snapshot_digest(&snap.data) != snap.snapshot_digest {
            return None;
        }
        let restored = KvStore::decode_snapshot(self.config.kv, &snap.data).ok()?;
        if restored.applied_index() != snap.last_included_index {
            return None;
        }
        let membership = KvStore::decode_membership(self.config.kv, &snap.data).ok()?;
        self.kv = restored;
        self.applied = snap.last_included_index;
        self.applied_term = snap.last_included_term;
        self.entries_since_snapshot = 0;
        self.bytes_since_snapshot = 0;
        self.last_snapshot_index = snap.last_included_index;
        Some((snap.last_included_index, membership))
    }
}
