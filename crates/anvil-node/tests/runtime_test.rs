#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use anvil_kv::{KvResponse, SnapshotPolicy};
use anvil_node::{
    ApplyEngine, ConsensusInput, ConsensusNode, ConsensusOutput, NodeConfig, NodeEnv, NodeRead,
    NodeWrite, PeerMessage, PersistOp, PersistToken, RaftConfig, RecordedInit, RecordedStep,
    RecoveredState, Role, SnapshotChunkData, decode_peer_message, encode_kv_command,
    encode_peer_message, is_bulk_peer_message, is_supersedable_heartbeat, rng_from_env,
};
use anvil_types::{
    ClusterId, CodecError, Entry, LogIndex, MembershipSnapshot, NodeId, SeqNo, Term,
};
use bytes::Bytes;
use rand_chacha::rand_core::SeedableRng;
use std::collections::{BTreeMap, BTreeSet};

struct TestEnv {
    tick: u64,
    seed: [u8; 32],
}

impl NodeEnv for TestEnv {
    fn monotonic_tick(&self) -> u64 {
        self.tick
    }

    fn random_seed(&mut self) -> [u8; 32] {
        self.seed
    }
}

fn node_id(n: u64) -> NodeId {
    NodeId::new(n).expect("valid node id")
}

fn raft_cfg(id: u64, peers: &[u64]) -> RaftConfig {
    let election_timeout_ticks = if id == 1 { 3 } else { 15 };
    RaftConfig {
        cluster_id: ClusterId::from_raw(77),
        node_id: node_id(id),
        peers: peers.iter().copied().map(node_id).collect(),
        learners: BTreeSet::new(),
        election_timeout_ticks,
        heartbeat_interval_ticks: 2,
        max_inflight_messages: 16,
        max_bytes_per_message: 64 * 1024,
        pre_vote_enabled: true,
        check_quorum: true,
    }
}

fn sample_peer_messages() -> Vec<PeerMessage> {
    let entry = Entry::normal(
        LogIndex::from_raw(3),
        Term::from_raw(2),
        Bytes::from_static(b"kv-payload"),
    );
    vec![
        PeerMessage::PreVoteRequest {
            term: Term::from_raw(4),
            candidate_id: node_id(1),
            last_log_index: LogIndex::from_raw(10),
            last_log_term: Term::from_raw(3),
        },
        PeerMessage::PreVoteResponse {
            term: Term::from_raw(4),
            vote_granted: true,
            from: node_id(2),
        },
        PeerMessage::RequestVoteRequest {
            term: Term::from_raw(5),
            candidate_id: node_id(1),
            last_log_index: LogIndex::from_raw(10),
            last_log_term: Term::from_raw(4),
        },
        PeerMessage::RequestVoteResponse {
            term: Term::from_raw(5),
            vote_granted: false,
            from: node_id(3),
        },
        PeerMessage::AppendEntriesRequest {
            term: Term::from_raw(5),
            leader_id: node_id(1),
            prev_log_index: LogIndex::from_raw(2),
            prev_log_term: Term::from_raw(2),
            entries: vec![entry],
            leader_commit: LogIndex::from_raw(2),
        },
        PeerMessage::AppendEntriesResponse {
            term: Term::from_raw(5),
            success: false,
            match_index: LogIndex::from_raw(1),
            conflict_term: Some(Term::from_raw(2)),
            conflict_index: Some(LogIndex::from_raw(2)),
            from: node_id(2),
        },
        PeerMessage::HeartbeatRequest {
            term: Term::from_raw(5),
            leader_id: node_id(1),
            commit_index: LogIndex::from_raw(10),
            read_context: None,
        },
        PeerMessage::HeartbeatRequest {
            term: Term::from_raw(5),
            leader_id: node_id(1),
            commit_index: LogIndex::from_raw(10),
            read_context: Some(Bytes::from_static(b"read-ctx")),
        },
        PeerMessage::HeartbeatResponse {
            term: Term::from_raw(5),
            from: node_id(2),
            read_context: Some(Bytes::from_static(b"read-ctx")),
        },
        PeerMessage::TimeoutNow {
            term: Term::from_raw(5),
            leader_id: node_id(1),
        },
        PeerMessage::InstallSnapshotRequest {
            term: Term::from_raw(5),
            leader_id: node_id(1),
            last_included_index: LogIndex::from_raw(100),
            last_included_term: Term::from_raw(4),
            chunk_index: 0,
            total_chunks: 2,
            chunk: Bytes::from_static(b"snap-bytes"),
            chunk_crc: 0xDEAD_BEEF,
            snapshot_digest: [0xAB; 32],
            snapshot_bytes: 20,
        },
        PeerMessage::InstallSnapshotResponse {
            term: Term::from_raw(5),
            success: true,
            match_index: LogIndex::from_raw(100),
            next_chunk: 1,
            from: node_id(3),
        },
    ]
}

#[test]
fn test_peer_message_wire_roundtrip_all_variants() {
    let messages = sample_peer_messages();
    assert!(!is_bulk_peer_message(&messages[0]));
    assert!(is_bulk_peer_message(&messages[10]));
    assert!(is_bulk_peer_message(&messages[11]));
    assert!(is_supersedable_heartbeat(&messages[6]));
    assert!(!is_supersedable_heartbeat(&messages[7]));

    for msg in &messages {
        let mut buf = Vec::new();
        encode_peer_message(msg, &mut buf).expect("encode");
        let mut raw = Bytes::from(buf.clone());
        let decoded = decode_peer_message(&mut raw).expect("decode");
        assert_eq!(&decoded, msg);
        assert_eq!(raw.len(), 0);

        let mut trailing = buf;
        trailing.push(0xAA);
        assert_eq!(
            decode_peer_message(&mut Bytes::from(trailing)),
            Err(CodecError::TrailingData(1))
        );
    }

    assert!(decode_peer_message(&mut Bytes::new()).is_err());
    assert!(decode_peer_message(&mut Bytes::from_static(&[99u8])).is_err());
}

fn step_recorded(
    nodes: &mut BTreeMap<NodeId, ConsensusNode>,
    recorded_stream: &mut Vec<u8>,
    n1_steps: &mut Vec<RecordedStep>,
    id: NodeId,
    input: ConsensusInput,
    out: &mut ConsensusOutput,
) {
    let node = nodes.get_mut(&id).expect("node");
    let mut single = ConsensusOutput::default();
    node.step(input.clone(), &mut single);
    if id == node_id(1) {
        let step = RecordedStep {
            input,
            expected_messages: single.messages.clone(),
            expected_persist_ops: single.persist_ops.clone(),
        };
        step.encode(recorded_stream).expect("encode step");
        n1_steps.push(step);
    }
    out.messages.append(&mut single.messages);
    out.persist_ops.append(&mut single.persist_ops);
    out.committed_entries.append(&mut single.committed_entries);
    out.completed_reads.append(&mut single.completed_reads);
    out.snapshot_requests.append(&mut single.snapshot_requests);
    out.ready_snapshots.append(&mut single.ready_snapshots);
    out.role_changes.append(&mut single.role_changes);
    out.membership_events.append(&mut single.membership_events);
}

fn flush_persist_and_apply(
    nodes: &mut BTreeMap<NodeId, ConsensusNode>,
    applies: &mut BTreeMap<NodeId, ApplyEngine>,
    recorded_stream: &mut Vec<u8>,
    n1_steps: &mut Vec<RecordedStep>,
    id: NodeId,
    out: &mut ConsensusOutput,
) {
    let ops = std::mem::take(&mut out.persist_ops);
    for op in ops {
        step_recorded(
            nodes,
            recorded_stream,
            n1_steps,
            id,
            ConsensusInput::Persisted { token: op.token() },
            out,
        );
    }
    let committed = std::mem::take(&mut out.committed_entries);
    if !committed.is_empty() {
        let apply = applies.get_mut(&id).expect("apply");
        let _ = apply.apply_entries(&committed);
        step_recorded(
            nodes,
            recorded_stream,
            n1_steps,
            id,
            ConsensusInput::Applied {
                index: apply.applied_index(),
            },
            out,
        );
    }
}

fn elect_split_cluster(
    nodes: &mut BTreeMap<NodeId, ConsensusNode>,
    applies: &mut BTreeMap<NodeId, ApplyEngine>,
    outs: &mut BTreeMap<NodeId, ConsensusOutput>,
    recorded_stream: &mut Vec<u8>,
    n1_steps: &mut Vec<RecordedStep>,
) {
    for _ in 0..80 {
        for id in [node_id(1), node_id(2), node_id(3)] {
            let out = outs.get_mut(&id).expect("out");
            step_recorded(
                nodes,
                recorded_stream,
                n1_steps,
                id,
                ConsensusInput::Tick,
                out,
            );
            flush_persist_and_apply(nodes, applies, recorded_stream, n1_steps, id, out);
        }
        for from in [node_id(1), node_id(2), node_id(3)] {
            let msgs = std::mem::take(&mut outs.get_mut(&from).expect("out").messages);
            for outbound in msgs {
                let target = outbound.to;
                let out = outs.get_mut(&target).expect("target out");
                step_recorded(
                    nodes,
                    recorded_stream,
                    n1_steps,
                    target,
                    ConsensusInput::Recv {
                        from,
                        cluster_id: ClusterId::from_raw(77),
                        message: outbound.message,
                    },
                    out,
                );
                flush_persist_and_apply(nodes, applies, recorded_stream, n1_steps, target, out);
            }
        }
        if nodes[&node_id(1)].role() == Role::Leader
            && applies[&node_id(1)].applied_index() >= LogIndex::from_raw(2)
        {
            break;
        }
    }
}

fn assert_replay_matches(recorded_stream: Vec<u8>, expected_count: usize) {
    let mut cursor = Bytes::from(recorded_stream);
    let decoded_init = RecordedInit::decode_from_bytes(&mut cursor).expect("decode init");
    let mut replay = ConsensusNode::bootstrap(
        decoded_init.raft_config,
        rand_chacha::ChaCha8Rng::from_seed(decoded_init.rng_seed),
    );
    let mut replay_out = ConsensusOutput::default();
    let mut replayed_count = 0usize;
    while !cursor.is_empty() {
        let step = RecordedStep::decode_from_bytes(&mut cursor).expect("decode step");
        replay_out.clear();
        replay.step(step.input, &mut replay_out);
        assert_eq!(replay_out.messages, step.expected_messages);
        assert_eq!(replay_out.persist_ops, step.expected_persist_ops);
        replayed_count += 1;
    }
    assert_eq!(replayed_count, expected_count);
}

#[test]
fn test_split_consensus_and_apply_lifecycle_with_recording_replay() {
    let mut env1 = TestEnv {
        tick: 1,
        seed: [1u8; 32],
    };
    let mut env2 = TestEnv {
        tick: 1,
        seed: [2u8; 32],
    };
    let mut env3 = TestEnv {
        tick: 1,
        seed: [3u8; 32],
    };
    assert_eq!(env1.monotonic_tick(), 1);

    let cfg1 = raft_cfg(1, &[2, 3]);
    let node_cfg = NodeConfig {
        snapshot_policy: SnapshotPolicy {
            max_entries_since_snapshot: 4,
            max_bytes_since_snapshot: 1024,
            retain_entries: 1,
            chunk_bytes: 128,
        },
        ..NodeConfig::default()
    };

    let init1 = RecordedInit {
        raft_config: cfg1.clone(),
        node_config: node_cfg,
        recovered: RecoveredState::default(),
        rng_seed: [1u8; 32],
    };
    let mut recorded_stream = Vec::new();
    init1.encode(&mut recorded_stream).expect("encode init");

    let mut nodes = BTreeMap::new();
    nodes.insert(
        node_id(1),
        ConsensusNode::bootstrap(cfg1, rng_from_env(&mut env1)),
    );
    nodes.insert(
        node_id(2),
        ConsensusNode::bootstrap(raft_cfg(2, &[1, 3]), rng_from_env(&mut env2)),
    );
    nodes.insert(
        node_id(3),
        ConsensusNode::bootstrap(raft_cfg(3, &[1, 2]), rng_from_env(&mut env3)),
    );

    let mut applies: BTreeMap<NodeId, ApplyEngine> = [1, 2, 3]
        .into_iter()
        .map(|id| (node_id(id), ApplyEngine::new(node_cfg)))
        .collect();
    let mut outs: BTreeMap<NodeId, ConsensusOutput> = [1, 2, 3]
        .into_iter()
        .map(|n| (node_id(n), ConsensusOutput::default()))
        .collect();
    let mut n1_steps: Vec<RecordedStep> = Vec::new();

    elect_split_cluster(
        &mut nodes,
        &mut applies,
        &mut outs,
        &mut recorded_stream,
        &mut n1_steps,
    );
    assert_eq!(nodes[&node_id(1)].role(), Role::Leader);

    let reg_payload = Bytes::from(encode_kv_command(&NodeWrite::RegisterSession));
    let mut leader_out = ConsensusOutput::default();
    step_recorded(
        &mut nodes,
        &mut recorded_stream,
        &mut n1_steps,
        node_id(1),
        ConsensusInput::Propose {
            payload: reg_payload,
        },
        &mut leader_out,
    );
    assert!(leader_out.persist_ops.len() <= 2);

    assert_replay_matches(recorded_stream, n1_steps.len());

    // Foreign cluster message rejected cleanly.
    let mut foreign_out = ConsensusOutput::default();
    let before_rejects = nodes[&node_id(1)].cluster_rejects();
    nodes.get_mut(&node_id(1)).unwrap().step(
        ConsensusInput::Recv {
            from: node_id(2),
            cluster_id: ClusterId::from_raw(999),
            message: PeerMessage::TimeoutNow {
                term: Term::from_raw(1),
                leader_id: node_id(2),
            },
        },
        &mut foreign_out,
    );
    assert_eq!(nodes[&node_id(1)].cluster_rejects(), before_rejects + 1);
    assert_eq!(foreign_out.messages.len(), 0);
}

#[test]
fn test_apply_engine_commands_and_snapshot_roundtrip() {
    let node_cfg = NodeConfig {
        snapshot_policy: SnapshotPolicy {
            max_entries_since_snapshot: 2,
            max_bytes_since_snapshot: 1024,
            retain_entries: 1,
            chunk_bytes: 128,
        },
        ..NodeConfig::default()
    };
    let mut apply = ApplyEngine::new(node_cfg);
    let idx1 = LogIndex::from_raw(1);
    let res = apply.apply_entries(&[Entry::normal(
        idx1,
        Term::from_raw(1),
        Bytes::from(encode_kv_command(&NodeWrite::RegisterSession)),
    )]);
    let session = match res[0].1 {
        Some(KvResponse::SessionRegistered { session }) => session,
        ref other => panic!("expected SessionRegistered, got {other:?}"),
    };
    let idx2 = LogIndex::from_raw(2);
    let _ = apply.apply_entries(&[Entry::normal(
        idx2,
        Term::from_raw(1),
        Bytes::from(encode_kv_command(&NodeWrite::Put {
            session,
            seq: SeqNo::from_raw(1),
            acked: SeqNo::from_raw(0),
            key: Bytes::from_static(b"k1"),
            value: Bytes::from_static(b"v1"),
        })),
    )]);
    assert!(apply.should_snapshot());
    assert!(matches!(
        apply.eval_read(&NodeRead::Get {
            key: Bytes::from_static(b"k1")
        }),
        KvResponse::Value { value: Some(_), .. }
    ));
    let prep = apply.prepare_snapshot(&MembershipSnapshot::empty());
    assert_eq!(prep.last_included_index, idx2);
    assert_ne!(prep.chunks.len(), 0);
    assert_eq!(apply.last_snapshot_index(), idx2);
}

#[test]
fn test_recorded_step_all_input_variants_roundtrip() {
    let inputs = vec![
        ConsensusInput::Tick,
        ConsensusInput::Recv {
            from: node_id(2),
            cluster_id: ClusterId::from_raw(7),
            message: PeerMessage::TimeoutNow {
                term: Term::from_raw(3),
                leader_id: node_id(2),
            },
        },
        ConsensusInput::Propose {
            payload: Bytes::from_static(b"abc"),
        },
        ConsensusInput::ProposeConfig {
            voters: vec![node_id(1), node_id(2)],
            learners: vec![node_id(3)],
        },
        ConsensusInput::ProposePromote { target: node_id(3) },
        ConsensusInput::ReadIndex {
            context: Bytes::from_static(b"r1"),
        },
        ConsensusInput::Persisted {
            token: PersistToken(42),
        },
        ConsensusInput::Applied {
            index: LogIndex::from_raw(9),
        },
        ConsensusInput::CompactLog {
            up_to: LogIndex::from_raw(5),
        },
        ConsensusInput::TransferLeader { to: node_id(2) },
        ConsensusInput::RestoreMembership {
            base: LogIndex::from_raw(5),
            membership: MembershipSnapshot::empty(),
        },
        ConsensusInput::SetNeedsRepair {
            from_index: LogIndex::from_raw(4),
        },
        ConsensusInput::ClearNeedsRepair,
        ConsensusInput::SnapshotReady {
            last_included_index: LogIndex::from_raw(5),
            last_included_term: Term::from_raw(2),
            snapshot_bytes: 4,
            snapshot_digest: [0x11; 32],
            chunks: vec![SnapshotChunkData {
                chunk: Bytes::from_static(b"snap"),
                chunk_crc: 123,
            }],
        },
    ];
    let ops = vec![
        PersistOp::HardState {
            term: Term::from_raw(2),
            vote: Some(node_id(1)),
            token: PersistToken(1),
        },
        PersistOp::AppendEntries {
            prev_index: LogIndex::from_raw(0),
            entries: vec![Entry::noop(LogIndex::from_raw(1), Term::from_raw(1))],
            token: PersistToken(2),
        },
        PersistOp::TruncateAndAppend {
            from_index: LogIndex::from_raw(1),
            entries: vec![Entry::noop(LogIndex::from_raw(1), Term::from_raw(2))],
            token: PersistToken(3),
        },
    ];

    for input in inputs {
        let step = RecordedStep {
            input,
            expected_messages: Vec::new(),
            expected_persist_ops: ops.clone(),
        };
        let mut buf = Vec::new();
        step.encode(&mut buf).expect("encode step");
        let mut raw = Bytes::from(buf);
        let back = RecordedStep::decode_from_bytes(&mut raw).expect("decode step");
        assert_eq!(back, step);
        assert_eq!(raw.len(), 0);
    }
}
