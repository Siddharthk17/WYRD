# Mutant Library and Kill Matrix

The `mutants` Cargo feature plants twenty specific consensus, membership,
storage and checker bugs. Each bug has a stable id (`M01`..`M20`) and is
selected before a run starts. With the feature off the code is unchanged and
no selector exists. The production server does not depend on `anvil-sim`, so
the feature is unreachable from `anvild`; `cargo xtask ci` checks that.

A mutant is killed when a safety gate fires with it enabled and the same run
passes without it. Eight killers are farm seeds, which exercise the full
reconfiguration nemesis. Twelve are deterministic tests that reach sites the
random fault model cannot reach: M15 needs a middle-of-log corruption with a
valid record behind it, and M20 needs an uncommitted repair source. Every
farm seed is below 10,000; the median first-detection seed is 40.
`cargo xtask mutant M13` verifies one row; `cargo xtask mutant all` verifies
the whole matrix and exits nonzero if any mutant survives.

## Matrix

| Id | Planted bug | Killer | Detector |
|----|-------------|--------|----------|
| M01 | Commit previous-term entries by counting replicas | `kv` seed 0 | invariant |
| M02 | Vote response before hard state is persisted | `anvil-raft/core_test:test_vote_response_waits_for_hard_state` | unit test |
| M03 | Follower acks an append before it is persisted | `kv` seed 927 | invariant |
| M04 | Leader counts its own match before it is persisted | `anvil-raft/core_test:test_leader_propose_and_parallel_persist_contract` | unit test |
| M05 | ReadIndex skips leadership confirmation | `kv` seed 0 | checker |
| M06 | Lease read ignores the drift bound | `kv` seed 0 | checker |
| M07 | Conflicting suffix not truncated correctly | `kv` seed 17 | invariant |
| M08 | Uncommitted entry applied | `kv` seed 40 | audit |
| M09 | Snapshot index off by one | `anvil-node/node_snapshot_test:test_node_snapshot_supply_install_and_rejoin` | unit test |
| M10 | InstallSnapshot does not restore sessions | `anvil-node/node_snapshot_test:test_node_snapshot_supply_install_and_rejoin` | unit test |
| M11 | Vote not restored after restart | `kv` seed 1608 | invariant |
| M12 | Config change before a current-term commit | `anvil-raft/membership_test:test_config_change_refused_before_current_term_commit` | unit test |
| M13 | Joint quorum uses OR instead of AND | `anvil-raft/membership_test:test_joint_election_needs_both_majorities` | unit test |
| M14 | Session dedup cache evicted too early | `anvil-kv/kv_test:test_kv_session_dedup_returns_cached_response` | unit test |
| M15 | Torn tail accepted or mid-log corruption silently truncated | `anvil-storage/engine_test:test_scan_recovery_classifies_mid_log_corruption` | unit test |
| M16 | fsync error retried | `kv-storage` seed 4166 | invariant |
| M17 | Leader does not step down without CheckQuorum | `anvil-raft/core_test:test_check_quorum_step_down` | unit test |
| M18 | PreVote bypass causes disruption | `anvil-raft/core_test:test_prevote_keeps_term_when_a_leader_is_alive` | unit test |
| M19 | Removed node keeps campaigning | `anvil-raft/membership_test:test_removed_node_does_not_campaign` | unit test |
| M20 | Repair accepts an unverified entry | `anvil-sim/repair_protocol_test:test_repair_rejects_entries_without_committed_proof` | unit test |

Farm killer seeds are the first failing seeds found in a 0..20,000 sweep
whose control run passes. All recorded farm seeds are under 10,000. M02's
farm killer was retired after the simulator recovery changes made that seed
pass with the mutation enabled; its persistence contract is now checked
directly. Test
killers run the named test with `ANVIL_MUTANT=ID` and then with
`ANVIL_MUTANT=none`; only a fail/pass pair counts as a kill.

## Reproducing

```sh
cargo build --release -p anvil-sim --features mutants
cargo xtask mutant all          # full matrix: 20 killed
cargo xtask mutant M13          # one row
ANVIL_MUTANT=M12 cargo test -p anvil-raft --features mutants \
  --test membership_test test_config_change_refused_before_current_term_commit
```

`cargo hack check --feature-powerset` compiles every mutant-enabled
configuration; `cargo xtask ci` also runs the server isolation gate.

## Negative control

With no mutant selected the selector is `None` and every `is(Mxx)` guard is
false. The release farm binary is built with the `mutants` feature for the
matrix, so the same binary can run the control with `--mutant none`. The
500,000-seed `kv` and `kv-storage` farms are the negative control; their
results are recorded in `docs/progress/week6.md`.
