# ANVIL Progress Report: Week 6 of 10

**Date**: 2026-11-29
**Status**: implementation and short-run quality gates green. The two
500,000-seed farms are reported at the end of this document.

## 1. What Shipped

### A. Joint consensus and learners (ADRs 0033, 0034)

`EnterJoint` and `LeaveJoint` entry kinds, joint quorums that require both
old and new majorities, learners that replicate but never vote, automatic
`LeaveJoint` on commit, and removal handoff with `TimeoutNow`. Config entries
take effect on append. Changes are refused while one is uncommitted or
before a current-term commit. Snapshots carry the config.

### B. Node lifecycle and snapshot config (ADR 0035)

Bootstrap config at index 1, cluster and node identity checks, joining nodes
that wait to be configured, and v04 snapshots that restore membership on
install.

### C. Reconfiguration TLA+ model

`specs/anvil_reconfig.tla` with serialized changes, joint quorum overlap,
and `LeaderCompleteness` over a bounded 4-server model. The negative config
produces a `SerializedConfig` counterexample. `cargo xtask tlc` runs both;
bounds and simulation-mode choice are documented in `docs/spec/README.md`.

### D. Protocol-aware repair (ADR 0036)

A `NeedsRepair` node follows but clamps acks, never campaigns or votes, and
rejoins only after a validated rewrite and clean restart. Repair validates
every fetched entry against the committed archive or a peer commit.

### E. Reconfiguration nemesis (ADR 0037)

Plan-generated add, remove, replace and promote events; a driver with
deadlines, catch-up-based promotion, and a per-index committed-config oracle.
Nodes are never deleted from the simulator while a committed config may
still name them. Stale followers accept replication from a leader their old
config does not know, which restores liveness across a missed change.

### F. Mutant library (ADR 0038, `docs/mutants.md`)

Twenty planted bugs with stable ids behind the `mutants` feature, hooked at
their real source sites. `cargo xtask mutant ID` re-executes a killer and its
control; `cargo xtask mutant all` prints the kill matrix. CI checks that the
feature is unreachable from `anvild`.

### G. Correctness fixes found while running the gates

- Pre-vote responses from a lagging peer carried its older term and were
  discarded; they are now counted. (Seed 2771.)
- A leader whose quorum shrank after the last ack never rechecked commit;
  commit is now rechecked on each leader tick. (Seed 12608.)
- A removed node granted votes to later-term stale-config candidates; the
  grant now requires the candidate's log to cover the removal. (Seed 1469.)
- Expired add intents no longer delete simulator nodes.
- Committing an old `LeaveJoint` no longer clears a subsequently appended
  `EnterJoint`. A removed leader refuses new proposals and broadcasts its
  commit before handing off.
- A leader with an uncommitted config entry no longer steps down merely
  because it lost contact with a quorum for one CheckQuorum interval. The
  entry may name a voter that has not received it yet, so stepping down
  deadlocks the next election. The majority side can still replace the
  leader with a higher term. (Seed 29609.) An earlier attempt to elect with
  old-config votes while a joint entry was uncommitted was reverted: it
  produced `ElectionSafety` and `LeaderCompleteness` violations at seeds
  4995, 15985, 23221, 26355, 72835, 85900 and 99614.
- Repair validation is the single gate for peer entries: a peer with an
  entry but no commit proof can no longer be chosen implicitly, and the
  validator is covered by a direct contract test.
- A learner that is behind the entry which promotes it may answer a
  candidate whose log is strictly ahead. This breaks the deadlock between
  the newest-log node (which needs the learner's vote) and an older-log node
  (which needs the newest-log node's vote). Seeds 196527, 383722 and 468790
  recovered.
- The nemesis refuses to propose a config whose voters cannot reach a
  majority from nodes that still exist, schedules a fresh-id replacement for
  voters whose restart was refused, and restarts dynamically added nodes
  during heal. Seeds 18855 and 91679 recovered.
- The fault atlas now tracks active voter sets and vetoes permanent hard-state
  loss that would leave any configuration without a majority. Seeds 8758,
  23693, 28955, 41430, 51594, 73454, 75313 and 79931 recovered. (ADR 0039.)
- Repair may take an uncommitted entry only from a peer whose index and term
  match an entry this node previously acknowledged. Log matching makes the
  entry and its prefix identical to the lost one. Seeds 20092 and 74312
  recovered. Committed entries still require archive agreement or a peer
  commit. (ADR 0039.)

## 2. Exit-Gate Commands and Real Output

All commands were run in this session on the 12-core i5-12450H host.

- `cargo fmt --all -- --check`: clean.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`:
  no errors.
- `cargo nextest run --workspace`: **604 passed, 3 skipped**.
- `cargo test --doc --workspace`: ok, 0 failed.
- `cargo xtask tlc`: base and reconfig positive models clean on 3 seeds;
  negative model violates `SerializedConfig` as expected; `29.66 s`.
- `cargo xtask determinism`: `ALL 10 SEEDS PASSED`, in-process, out-of-process
  and golden hashes match.
- `cargo xtask mutant all`: **20 killed, 0 survived** after replacing M02's
  farm killer with a persistence contract test. Eight farm killers have
  first-detection seeds 0, 0, 0, 17, 40, 927, 1608 and 4166; twelve
  deterministic tests cover the sites the random fault model does not reach.
  Full output is in `/tmp/opencode/week6-pr/mutants-final.txt`.
- `anvil-sim farm --seeds 0..100000 --jobs 12 --profile kv` with no mutant:
  **100,000 passed, 0 failed**, 196.59 s (508.7 seeds/s), all faults and the
  reconfiguration nemesis enabled. Full output is in
  `/tmp/opencode/week6-pr/kv100k-d.out`.
- `anvil-sim farm --seeds 0..100000 --jobs 12 --profile kv-storage
  --require-sometimes-coverage`: **100,000 passed, 0 failed**, 151.61 s
  (659.6 seeds/s), all registered sometimes points hit. Full output is in
  `/tmp/opencode/week6-pr/kvs100k-d.out`. The ten seeds that previously
  stalled are covered by `test_kv_storage_week6_regressions`.
- `cargo llvm-cov nextest --workspace --summary-only`: `anvil-raft` line
  coverage 96.17 percent; `anvil-raft/src/core.rs` line coverage 95.98
  percent and branch coverage 96.71 percent, all above the 95 percent floor.
  The hand-authored mutation score is 20/20 (100 percent), above the 88
  percent floor.
- `cargo xtask determinism`: `ALL 10 SEEDS PASSED` after the fixes.
- `cargo xtask tlc`: positive and reconfig models clean, negative model
  violates `SerializedConfig` as expected, 28.59 s.
- 500,000-seed `kv` and `kv-storage` farms: see section 5. An earlier
  `kv` run passed 500,000 seeds, but it predates the final safety review
  changes and is not claimed as the gate result.

## 3. Performance

No Week 6 budget changes. A workspace coverage build needs about 3 GB of
scratch space on this host and is run with `CARGO_INCREMENTAL=0`. The fault
atlas allocates one small voter set per membership observation, not per log
append. The 100,000-seed farms ran at 663.9 and 659.6 seeds/s after the fix,
against 614.6 seeds/s for `kv` before it.

## 4. Architecture Decisions Taken

- ADR 0033 membership config format.
- ADR 0034 joint consensus and learners.
- ADR 0035 node lifecycle and snapshot config.
- ADR 0036 protocol-aware repair.
- ADR 0037 replication from unknown leaders.
- ADR 0038 hand-authored mutant library.
- ADR 0039 membership-aware fault budget and uncommitted repair sources.

## 5. Open Items

1. Both 500,000-seed farms are rerunning against the final tree after code
   review tightened the atlas and repair source rules. Their real output
   will be added here before that gate is claimed. An earlier `kv` run
   passed 500,000 seeds, including the three seeds (196527, 383722 and
   468790) that failed before the learner-vote fix.
2. Full `cargo xtask ci` was not run end to end. Its component gates above
   were run individually. The fuzz smoke, cargo deny, cargo audit,
   instruction benchmark and geiger legs were not re-run in this session.
3. A permanent loss can still be latent: a hard-state sector torn while the
   active configuration had a spare could be exposed after a later shrink.
   The farm has not produced such a case. Preventing it would require
   tracking uncertain hard-state damage in the atlas, which is not
   implemented.
