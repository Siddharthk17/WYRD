# ANVIL Progress Report: Week 6 of 10

**Date**: 2026-11-29
**Status**: implementation and quality gates green, except the long farm
run reported at the end of this document.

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

## 2. Exit-Gate Commands and Real Output

All commands were run in this session on the 12-core i5-12450H host.

- `cargo fmt --all -- --check`: clean.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`:
  no errors.
- `cargo nextest run --workspace`: **600 passed, 3 skipped**.
- `cargo test --doc --workspace`: ok, 0 failed.
- `cargo xtask tlc`: base and reconfig positive models clean on 3 seeds;
  negative model violates `SerializedConfig` as expected; `29.66 s`.
- `cargo xtask determinism`: `ALL 10 SEEDS PASSED`, in-process, out-of-process
  and golden hashes match.
- `cargo xtask mutant all`: **20 killed, 0 survived**. Nine farm killers have
  first-detection seeds 0, 0, 0, 17, 40, 927, 1608, 3524 and 4166 (median
  40); eleven deterministic tests cover the sites the random fault model does
  not reach. Full output is in `/tmp/opencode/week6-fix/mutants-all.txt`.
- `anvil-sim farm --seeds 0..100000 --jobs 12 --profile kv` with no mutant:
  **0 failures**, 100,000 seeds, all faults and the reconfiguration nemesis
  enabled.
- `cargo llvm-cov nextest --workspace --summary-only`: `anvil-raft/src/core.rs`
  line coverage 96.50 percent, above the 95 percent floor. The hand-authored
  mutation score is 20/20 (100 percent), above the 88 percent floor.
- 500,000-seed `kv` and `kv-storage` farms: see section 5.

## 3. Performance

No Week 6 budget changes. A workspace coverage build needs about 3 GB of
scratch space on this host and is run with `CARGO_INCREMENTAL=0`. No new
allocation was added to a steady-state path by these fixes.

## 4. Architecture Decisions Taken

- ADR 0033 membership config format.
- ADR 0034 joint consensus and learners.
- ADR 0035 node lifecycle and snapshot config.
- ADR 0036 protocol-aware repair.
- ADR 0037 replication from unknown leaders.
- ADR 0038 hand-authored mutant library.

## 5. Open Items

The two 500,000-seed farms from the exit gate are running against this tree.
Their result and the exact command output will be recorded here before the
gate is claimed. Until then the 500,000-seed gate is not claimed as passing.
