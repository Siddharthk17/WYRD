# ADR 0040: Production Threading Model and Consensus Isolation

## Status

Accepted.

## Context

`anvild` runs the same `anvil-node` and `anvil-raft` consensus core verified by `anvil-sim`, against real files, TCP sockets, and gRPC clients. Disk `fdatasync`, snapshot serialization, range scans, and slow network peers all stall if executed on the consensus path. A single blocked call would delay election ticks, heartbeats, and `ReadIndex` confirmations across the cluster.

## Options Considered

1. **All-async single Tokio runtime**: Run `Node`, `StorageEngine`, `KvStore`, and network I/O as Tokio tasks. Any CPU-heavy snapshot encode or synchronous `flock`/`fdatasync` call risks starving consensus timer tasks or introducing async mutex contention.
2. **Thread-per-concern with bounded channels**: Dedicate three OS threads to consensus, storage, and state-machine apply, and isolate all network and gRPC I/O inside a multi-threaded Tokio runtime.

## Decision

`anvild` adopts **thread-per-concern with bounded channels**:

1. **Consensus thread (`anvil-consensus`)**:
   - Exclusively owns `ConsensusNode` (the sans-IO consensus driver in `anvil-node`). Never performs disk I/O, network I/O, or state-machine evaluation, and never blocks.
   - Optionally pins itself to a configured CPU core through safe `rustix::thread::sched_setaffinity`.
   - Drains all pending inputs from its bounded input channel (`capacity = 4096`) on each iteration, steps the core, and emits batched outputs (network frames, storage persist ops, committed entries, read confirmations, and snapshot commands).
   - Leader proposal batching drains waiting client proposals in the same loop iteration with no timer, capped at `max_proposal_batch_bytes` (default 1 MiB), and rejects new proposals with `ResourceExhausted` when `max_inflight_proposals` (default 1024) or channel bounds are exceeded.
   - Optionally logs every constructor seed/state and `ConsensusInput` in exact order (`--record-inputs DIR`) so `anvil-sim replay-inputs` reproduces identical `messages` and `persist_ops` on a `SimDevice`.

2. **Storage thread (`anvil-storage`)**:
   - Owns `StorageEngine` and `FsDevice` (which itself performs blocking `pwrite`, `fallocate`, `fdatasync`, and `fsync` on its dedicated worker thread).
   - Drains all pending `PersistOp` requests from the consensus-to-storage bounded channel (`capacity = 2048`), steps `StorageEngine` for natural group commit, submits `DeviceOp` batches, and sends completed `PersistToken` values back to the consensus thread.
   - Any `fdatasync` or `fsync` failure terminates the process immediately without retrying (ADR 0013).

3. **Apply thread (`anvil-apply`)**:
   - Owns `ApplyEngine` (`KvStore`), `applied_index`, and snapshot generation.
   - Receives committed log entries, confirmed `ReadIndex` contexts, and snapshot requests over a bounded channel (`capacity = 2048`).
   - Applies entries in index order, evaluates reads once `applied >= read_index`, takes O(1) `KvStore::snapshot_handle()` clones, encodes chunked v04 snapshots off the consensus thread, and notifies the consensus thread via `Applied`, `SnapshotReady`, `CompactLog`, and `RestoreMembership` inputs.

4. **Tokio network runtime (`anvil-net`)**:
   - Runs peer mTLS TCP connections (priority and bulk streams per peer pair), the `tonic` gRPC server (`KV`, `Cluster`, `Health`), and the HTTP admin listener (`/metrics`, `/healthz`, `/readyz`).
   - Communicates with the consensus and apply threads strictly over bounded channels; full channels fail fast with `ResourceExhausted`.

5. **Single consensus code path (`One Code Path`)**:
   - `anvil-server` depends on `anvil-node` and never depends on or imports `anvil-raft`. A compile-time dependency check and source-scan test enforce that `anvil-server` contains zero consensus logic.

## Consequences

- Consensus ticks and peer heartbeats are isolated from disk latency spikes and multi-megabyte snapshot serialization.
- Backpressure propagates explicitly through bounded channels instead of unbounded memory growth.
- Input recording captures exact cross-thread scheduling order (`Tick`, `Recv`, `Propose`, `Persisted`, `Applied`, `SnapshotReady`), enabling exact deterministic replay in `anvil-sim`.

