# Task P2-1 — Coordinator TCP Server Integration (`coordinator/`)

## Overview

`CoordinatorServer` connects `network.TcpServer` to the Phase 1 `KeyspaceManager` / `ChunkQueue` and speaks the worker protocol (`REGISTER`, `GET_CHUNK`, `CHUNK`, `DONE`, `FOUND`, `HEARTBEAT`, `ABORT`, `NO_MORE_WORK`). Targets **Java 17**, no external dependencies.

## Files

| File | Responsibility |
| :--- | :--- |
| `coordinator/WorkerSession.java` | Thread-safe per-worker state: id, connection, cores, device type, timestamps, `chunksCompleted`, `hashesFromDone` (sum of per-chunk `DONE` deltas), `lastHeartbeatHashes` (cumulative), `effectiveHashesComputed() = max(done, heartbeat)`. |
| `coordinator/CoordinatorServer.java` | Server, lifecycle (`start`, `awaitCompletion`, `port`, `stop`, `close`), protocol handler, CLI. Returns a `JobResult` record. |
| `coordinator/CoordinatorIntegrationTest.java` | Loopback end-to-end tests with real `WorkerNode`s. |

## Design Decisions

1. **No `server.close()` in callbacks.** Handlers only update state, send replies/broadcasts and call `jobFinished.countDown()`. The owner thread calls `stop()`/`close()` after `awaitCompletion()`.
2. **First `FOUND` wins.** The plaintext is re-hashed (SHA-256, case-insensitive) before acceptance; `jobCompleted.compareAndSet(false, true)` picks one winner, who triggers an `ABORT(plaintext)` broadcast to every other connection (each `send` has its own `try/catch`).
3. **Leases live in the coordinator.** Phase 1's `ChunkQueue` tracks chunk state but not lease ids/owners, so the server keeps `chunkId -> (leaseId, session)` (unchanged Phase 1 classes). `DONE` is accepted only when chunk, lease and worker match; stale/duplicate `DONE`s are ignored.
4. **Disconnect safety.** On disconnect, chunks leased to that worker are requeued with `ChunkQueue.requeueChunk`. A worker that asks for work while the queue is empty but chunks are still in flight is *parked* (no reply yet) and is served when a chunk is requeued, or released with `NO_MORE_WORK` / `ABORT` when the job ends. This prevents the last live worker from exiting while an abandoned chunk is still waiting.
5. **Accounting separation.** `DONE` deltas and cumulative `HEARTBEAT` totals are stored separately and never summed; the job total adds each session's `max(...)`.

## CLI

```bash
javac --release 17 -Xlint:all -d out protocol/*.java network/*.java coordinator/*.java worker/*.java
java -cp out coordinator.CoordinatorServer <targetHash> [length] [port] [chunkSize] [charset]
# defaults: length=5, port=5000 (all interfaces), chunkSize=1000000, charset=a-z0-9
```

Ctrl+C runs a shutdown hook that calls `stop()`. On completion it prints `FOUND`/`NOT_FOUND`, winner, elapsed time, total hashes, chunks and throughput (H/s).

## Verification Results

All suites compile with `javac --release 17 -Xlint:all` with no warnings in the new files and pass:

- `coordinator.KeyspaceAndQueueTest` — PASS (unchanged)
- `coordinator.CoordinatorIntegrationTest` — PASS:
  1. 2 workers, `L=5`: `FOUND` with exact plaintext, all workers stopped ~2 ms after `FOUND` (< 1 s)
  2. 2 workers, `L=3`, unmatchable hash: `NOT_FOUND`, 46,656 hashes, 10 chunks, no deadlock
  3. Heartbeat/`DONE` accounting separated, duplicate `DONE` ignored
  4. Worker drops while holding a chunk: chunk requeued, surviving worker finishes
  5. No leaked `tcp-accept`, `worker-reader-*`, `cracker-worker-*` threads
- `network.TcpNetworkTest`, `worker.WorkerNodeTest` — PASS
