# Task P3-1 — Lease & Heartbeat Tracker (`coordinator/`)

## Overview

Workers can crash, stall, or silently lose Wi-Fi (half-open TCP). `LeaseAndHeartbeatTracker` lets the coordinator detect this and requeue work, so no chunk is lost and the job never waits forever on a dead worker.

## Files

| File | Change |
| :--- | :--- |
| `coordinator/LeaseAndHeartbeatTracker.java` | New. Owns active leases (`chunkId -> leaseId, session, assignedAt`), monotonic `leaseId`s, expiry detection, and the single `coordinator-lease-tracker` sweeper thread. No network I/O. |
| `coordinator/WorkerSession.java` | Added `Status {ALIVE, DEAD, DISCONNECTED}`, `markDead()`, `getStatus()`, `isDead()`; `markDisconnected()` never downgrades `DEAD`. |
| `coordinator/CoordinatorServer.java` | Delegates leases to the tracker, runs `runSweep()` periodically, rejects stale `DONE`/`FOUND`. New constructor with `heartbeatTimeoutMs, leaseTimeoutMs, checkIntervalMs`; old constructors and CLI unchanged. |
| `coordinator/LeaseAndHeartbeatTrackerTest.java` | New fast tests (300 / 600 / 50 ms). |

## Two Timeouts

| | Heartbeat timeout (default 10 s) | Lease timeout (default 20 s) |
| :--- | :--- | :--- |
| Detects | Silent / crashed / unreachable worker | Slow but alive worker |
| Based on | `now - session.lastSeenAtMillis` (any message calls `touch()`) | `now - lease.assignedAt` |
| Action | Session -> `DEAD`, all its leases revoked and requeued, socket closed | Only that lease is revoked and requeued; worker stays `ALIVE` and connected |

Sweep (`runSweep`, every 1 s by default): under the state lock the tracker finds expired workers/leases and the server requeues chunks (`ChunkQueue.requeueChunk`) and hands them to parked workers with fresh `leaseId`s. Sending chunks and closing dead sockets happens **after** releasing the lock. Log tags: `[DEAD / heartbeat timeout]`, `[LEASE EXPIRED]`.

## Stale-Worker Protection

- `DONE` is accepted only if `(chunkId, leaseId, session)` matches the active lease and the session is not `DEAD`; otherwise it is logged and ignored (no `recordDone`, no `markDone`).
- `FOUND` requires the same active lease before its plaintext is SHA-256 verified. Stale `FOUND`s are logged (`Ignoring stale FOUND ...`) and ignored.
- Messages from a `DEAD` session (`GET_CHUNK`, `HEARTBEAT`, ...) are ignored.
- On TCP disconnect the worker's leases are revoked immediately (no need to wait for a timeout).

State transitions: `ALIVE -> DEAD` (heartbeat timeout, terminal) or `ALIVE -> DISCONNECTED` (TCP close).

## Notes

- Workers parked on `GET_CHUNK` (waiting for work, holding no lease) are not liveness-checked; they would otherwise be killed for idling.
- `WorkerNode` does not send periodic `HEARTBEAT` yet (P2-3). Until then, a worker computing one chunk for longer than the heartbeat timeout would be marked `DEAD`; the default 1M-candidate chunks take well under that.

## Verification (Java 17, `javac --release 17 -Xlint:all`, no warnings in coordinator files)

- `KeyspaceAndQueueTest`, `CoordinatorIntegrationTest`, `TcpNetworkTest`, `WorkerNodeTest` — PASS (unmodified)
- `LeaseAndHeartbeatTrackerTest` — PASS (~3.3 s total):
  1. Silent worker (socket open) -> `DEAD`, chunk 0 requeued to healthy worker with new `leaseId` (> 1), job completes, dead socket closed
  2. Slow alive worker's lease expires; stale `DONE` ignored; new lease's `DONE` accepted
  3. Stale `FOUND` ignored; valid lease holder's `FOUND` wins
  4. Heartbeating worker stays `ALIVE` across several timeout periods, then `DEAD` once silent
  5. No leaked `coordinator-lease-tracker`, `tcp-accept`, `worker-reader-*`, `cracker-worker-*` threads
