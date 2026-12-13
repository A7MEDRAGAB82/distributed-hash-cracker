# Task P3-3 — End-to-End Fault Tolerance & Stress Test Report

## 1. Architecture Recap

Three mechanisms cooperate so that no single worker failure can lose work or hang the job:

| Mechanism | Trigger | Default | Action |
| :--- | :--- | :--- | :--- |
| **TCP disconnect** (`onDisconnected`) | Socket closed / reset (process killed, `Ctrl+C`) | immediate | Leases of that worker are revoked and its chunks requeued (`ChunkQueue.requeueChunk`); status `DISCONNECTED`. |
| **Heartbeat timeout** (`LeaseAndHeartbeatTracker`) | No message from a worker for `heartbeatTimeoutMs` (half-open TCP, Wi-Fi drop, frozen machine) | 10 s | Session -> `DEAD`, all leases revoked and requeued, socket closed by the coordinator. Log: `[DEAD / heartbeat timeout]`. |
| **Lease timeout** | A chunk held longer than `leaseTimeoutMs` by a worker that is still alive | 20 s | Only that lease is revoked and requeued; worker stays `ALIVE`. Its old `leaseId` is now stale. Log: `[LEASE EXPIRED]`. |

`HeartbeatSender` in each `WorkerNode` sends `HEARTBEAT|id|cumulativeHashes` every **2 s**, comfortably below the 10 s timeout, so a worker busy on a long chunk stays `ALIVE`. A sweeper thread (`coordinator-lease-tracker`, every 1 s) applies both timeouts and hands requeued chunks to parked workers with brand-new `leaseId`s.

**Stale-worker protection:** `DONE` and `FOUND` are accepted only for the exact active `(chunkId, leaseId, session)` of a non-`DEAD` worker. Anything else is logged and ignored, so a slow or resurrected worker can never double-count work or override a newer lease.

## 2. Automated Results (`coordinator/FaultToleranceStressTest.java`)

Real `CoordinatorServer` + real `WorkerNode`s; scenarios A and D also use separate OS JVM processes (`ProcessBuilder`, killed with `destroyForcibly()`).

| # | Fault injected | Detection | Recovery | Expected vs. actual | Status |
| :-: | :--- | :--- | :--- | :--- | :---: |
| A | `worker-proc-1` OS process killed while holding a chunk (`L=5`, chunk 500k, target `z9x2a`) | TCP disconnect (15 ms; status `DISCONNECTED`, 0 leases left) | Chunk 0 requeued; `worker-proc-2` continues | `FOUND z9x2a` by `worker-proc-2` (chunk 87), found in 9.2 s | PASS |
| B | `worker-wifi-drop` goes silent, socket left open (heartbeat 400 ms, target `99999`, the last candidate) | Heartbeat timeout -> `DEAD`; coordinator closes its socket | Chunk 0 requeued to `worker-survivor` (heartbeat every 100 ms, stays `ALIVE`) | `FOUND 99999`; chunks 0–59 all completed (so the requeued chunk 0 was redone), 9.4 s | PASS |
| C | `worker-stalled` keeps heartbeating but holds chunk 0 past the 400 ms lease timeout | Lease timeout (worker stays `ALIVE`) | Chunk 0 reissued to `worker-fast` with a new `leaseId`; stale `DONE(lease 1)` ignored (`chunksCompleted == 0`, job still running); valid `DONE` accepted | `NOT_FOUND`, 1 chunk, 46,656 hashes | PASS |
| D | Full `L=5` exhaustion (61 chunks) on 3 workers (2 in-process + 1 OS process); external worker killed after 15 completed chunks | TCP disconnect | Its chunk (16) requeued and redone by the others | `NOT_FOUND`, `chunksCompleted == 61`, `totalHashesComputed == 60,466,176`, per-session chunk sum == 61 (no loss, no duplicates), 8.5 s | PASS |

Final check: no leaked `coordinator-lease-tracker`, `tcp-accept`, `worker-reader-*`, `worker-heartbeat-*`, `cracker-worker-*` threads and no leaked child processes — PASS.

> [!NOTE]
> **Accounting change found by Scenario D.** Total hashes used `max(DONE sum, last heartbeat)` per worker. A killed worker's last heartbeat includes partial progress on the chunk it lost, so the total could exceed the keyspace. For an *exhausted* job every chunk is `DONE` exactly once, so `CoordinatorServer` now reports the sum of validated `DONE` deltas; `FOUND`/stopped jobs still use the `max(...)` rule (the winning chunk never sends `DONE`). The change is confined to `coordinator/`.

## 3. Captured Execution Logs

Verbatim output of `java -cp out coordinator.FaultToleranceStressTest` (Windows 11, JDK 17, one machine):

```text
=== Scenario A: abrupt worker OS process kill
[coordinator] Registered worker-proc-1 (2 cores, DESKTOP)
[coordinator] Registered worker-proc-2 (2 cores, DESKTOP)
[coordinator] Disconnected worker-proc-1
[coordinator] Requeued chunk 0 from worker-proc-1
[coordinator] FOUND "z9x2a" by worker-proc-2 (chunk 87, lease 89)
[coordinator] Disconnected worker-proc-2
[PASS] Scenario A: kill detected in 15 ms, survivor found z9x2a in 9220 ms
=== Scenario B: silent network drop (half-open TCP)
[coordinator] Registered worker-wifi-drop (1 cores, DESKTOP)
[coordinator] Registered worker-survivor (4 cores, DESKTOP)
[worker-survivor] Registered with coordinator at 127.0.0.1:61450 (4 threads, DESKTOP)
[coordinator] [DEAD / heartbeat timeout] worker-wifi-drop: requeued chunk 0
[coordinator] FOUND "99999" by worker-survivor (chunk 60, lease 62)
[worker-survivor] FOUND match "99999" in chunk 60 (lease 62).
[coordinator] Disconnected worker-survivor
[PASS] Scenario B: DEAD detected, chunk requeued, survivor found 99999 in 9371 ms
=== Scenario C: stalled-but-alive worker (lease timeout)
[coordinator] Registered worker-stalled (1 cores, DESKTOP)
[coordinator] Registered worker-fast (1 cores, DESKTOP)
[coordinator] [LEASE EXPIRED] chunk 0 lease 1 held by worker-stalled: requeued
[coordinator] Ignoring stale/expired DONE for chunk 0 lease 1 from worker-stalled
[coordinator] Keyspace exhausted: NOT_FOUND
[coordinator] Disconnected worker-fast
[coordinator] Disconnected worker-stalled
[PASS] Scenario C: lease expired on alive worker, stale DONE ignored, new lease accepted
=== Scenario D: full L=5 exhaustion, 3 workers, external worker killed mid-run
[worker-in-1] Registered with coordinator at 127.0.0.1:61491 (2 threads, DESKTOP)
[worker-in-2] Registered with coordinator at 127.0.0.1:61491 (2 threads, DESKTOP)
[coordinator] Registered worker-in-1 (2 cores, DESKTOP)
[coordinator] Registered worker-in-2 (2 cores, DESKTOP)
[coordinator] Registered worker-ext (2 cores, DESKTOP)
[test] killed worker-ext after 15 completed chunks
[coordinator] Disconnected worker-ext
[coordinator] Requeued chunk 16 from worker-ext
[coordinator] Keyspace exhausted: NOT_FOUND
[worker-in-2] Received NO_MORE_WORK. Exiting cleanly.
[worker-in-1] Received NO_MORE_WORK. Exiting cleanly.
[coordinator] Disconnected worker-in-2
[coordinator] Disconnected worker-in-1
[PASS] Scenario D: NOT_FOUND, 61 chunks, 60466176 hashes in 8451 ms despite mid-run crash
[PASS] No leaked coordinator-lease-tracker / tcp-accept / worker-reader / worker-heartbeat / cracker-worker threads, no leaked child processes
All FaultToleranceStressTest scenarios passed.
```

Final `RESULT` summary printed by the coordinator CLI (`java -cp out coordinator.CoordinatorServer <hash of z9x2a> 5 5077 500000` with one worker):

```text
==================== RESULT ====================
FOUND     : z9x2a
Winner    : worker-demo (chunk 87, lease 88)
Elapsed   : 8294 ms
Hashes    : 43500000
Chunks    : 87
Throughput: 5244755 H/s
```

## 4. Manual Multi-Terminal / 2-Laptop LAN Failure Playbook

Setup (repo root on each machine, Java 17+, port 5000 open in the firewall):

```powershell
javac --release 17 -d out protocol/*.java network/*.java coordinator/*.java worker/*.java
```

**Coordinator (Laptop 1)** — use a hash that takes a while (`L=5`, target `99999`, the last candidate; ~60M hashes) and small chunks so many leases are in flight:

```powershell
ipconfig        # note the IPv4 address, e.g. 192.168.1.10
java -cp out coordinator.CoordinatorServer fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145 5 5000 500000
```

**Workers** (Laptop 1 terminal 2, Laptop 2 terminal):

```powershell
java -cp out worker.WorkerNode 192.168.1.10 5000 worker-A 4 DESKTOP     # Laptop 1
java -cp out worker.WorkerNode 192.168.1.10 5000 worker-B 4 DESKTOP     # Laptop 2
```

### Case 1 — Kill a worker terminal (`Ctrl+C`) mid-run
1. Wait until both workers log progress.
2. Press `Ctrl+C` in `worker-B`'s terminal.
3. **Expect** on the coordinator within ~1 s: `Disconnected worker-B` then `Requeued chunk N from worker-B`. `worker-A` finishes the job and the coordinator prints `FOUND : 99999`.

### Case 2 — Turn off Wi-Fi on Laptop 2 (half-open TCP)
1. While `worker-B` is cracking, disable Wi-Fi on Laptop 2 (no `FIN`/`RST` reaches the coordinator).
2. **Expect** after ~10 s (heartbeat timeout): `[DEAD / heartbeat timeout] worker-B: requeued chunk N`. `worker-A` picks up the requeued chunk and the job still completes.
3. Optionally re-enable Wi-Fi: the old `worker-B` connection is closed by the coordinator; restart `worker-B` to rejoin as a new worker.

### Case 3 — Slow worker exceeding the 20 s lease timeout
Chunks normally finish in well under 20 s, so make one artificially slow: restart the coordinator with a very large chunk size and throttle one worker.
1. Coordinator: `java -cp out coordinator.CoordinatorServer <hash> 5 5000 30000000` (2 chunks of ~30M).
2. Start `worker-slow` with **1 thread** on the slower laptop: `java -cp out worker.WorkerNode 192.168.1.10 5000 worker-slow 1 DESKTOP`, and `worker-fast` with many threads on the other laptop.
3. **Expect** when `worker-slow` holds a chunk past 20 s while still heartbeating: `[LEASE EXPIRED] chunk N lease L held by worker-slow: requeued`; `worker-fast` receives it with a new lease. When `worker-slow` eventually finishes: `Ignoring stale/expired DONE for chunk N lease L from worker-slow` — its result is discarded, and `worker-slow` stays connected and `ALIVE`.

## 5. Full-Suite Verification (JDK 17, `javac --release 17 -Xlint:all`)

No warnings in `coordinator/`. All 9 suites pass: `KeyspaceAndQueueTest`, `CoordinatorIntegrationTest`, `LeaseAndHeartbeatTrackerTest`, `FaultToleranceStressTest` (~28 s), `TcpNetworkTest`, `HeartbeatSenderTest`, `LocalCrackerTest`, `WorkerNodeTest`, `L6StabilityTest`.
