# Task P2-3 — Periodic Heartbeat Thread & Multi-Node LAN Integration Tests (`network/`, `worker/` & `docs/`)

## Overview

This task adds a reusable periodic `HEARTBEAT` background thread (`network/HeartbeatSender.java`), integrates it into the `WorkerNode` lifecycle (`worker/WorkerNode.java`), adds loopback verification suites (`network/HeartbeatSenderTest.java` and `worker/WorkerNodeTest.java`), and documents end-to-end multi-machine LAN verification across physical team machines.

All source files target **Java 17 (LTS)** (`javac --release 17`).

---

## Files Added / Updated

| File | Responsibility |
| :--- | :--- |
| `network/HeartbeatSender.java` | Reusable `AutoCloseable` periodic heartbeat sender backed by a single-threaded daemon `ScheduledExecutorService`. Sends `HEARTBEAT\|workerId\|hashesComputed\n` every `2000 ms` (configurable) using `TcpClient.send(...)`, stops automatically on `IOException`, and supports idempotent `close()` with guaranteed thread termination. |
| `network/HeartbeatSenderTest.java` | Loopback (`127.0.0.1`) verification suite testing periodic `HEARTBEAT` arrival with strictly increasing progress, idempotent `close()`, concurrent thread-safe `TcpClient.send(...)` alongside `DONE` frames, automatic stop on server disconnect, and zero leaked `worker-heartbeat-*` threads. |
| `worker/WorkerNode.java` | Wired `HeartbeatSender` right after `REGISTER` using `totalHashesComputed::sum` (`LongAdder`), guaranteed clean teardown inside `finally` on every exit path (`FOUND`, `ABORT`, `NO_MORE_WORK`, disconnect), added configurable `heartbeatIntervalMs` constructor overload, and logged per-worker stop latency after `ABORT`. |
| `worker/WorkerNodeTest.java` | Added live periodic `HEARTBEAT` integration test during an active `L = 6` chunk (`+ ABORT < 1s`) and extended leaked-thread assertions to verify zero leaked `worker-heartbeat-*` threads. |

---

## Key Design Decisions

1. **Single-Threaded Daemon Scheduler (`ScheduledExecutorService`):**
   - `HeartbeatSender` creates one daemon thread named `worker-heartbeat-<workerId>` using `scheduleWithFixedDelay(..., intervalMs, intervalMs, MILLISECONDS)` with a default interval of `2,000 ms` (well inside the `2–3 s` protocol contract and safely below the Coordinator's `10 s` heartbeat timeout).
   - Initial delay equals `intervalMs` so a redundant `HEARTBEAT|workerId|0` is not sent 1 ms after `REGISTER`.
2. **Thread-Safe Wire Sharing (`TcpClient.send`):**
   - `LineConnection.send(...)` synchronizes every complete protocol line write on `sendLock`, allowing the heartbeat thread and the worker loop thread (`GET_CHUNK`, `DONE`, `FOUND`) to share one `TcpClient` safely with zero interleaved frames.
3. **Graceful Disconnect & Zero Leaked Threads:**
   - On `IOException`, the scheduler thread sets `closed = true`, cancels its `ScheduledFuture`, and calls `scheduler.shutdown()` (non-blocking from inside the scheduler thread).
   - `WorkerNode` closes `TcpClient` and calls `heartbeatSender.close()` inside `finally` (cancelling the task, calling `shutdownNow()`, and awaiting termination), guaranteeing clean exit on `FOUND`, `ABORT`, `NO_MORE_WORK`, and unexpected disconnects.

---

## How to Compile & Run Local Tests (Java 17)

From the repository root (`distributed-hash-cracker/`):

```powershell
# 1) Compile all modules targeting Java 17
javac --release 17 -Xlint:all -d out protocol\*.java network\*.java coordinator\*.java worker\*.java

# 2) Run HeartbeatSender and WorkerNode loopback tests
java -cp out network.HeartbeatSenderTest
java -cp out worker.WorkerNodeTest

# 3) Run full Coordinator + Worker integration & fault-tolerance suites
java -cp out coordinator.CoordinatorIntegrationTest
java -cp out coordinator.LeaseAndHeartbeatTrackerTest
```

---

## Local Loopback Verification Results (`JDK 17.0.21.1`)

All 8 repository test suites passed under Temurin `JDK 17.0.21.1`:
- `network.HeartbeatSenderTest` — **PASS** (4 periodic incrementing frames, concurrent `DONE` + `HEARTBEAT` intact, auto-stop on disconnect, zero leaked `worker-heartbeat-*` threads)
- `worker.WorkerNodeTest` — **PASS** (sequential chunks, `FOUND`, mid-chunk `ABORT` in `5 ms`, disconnect cleanup in `0 ms`, live periodic `HEARTBEAT` with `10,014,720` hashes + `ABORT` in `0 ms`, zero leaked threads)
- `coordinator.CoordinatorIntegrationTest` — **PASS** (multi-worker `FOUND` + `ABORT` full stop in `5 ms`, `NOT_FOUND` exhaustion, heartbeat/DONE accounting, mid-job disconnect recovery, zero leaked threads)
- `coordinator.LeaseAndHeartbeatTrackerTest` — **PASS**
- `coordinator.KeyspaceAndQueueTest`, `network.TcpNetworkTest`, `worker.LocalCrackerTest`, `worker.L6StabilityTest` — **PASS**

---

## Multi-Machine Physical LAN Verification (At Least 2 Physical Machines)

> **Status:** `PENDING` — Run the 4 standard `L = 5` test vectors + live heartbeat check across at least 2 physical team laptops on the same LAN, then record the exact measured results below before opening the Pull Request.

### Machines Used

| Role | Member | Machine / CPU | Threads | Local LAN IP |
| :--- | :--- | :--- | :---: | :--- |
| Coordinator + Worker 1 | Adham | AMD Ryzen 7 7435HS (8C / 16T) | 16 | `<COORDINATOR_IP>` |
| Worker 2 | `<TEAMMATE>` | `<CPU>` | `<THREADS>` | `<WORKER2_IP>` |

### LAN Test Commands

On **Machine 1 (Coordinator)** — run each of the 4 standard `L = 5` test vectors on TCP port `5000` (default chunk size `1,000,000`, charset `abcdefghijklmnopqrstuvwxyz0123456789`):

```powershell
# Case 1 — Lower bound (expected: aaaaa)
java -cp out coordinator.CoordinatorServer ed968e840d10d2d313a870bc131a4e2c311d7ad09bdf32b3418147221f51a6e2 5 5000 1000000

# Case 2 — Medium run (expected: z9x2a)
java -cp out coordinator.CoordinatorServer 4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f 5 5000 1000000

# Case 3 — Upper bound (expected: 99999)
java -cp out coordinator.CoordinatorServer fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145 5 5000 1000000

# Case 4 — Exhaustion (expected: NOT_FOUND)
java -cp out coordinator.CoordinatorServer 0000000000000000000000000000000000000000000000000000000000000000 5 5000 1000000
```

On **Machine 1 (Worker 1)** and **Machine 2 (Worker 2)** — connect to `<COORDINATOR_IP>:5000`:

```powershell
# Machine 1 (Worker 1)
java -cp out worker.WorkerNode <COORDINATOR_IP> 5000 worker-adham 16 DESKTOP

# Machine 2 (Worker 2)
java -cp out worker.WorkerNode <COORDINATOR_IP> 5000 worker-<teammate> <threads> DESKTOP
```

To confirm live `HEARTBEAT` survival past the `10 s` Coordinator timeout on LAN (using a single long `L = 6` chunk of `180,000,000` candidates with `1` thread on Worker 2 so no `DONE` is sent for `> 10 s`):

```powershell
# Coordinator (L=6, chunkSize=180,000,000)
java -cp out coordinator.CoordinatorServer 0000000000000000000000000000000000000000000000000000000000000000 6 5000 180000000

# Worker 2 (1 thread -> takes ~12-15s per chunk; stays ALIVE thanks to 2s HEARTBEATs)
java -cp out worker.WorkerNode <COORDINATOR_IP> 5000 worker-<teammate> 1 DESKTOP
```

### Physical LAN Test Results

| Case | Target Hash (`L = 5`) | Expected | Observed Result | Winner | Total Time (ms) | Measured ABORT Stop Latency | Clean Exit |
| :--- | :--- | :--- | :--- | :--- | ---: | ---: | :---: |
| Lower bound | `ed968e84...51a6e2` | `aaaaa` | `PENDING` | `PENDING` | `-` | `-` | `-` |
| Medium run | `4bb69746...bd75f` | `z9x2a` | `PENDING` | `PENDING` | `-` | `-` | `-` |
| Upper bound | `fd5f56b4...186145` | `99999` | `PENDING` | `PENDING` | `-` | `-` | `-` |
| Exhaustion | `00000000...000000` | `NOT_FOUND` | `PENDING` | `N/A` | `-` | `N/A` | `-` |

- **Heartbeat Confirmation over LAN:** `PENDING`
- **Cluster ABORT Stop Latency (< 1 second):** `PENDING`
