# Distributed SHA-256 Hash Cracker (Zero-Dependency Java 17)

**Course:** Distributed Systems — `[COURSE_CODE / TERM PLACEHOLDER]`  
**Team Members:** Ahmed, Adham, Dewidar  
**Implementation Constraint:** Pure zero-dependency Java 17 (`javac --release 17`, standard JDK libraries only)

---

## 1. System Architecture & Design Decisions

The system implements a pull-based **Coordinator–Worker** architecture over TCP sockets (default port `5000`) to brute-force fixed-length SHA-256 hashes over a Base-36 alphabet (`a–z`, `0–9`, $|C| = 36$).

- **Transport & Compact Keyspace Encoding:** `CoordinatorServer` accepts connections via `TcpServer` and `LineConnection`, exchanging pipe-delimited UTF-8 frames (`Message`: `REGISTER`, `GET_CHUNK`, `CHUNK`, `HEARTBEAT`, `DONE`, `FOUND`, `ABORT`, `NO_MORE_WORK`). Instead of streaming candidate strings over the network, `KeyspaceManager` partitions the numeric keyspace $[0, 36^L)$ into `[start, end)` `ChunkTask` ranges. Workers (`WorkerNode` + `ParallelCracker`) map numeric indices back to strings locally using `KeyspaceConverter` (Base-36 division/modulo), keeping network overhead negligible.
- **Dynamic & Adaptive Chunking:** `ChunkQueue` dispatches work on demand so faster nodes pull more chunks without static barriers. `AdaptiveChunkSizer` tailors chunk sizes per worker: `DESKTOP` nodes start at `baseChunkSize` (e.g., `1,000,000`), while `MOBILE` nodes start at `baseChunkSize / 10` (`100,000`). If a worker's measured throughput (`hps`) predicts a chunk duration exceeding `targetChunkDurationMs` (`4,000 ms`), the next chunk shrinks to $\text{hps} \times 4\text{ s}$ (clamped to `[50,000, cap]`), and each lease expiration halves the worker's cap. This is essential for our heterogeneous cluster: AMD Ryzen CPUs accelerate SHA-256 via hardware `SHA-NI` instructions, whereas the Intel Core i7-8850H lacks `SHA-NI`; adaptive pull-based chunking prevents straggler delays.
- **Fault Tolerance & Early Termination:** `HeartbeatSender` transmits cumulative hash progress every `2,000 ms`. On the coordinator, `LeaseAndHeartbeatTracker` runs a `1,000 ms` sweep enforcing two independent thresholds: a **heartbeat timeout** (`10,000 ms`) marks silent/half-open workers `DEAD`, closes their socket, and requeues their active chunks; a **lease timeout** (`20,000 ms`) revokes and requeues overdue chunks from slow-but-alive workers while rejecting stale `DONE`/`FOUND` replies with mismatched `(chunkId, leaseId, session)`. TCP disconnects (`onDisconnected`) trigger immediate chunk requeuing. When any worker submits a SHA-256-verified `FOUND`, `CoordinatorServer` uses an `AtomicBoolean` gate so only the first winner is accepted and immediately broadcasts `ABORT|plaintext` to halt all peers in $< 1\text{ s}$.
- **Measurement Accuracy:** `CoordinatorServer` tracks `workStartedAtNanos` via a lazy `AtomicLong` CAS initialized only on the first worker registration or chunk lease, excluding pre-connect idle waiting from `JobResult.elapsedMillis()`, `RESULT` throughput, and `/api/metrics`.
- **Bonus Features:**
  - *Live HTTP Monitoring Dashboard:* `DashboardServer` (using `com.sun.net.httpserver.HttpServer`, default CLI port `8080` or configurable e.g. `8090`) serves an offline dark-mode UI (`GET /`) and `GET /api/metrics` JSON feed showing progress, live cluster `H/s` sparkline, adaptive chunk sizes, worker status (`ACTIVE`/`DEAD`/`DISCONNECTED`), and remote `IP` addresses.
  - *Zero-Install Browser Mobile Worker:* `GET /mobile` serves a phone-friendly page running 2 inline-Blob WebWorkers with Pure-JS SHA-256 (avoiding `window.crypto.subtle`, which browsers block on non-HTTPS LAN URLs) and identical Base-36 mapping. Workers register via `POST /api/mobile/register`, pull small adaptive chunks (`baseChunkSize / 20`, clamped to `50,000`) via `POST /api/mobile/chunk`, and poll `GET /api/mobile/status` every `300 ms` to call `worker.terminate()` within $< 1\text{ s}$ on `ABORT`.

---

## 2. Cluster Hardware & Environment

| Member | Role | CPU | Cores / Threads | RAM | OS / JDK |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **Ahmed** | Coordinator + Worker | Intel Core i7-8850H | 6C / 12T | 32 GB | Windows / Java 17 |
| **Adham** | Worker | AMD Ryzen 7 7435HS (3.10 GHz) | 8C / 16T | 16 GB | Windows 11 Home (26300) / OpenJDK 25.0.5 LTS |
| **Dewidar** | Worker | AMD Ryzen 5 5600H | 6C / 12T | 16 GB DDR4 | Windows 11 Pro (26300) / Amazon Corretto 23.0.2 |

---

## 3. Verification & Functional Test Results (Completed)

All modules compile cleanly under `javac --release 17 -Xlint:all` with **0 warnings in `coordinator/`**, and **10/10 automated test suites** pass:
- `coordinator.KeyspaceAndQueueTest`
- `coordinator.CoordinatorIntegrationTest`
- `coordinator.LeaseAndHeartbeatTrackerTest`
- `coordinator.FaultToleranceStressTest`
- `coordinator.DashboardAndAdaptiveSizingTest`
- `network.TcpNetworkTest`
- `network.HeartbeatSenderTest`
- `worker.LocalCrackerTest`
- `worker.WorkerNodeTest`
- `worker.L6StabilityTest`

**Functional Boundary & E2E Proofs:**
- **4/4 Boundary Vectors Verified:** `aaaaa` (index `0`), `z9x2a` (mid-range), `99999` (index `60,466,175`), and `0000...0000` (`NOT_FOUND` full `L=5` exhaustion of `60,466,176` candidates across `61` chunks with mid-run OS process kill).
- **Mobile Browser E2E Proof:** A real phone browser worker (`mobile-web-1`) cracked `z9x2a` (`L=5`, `60,466,176` candidates) in **`13,519 ms`**, computing **`43,604,177` hashes** across **`872` adaptive chunks** at **`3.23 MH/s`**, confirming exact Pure-JS SHA-256 + Base-36 parity with Java and accurate lazy elapsed timing.

![Dashboard Screenshot](<!-- TODO: insert path -->)

---

## 4. Performance Scaling Benchmarks (`L = 6`) — `[PENDING]`

**Methodology:** Full keyspace exhaustion at `L = 6` (`36^6 = 2,176,782,336` candidates, unmatchable target `0000...0000` yielding `NOT_FOUND`), `baseChunkSize = 5,000,000`, dashboard disabled (port `-1`), all laptops on AC power, with the lazy `workStartedAtNanos` elapsed timer active.

| Configuration | Active Nodes | Elapsed (ms) | Cluster Throughput (MH/s) | Speedup | Efficiency (%) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **1 Node (Adham)** | 1 | `[PENDING]` | `[PENDING]` | `[PENDING]` | `[PENDING]` |
| **2 Nodes (Adham + Dewidar)** | 2 | `[PENDING]` | `[PENDING]` | `[PENDING]` | `[PENDING]` |
| **3 Nodes (Adham + Dewidar + Ahmed)** | 3 | `[PENDING]` | `[PENDING]` | `[PENDING]` | `[PENDING]` |

**Scaling Chart (`benchmarks/results.csv` / SVG):** `[PENDING]`

> **Heterogeneous Scaling Expectation:** Because the single-node baseline begins on the fastest `SHA-NI`-accelerated node (Adham's Ryzen 7 7435HS), adding slower nodes—especially Ahmed's non-`SHA-NI` Intel i7-8850H—is expected to yield sub-linear speedup and efficiency below 100%, while still reducing total wall-clock time via dynamic chunking.

---

## 5. Live Fault Tolerance & Dynamic Join Evaluation — `[PENDING]`

- **Mid-Run Node Join Observation:** `[PENDING]`
- **Live Wi-Fi Disconnect Recovery:** Time to detect `DEAD`: `[PENDING]` ms | Requeued chunks: `[PENDING]` | Lost keyspace: `[PENDING]`
- **Live Dashboard Capture:** `![Live Cluster Dashboard](<!-- TODO: insert path -->)` `[PENDING]`
