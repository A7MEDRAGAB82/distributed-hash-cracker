# Distributed SHA-256 Hash Cracker (Zero-Dependency Java 17)

**Course:** Distributed Systems — `[Alexandria University, Faculty of Science — Fall 2026–2027]`  
**Team Members:** Ahmed, Adham, Dewidar  
**Constraint:** Pure zero-dependency Java 17 (`javac --release 17`, standard JDK libraries only)

---

## 1. System Architecture & Design Decisions

The system implements a pull-based **Coordinator–Worker** architecture over TCP sockets (default port `5000`) to brute-force fixed-length SHA-256 hashes over a Base-36 alphabet (`a–z`, `0–9`, $|C| = 36$).

- **Transport & Compact Keyspace Encoding:** `CoordinatorServer` accepts connections via `TcpServer` and `LineConnection`, exchanging pipe-delimited UTF-8 frames (`Message`: `REGISTER`, `GET_CHUNK`, `CHUNK`, `HEARTBEAT`, `DONE`, `FOUND`, `ABORT`, `NO_MORE_WORK`). Instead of streaming candidate strings over the network, `KeyspaceManager` partitions $[0, 36^L)$ into numeric `[start, end)` `ChunkTask` ranges. Workers (`WorkerNode` + `ParallelCracker`) map indices back to strings locally via `KeyspaceConverter` (Base-36 division/modulo) using thread-local, lock-free `MessageDigest` instances and allocation-free ASCII scratch buffers, flushing progress to a `LongAdder` every `4,096` hashes.
- **Dynamic & Adaptive Chunking:** `ChunkQueue` dispatches work on demand so faster nodes pull more chunks without static barriers. `AdaptiveChunkSizer` starts `DESKTOP` workers at `baseChunkSize` (`1,000,000`–`5,000,000`) and `MOBILE` workers at `baseChunkSize / 10` (`100,000`). If a worker's measured rate (`hps`) predicts a duration above `targetChunkDurationMs` (`4,000 ms`), the next chunk shrinks to $\text{hps} \times 4\text{ s}$ (clamped to `[50,000, cap]`), and each lease expiration halves the cap. This is vital on our heterogeneous cluster, where AMD Ryzen CPUs have hardware `SHA-NI` while the Intel i7-8850H does not.
- **Fault Tolerance & Sub-Second Global Cancellation (`< 1 s`):** `HeartbeatSender` reports cumulative hashes every `2,000 ms`. `LeaseAndHeartbeatTracker` sweeps every `1,000 ms` with a `10,000 ms` heartbeat timeout (marks silent/half-open workers `DEAD`, closes sockets, requeues chunks) and a `20,000 ms` lease timeout (requeues overdue chunks from slow-but-alive workers while rejecting stale `DONE`/`FOUND` replies). TCP disconnects (`onDisconnected`) requeue chunks immediately. For `< 1 s` global cancellation, once `CoordinatorServer` verifies a `FOUND` plaintext and wins the `AtomicBoolean` gate, it immediately broadcasts `ABORT|plaintext` to all active TCP connections; each `WorkerNode`'s dedicated `worker-reader-*` thread flips the shared `AtomicBoolean stopFlag`, which `ParallelCracker` polls **on every single candidate iteration** (`!stopFlag.get()`), halting all threads and cleanly shutting down the `ExecutorService`. Browser workers poll `GET /api/mobile/status` every `300 ms` and invoke `worker.terminate()`.
- **Measurement Accuracy:** `CoordinatorServer` initializes `workStartedAtNanos` via a lazy `AtomicLong` CAS on the first worker registration or chunk lease, excluding pre-connect idle wait from `Elapsed` time, `RESULT` throughput, and `/api/metrics`.
- **Bonus Features:** `DashboardServer` (`com.sun.net.httpserver.HttpServer`, default port `8080`, configurable e.g. `8090`) serves an offline dark-mode UI (`GET /`) and `GET /api/metrics` (progress, cluster `H/s` sparkline, adaptive chunk sizes, `ACTIVE`/`DEAD`/`DISCONNECTED` badges, and remote `IP` column). `GET /mobile` provides a zero-install phone client running 2 inline-Blob WebWorkers with Pure-JS SHA-256 (avoiding `window.crypto.subtle` non-HTTPS LAN restrictions) and adaptive mobile chunks (`baseChunkSize / 20`, clamped to `50,000`).

---

## 2. Cluster Hardware & Environment

| Member | Role | CPU | Cores / Threads | RAM | OS / JDK |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **Ahmed** | Coordinator + Worker | Intel Core i7-8850H | 6C / 12T | 32 GB | Windows / Java 17 |
| **Adham** | Worker | AMD Ryzen 7 7435HS (3.10 GHz) | 8C / 16T | 16 GB | Windows 11 Home (26300) / OpenJDK 25.0.5 LTS |
| **Dewidar** | Worker | AMD Ryzen 5 5600H | 6C / 12T | 16 GB DDR4 | Windows 11 Pro (26300) / Amazon Corretto 23.0.2 |

*Note: If a smartphone joins during the live demo via `/mobile`, its device model, OS, and browser can be appended as an optional 4th row.*

---

## 3. Verification & Functional Test Results (Completed)

All modules compile cleanly under `javac --release 17 -Xlint:all` with **0 warnings in `coordinator/`**, and **10/10 automated test suites** pass: `KeyspaceAndQueueTest`, `CoordinatorIntegrationTest`, `LeaseAndHeartbeatTrackerTest`, `FaultToleranceStressTest`, `DashboardAndAdaptiveSizingTest`, `TcpNetworkTest`, `HeartbeatSenderTest`, `LocalCrackerTest`, `WorkerNodeTest`, and `L6StabilityTest`.

- **4/4 Functional Boundary Vectors Verified:** `aaaaa` (index `0`), `z9x2a` (mid-range), `99999` (index `60,466,175`), and `0000...0000` (`NOT_FOUND` full `L=5` exhaustion of `60,466,176` candidates across `61` chunks with mid-run OS process kill).
- **Mobile Browser E2E Proof:** The browser-based mobile WebWorker client (`mobile-web-1`, 2 WebWorkers) cracked `z9x2a` (`L=5`, `60,466,176` candidates) in **`13,519 ms`**, computing **`43,604,177` hashes** across **`872` adaptive chunks** at **`3.23 MH/s`**, confirming exact Pure-JS SHA-256 + Base-36 parity with Java and accurate lazy elapsed timing.

![Dashboard Screenshot](<!-- TODO: insert path -->)

---

## 4. Local Multi-Core Speedup & Chunk Size Trade-off (Completed)

Measured locally on **Ahmed's Intel Core i7-8850H (6C/12T)** at `L = 5` (`60,466,176` candidates, target `0000...0000` `NOT_FOUND`, dashboard disabled via `-1`, lazy timer active):

| Run | Threads | Chunk Size | Chunks | Elapsed (ms) | Throughput (MH/s) | Comparison |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **Run A (1T Baseline)** | 1 | `1,000,000` | 61 | `20,819` | `2.90` | `1.00×` baseline |
| **Run B (6 Physical Cores)** | 6 | `1,000,000` | 61 | `6,231` | `9.70` | **`3.34×` multi-core speedup** |
| **Run C (Small Chunks)** | 6 | `50,000` | 1,210 | `7,294` | `8.29` | **`+17.1%` elapsed overhead vs. Run B** |

- **Multi-Core Scaling:** Because each thread in `ParallelCracker` owns a lock-free `MessageDigest` and scratch buffers with zero shared contention in the hot loop, scaling from 1 thread to 6 physical cores achieves **`3.34×` speedup** (`20,819 ms` $\to$ `6,231 ms`, limited primarily by multi-core turbo clock throttling under sustained load).
- **Chunk Size Trade-off (Network Latency vs. Straggler Delay):** Shrinking chunks to `50,000` (Run C) increases dispatches from `61` to `1,210` (~20× more TCP round-trips and coordinator lock acquisitions), adding **`+17.1%` wall-clock overhead** and dropping throughput by `14.6%` (`9.70` $\to$ `8.29 MH/s`). Conversely, overly large chunks (e.g., `20,000,000+`) cause severe **tail straggler delay** when a slower non-`SHA-NI` laptop or mobile worker holds the final giant chunk while faster Ryzen nodes sit idle, and waste more work upon crashes. `AdaptiveChunkSizer` resolves both extremes by keeping desktop chunks at `1M–5M`, capping mobile chunks at `50k–100k`, and dynamically scaling per worker toward a `4,000 ms` target duration.

---

## 5. Multi-Device Scaling Benchmarks (`L = 6`) — `[PENDING]`

**Methodology:** Full keyspace exhaustion at `L = 6` (`36^6 = 2,176,782,336` candidates, target `0000...0000` `NOT_FOUND`), `baseChunkSize = 5,000,000`, dashboard disabled (`-1`), all laptops on AC power, lazy `workStartedAtNanos` timer active.

| Configuration | Active Nodes | Elapsed (ms) | Cluster Throughput (MH/s) | Speedup |
| :--- | :---: | :---: | :---: | :---: |
| **1 Node (Adham)** | 1 | `[PENDING]` | `[PENDING]` | `[PENDING]` |
| **2 Nodes (Adham + Dewidar)** | 2 | `[PENDING]` | `[PENDING]` | `[PENDING]` |
| **3 Nodes (Adham + Dewidar + Ahmed)** | 3 | `[PENDING]` | `[PENDING]` | `[PENDING]` |

**Scaling Chart (`benchmarks/results.csv` / SVG):** `[PENDING]`

> **Heterogeneous Scaling Expectation:** Because the single-node baseline begins on the fastest `SHA-NI`-accelerated node (Adham's Ryzen 7 7435HS), adding slower nodes—especially Ahmed's non-`SHA-NI` Intel i7-8850H—is expected to yield sub-linear speedup while still reducing total wall-clock time via dynamic chunking.

---

## 6. Live Fault Tolerance & Dynamic Join Evaluation — `[PENDING]`

- **Mid-Run Node Join Observation:** `[PENDING]`
- **Live Wi-Fi Disconnect Recovery:** Time to detect `DEAD`: `[PENDING]` ms | Requeued chunks: `[PENDING]` | Lost keyspace: `[PENDING]`
- **Live Dashboard Capture:** `![Live Cluster Dashboard](<!-- TODO: insert path -->)` `[PENDING]`
