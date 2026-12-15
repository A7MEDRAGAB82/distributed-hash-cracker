# Team Contribution Contract — Distributed SHA-256 Hash Cracker

**Project:** Distributed SHA-256 Hash Cracker (Zero-Dependency Java 17)  
**Source of Truth:** Verified directly from repository `git log` history (`#1`–`#14`) and module ownership.

---

## Summary Matrix

| Member | Role | Core Modules | Key Deliverables |
| :--- | :--- | :--- | :--- |
| **Ahmed Ragab** | Coordinator, Fault Tolerance, Dashboard & Repo Lead | `coordinator/`, `docs/`, `README.md` | Keyspace & work queue, Coordinator TCP server, lease/heartbeat tracker, stress tests, live web dashboard, adaptive chunk sizer, browser mobile WebWorker client, documentation & PR merges |
| **Adham Mohamed Abdelkareem** | Worker Engine, Heartbeat, Mobile Termux & Benchmarks | `worker/`, `mobile/`, `benchmarks/`, `network/HeartbeatSender` | Base-36 converter, parallel SHA-256 cracker, TCP worker loop, periodic heartbeat sender, `L=6` 64-bit stability & chunk benchmark, Termux mobile worker, scaling benchmark suite & SVG charts |
| **Dewidar** | Wire Protocol & TCP Transport Layer | `protocol/`, `network/` | Sealed `Message` contract (8 message types), `ChunkTask` / `DeviceType`, `TcpServer`, `TcpClient`, `LineConnection`, and network test suites |

---

## Detailed Breakdown by Member

### 1. Ahmed Ragab (`Ahmed Ragab` / `Ahmed Ragab Ali`)
- **P0 (Setup & Architecture):** Repository structure, `.gitignore`, system architecture diagram (`docs/project_system_design.png`), and cluster hardware specs (`docs/hardware-specs.md`).
- **P1-1 (Keyspace & Queue):** `coordinator/KeyspaceManager.java`, `coordinator/ChunkQueue.java`, `coordinator/Chunk.java`, `coordinator/ChunkStatus.java`, `coordinator/KeyspaceAndQueueTest.java`.
- **P2-1 (Coordinator TCP Server):** `coordinator/CoordinatorServer.java`, `coordinator/WorkerSession.java`, `coordinator/CoordinatorIntegrationTest.java`, `docs/P2-1-coordinator-tcp-server.md`.
- **P3-1 (Lease & Heartbeat Tracker):** `coordinator/LeaseAndHeartbeatTracker.java`, `coordinator/LeaseAndHeartbeatTrackerTest.java`, `WorkerSession.Status` (`ALIVE`/`DEAD`/`DISCONNECTED`), stale `DONE`/`FOUND` protection, `docs/P3-1-lease-and-heartbeat-tracker.md`.
- **P3-3 (Fault Tolerance Stress Suite):** `coordinator/FaultToleranceStressTest.java` (multi-process `ProcessBuilder` kill, half-open TCP drop, lease timeout, `L=5` exhaustion), exact exhausted hash accounting, `docs/P3-3-fault-tolerance-tests.md`.
- **P4-1 (Live Dashboard & Adaptive Chunking):** `coordinator/DashboardServer.java` (`GET /`, `GET /api/metrics`), `coordinator/AdaptiveChunkSizer.java`, `coordinator/DashboardAndAdaptiveSizingTest.java`, `docs/P4-1-dashboard-and-adaptive-sizing.md`.
- **Browser Mobile Worker & Accuracy Fixes:** Pure-JS SHA-256 WebWorker client (`GET /mobile`, `/api/mobile/*`), worker remote `IP` tracking (`LineConnection.remoteIp()` + dashboard `IP` column), and lazy `workStartedAtNanos` elapsed timer.
- **Documentation & Integration:** `README.md`, `docs/report_draft.md`, and PR reviews/merges (`#1`–`#14`).

### 2. Adham Mohamed Abdelkareem
- **P1-2 (Parallel Cracking Engine):** `worker/KeyspaceConverter.java` (Base-36 mapping & SHA-256 helpers), `worker/ParallelCracker.java`, `worker/LocalCrackerTest.java`, `docs/P1-2-parallel-cracker.md`.
- **P2-2 (Worker TCP Client):** `worker/WorkerNode.java` (continuous pull loop + async `ABORT` reader), shared `ExecutorService` overload in `ParallelCracker.java`, `worker/WorkerNodeTest.java`, `docs/P2-2-worker-tcp-client.md`.
- **P2-3 (Periodic Heartbeat):** `network/HeartbeatSender.java`, `network/HeartbeatSenderTest.java`, `WorkerNode` heartbeat integration, `docs/P2-3-heartbeat-and-lan-tests.md`.
- **P3-2 (`L=6` Stability & Chunk Benchmark):** `worker/L6StabilityTest.java` (64-bit `L=6` keyspace bounds), `worker/ChunkSizeBenchmark.java`, `docs/P3-2-l6-and-chunk-benchmark.md`.
- **P4-2 (Mobile Termux Worker):** `mobile/MobileWorker.java`, `mobile/MobileWorkerTest.java`, `mobile/run-mobile-worker.sh`, `docs/P4-2-mobile-worker.md`.
- **P4-3 (Scaling Benchmarks & Charts):** `benchmarks/ScalingBenchmarkRunner.java`, `benchmarks/ReportChartGenerator.java`, `benchmarks/ScalingMetricsTest.java`, `benchmarks/results.csv`, `benchmarks/chunk_results.csv`, 4 SVG charts in `docs/charts/`, `docs/P4-3-scaling-benchmarks.md`.

### 3. Dewidar (`dewidar`)
- **Wire Protocol Contract (`protocol/`):**
  - `protocol/Message.java` (sealed interface + all 8 record types: `Register`, `GetChunk`, `Chunk`, `Heartbeat`, `Done`, `Found`, `Abort`, `NoMoreWork`),
  - `protocol/MessageType.java`, `protocol/ChunkTask.java`, `protocol/DeviceType.java`, `protocol/ProtocolConstants.java`.
- **Reusable TCP Transport (`network/`):**
  - `network/TcpServer.java` (multi-client accept loop & session threads),
  - `network/LineConnection.java` (thread-safe framing & parsing),
  - `network/TcpClient.java`,
  - `network/TcpServerTest.java`, `network/LineConnectionTest.java`, `network/TcpNetworkTest.java`.
