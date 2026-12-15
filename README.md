# Distributed SHA-256 Hash Cracker

A modular, fault-tolerant **Coordinator–Worker** distributed task execution system built in **pure zero-dependency Java 17** (`javac --release 17`). Designed to run across heterogeneous localhost/LAN clusters (Windows/Linux laptops, Android Termux, and zero-install mobile browsers) over raw TCP sockets and an embedded HTTP dashboard.

---

## Key Features

- **Zero External Dependencies:** Built strictly with JDK 17 standard libraries (`java.net`, `java.security.MessageDigest`, `java.util.concurrent`, `com.sun.net.httpserver`).
- **Compact Keyspace Encoding:** Instead of sending candidate strings over the network, `KeyspaceManager` partitions the Base-36 keyspace (`a–z`, `0–9`, $36^L$) into numeric `[start, end)` `ChunkTask` ranges. Workers map indices to candidate strings locally via `KeyspaceConverter`.
- **Multi-Threaded Cracking Engine:** `ParallelCracker` reuses a fixed thread pool and thread-local `MessageDigest` instances with zero-allocation ASCII byte buffers and batched progress updates (`LongAdder`).
- **Adaptive Chunk Sizing (`AdaptiveChunkSizer`):**
  - `DESKTOP` workers start at `baseChunkSize` (default `1,000,000`).
  - `MOBILE` workers start at `baseChunkSize / 10` (`100,000`), and browser WebWorkers start at `baseChunkSize / 20` (clamped to `50,000`).
  - Dynamically shrinks chunks for slower nodes targeting a `4,000 ms` chunk duration (floor `50,000`) and halves a worker's cap on lease expiration—eliminating straggler delays on heterogeneous CPUs (e.g., `SHA-NI` Ryzen vs. non-`SHA-NI` Intel).
- **Fault Tolerance & Early Termination (`LeaseAndHeartbeatTracker`):**
  - Workers send cumulative `HEARTBEAT` progress every `2,000 ms` (`HeartbeatSender`).
  - **Heartbeat Timeout (`10,000 ms`):** Silent/half-open workers are marked `DEAD`, their sockets are closed, and all their active chunks are requeued.
  - **Lease Timeout (`20,000 ms`):** Overdue chunks from slow-but-alive workers are revoked and requeued with a new `leaseId`, while stale `DONE`/`FOUND` submissions are rejected.
  - **Immediate Disconnect Recovery:** TCP socket drops immediately requeue in-flight chunks.
  - **Sub-Second `ABORT`:** On the first verified `FOUND`, `CoordinatorServer` broadcasts `ABORT|<plaintext>` to halt all peers in $< 1\text{ s}$.
- **Live Web Dashboard & Browser Mobile Worker (`DashboardServer`):**
  - `GET /` & `GET /api/metrics` (default port `8080`): Self-contained offline dark-mode UI with live cluster `H/s` sparkline, progress bar, per-worker status (`ACTIVE` / `DEAD` / `DISCONNECTED`), adaptive chunk sizes, and remote `IP` column.
  - `GET /mobile`: Zero-install phone client running 2 inline-Blob WebWorkers with **Pure-JS SHA-256** (works over plain HTTP LAN URLs without `crypto.subtle`) and `300 ms` abort polling.

---

## System Architecture

![Project System Design](docs/project_system_design.png)

```mermaid
flowchart LR
    subgraph Coordinator["Coordinator Node (coordinator/)"]
        CS["CoordinatorServer<br/>TCP :5000"]
        KQ["KeyspaceManager &<br/>ChunkQueue"]
        LT["LeaseAndHeartbeatTracker<br/>10s HB / 20s Lease"]
        AS["AdaptiveChunkSizer<br/>Desktop / Mobile / Rate"]
        DS["DashboardServer<br/>HTTP :8080 (/ & /mobile)"]
        CS --> KQ
        CS --> LT
        CS --> AS
        DS <--> CS
    end

    subgraph DesktopWorkers["Desktop Workers (worker/)"]
        W1["WorkerNode (TCP)<br/>ParallelCracker + HeartbeatSender (2s)"]
        W2["WorkerNode (TCP)<br/>ParallelCracker + HeartbeatSender (2s)"]
    end

    subgraph MobileWorkers["Mobile Workers"]
        M1["mobile/MobileWorker<br/>(Termux / Android, DeviceType.MOBILE)"]
        M2["Phone Browser (/mobile)<br/>2x Pure-JS SHA-256 WebWorkers"]
    end

    W1 <-->|"REGISTER / GET_CHUNK / CHUNK<br/>HEARTBEAT / DONE / FOUND / ABORT"| CS
    W2 <-->|"TCP Line Protocol (|)"| CS
    M1 <-->|"TCP Line Protocol (|)"| CS
    M2 <-->|"HTTP JSON (/api/mobile/*)"| DS
```

### Wire Protocol (`protocol/Message.java`)

Pipe-delimited (`|`), newline-terminated (`\n`) UTF-8 frames over TCP:

| Direction | Message | Semantics |
| :--- | :--- | :--- |
| Worker $\to$ Coord | `REGISTER\|workerId\|cores\|deviceType` | Registers `DESKTOP` or `MOBILE` worker |
| Worker $\to$ Coord | `GET_CHUNK\|workerId` | Pulls next available/requeued chunk |
| Coord $\to$ Worker | `CHUNK\|chunkId\|leaseId\|start\|end\|targetHash\|length\|charset` | Assigns `[start, end)` range with lease |
| Worker $\to$ Coord | `HEARTBEAT\|workerId\|hashesComputed` | Cumulative hashes computed (every `2s`) |
| Worker $\to$ Coord | `DONE\|workerId\|chunkId\|leaseId\|hashesComputed` | Per-chunk completion + delta hashes |
| Worker $\to$ Coord | `FOUND\|workerId\|chunkId\|leaseId\|plaintext` | Verified match submission |
| Coord $\to$ Worker | `ABORT\|plaintext` | Immediate cluster-wide stop broadcast |
| Coord $\to$ Worker | `NO_MORE_WORK` | Keyspace exhausted (`NOT_FOUND`) |

---

## Project Structure

```text
distributed-hash-cracker/
├── protocol/       # Message sealed interface, MessageType, ChunkTask, DeviceType, ProtocolConstants
├── network/        # TcpServer, TcpClient, LineConnection, HeartbeatSender + network tests
├── coordinator/    # CoordinatorServer, KeyspaceManager, ChunkQueue, WorkerSession,
│                   # LeaseAndHeartbeatTracker, AdaptiveChunkSizer, DashboardServer + tests
├── worker/         # WorkerNode, ParallelCracker, KeyspaceConverter, ChunkSizeBenchmark + tests
├── mobile/         # MobileWorker (Termux/Android wrapper), MobileWorkerTest, run-mobile-worker.sh
├── benchmarks/     # ScalingBenchmarkRunner, ReportChartGenerator, ScalingMetricsTest, CSV results
└── docs/           # Phase docs (P1-2..P4-3), hardware specs, report draft, system design diagram
```

---

## Quick Start

### 1. Compile (Java 17)

```bash
javac --release 17 -Xlint:all -d out protocol/*.java network/*.java coordinator/*.java worker/*.java
```

*(Optionally include `mobile/*.java` and `benchmarks/*.java` when running mobile or benchmark classes.)*

### 2. Start the Coordinator

```bash
java -cp out coordinator.CoordinatorServer <targetHash> [length] [port] [chunkSize] [charset] [dashboardPort]
```

**Defaults:** `length = 5`, `port = 5000`, `chunkSize = 1000000`, `charset = abcdefghijklmnopqrstuvwxyz0123456789`, `dashboardPort = 8080` (`-1` disables dashboard).

Example (cracking `"z9x2a"` at `L = 5` with Live Dashboard on port `8080`):
```bash
java -cp out coordinator.CoordinatorServer 4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f 5 5000 1000000
```

- **Live Dashboard:** `http://<COORDINATOR_IP>:8080`
- **Browser Mobile Worker:** `http://<COORDINATOR_IP>:8080/mobile`

### 3. Start Workers

```bash
java -cp out worker.WorkerNode [host] [port] [workerName] [threads] [deviceType]
```

Examples:
```bash
# Desktop worker on LAN
java -cp out worker.WorkerNode 192.168.1.10 5000 worker-adham 16 DESKTOP

# Mobile worker (Termux / Android)
java -cp out mobile.MobileWorker 192.168.1.10 5000 phone-1 4
```

Or simply open `http://192.168.1.10:8080/mobile` in any mobile browser and tap **Join Cluster**.

---

## Running Automated Tests

All 10 core Java test suites pass under Java 17:

```bash
java -cp out coordinator.KeyspaceAndQueueTest
java -cp out coordinator.CoordinatorIntegrationTest
java -cp out coordinator.LeaseAndHeartbeatTrackerTest
java -cp out coordinator.FaultToleranceStressTest
java -cp out coordinator.DashboardAndAdaptiveSizingTest
java -cp out network.TcpNetworkTest
java -cp out network.HeartbeatSenderTest
java -cp out worker.LocalCrackerTest
java -cp out worker.WorkerNodeTest
java -cp out worker.L6StabilityTest
```

---

## Documentation

- [Technical Report Draft](docs/report_draft.md)
- [Hardware & Cluster Specs](docs/hardware-specs.md)
- [P2-1 Coordinator TCP Server](docs/P2-1-coordinator-tcp-server.md) · [P2-2 Worker TCP Client](docs/P2-2-worker-tcp-client.md) · [P2-3 Heartbeat & LAN Tests](docs/P2-3-heartbeat-and-lan-tests.md)
- [P3-1 Lease & Heartbeat Tracker](docs/P3-1-lease-and-heartbeat-tracker.md) · [P3-3 Fault Tolerance Stress Tests](docs/P3-3-fault-tolerance-tests.md)
- [P4-1 Live Dashboard & Adaptive Sizing](docs/P4-1-dashboard-and-adaptive-sizing.md) · [P4-2 Mobile Worker](docs/P4-2-mobile-worker.md) · [P4-3 Scaling Benchmarks](docs/P4-3-scaling-benchmarks.md)
