# Task P4-2 — Bonus B: Mobile Worker (Termux / Android over Wi-Fi)

## Overview

This task implements **Bonus B (Mobile / Tablet Wi-Fi Worker)** by adding a lightweight Java 17 mobile worker entrypoint (`mobile/MobileWorker.java`), a one-command POSIX Termux launcher (`mobile/run-mobile-worker.sh`), and an automated loopback verification suite (`mobile/MobileWorkerTest.java`).

Rather than building a separate browser/WebSocket bridge, the mobile worker runs natively on Android smartphones or tablets inside **Termux (`OpenJDK 17`)** over the existing TCP wire protocol (`port 5000`). It reuses `worker.WorkerNode` directly (including periodic `2 s` `HeartbeatSender` frames, per-thread `MessageDigest` cracking, and `< 1 s` `ABORT` handling) while enforcing `DeviceType.MOBILE` and conservative thermal/CPU defaults.

Because `CoordinatorServer` already integrates `AdaptiveChunkSizer`, any device connecting via `mobile.MobileWorker` automatically receives smaller chunks (`baseChunkSize / 10` by default, further throttled to a `~4 s` target chunk duration) so a slower phone never stalls or creates stragglers for the desktop cluster.

All Java source files target **Java 17 (LTS)** (`javac --release 17 -Xlint:all`) with zero external dependencies and zero modifications to `coordinator/`, `protocol/`, `network/`, or `worker/WorkerNode.java`.

---

## Files Added

| File | Responsibility |
| :--- | :--- |
| `mobile/MobileWorker.java` | Thin CLI and programmatic wrapper around `worker.WorkerNode`. Enforces `DeviceType.MOBILE`, computes a thermally safe default thread count (`clamp(cores / 2, 1..4)`), validates CLI arguments (`<coordinatorIp> [port=5000] [workerId=mobile-<hostname>] [threads=auto]`), prints startup configuration, registers a clean JVM shutdown hook, and delegates execution cleanly to `WorkerNode`. |
| `mobile/run-mobile-worker.sh` | POSIX `sh` launcher script for Android Termux. Checks for `java`/`javac`, compiles only the required Java 17 worker/network/protocol/mobile classes on first run (or when `--build` is passed), and launches `mobile.MobileWorker` with one command. |
| `mobile/MobileWorkerTest.java` | Automated loopback (`127.0.0.1`) verification suite against real `CoordinatorServer` and desktop `WorkerNode`. Verifies safe thread bounds (`1..4`), `DeviceType.MOBILE` registration, adaptive smaller chunk assignment, multi-chunk `FOUND`, full `NOT_FOUND` exhaustion, `< 1 s` `ABORT` stop alongside a desktop worker, and zero leaked threads. |
| `docs/P4-2-mobile-worker.md` | Android Termux setup guide, compile/run instructions, automated loopback verification results, and the Physical Mobile LAN Verification table. |

---

## Key Design Decisions

1. **Zero Duplication of Networking or Cracking Logic:**
   - `MobileWorker` composes `worker.WorkerNode` and always passes `DeviceType.MOBILE`.
   - Heartbeats (`2 s` interval via `HeartbeatSender`), thread-local `MessageDigest` SHA-256 hashing, chunk-loop state management, and asynchronous `< 1 s` `ABORT` cancellation are inherited directly with zero code duplication.
2. **Thermal & Battery Safety (`1..4` Default Threads):**
   - Modern Android phones often report `8` logical cores (`big.LITTLE` ARM clusters). Running `8` full-speed SHA-256 threads causes rapid thermal throttling and OS background kills.
   - `MobileWorker.computeSafeThreadCount(availableProcessors)` defaults to `Math.max(1, Math.min(4, availableProcessors / 2))` (e.g., `8` cores -> `4` threads, `4` cores -> `2` threads, `1–3` cores -> `1` thread), while still allowing an explicit numeric CLI override (`threads`) during benchmarking or live demos.
3. **Automatic Straggler Prevention with Coordinator Adaptive Sizing:**
   - Registering with `DeviceType.MOBILE` immediately caps the phone's chunks to `baseChunkSize / 10` (for example, `100,000` candidates instead of `1,000,000` for desktops) and lets the Coordinator dynamically shrink chunks further based on measured throughput or lease timeouts.
4. **Minimal Termux Compilation Footprint:**
   - `mobile/run-mobile-worker.sh` compiles only `protocol/`, the client side of `network/`, `worker/`, and `mobile/MobileWorker.java` (skipping `coordinator/` and test suites), making first-run builds on Android fast and clean.

---

## Android Termux Setup Guide (Step-by-Step)

### 1. Install Termux & OpenJDK 17 on the Phone

1. Install **Termux** from **F-Droid** (avoid outdated Google Play Store builds).
2. Open Termux and update packages, then install OpenJDK 17 and Git:

```sh
pkg update && pkg upgrade -y
pkg install -y openjdk-17 git
```

3. Verify Java 17 is installed:

```sh
java -version
javac -version
```

### 2. Connect to the Same Wi-Fi Network (or Phone Hotspot)

- Connect the Android phone and the Coordinator laptop (plus desktop worker laptops) to the **same local Wi-Fi router** or a **mobile hotspot**.
- On the Coordinator Windows laptop, find its LAN IPv4 address (`ipconfig`) and ensure Windows Firewall allows inbound TCP traffic on port **`5000`** (and port **`8080`** if you also want to view the Live Dashboard from a phone browser at `http://<COORDINATOR_IP>:8080`).

### 3. Clone or Pull the Repository in Termux

```sh
git clone https://github.com/A7MEDRAGAB82/distributed-hash-cracker.git
cd distributed-hash-cracker
```

*(If already cloned, run `git pull` inside `distributed-hash-cracker`.)*

### 4. Start the Coordinator on the Laptop

Example (standard `L = 5` medium run expecting `z9x2a` on port `5000`, base chunk size `1,000,000`, live dashboard on `8080`):

```powershell
java -cp out coordinator.CoordinatorServer 4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f 5 5000 1000000 abcdefghijklmnopqrstuvwxyz0123456789 8080
```

### 5. Launch the Mobile Worker from Termux (One Command)

Using the Termux helper script (auto-compiles on first run, uses safe `1..4` threads):

```sh
sh mobile/run-mobile-worker.sh <COORDINATOR_IP>
```

Or with explicit port, worker name, and thread count (e.g., `2` threads for cool sustained operation):

```sh
sh mobile/run-mobile-worker.sh <COORDINATOR_IP> 5000 mobile-phone1 2
```

To force recompilation after pulling updates:

```sh
sh mobile/run-mobile-worker.sh --build <COORDINATOR_IP> 5000 mobile-phone1 auto
```

Or run `java` directly after compiling:

```sh
java -cp out mobile.MobileWorker <COORDINATOR_IP> 5000 mobile-phone1 auto
```

> **Tip for Android stability:** Keep Termux in the foreground or run `termux-wake-lock` before starting a long `L = 6` run so Android does not throttle or suspend the JVM when the screen turns off. Run `termux-wake-unlock` afterward.

---

## How to Compile & Run Automated Tests Locally (Java 17)

From the repository root (`distributed-hash-cracker/`):

```powershell
# 1) Compile all modules targeting Java 17
javac --release 17 -Xlint:all -d out protocol\*.java network\*.java coordinator\*.java worker\*.java mobile\*.java

# 2) Run the MobileWorker loopback verification suite
java -cp out mobile.MobileWorkerTest
```

---

## Automated Loopback Verification Results (`JDK 17.0.21.1`)

Verified on Windows 11 (AMD Ryzen 7 7435HS, 16 logical cores) with Temurin `OpenJDK 17.0.21.1`:

- **Zero compiler warnings in `mobile/`** under `javac --release 17 -Xlint:all` (and `-Werror` passed on the mobile Termux subset).
- **`mobile.MobileWorkerTest` — PASS:**
  1. **Safe Default Thread Bounds (`1..4`):** Verified `computeSafeThreadCount(int)` across `0..16` cores (`0..3 -> 1`, `4 -> 2`, `6 -> 3`, `8..16 -> 4`), detected default `4` on 16-core host, valid `mobile-<hostname>` default ID.
  2. **Registration as `MOBILE` + Multi-Chunk `FOUND`:** Registered with `coordinator.session("mobile-found-1").getDeviceType() == DeviceType.MOBILE`, automatically received smaller `10,000`-candidate chunks (`base 100,000 / 10`), completed `4` chunks, and found `"aa999"` in chunk `4`.
  3. **Full `NOT_FOUND` Exhaustion (`L = 4`):** Exhausted all `1,679,616` candidates across `34` mobile chunks (`50,000` each) and exited cleanly on `NO_MORE_WORK`.
  4. **Fast `< 1 s` `ABORT` Alongside Desktop Worker (`L = 6`):** Registered `mobile-abort-1` (`MOBILE`, `chunkSize = 5,000,000`, `1` thread) alongside `desktop-peer-1` (`DESKTOP`, `chunkSize = 50,000,000`, `16` threads). When the desktop worker found `"adblgy"`, `MobileWorker` stopped mid-chunk and exited cleanly in **`6–14 ms`** (`3–5 ms` internal stop latency — far below the `1,000 ms` requirement).
  5. **Zero Leaked Threads:** Confirmed zero lingering `worker-reader-*`, `cracker-worker-*`, `worker-heartbeat-*`, `tcp-*`, or `coordinator-*` threads.
- **Full Regression Suite — ALL 11 SUITES PASS:**
  - `coordinator.KeyspaceAndQueueTest` — **PASS**
  - `coordinator.CoordinatorIntegrationTest` — **PASS**
  - `coordinator.LeaseAndHeartbeatTrackerTest` — **PASS**
  - `coordinator.FaultToleranceStressTest` — **PASS**
  - `coordinator.DashboardAndAdaptiveSizingTest` — **PASS**
  - `network.TcpNetworkTest` — **PASS**
  - `network.HeartbeatSenderTest` — **PASS**
  - `worker.LocalCrackerTest` — **PASS**
  - `worker.WorkerNodeTest` — **PASS**
  - `worker.L6StabilityTest` — **PASS**
  - `mobile.MobileWorkerTest` — **PASS**

---

## Physical Mobile LAN Verification

> **Status:** `PENDING` — Fill this table during the joint Wi-Fi/LAN test session with a real Android phone running Termux alongside the desktop cluster, and confirm on the Live Dashboard (`http://<COORDINATOR_IP>:8080`) that the phone shows as `MOBILE` with smaller chunks and does not slow down cluster completion.

| Phone Model | Android / Termux Version | Threads | Chunks Completed | Measured H/s | Clean Exit | Screenshot / Log Evidence |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| `PENDING` | `PENDING` | `-` | `-` | `-` | `-` | `PENDING` |
