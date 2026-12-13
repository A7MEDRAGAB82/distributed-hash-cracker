# Task P4-1 — Live Dashboard & Adaptive Chunk Sizing (`coordinator/`)

## Files

| File | Role |
| :--- | :--- |
| `coordinator/AdaptiveChunkSizer.java` | Picks the size of the next chunk per worker (no I/O). |
| `coordinator/DashboardServer.java` | JDK `com.sun.net.httpserver` server: `GET /` (HTML page) and `GET /api/metrics` (JSON). |
| `coordinator/WorkerSession.java` | Added live metrics: `currentChunkSize`, `liveHashesPerSec`, `lastChunkDurationMs`, `leaseExpirations`, `getDisplayStatus()`. |
| `coordinator/CoordinatorServer.java` | Uses the sizer, tracks exact completed candidates, builds snapshots, owns the dashboard lifecycle. |
| `coordinator/DashboardAndAdaptiveSizingTest.java` | Tests (~2 s). |

Nothing outside `coordinator/` and `docs/` changed. Existing constructors behave as before: the dashboard is **off** unless enabled.

## Live Dashboard

Enable from code with `coordinator.enableDashboard(port)` before `start()` (`0` = ephemeral; `dashboardPort()` returns the real port, or `-1` when disabled). The CLI enables it by default on **8080**:

```bash
java -cp out coordinator.CoordinatorServer <targetHash> [length] [port] [chunkSize] [charset] [dashboardPort]
# dashboardPort: default 8080, -1 disables
```

On startup it prints `[coordinator] Live Dashboard: http://localhost:<port>`. From another machine on the LAN open `http://<coordinator-ip>:<port>` (the CLI binds all interfaces; allow the port in the firewall). If the port is busy the coordinator logs a warning and runs without the dashboard.

`GET /` is one self-contained page (inline CSS/JS, no CDN or fonts, works offline). It polls `/api/metrics` every second and shows: status banner (RUNNING / FOUND + plaintext / NOT_FOUND), target hash, elapsed time, progress bar, live cluster speed, active/dead workers, completed/in-flight chunks, a 60 s SVG throughput sparkline, and a workers table (status badge, DESKTOP/MOBILE tag, threads, adaptive chunk size, hashes/sec, chunks done, last seen). Worker names are inserted with `textContent` (no HTML injection).

`GET /api/metrics` (`application/json; charset=utf-8`, `Cache-Control: no-store`):

```json
{"status":"RUNNING","targetHash":"…","length":5,"plaintext":null,"winnerWorkerId":null,
 "totalKeyspace":60466176,"completedCandidates":1000000,"effectiveCandidates":1000000,
 "progressPercent":1.654,"chunksCompleted":1,"inFlightChunks":2,"baseChunkSize":1000000,
 "elapsedMillis":5230,"clusterHashesPerSec":1250000.0,"averageHashesPerSec":900000.0,
 "activeWorkers":2,"deadWorkers":1,"totalWorkers":3,
 "workers":[{"workerId":"m1","deviceType":"MOBILE","status":"ACTIVE","cores":4,
   "currentChunkSize":100000,"chunksCompleted":0,"hashesComputed":3000,
   "liveHashesPerSec":10000.0,"lastSeenAgoMs":40,"leaseExpirations":0}]}
```

`status` is `RUNNING`, `FOUND`, `NOT_FOUND` or `STOPPED`; worker `status` is `ACTIVE`, `DEAD` or `DISCONNECTED`.

- **Progress** uses `completedCandidates`: the exact sizes of chunks accepted by a valid `DONE` (chunks now differ in size, so chunk count is not enough). `effectiveCandidates` is the hash-count view (`max(DONE, heartbeat)`), clamped to the keyspace.
- **Live rate** per worker comes from heartbeat deltas (`Δhashes / Δtime`) and from `DONE` (`chunkHashes / chunk duration`), with a fallback of total hashes over connected time. Cluster speed is the sum of `ACTIVE` workers' rates while running, and the overall average once the job ends.

## Adaptive Chunk Sizing

For each fresh chunk (`GET_CHUNK`, and parked workers when work is requeued):

1. **Device cap:** `DESKTOP` = `baseChunkSize`. `MOBILE` = `base / 10` (100,000 for the 1M default; always strictly below the desktop size when `base > 1`).
2. **Throughput shrink:** from the worker's last completed chunk rate `hps`: if `cap / hps` exceeds the 4 s target duration, use `hps × 4 s`, clamped to `[min, cap]`. The goal is to finish chunks well inside the 10 s heartbeat / 20 s lease timeouts.
3. **Lease expiry feedback:** each expired lease halves that worker's cap (down to `min`).
4. **Bounds:** `min = 50,000` (or `base/10` for small bases, at least 1); a worker's size never exceeds the device cap, so fast desktops keep exact base-size chunks (e.g. the 61 chunks in `FaultToleranceStressTest`).

Requeued chunks keep their original size (the queue returns them as-is); sizing applies to newly cut chunks.

## Verification (JDK 17, `javac --release 17 -Xlint:all`)

No warnings in `coordinator/`. `DashboardAndAdaptiveSizingTest` checks:
1. `MOBILE` gets 100,000 vs `DESKTOP` 1,000,000.
2. A slow-throughput desktop gets the 50,000 minimum; a worker whose lease expired gets half (500,000) while it stays `ALIVE`; a fast desktop still gets 1,000,000.
3. Dashboard on an ephemeral port: `GET /` is 200 `text/html` with no external links; `GET /api/metrics` is 200 `application/json` and lists `ACTIVE`, `DEAD`, `MOBILE`, `DESKTOP` with exact `currentChunkSize`s; after `FOUND` it reports `"status":"FOUND"`, the plaintext, winner and `progressPercent` 1.654.
4. No leaked `coordinator-dashboard-http-*`, `coordinator-lease-tracker`, `tcp-accept`, `worker-reader-*`, `worker-heartbeat-*` or `cracker-worker-*` threads.

All 10 suites pass (see the run summary in the task report).
