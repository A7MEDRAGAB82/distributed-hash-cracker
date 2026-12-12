# Task P2-2 — Worker TCP Client & Continuous Work Loop (`worker/`)

## Overview

This task connects the local multi-threaded `ParallelCracker` engine (`worker/`) to the shared `network/` TCP transport (`TcpClient`) and `protocol/` message contract (`Message`, `ChunkTask`, `DeviceType`). A worker node can now run on any machine, register dynamically with the Coordinator, pull chunks in a continuous loop, stop in `< 1 second` on asynchronous `ABORT`, and exit cleanly with zero leaked sockets or threads.

All source files target **Java 17 (LTS)** (`javac --release 17`).

---

## Files Added / Updated

| File | Responsibility |
| :--- | :--- |
| `worker/WorkerNode.java` | Worker entry point (`main`) and continuous pull-based TCP work loop (`REGISTER` -> `GET_CHUNK` -> `CHUNK` -> `DONE` / `FOUND` / `NO_MORE_WORK` / `ABORT`), dedicated asynchronous reader thread for instant mid-chunk `ABORT`, reusable `ExecutorService` across chunks, cumulative `LongAdder` counter for P2-3 heartbeats, and guaranteed `finally` teardown. |
| `worker/ParallelCracker.java` | Added minimal `ExecutorService` reuse overload (`crack(..., ExecutorService sharedExecutor)`) so `WorkerNode` reuses one thread pool across sequential chunks without creating/destroying OS threads per chunk, while preserving 100% backwards compatibility with all existing overloads. |
| `worker/WorkerNodeTest.java` | Loopback (`127.0.0.1`) verification suite using `network.TcpServer` covering multi-chunk sequential execution, `FOUND` reporting with exact `chunkId`/`leaseId`, mid-chunk asynchronous `ABORT` (`< 1s`), unexpected server disconnect cleanup, and zero leaked worker threads. |

---

## Key Design Decisions

1. **Asynchronous `ABORT` Without Waiting for Chunk Completion:**
   - A dedicated reader thread (`worker-reader-<workerId>`) continuously calls `client.receive()` while the main thread executes `ParallelCracker`.
   - When `ABORT|plaintext` arrives mid-chunk, the reader thread immediately sets `aborted.set(true)` and `stopFlag.set(true)`, halting all cracking threads within milliseconds (`~2 ms` measured locally).
2. **Simple, Clean Message Hand-Off (`BlockingQueue<Optional<Message>>`):**
   - Non-abort messages (`CHUNK`, `NO_MORE_WORK`) are queued into a `LinkedBlockingQueue<Optional<Message>>`.
   - EOF or socket errors push `Optional.empty()` and set `disconnected` + `stopFlag`, waking up the work loop cleanly without thread-interrupt races.
3. **Zero Resource Leaks Across Sequential Chunks:**
   - `WorkerNode` creates a single fixed `ExecutorService` once, reuses it for every chunk, and shuts down the socket, reader thread, and thread pool in a single `finally` block on every exit path (`FOUND`, `ABORT`, `NO_MORE_WORK`, or unexpected disconnect).
4. **Ready for P2-3 Heartbeat Integration:**
   - Exposes `getWorkerId()`, `getTotalHashesComputed()`, and `getHashesComputedCounter()` (`LongAdder`) updated continuously mid-chunk.
   - `LineConnection.send(...)` is already thread-safe for concurrent senders, so P2-3 can start a periodic `HEARTBEAT` scheduler right after `REGISTER` and shut it down in `finally` without changing the work loop.

---

## How to Compile & Run (Java 17)

From the repository root (`distributed-hash-cracker/`):

```bash
# Compile protocol, network, and worker targeting Java 17
javac --release 17 -Xlint:all -d out protocol/*.java network/*.java worker/*.java

# Run WorkerNode loopback verification tests
java -cp out worker.WorkerNodeTest

# Run a live WorkerNode against a Coordinator
java -cp out worker.WorkerNode [host] [port] [workerName] [threads] [deviceType]

# Example (defaults: 127.0.0.1, 5000, worker-<hostname>, available cores, DESKTOP)
java -cp out worker.WorkerNode 192.168.1.10 5000 worker-adham 16 DESKTOP
```

---

## Local Verification Results (`JDK 17.0.21.1`)

All 5 verification suites in `worker.WorkerNodeTest` passed:
- Sequential multi-chunk execution (`REGISTER` -> `GET_CHUNK` -> `DONE` x3 -> `NO_MORE_WORK`, `DeviceType.MOBILE`, exact `30,000` cumulative hashes) — **PASS**
- Match reporting across chunks (`DONE` then `FOUND` for `"z9x2a"` with exact `chunkId = 102`, `leaseId = 502`) — **PASS**
- Asynchronous mid-chunk `ABORT` on full `L = 6` range (`2,176,782,336` candidates) — stopped in **`2 ms`** (`< 1000 ms`) with zero `DONE`/`FOUND` sent — **PASS**
- Unexpected server disconnect mid-chunk — cleaned up in **`0 ms`** (`< 1000 ms`) — **PASS**
- Zero leaked `worker-reader-*` or `cracker-worker-*` threads after all runs — **PASS**
