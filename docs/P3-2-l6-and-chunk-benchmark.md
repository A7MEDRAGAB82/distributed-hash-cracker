# Task P3-2 — L=6 64-bit Keyspace Stability & Chunk Size Trade-off Benchmark

## Overview

This task validates two critical scalability properties of the Distributed Hash Cracker under **Java 17 (LTS)** (`javac --release 17 -Xlint:all`):

1. **Full 64-bit (`long`) Keyspace Stability for `L = 6`:** With the default 36-character alphabet (`abcdefghijklmnopqrstuvwxyz0123456789`), the `L = 6` keyspace has `36^6 = 2,176,782,336` candidates, exceeding `Integer.MAX_VALUE` (`2,147,483,647`) by `29,298,689` indices. Any accidental 32-bit `int` arithmetic causes silent overflow or negative index crashes.
2. **Chunk Size Trade-off Benchmark:** Quantifies how chunk size affects throughput, TCP/queue overhead, load-balancing granularity, and mid-chunk crash recovery cost across the real `CoordinatorServer` + `WorkerNode` TCP pipeline, and establishes the recommended default chunk size for LAN runs.

---

## Files Added

| File | Responsibility |
| :--- | :--- |
| `worker/L6StabilityTest.java` | Automated `L = 6` 64-bit boundary, `Integer.MAX_VALUE` crossing, upper-bound (`999999`), full `KeyspaceManager`/`ChunkQueue` partitioning, and wire-protocol round-trip verification suite. |
| `worker/ChunkSizeBenchmark.java` | Automated loopback TCP benchmark (`1 CoordinatorServer` + `2 WorkerNodes` on `127.0.0.1`) evaluating 6 chunk sizes over full `L = 5` `NOT_FOUND` (`60,466,176` candidates) with JVM warm-up and 3 averaged trials per size. |
| `docs/P3-2-l6-and-chunk-benchmark.md` | This audit summary, reproducible benchmark table, and chunk-size recommendation. |

> **Zero-Conflict Note:** `worker/WorkerNode.java` was left completely untouched to avoid conflicts with parallel `P2-3` Heartbeat integration.

---

## 1. 64-bit Arithmetic Audit (`L = 6`)

All keyspace, chunking, protocol, and cracking paths were audited line-by-line for 32-bit `int` narrowing or overflow beyond `2,147,483,647`:

| Component | Audited Fields & Operations | Result |
| :--- | :--- | :--- |
| `worker/KeyspaceConverter.java` | `totalKeyspace` uses `long` + `Math.multiplyExact`; `indexToString`, `writeIndexToAsciiBytes`, `writeIndexToChars`, and `validateIndexInBounds` use `long remaining`; `(int) (remaining % base)` is strictly bounded to `[0, base - 1]`. | **PASS — 64-bit safe** |
| `worker/ParallelCracker.java` | `start`, `end`, `totalCandidates`, `baseSize`, `remainder`, `cursor`, `subStart`, `subEnd`, loop `index`, `pendingCount`, and `LongAdder` are all 64-bit. `(int) Math.min(numThreads, totalCandidates)` is bounded by `numThreads <= Integer.MAX_VALUE`. | **PASS — 64-bit safe** |
| `coordinator/KeyspaceManager.java` | `totalKeyspace`, `nextStart`, `nextChunkId`, `remaining = totalKeyspace - start`, `actualSize`, and `end` are all `long`; `calculateKeyspace` uses `Math.multiplyExact(long, int)`. | **PASS — 64-bit safe** |
| `coordinator/Chunk.java` & `ChunkQueue.java` | `chunkId`, `start`, `end`, `getSize()`, and `Map<Long, Chunk>` keys are all `long`. *(Note: `getCompletedCount()` returns `int` via `HashMap.size()`, which is well within bounds for realistic chunk sizes — e.g., `2,177` chunks for `L = 6` at `chunkSize = 1,000,000`.)* | **PASS — 64-bit safe** |
| `protocol/ChunkTask.java` & `Message.java` | `chunkId`, `leaseId`, `start`, `end`, and `hashesComputed` are `long` and parsed via `Long.parseLong(...)`. | **PASS — 64-bit safe** |

**Audit Conclusion:** Zero `int` overflow or truncation bugs were found across `worker/`, `coordinator/`, and `protocol/`.

### `L6StabilityTest` Verification Results (`JDK 17.0.21.1`)

| Test | Boundary / Range Checked | Outcome |
| :--- | :--- | :--- |
| Test 1: Boundary Conversions & SHA-256 | `0 -> aaaaaa`, `2,147,483,647 -> 9sua9t`, `2,147,483,648 -> 9sua9u`, `2,176,782,335 -> 999999` (bidirectional + ASCII fast-path) | **PASS** |
| Test 2: Out-of-Bounds Validation | `-1` and `2,176,782,336` (`36^6`) throw `IllegalArgumentException` | **PASS** |
| Test 3: `ParallelCracker` Crossing `Integer.MAX_VALUE` | `[2,147,480,000, 2,147,490,000)` matches both `9sua9t` & `9sua9u`, and `ZERO_HASH` counts exact `10,000` hashes | **PASS** |
| Test 4: `ParallelCracker` Upper Bound | `[2,176,772,336, 2,176,782,336)` matches `999999`, and `ZERO_HASH` counts exact `10,000` hashes | **PASS** |
| Test 5: Full `L = 6` Partitioning & Wire Round-Trip | `2,177` chunks covering exact `2,176,782,336` candidates (zero gaps/overlaps/negatives), `Message.Chunk` round-trip preserves 64-bit bounds, crossing & final chunks solved by `ParallelCracker` | **PASS** |

---

## 2. Chunk Size Trade-off Benchmark

### Environment & Methodology
- **Machine:** ASUS TUF Gaming A15, AMD Ryzen 7 7435HS (8 Physical / 16 Logical Cores), 16 GB RAM, Windows 11, OpenJDK `17.0.21.1`
- **Topology:** `1 CoordinatorServer` + `2 WorkerNodes` on `127.0.0.1` (real TCP sockets via `network/` and `protocol/`)
- **Threads:** `8` threads per worker (`16` total threads, avoiding CPU oversubscription)
- **Workload:** Full `L = 5` exhaustion (`NOT_FOUND`, `60,466,176` SHA-256 hashes per run) so every chunk size performs identical total work
- **Protocol:** `1` JVM warm-up pass (`chunkSize = 1,000,000`), followed by `3` measured trials averaged per chunk size

### Comparison Table

| Chunk Size | Chunks | Elapsed Time (ms) | Throughput (H/s) | Avg Chunk Time (ms) | Avg Lost Work on Mid-Chunk Drop | Trade-off Notes |
| ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `10,000` | `6,047` | `933.2` | `64,797,239` | `0.31` | `5,000` hashes | Severe TCP round-trip & queue lock overhead (**-45%** vs. peak even on loopback; much worse over Wi-Fi LAN). |
| `50,000` | `1,210` | `567.3` | `106,594,522` | `0.94` | `25,000` hashes | Noticeable overhead (`-9%` vs. peak). Over real Wi-Fi (`2-5 ms` RTT), network latency exceeds compute time. Good candidate only for slow `MOBILE` workers. |
| `250,000` | `242` | `529.6` | `114,165,640` | `4.38` | `125,000` hashes | Near-peak throughput (`97.1%` of peak) with fine granularity, but still generates `8,708` chunks on `L = 6`. |
| **`1,000,000`** | **`61`** | **`528.7`** | **`114,367,353`** | **`17.33`** | **`500,000` hashes** | **Recommended Desktop/LAN Default:** `97.3%` of peak throughput, negligible TCP overhead (`2,177` chunks for `L = 6`), tiny crash work-loss (`~17 ms` re-run), smooth load balancing across heterogeneous laptops. |
| `5,000,000` | `13` | `514.5` | `117,533,228` | `79.15` | `2,500,000` hashes | Peak raw loopback throughput, but `5x` higher lost work per crash and coarser tail balance (`13` chunks across `2-3` laptops). |
| `10,000,000` | `7` | `518.2` | `116,693,387` | `148.05` | `5,000,000` hashes | Slight throughput dip from tail straggler imbalance (`7` chunks cannot split evenly across `2` workers), `10x` larger lost work per crash, and risk of long stalls on slower laptops/mobile nodes. |

### Recommended Default Chunk Size

**Recommended Desktop / LAN Default: `1,000,000` (`1_000_000L`)** — confirming `CoordinatorServer.DEFAULT_CHUNK_SIZE`.

- **Why too-small chunks (`10,000` - `50,000`) hurt performance:** Workers finish a chunk in `< 1 ms` and immediately stall waiting on `DONE` -> `GET_CHUNK` -> `CHUNK` TCP round-trips, `CoordinatorServer` lock contention, and `ParallelCracker` task dispatch overhead. Even on zero-latency loopback, `10,000` loses **45%** of throughput; over real Wi-Fi LAN (`2-5 ms` RTT), small chunks starve worker CPU cores.
- **Why too-large chunks (`5,000,000` - `10,000,000+`) hurt load balancing & recovery:** Coarse chunks create end-of-job stragglers when one slower laptop is still chewing through a `10M` slice while faster machines sit idle. If a worker crashes mid-chunk, the surviving node must wait for the heartbeat/lease timeout (`10-20s`) and then recompute up to `10,000,000` hashes instead of `1,000,000` — and on weaker devices (such as a Wi-Fi `MOBILE` worker in Bonus B), an oversized chunk can exceed the `15-20s` lease timeout and trigger endless re-queuing.
- **Why `1,000,000` hits the sweet spot:** It achieves **97.3%** of peak throughput, keeps `L = 6` to a clean `2,177` chunks (`~15-50 ms` per chunk on desktop laptops), ensures smooth dynamic load balancing across heterogeneous team machines, and keeps wasted work on failure minimal (`500K` average / `1M` max hashes). For slower `MOBILE` nodes (Bonus B), adaptive sizing should scale down to `50,000 - 100,000`.

---

## 3. How to Compile & Run (Java 17)

From the repository root (`distributed-hash-cracker/`):

```bash
# Compile entire project targeting Java 17
javac --release 17 -Xlint:all -d out protocol/*.java network/*.java coordinator/*.java worker/*.java

# Run L=6 64-bit stability tests
java -cp out worker.L6StabilityTest

# Run Chunk Size Trade-off Benchmark (optional arg: threads per worker)
java -cp out worker.ChunkSizeBenchmark
```
