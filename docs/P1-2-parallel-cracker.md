# Task P1-2 — Local Multi-Threaded SHA-256 Cracking Engine (`worker/`)

## Overview

This module implements the core local multi-threaded SHA-256 brute-force cracking engine inside `worker/`. Candidates are generated on-the-fly from `long` indices with zero candidate pre-allocation in memory, and any half-open search range `[start, end)` is partitioned evenly across a fixed `ExecutorService` thread pool.

All source files target **Java 17 (LTS)** (`javac --release 17`).

---

## Files Added

| File | Responsibility |
| :--- | :--- |
| `worker/KeyspaceConverter.java` | Deterministic on-the-fly Base-`N` conversion (`indexToString`), zero-allocation ASCII/char writers (`writeIndexToAsciiBytes`, `writeIndexToChars`), overflow-safe keyspace sizing (`totalKeyspace`), bounds validation, and `Hex` / `byte[]` / `SHA-256` utilities. |
| `worker/ParallelCracker.java` | Multi-threaded cracking engine that splits `[start, end)` evenly across `Executors.newFixedThreadPool(numThreads)`, uses a per-thread `MessageDigest("SHA-256")` and reusable scratch buffers, supports external `AtomicBoolean stopFlag` (ready for Phase 2 `ABORT`) and batched `LongAdder hashesComputed` telemetry, and guarantees clean pool shutdown. |
| `worker/LocalCrackerTest.java` | Standalone verification and benchmark runner covering `KeyspaceConverter` unit tests, edge-case validation, all 4 standard `L = 5` test vectors, half-open range semantics, external `ABORT` latency, UTF-8 fallback, and the `1 / 8 / 16` thread performance benchmark. |

---

## Key Design Decisions

1. **Zero Candidate Pre-Allocation (`long` Base-`N` Mapping):**
   - Indices in `[0, N^L - 1]` are mapped right-to-left using `% N` and `/ N` inside each worker loop.
   - Using 64-bit `long` prevents 32-bit `int` overflow at `L >= 6` (`36^6 = 2,176,782,336 > Integer.MAX_VALUE`).
2. **Lock-Free, Zero-Allocation Hot Loop:**
   - Each worker thread allocates one `MessageDigest.getInstance("SHA-256")`, one `byte[length]` candidate buffer, and one `byte[32]` digest buffer before entering its loop.
   - The target `Hex` hash is decoded to `byte[32]` once up front and compared with `Arrays.equals`.
   - Non-ASCII charsets automatically fall back to a `UTF-8` path (`searchSubRangeUnicode`).
3. **Instant Cancellation & Clean Teardown:**
   - All threads poll a shared `AtomicBoolean stopFlag`. Finding a match atomically publishes the plaintext via `AtomicReference.compareAndSet`, sets `stopFlag.set(true)`, and stops sibling threads within ~1 ms.
   - `ExecutorService` is always closed in a `finally` block (`shutdownNow()` on match/abort, `shutdown()` + `awaitTermination()` on exhaustion).

---

## How to Compile & Run (Java 17)

From the repository root (`distributed-hash-cracker/`):

```bash
# Compile targeting Java 17
javac --release 17 -Xlint:all -d out worker/KeyspaceConverter.java worker/ParallelCracker.java worker/LocalCrackerTest.java

# Run correctness tests + full L = 5 performance benchmark
java -cp out worker.LocalCrackerTest

# Run correctness tests only (skip benchmark)
java -cp out worker.LocalCrackerTest --no-benchmark
```

---

## Verification Results (`L = 5`, `charset = "a-z0-9"`, `N = 36`)

All 10 test suites passed on **Eclipse Temurin OpenJDK 17.0.21.1**:
- `KeyspaceConverter` mapping (`L = 5` and `L = 6`), ASCII fast-path parity, and `SHA-256` helpers — **PASS**
- Edge-case input validation (negative index, `index >= N^L`, invalid length/charset/hex) — **PASS**
- Lower bound (`index = 0` → `"aaaaa"`) — **PASS**
- Mid-keyspace (`"z9x2a"`) — **PASS**
- Upper bound (`index = 36^5 - 1` → `"99999"`) — **PASS**
- Exhaustion `NOT_FOUND` (all-zeros hash & `SHA-256("zzzzzz")`, exact `60,466,176` hashes computed) — **PASS**
- Half-open `[start, end)` boundary semantics — **PASS**
- External `ABORT` signal (stopped in `1 ms` after trigger, total `101 ms < 1000 ms`) — **PASS**
- Non-ASCII `UTF-8` fallback path — **PASS**

---

## Local Performance Benchmark (For Final Report)

Full `L = 5` `NOT_FOUND` scan (`36^5 = 60,466,176` SHA-256 hashes) after a `2,000,000`-hash JVM JIT warmup:

- **Device:** ASUS TUF Gaming A15 (`FA507NUR`)
- **CPU:** AMD Ryzen 7 7435HS (8 Physical Cores / 16 Logical Processors, 3.10 GHz base)
- **RAM:** 16 GB | **OS:** Windows 11 64-bit
- **JDK:** Eclipse Temurin OpenJDK 17.0.21.1 (`javac --release 17`)

| Threads | Execution Time (ms) | Throughput (hashes/sec) | Speedup (`T1 / Tn`) |
| :---: | ---: | ---: | :---: |
| 1 (Baseline) | 4,214 | 14,346,906 | 1.00x |
| 8 (Physical Cores) | 687 | 87,892,811 | 6.13x |
| 16 (Logical Processors) | 452 | 133,538,316 | 9.32x |
