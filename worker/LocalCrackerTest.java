package worker;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

public class LocalCrackerTest {
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final int LENGTH = 5;

    private static final String HASH_AAAAA = "ed968e840d10d2d313a870bc131a4e2c311d7ad09bdf32b3418147221f51a6e2";
    private static final String HASH_Z9X2A = "4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f";
    private static final String HASH_99999 = "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145";
    private static final String HASH_ALL_ZEROS = "0000000000000000000000000000000000000000000000000000000000000000";

    public static void main(String[] args) throws InterruptedException {
        boolean runBenchmark = true;
        for (String arg : args) {
            if ("--no-benchmark".equals(arg)) {
                runBenchmark = false;
            }
        }

        ParallelCracker cracker = new ParallelCracker();

        testKeyspaceConverter();
        testConverterEdgeCases();
        testStandardL5Vectors(cracker);
        testHalfOpenSubRange(cracker);
        testExternalAbort(cracker);
        testUnicodeCharsetFallback(cracker);

        System.out.println("\nALL CORRECTNESS TESTS PASSED!");

        if (runBenchmark) {
            runPerformanceBenchmark(cracker);
        }
    }

    private static void testKeyspaceConverter() {
        long totalL5 = KeyspaceConverter.totalKeyspace(LENGTH, CHARSET);
        assertCheck(totalL5 == 60_466_176L, "Expected 36^5 = 60466176, got " + totalL5);

        long totalL6 = KeyspaceConverter.totalKeyspace(6, CHARSET);
        assertCheck(totalL6 == 2_176_782_336L, "Expected 36^6 = 2176782336, got " + totalL6);

        assertCheck("aaaaa".equals(KeyspaceConverter.indexToString(0L, LENGTH, CHARSET)), "Index 0 must be aaaaa");
        assertCheck("aaaab".equals(KeyspaceConverter.indexToString(1L, LENGTH, CHARSET)), "Index 1 must be aaaab");
        assertCheck("aaaa9".equals(KeyspaceConverter.indexToString(35L, LENGTH, CHARSET)), "Index 35 must be aaaa9");
        assertCheck("aaaba".equals(KeyspaceConverter.indexToString(36L, LENGTH, CHARSET)), "Index 36 must be aaaba");
        assertCheck("99999".equals(KeyspaceConverter.indexToString(totalL5 - 1L, LENGTH, CHARSET)),
                "Last L=5 index must be 99999");
        assertCheck("999999".equals(KeyspaceConverter.indexToString(totalL6 - 1L, 6, CHARSET)),
                "Last L=6 index must be 999999");

        byte[] charsetBytes = CHARSET.getBytes(StandardCharsets.US_ASCII);
        byte[] asciiBuffer = new byte[LENGTH];
        long[] sampleIndices = {0L, 1L, 35L, 36L, 123_456L, 42_000_000L, totalL5 - 1L};
        for (long idx : sampleIndices) {
            KeyspaceConverter.writeIndexToAsciiBytes(idx, LENGTH, charsetBytes, asciiBuffer);
            byte[] expected = KeyspaceConverter.indexToString(idx, LENGTH, CHARSET).getBytes(StandardCharsets.UTF_8);
            assertCheck(Arrays.equals(asciiBuffer, expected), "ASCII fast-path mismatch at index " + idx);
        }

        assertCheck(HASH_AAAAA.equals(KeyspaceConverter.sha256Hex("aaaaa")), "SHA-256 of aaaaa mismatch");
        assertCheck(HASH_Z9X2A.equals(KeyspaceConverter.sha256Hex("z9x2a")), "SHA-256 of z9x2a mismatch");
        assertCheck(HASH_99999.equals(KeyspaceConverter.sha256Hex("99999")), "SHA-256 of 99999 mismatch");

        System.out.println("[PASS] KeyspaceConverter mapping, long support (L=5 & L=6), and SHA-256 helpers");
    }

    private static void testConverterEdgeCases() {
        expectIllegalArgument(() -> KeyspaceConverter.indexToString(-1L, LENGTH, CHARSET), "Negative index");
        expectIllegalArgument(() -> KeyspaceConverter.indexToString(60_466_176L, LENGTH, CHARSET), "Index >= N^L");
        expectIllegalArgument(() -> KeyspaceConverter.indexToString(0L, 0, CHARSET), "Zero length");
        expectIllegalArgument(() -> KeyspaceConverter.indexToString(0L, -3, CHARSET), "Negative length");
        expectIllegalArgument(() -> KeyspaceConverter.indexToString(0L, LENGTH, null), "Null charset");
        expectIllegalArgument(() -> KeyspaceConverter.indexToString(0L, LENGTH, ""), "Empty charset");
        expectIllegalArgument(() -> KeyspaceConverter.hexToBytes("abc"), "Odd-length hex");
        expectIllegalArgument(() -> KeyspaceConverter.hexToBytes("zz"), "Non-hex characters");
        expectIllegalArgument(() -> KeyspaceConverter.sha256HexToBytes("deadbeef"), "Short SHA-256 hex");

        System.out.println("[PASS] Edge-case input validation");
    }

    private static void testStandardL5Vectors(ParallelCracker cracker) {
        long total = KeyspaceConverter.totalKeyspace(LENGTH, CHARSET);
        int threads = Runtime.getRuntime().availableProcessors();

        Optional<String> r1 = cracker.crack(0L, total, HASH_AAAAA, LENGTH, CHARSET, threads);
        assertCheck(r1.isPresent() && "aaaaa".equals(r1.get()), "Expected aaaaa, got " + r1);
        System.out.println("[PASS] L=5 Lower Bound (index 0): aaaaa");

        Optional<String> r2 = cracker.crack(0L, total, HASH_Z9X2A, LENGTH, CHARSET, threads);
        assertCheck(r2.isPresent() && "z9x2a".equals(r2.get()), "Expected z9x2a, got " + r2);
        System.out.println("[PASS] L=5 Mid-Keyspace Match: z9x2a");

        Optional<String> r3 = cracker.crack(0L, total, HASH_99999, LENGTH, CHARSET, threads);
        assertCheck(r3.isPresent() && "99999".equals(r3.get()), "Expected 99999, got " + r3);
        System.out.println("[PASS] L=5 Upper Bound (index N^L - 1): 99999");

        LongAdder computedZeros = new LongAdder();
        Optional<String> r4 = cracker.crack(
                0L, total, HASH_ALL_ZEROS, LENGTH, CHARSET, threads, new AtomicBoolean(false), computedZeros);
        assertCheck(r4.isEmpty(), "Expected NOT_FOUND for all-zeros hash, got " + r4);
        assertCheck(computedZeros.sum() == total,
                "Expected exact full scan of " + total + " hashes, computed " + computedZeros.sum());
        System.out.println("[PASS] L=5 NOT_FOUND (all-zeros hash): exhausted " + computedZeros.sum() + " candidates");

        String sixCharHash = KeyspaceConverter.sha256Hex("zzzzzz");
        LongAdder computedSix = new LongAdder();
        Optional<String> r5 = cracker.crack(
                0L, total, sixCharHash, LENGTH, CHARSET, threads, new AtomicBoolean(false), computedSix);
        assertCheck(r5.isEmpty(), "Expected NOT_FOUND for 6-char hash, got " + r5);
        assertCheck(computedSix.sum() == total,
                "Expected exact full scan of " + total + " hashes, computed " + computedSix.sum());
        System.out.println("[PASS] L=5 NOT_FOUND (SHA-256 of \"zzzzzz\"): exhausted " + computedSix.sum() + " candidates");
    }

    private static void testHalfOpenSubRange(ParallelCracker cracker) {
        String target = KeyspaceConverter.indexToString(1000L, LENGTH, CHARSET);
        String targetHash = KeyspaceConverter.sha256Hex(target);

        Optional<String> excluded = cracker.crack(500L, 1000L, targetHash, LENGTH, CHARSET, 4);
        assertCheck(excluded.isEmpty(), "Half-open [500, 1000) must exclude index 1000");

        Optional<String> included = cracker.crack(500L, 1001L, targetHash, LENGTH, CHARSET, 4);
        assertCheck(included.isPresent() && target.equals(included.get()),
                "Half-open [500, 1001) must include index 1000");

        Optional<String> emptyRange = cracker.crack(1000L, 1000L, targetHash, LENGTH, CHARSET, 4);
        assertCheck(emptyRange.isEmpty(), "Empty range [1000, 1000) must return empty");

        System.out.println("[PASS] Half-open [start, end) boundary semantics");
    }

    private static void testExternalAbort(ParallelCracker cracker) throws InterruptedException {
        long total = KeyspaceConverter.totalKeyspace(LENGTH, CHARSET);
        AtomicBoolean stopFlag = new AtomicBoolean(false);
        LongAdder hashes = new LongAdder();

        Thread abortTrigger = new Thread(() -> {
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            stopFlag.set(true);
        }, "abort-trigger");

        long startNanos = System.nanoTime();
        abortTrigger.start();
        Optional<String> result = cracker.crack(0L, total, HASH_ALL_ZEROS, LENGTH, CHARSET, 8, stopFlag, hashes);
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
        abortTrigger.join();

        assertCheck(result.isEmpty(), "Aborted run must return empty");
        assertCheck(elapsedMs < 1000L, "External abort must terminate in < 1000ms, took " + elapsedMs + "ms");
        assertCheck(hashes.sum() < total, "Aborted run should stop before scanning the entire keyspace");
        System.out.println("[PASS] External ABORT signal terminated in " + elapsedMs
                + " ms after " + hashes.sum() + " hashes");
    }

    private static void testUnicodeCharsetFallback(ParallelCracker cracker) {
        String unicodeCharset = "\u03b1\u03b2\u03b3";
        long total = KeyspaceConverter.totalKeyspace(3, unicodeCharset);
        String target = "\u03b3\u03b2\u03b1";
        String targetHash = KeyspaceConverter.sha256Hex(target);

        Optional<String> result = cracker.crack(0L, total, targetHash, 3, unicodeCharset, 4);
        assertCheck(result.isPresent() && target.equals(result.get()),
                "Unicode fallback expected " + target + ", got " + result);
        System.out.println("[PASS] Non-ASCII UTF-8 fallback path");
    }

    private static void runPerformanceBenchmark(ParallelCracker cracker) {
        long total = KeyspaceConverter.totalKeyspace(LENGTH, CHARSET);
        byte[] notFoundHash = KeyspaceConverter.sha256HexToBytes(HASH_ALL_ZEROS);
        int availableProcessors = Runtime.getRuntime().availableProcessors();

        System.out.println("\n--- Local Performance Benchmark (L = 5, NOT_FOUND Full Scan: "
                + String.format("%,d", total) + " hashes) ---");
        System.out.println("Available Logical Processors: " + availableProcessors);
        System.out.println("Warming up JVM JIT...");

        cracker.crack(0L, 2_000_000L, notFoundHash, LENGTH, CHARSET, availableProcessors);

        int[] threadCounts = {1, 8, 16};
        long[] durationsMs = new long[threadCounts.length];
        double[] throughputs = new double[threadCounts.length];

        for (int i = 0; i < threadCounts.length; i++) {
            int threads = threadCounts[i];
            LongAdder computed = new LongAdder();
            long startNanos = System.nanoTime();
            Optional<String> result = cracker.crack(
                    0L, total, notFoundHash, LENGTH, CHARSET, threads, new AtomicBoolean(false), computed);
            long elapsedNanos = System.nanoTime() - startNanos;

            assertCheck(result.isEmpty(), "Benchmark NOT_FOUND run must return empty");
            assertCheck(computed.sum() == total, "Benchmark must compute exact total keyspace");

            long elapsedMs = Math.max(1L, elapsedNanos / 1_000_000L);
            double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
            durationsMs[i] = elapsedMs;
            throughputs[i] = total / elapsedSeconds;
        }

        double baselineMs = durationsMs[0];
        System.out.println();
        System.out.println("| Threads | Execution Time (ms) | Throughput (hashes/sec) | Speedup (T1 / Tn) |");
        System.out.println("| :---: | ---: | ---: | :---: |");
        for (int i = 0; i < threadCounts.length; i++) {
            double speedup = baselineMs / durationsMs[i];
            System.out.printf("| %d | %,d | %,.0f | %.2fx |%n",
                    threadCounts[i], durationsMs[i], throughputs[i], speedup);
        }
    }

    private static void expectIllegalArgument(Runnable action, String label) {
        try {
            action.run();
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError("Expected IllegalArgumentException for: " + label);
    }

    private static void assertCheck(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("TEST FAILED: " + message);
        }
    }
}
