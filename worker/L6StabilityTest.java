package worker;

import coordinator.Chunk;
import coordinator.ChunkQueue;
import coordinator.KeyspaceManager;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import protocol.ChunkTask;
import protocol.Message;

public class L6StabilityTest {
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final int LENGTH = 6;
    private static final long EXPECTED_L6_KEYSPACE = 2_176_782_336L;
    private static final long INT_MAX = Integer.MAX_VALUE;
    private static final long INT_MAX_PLUS_ONE = INT_MAX + 1L;
    private static final long LAST_INDEX = EXPECTED_L6_KEYSPACE - 1L;
    private static final String ZERO_HASH = "0".repeat(64);
    private static final int TEST_THREADS = Math.min(4, Runtime.getRuntime().availableProcessors());

    public static void main(String[] args) {
        System.out.println("=== L=6 64-bit Keyspace Stability Tests ===");
        testBoundaryConversionsAndHashes();
        testOutOfBoundsValidation();
        testParallelCrackerCrossingIntMax();
        testParallelCrackerUpperBound();
        testFullL6PartitioningAndProtocolRoundTrip();
        System.out.println("All L6StabilityTest suites passed.");
    }

    private static void testBoundaryConversionsAndHashes() {
        long total = KeyspaceConverter.totalKeyspace(LENGTH, CHARSET);
        check(total == EXPECTED_L6_KEYSPACE, "Expected 36^6 = 2176782336, got " + total);
        check(total > INT_MAX, "L=6 keyspace must exceed Integer.MAX_VALUE");

        String lower = verifyBidirectionalAndHash(0L);
        check("aaaaaa".equals(lower), "Index 0 must map to 'aaaaaa', got " + lower);

        String atIntMax = verifyBidirectionalAndHash(INT_MAX);
        String afterIntMax = verifyBidirectionalAndHash(INT_MAX_PLUS_ONE);
        check(!atIntMax.equals(afterIntMax), "Adjacent indices around Integer.MAX_VALUE must differ");
        check(atIntMax.compareTo(afterIntMax) < 0,
                "Index 2147483648 must be lexicographically after 2147483647");

        String upper = verifyBidirectionalAndHash(LAST_INDEX);
        check("999999".equals(upper), "Last index must map to '999999', got " + upper);

        System.out.println("[PASS] Test 1: L=6 64-bit boundaries verified"
                + " (0 -> " + lower
                + ", 2147483647 -> " + atIntMax
                + ", 2147483648 -> " + afterIntMax
                + ", 2176782335 -> " + upper + ")");
    }

    private static String verifyBidirectionalAndHash(long index) {
        String text = KeyspaceConverter.indexToString(index, LENGTH, CHARSET);
        check(text.length() == LENGTH, "Unexpected length for index " + index + ": " + text);

        long roundTrip = stringToIndex(text, CHARSET);
        check(roundTrip == index, "Bidirectional mismatch: index " + index
                + " -> '" + text + "' -> " + roundTrip);

        byte[] charsetBytes = CHARSET.getBytes(StandardCharsets.US_ASCII);
        byte[] buffer = new byte[LENGTH];
        KeyspaceConverter.writeIndexToAsciiBytes(index, LENGTH, charsetBytes, buffer);
        String asciiText = new String(buffer, StandardCharsets.US_ASCII);
        check(text.equals(asciiText), "ASCII fast-path mismatch at index " + index);

        String expectedHash = KeyspaceConverter.sha256Hex(text);
        check(expectedHash.length() == 64, "Invalid SHA-256 hex length for " + text);
        return text;
    }

    private static void testOutOfBoundsValidation() {
        checkThrows(() -> KeyspaceConverter.indexToString(-1L, LENGTH, CHARSET),
                "Negative index should throw IllegalArgumentException");
        checkThrows(() -> KeyspaceConverter.indexToString(EXPECTED_L6_KEYSPACE, LENGTH, CHARSET),
                "Index == 36^6 should throw IllegalArgumentException");
        checkThrows(() -> KeyspaceConverter.validateIndexInBounds(EXPECTED_L6_KEYSPACE, LENGTH, CHARSET),
                "validateIndexInBounds(36^6) should throw IllegalArgumentException");

        System.out.println("[PASS] Test 2: L=6 out-of-bounds validation verified");
    }

    private static void testParallelCrackerCrossingIntMax() {
        long start = 2_147_480_000L;
        long end = 2_147_490_000L;
        long expectedCount = end - start;
        ParallelCracker cracker = new ParallelCracker();

        String targetAtMax = KeyspaceConverter.indexToString(INT_MAX, LENGTH, CHARSET);
        Optional<String> foundAtMax = cracker.crack(
                start, end, KeyspaceConverter.sha256Hex(targetAtMax), LENGTH, CHARSET, TEST_THREADS);
        check(foundAtMax.isPresent() && targetAtMax.equals(foundAtMax.get()),
                "Failed to find target at Integer.MAX_VALUE: expected " + targetAtMax + ", got " + foundAtMax);

        String targetAfterMax = KeyspaceConverter.indexToString(INT_MAX_PLUS_ONE, LENGTH, CHARSET);
        Optional<String> foundAfterMax = cracker.crack(
                start, end, KeyspaceConverter.sha256Hex(targetAfterMax), LENGTH, CHARSET, TEST_THREADS);
        check(foundAfterMax.isPresent() && targetAfterMax.equals(foundAfterMax.get()),
                "Failed to find target at Integer.MAX_VALUE + 1: expected " + targetAfterMax
                        + ", got " + foundAfterMax);

        LongAdder counter = new LongAdder();
        Optional<String> notFound = cracker.crack(
                start, end, ZERO_HASH, LENGTH, CHARSET, TEST_THREADS, new AtomicBoolean(false), counter);
        check(notFound.isEmpty(), "ZERO_HASH must not match");
        check(counter.sum() == expectedCount,
                "Expected exact hash count " + expectedCount + ", got " + counter.sum());

        System.out.println("[PASS] Test 3: ParallelCracker straddling Integer.MAX_VALUE ["
                + start + ", " + end + ") matched both boundaries and counted exact " + counter.sum() + " hashes");
    }

    private static void testParallelCrackerUpperBound() {
        long start = EXPECTED_L6_KEYSPACE - 10_000L;
        long end = EXPECTED_L6_KEYSPACE;
        long expectedCount = end - start;
        ParallelCracker cracker = new ParallelCracker();

        String upperHash = KeyspaceConverter.sha256Hex("999999");
        Optional<String> found = cracker.crack(start, end, upperHash, LENGTH, CHARSET, TEST_THREADS);
        check(found.isPresent() && "999999".equals(found.get()),
                "Failed to find '999999' at upper bound of L=6, got " + found);

        LongAdder counter = new LongAdder();
        Optional<String> notFound = cracker.crack(
                start, end, ZERO_HASH, LENGTH, CHARSET, TEST_THREADS, new AtomicBoolean(false), counter);
        check(notFound.isEmpty(), "ZERO_HASH must not match in upper slice");
        check(counter.sum() == expectedCount,
                "Expected exact hash count " + expectedCount + ", got " + counter.sum());

        System.out.println("[PASS] Test 4: ParallelCracker upper bound ["
                + start + ", " + end + ") matched '999999' and counted exact " + counter.sum() + " hashes");
    }

    private static void testFullL6PartitioningAndProtocolRoundTrip() {
        long chunkSize = 1_000_000L;
        KeyspaceManager manager = new KeyspaceManager(CHARSET, LENGTH);
        check(manager.getTotalKeyspace() == EXPECTED_L6_KEYSPACE,
                "KeyspaceManager total mismatch: " + manager.getTotalKeyspace());

        ChunkQueue queue = new ChunkQueue(manager);
        long expectedStart = 0L;
        long expectedChunkId = 0L;
        long totalCovered = 0L;
        Chunk crossingChunk = null;
        Chunk finalChunk = null;

        while (true) {
            Chunk chunk = queue.getNextChunk(chunkSize);
            if (chunk == null) {
                break;
            }
            check(chunk.getChunkId() == expectedChunkId,
                    "Unexpected chunkId: expected " + expectedChunkId + ", got " + chunk.getChunkId());
            check(chunk.getStart() >= 0L && chunk.getEnd() > chunk.getStart(),
                    "Invalid chunk bounds: " + chunk);
            check(chunk.getStart() == expectedStart,
                    "Gap or overlap at chunk " + chunk.getChunkId()
                            + ": expected start " + expectedStart + ", got " + chunk.getStart());
            check(chunk.getEnd() <= EXPECTED_L6_KEYSPACE,
                    "Chunk exceeded L=6 keyspace: " + chunk);

            if (chunk.getStart() <= INT_MAX && chunk.getEnd() > INT_MAX_PLUS_ONE) {
                crossingChunk = chunk;
            }
            finalChunk = chunk;

            totalCovered += chunk.getSize();
            expectedStart = chunk.getEnd();
            expectedChunkId++;

            check(queue.markDone(chunk.getChunkId()), "Failed to mark chunk done: " + chunk.getChunkId());
        }

        long expectedChunks = (EXPECTED_L6_KEYSPACE + chunkSize - 1L) / chunkSize;
        check(expectedStart == EXPECTED_L6_KEYSPACE, "Final end mismatch: " + expectedStart);
        check(totalCovered == EXPECTED_L6_KEYSPACE, "Total covered mismatch: " + totalCovered);
        check(expectedChunkId == expectedChunks, "Chunk count mismatch: " + expectedChunkId);
        check(queue.isAllDone(), "ChunkQueue should report all done");
        check(queue.getCompletedCount() == expectedChunks, "Completed count mismatch");
        check(crossingChunk != null, "Expected a chunk straddling Integer.MAX_VALUE");
        check(finalChunk != null && finalChunk.getEnd() == EXPECTED_L6_KEYSPACE, "Missing final chunk");

        // Verify wire protocol preserves 64-bit chunk boundaries and ParallelCracker solves the crossing chunk.
        String targetAfterMax = KeyspaceConverter.indexToString(INT_MAX_PLUS_ONE, LENGTH, CHARSET);
        String targetHash = KeyspaceConverter.sha256Hex(targetAfterMax);
        ChunkTask wireTask = roundTripChunkTask(crossingChunk, 42L, targetHash);
        check(wireTask.start() == crossingChunk.getStart() && wireTask.end() == crossingChunk.getEnd(),
                "Protocol round-trip altered 64-bit boundaries");

        ParallelCracker cracker = new ParallelCracker();
        Optional<String> crossingMatch = cracker.crack(
                wireTask.start(), wireTask.end(), wireTask.targetHash(), wireTask.length(),
                wireTask.charset(), TEST_THREADS);
        check(crossingMatch.isPresent() && targetAfterMax.equals(crossingMatch.get()),
                "Failed to crack crossing chunk from ChunkQueue: got " + crossingMatch);

        // Verify the final chunk from ChunkQueue also matches '999999'.
        ChunkTask finalTask = roundTripChunkTask(finalChunk, 99L, KeyspaceConverter.sha256Hex("999999"));
        Optional<String> finalMatch = cracker.crack(
                finalTask.start(), finalTask.end(), finalTask.targetHash(), finalTask.length(),
                finalTask.charset(), TEST_THREADS);
        check(finalMatch.isPresent() && "999999".equals(finalMatch.get()),
                "Failed to crack final chunk from ChunkQueue: got " + finalMatch);

        System.out.println("[PASS] Test 5: Full L=6 partitioning (" + expectedChunks + " chunks, "
                + totalCovered + " candidates) + protocol round-trip + crossing/final chunk crack verified");
    }

    private static ChunkTask roundTripChunkTask(Chunk chunk, long leaseId, String targetHash) {
        ChunkTask original = new ChunkTask(
                chunk.getChunkId(), leaseId, chunk.getStart(), chunk.getEnd(), targetHash, LENGTH, CHARSET);
        String wire = new Message.Chunk(original).toWire();
        Message parsed = Message.parse(wire);
        check(parsed instanceof Message.Chunk, "Expected Message.Chunk from wire, got " + parsed);
        return ((Message.Chunk) parsed).task();
    }

    private static long stringToIndex(String text, String charset) {
        long base = charset.length();
        long index = 0L;
        for (int i = 0; i < text.length(); i++) {
            int digit = charset.indexOf(text.charAt(i));
            check(digit >= 0, "Character not in charset: " + text.charAt(i));
            index = index * base + digit;
        }
        return index;
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void checkThrows(Runnable action, String message) {
        try {
            action.run();
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError(message);
    }
}
