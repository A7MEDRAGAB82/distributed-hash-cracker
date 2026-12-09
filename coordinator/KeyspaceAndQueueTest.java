package coordinator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class KeyspaceAndQueueTest {
    private static final String CHARSET = "abcdefghijklmnopqrstuvwxyz0123456789";

    public static void main(String[] args) throws InterruptedException {
        testBoundariesAndCoverage();
        testStateLifecycle();
        testThreadSafety();

        System.out.println("\nALL TESTS PASSED SUCCESSFULLY!");
    }

    private static void testBoundariesAndCoverage() {
        KeyspaceManager manager = new KeyspaceManager(CHARSET, 2);
        ChunkQueue queue = new ChunkQueue(manager);

        long expectedTotal = 1296;
        assertCheck(manager.getTotalKeyspace() == expectedTotal, "Total keyspace should be 1296");

        List<Chunk> chunks = new ArrayList<>();
        Chunk current;
        while ((current = queue.getNextChunk(100)) != null) {
            chunks.add(current);
        }

        assertCheck(chunks.size() == 13, "Expected 13 chunks, got " + chunks.size());
        assertCheck(chunks.get(0).getStart() == 0, "First chunk must start at 0");

        long expectedStart = 0;
        long totalCovered = 0;
        for (Chunk c : chunks) {
            assertCheck(c.getStart() == expectedStart,
                    "Gap or overlap detected! Expected start " + expectedStart + " but got " + c.getStart());
            assertCheck(c.getEnd() > c.getStart(), "Chunk end must be greater than start");
            expectedStart = c.getEnd();
            totalCovered += c.getSize();
        }

        assertCheck(expectedStart == expectedTotal, "Last chunk must end at " + expectedTotal);
        assertCheck(totalCovered == expectedTotal, "Total covered indices must equal " + expectedTotal);

        System.out.println("[PASS] Test 1: Boundaries & Exact Coverage (0 to 1295, 13 chunks)");
    }

    private static void testStateLifecycle() {
        KeyspaceManager manager = new KeyspaceManager("ab", 2);
        ChunkQueue queue = new ChunkQueue(manager);

        Chunk c1 = queue.getNextChunk(2);
        assertCheck(c1 != null && c1.getStatus() == ChunkStatus.IN_FLIGHT, "c1 should be IN_FLIGHT");
        assertCheck(queue.getInFlightCount() == 1, "In-flight count should be 1");
        assertCheck(!queue.isAllDone(), "Should not be all done yet");

        assertCheck(queue.requeueChunk(c1.getChunkId()), "Requeue should succeed");
        assertCheck(c1.getStatus() == ChunkStatus.PENDING, "c1 should be PENDING after requeue");
        assertCheck(queue.getPendingCount() == 1 && queue.getInFlightCount() == 0, "Counts mismatch after requeue");

        Chunk pulledAgain = queue.getNextChunk(2);
        assertCheck(pulledAgain.getChunkId() == c1.getChunkId(), "Retry queue should have priority");
        assertCheck(pulledAgain.getStatus() == ChunkStatus.IN_FLIGHT, "Re-pulled chunk should be IN_FLIGHT");

        Chunk c2 = queue.getNextChunk(2);
        assertCheck(c2 != null && queue.getInFlightCount() == 2, "Should have 2 in-flight chunks");
        assertCheck(queue.getNextChunk(2) == null, "No more chunks should be available");

        assertCheck(queue.markDone(c1.getChunkId()), "markDone c1 should succeed");
        assertCheck(!queue.isAllDone(), "Still 1 chunk in flight");
        assertCheck(queue.markDone(c2.getChunkId()), "markDone c2 should succeed");
        assertCheck(queue.isAllDone(), "All chunks are DONE, isAllDone must be true");

        assertCheck(!queue.markDone(c1.getChunkId()), "Duplicate markDone must return false");

        System.out.println("[PASS] Test 2: Chunk State Lifecycle & Requeue");
    }

    private static void testThreadSafety() throws InterruptedException {
        KeyspaceManager manager = new KeyspaceManager(CHARSET, 3);
        ChunkQueue queue = new ChunkQueue(manager);

        long expectedTotal = manager.getTotalKeyspace();
        long chunkSize = 137;
        int numThreads = 10;

        List<Chunk> allPulledChunks = Collections.synchronizedList(new ArrayList<>());
        Thread[] threads = new Thread[numThreads];

        for (int i = 0; i < numThreads; i++) {
            threads[i] = new Thread(() -> {
                Chunk chunk;
                while ((chunk = queue.getNextChunk(chunkSize)) != null) {
                    allPulledChunks.add(chunk);
                    queue.markDone(chunk.getChunkId());
                }
            });
            threads[i].start();
        }

        for (Thread t : threads) {
            t.join();
        }

        assertCheck(queue.isAllDone(), "Queue must report all done after all threads finish");

        allPulledChunks.sort(Comparator.comparingLong(Chunk::getStart));

        Set<Long> seenIds = new HashSet<>();
        long expectedStart = 0;
        for (Chunk c : allPulledChunks) {
            assertCheck(seenIds.add(c.getChunkId()), "Duplicate chunkId detected: " + c.getChunkId());
            assertCheck(c.getStart() == expectedStart,
                    "Overlap or gap in multithreaded run! Expected " + expectedStart + ", got " + c.getStart());
            expectedStart = c.getEnd();
        }

        assertCheck(expectedStart == expectedTotal, "Multithreaded run must reach exact end " + expectedTotal);

        System.out.println("[PASS] Test 3: Thread-Safety Stress Test (" + numThreads
                + " threads, " + allPulledChunks.size() + " chunks, 0 overlaps, 0 gaps)");
    }

    private static void assertCheck(boolean condition, String errorMessage) {
        if (!condition) {
            throw new AssertionError("TEST FAILED: " + errorMessage);
        }
    }
}