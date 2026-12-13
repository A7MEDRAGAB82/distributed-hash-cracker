package worker;

import java.net.InetAddress;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import network.LineConnection;
import network.TcpServer;
import protocol.ChunkTask;
import protocol.DeviceType;
import protocol.Message;

public class WorkerNodeTest {
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final String HASH_Z9X2A = "4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f";
    private static final String HASH_UNMATCHABLE = "0000000000000000000000000000000000000000000000000000000000000000";
    private static final long FULL_L6_KEYSPACE = 2_176_782_336L;

    public static void main(String[] args) throws Exception {
        testSequentialChunksAndNoMoreWork();
        testFoundAcrossMultipleChunks();
        testMidChunkAbortUnderOneSecond();
        testUnexpectedServerDisconnectMidChunk();
        testPeriodicHeartbeatsDuringLongChunk();
        testZeroLeakedWorkerThreads();
        System.out.println("\nALL WORKER NODE TESTS PASSED!");
    }

    private static void testSequentialChunksAndNoMoreWork() throws Exception {
        Queue<ChunkTask> chunks = new ArrayDeque<>(List.of(
                new ChunkTask(1L, 10L, 0L, 10_000L, HASH_UNMATCHABLE, 5, CHARSET),
                new ChunkTask(2L, 11L, 10_000L, 25_000L, HASH_UNMATCHABLE, 5, CHARSET),
                new ChunkTask(3L, 12L, 25_000L, 30_000L, HASH_UNMATCHABLE, 5, CHARSET)));
        List<Message> received = new CopyOnWriteArrayList<>();

        TcpServer.Handler handler = (client, message) -> {
            received.add(message);
            if (message instanceof Message.GetChunk) {
                ChunkTask next = chunks.poll();
                if (next != null) {
                    client.send(new Message.Chunk(next));
                } else {
                    client.send(new Message.NoMoreWork());
                }
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler)) {
            WorkerNode worker = new WorkerNode("127.0.0.1", server.port(), "worker-seq", 4, DeviceType.MOBILE);
            worker.run();

            assertEquals(3, worker.getChunksCompleted(), "Expected 3 completed chunks");
            assertEquals(30_000L, worker.getTotalHashesComputed(), "Expected cumulative 30,000 hashes");
            assertEquals(null, worker.getFoundPlaintext(), "Expected no match found");
            assertTrue(!worker.isAborted(), "Worker should not be marked aborted");
        }

        List<Message> expected = List.of(
                new Message.Register("worker-seq", 4, DeviceType.MOBILE),
                new Message.GetChunk("worker-seq"),
                new Message.Done("worker-seq", 1L, 10L, 10_000L),
                new Message.GetChunk("worker-seq"),
                new Message.Done("worker-seq", 2L, 11L, 15_000L),
                new Message.GetChunk("worker-seq"),
                new Message.Done("worker-seq", 3L, 12L, 5_000L),
                new Message.GetChunk("worker-seq"));
        assertEquals(expected, received, "Unexpected protocol sequence for multi-chunk run");
        System.out.println("[PASS] Sequential multi-chunk execution (REGISTER -> GET_CHUNK -> DONE x3 -> NO_MORE_WORK)");
    }

    private static void testFoundAcrossMultipleChunks() throws Exception {
        // "z9x2a" is at index 43,654,176 in L=5 with default base-36 charset.
        Queue<ChunkTask> chunks = new ArrayDeque<>(List.of(
                new ChunkTask(101L, 501L, 43_600_000L, 43_650_000L, HASH_Z9X2A, 5, CHARSET),
                new ChunkTask(102L, 502L, 43_650_000L, 43_700_000L, HASH_Z9X2A, 5, CHARSET)));
        List<Message> received = new CopyOnWriteArrayList<>();

        TcpServer.Handler handler = (client, message) -> {
            received.add(message);
            if (message instanceof Message.GetChunk) {
                ChunkTask next = chunks.poll();
                if (next != null) {
                    client.send(new Message.Chunk(next));
                } else {
                    client.send(new Message.NoMoreWork());
                }
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler)) {
            WorkerNode worker = new WorkerNode("127.0.0.1", server.port(), "worker-find", 4);
            worker.run();

            assertEquals("z9x2a", worker.getFoundPlaintext(), "Expected worker to find z9x2a");
            assertEquals(1, worker.getChunksCompleted(), "Expected 1 DONE chunk before FOUND");
            assertTrue(worker.getTotalHashesComputed() > 50_000L, "Expected cumulative hashes > 50,000");
        }

        List<Message> expected = List.of(
                new Message.Register("worker-find", 4, DeviceType.DESKTOP),
                new Message.GetChunk("worker-find"),
                new Message.Done("worker-find", 101L, 501L, 50_000L),
                new Message.GetChunk("worker-find"),
                new Message.Found("worker-find", 102L, 502L, "z9x2a"));
        assertEquals(expected, received, "Unexpected protocol sequence for FOUND run");
        System.out.println("[PASS] Match reporting (FOUND) with exact chunkId, leaseId, and clean exit");
    }

    private static void testMidChunkAbortUnderOneSecond() throws Exception {
        List<Message> received = new CopyOnWriteArrayList<>();
        AtomicReference<LineConnection> workerConnection = new AtomicReference<>();
        CountDownLatch chunkSent = new CountDownLatch(1);

        TcpServer.Handler handler = (client, message) -> {
            received.add(message);
            if (message instanceof Message.GetChunk) {
                workerConnection.set(client);
                client.send(new Message.Chunk(
                        new ChunkTask(999L, 77L, 0L, FULL_L6_KEYSPACE, HASH_UNMATCHABLE, 6, CHARSET)));
                chunkSent.countDown();
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler)) {
            WorkerNode worker = new WorkerNode("127.0.0.1", server.port(), "worker-abort", 4);
            AtomicReference<Throwable> workerError = new AtomicReference<>();
            Thread workerThread = new Thread(() -> {
                try {
                    worker.run();
                } catch (Throwable t) {
                    workerError.set(t);
                }
            }, "test-abort-runner");
            workerThread.start();

            assertTrue(chunkSent.await(5, TimeUnit.SECONDS), "Timed out waiting for chunk assignment");
            waitForHashingProgress(worker);

            long abortSentAt = System.nanoTime();
            workerConnection.get().send(new Message.Abort("secret"));

            workerThread.join(3000);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - abortSentAt);

            assertTrue(!workerThread.isAlive(), "Worker thread did not exit after ABORT");
            assertEquals(null, workerError.get(), "Worker threw unexpected exception during ABORT");
            assertTrue(elapsedMs < 1000L, "Expected ABORT shutdown < 1000 ms, took " + elapsedMs + " ms");
            assertTrue(worker.isAborted(), "Worker should record aborted state");
            assertEquals("secret", worker.getAbortedPlaintext(), "Expected aborted plaintext");
            assertTrue(worker.getTotalHashesComputed() > 0L, "Worker should have started hashing before ABORT");
            for (Message message : received) {
                assertTrue(!(message instanceof Message.Done), "Worker must not send DONE after ABORT");
                assertTrue(!(message instanceof Message.Found), "Worker must not send FOUND after ABORT");
            }
            System.out.println("[PASS] Mid-chunk asynchronous ABORT stopped worker in " + elapsedMs
                    + " ms after " + worker.getTotalHashesComputed() + " hashes");
        }
    }

    private static void testUnexpectedServerDisconnectMidChunk() throws Exception {
        AtomicReference<LineConnection> workerConnection = new AtomicReference<>();
        CountDownLatch chunkSent = new CountDownLatch(1);

        TcpServer.Handler handler = (client, message) -> {
            if (message instanceof Message.GetChunk) {
                workerConnection.set(client);
                client.send(new Message.Chunk(
                        new ChunkTask(888L, 88L, 0L, FULL_L6_KEYSPACE, HASH_UNMATCHABLE, 6, CHARSET)));
                chunkSent.countDown();
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler)) {
            WorkerNode worker = new WorkerNode("127.0.0.1", server.port(), "worker-drop", 4);
            AtomicReference<Throwable> workerError = new AtomicReference<>();
            Thread workerThread = new Thread(() -> {
                try {
                    worker.run();
                } catch (Throwable t) {
                    workerError.set(t);
                }
            }, "test-drop-runner");
            workerThread.start();

            assertTrue(chunkSent.await(5, TimeUnit.SECONDS), "Timed out waiting for chunk assignment");
            waitForHashingProgress(worker);

            long dropAt = System.nanoTime();
            workerConnection.get().close();

            workerThread.join(3000);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - dropAt);

            assertTrue(!workerThread.isAlive(), "Worker thread did not exit after server disconnect");
            assertEquals(null, workerError.get(), "Worker threw unexpected exception on server disconnect");
            assertTrue(elapsedMs < 1000L, "Expected disconnect shutdown < 1000 ms, took " + elapsedMs + " ms");
            assertTrue(worker.isDisconnected(), "Worker should record disconnected state");
            System.out.println("[PASS] Unexpected server disconnect mid-chunk cleaned up in " + elapsedMs + " ms");
        }
    }

    private static void testPeriodicHeartbeatsDuringLongChunk() throws Exception {
        List<Message.Heartbeat> heartbeats = new CopyOnWriteArrayList<>();
        AtomicReference<LineConnection> workerConnection = new AtomicReference<>();
        CountDownLatch threeHeartbeats = new CountDownLatch(3);

        TcpServer.Handler handler = (client, message) -> {
            if (message instanceof Message.GetChunk) {
                workerConnection.set(client);
                client.send(new Message.Chunk(
                        new ChunkTask(777L, 99L, 0L, FULL_L6_KEYSPACE, HASH_UNMATCHABLE, 6, CHARSET)));
            } else if (message instanceof Message.Heartbeat hb) {
                heartbeats.add(hb);
                threeHeartbeats.countDown();
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler)) {
            WorkerNode worker = new WorkerNode("127.0.0.1", server.port(), "worker-hb-live", 4,
                    DeviceType.DESKTOP, 60L);
            AtomicReference<Throwable> workerError = new AtomicReference<>();
            Thread workerThread = new Thread(() -> {
                try {
                    worker.run();
                } catch (Throwable t) {
                    workerError.set(t);
                }
            }, "test-hb-runner");
            workerThread.start();

            assertTrue(threeHeartbeats.await(5, TimeUnit.SECONDS),
                    "Timed out waiting for periodic HEARTBEAT frames from WorkerNode");

            long abortSentAt = System.nanoTime();
            workerConnection.get().send(new Message.Abort("stop-hb"));
            workerThread.join(3000);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - abortSentAt);

            assertTrue(!workerThread.isAlive(), "Worker thread did not exit after ABORT");
            assertEquals(null, workerError.get(), "Worker threw unexpected exception during heartbeat run");
            assertTrue(elapsedMs < 1000L, "Expected ABORT shutdown < 1000 ms, took " + elapsedMs + " ms");
            assertTrue(heartbeats.size() >= 3, "Expected at least 3 heartbeats");

            long prev = -1L;
            for (Message.Heartbeat hb : heartbeats) {
                assertEquals("worker-hb-live", hb.workerId(), "Unexpected workerId in heartbeat");
                assertTrue(hb.hashesComputed() >= prev, "Heartbeat hashesComputed must be non-decreasing");
                prev = hb.hashesComputed();
            }
            assertTrue(heartbeats.get(heartbeats.size() - 1).hashesComputed() > 0L,
                    "Expected positive cumulative hashesComputed in heartbeats");
            System.out.println("[PASS] WorkerNode periodic HEARTBEAT (" + heartbeats.size()
                    + " frames, last=" + prev + " hashes) + ABORT stop in " + elapsedMs + " ms");
        }
    }

    private static void testZeroLeakedWorkerThreads() {
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            String name = thread.getName();
            if (name.startsWith("worker-reader-")
                    || name.startsWith("cracker-worker-")
                    || name.startsWith("worker-heartbeat-")) {
                throw new AssertionError("Leaked worker thread still alive: " + name);
            }
        }
        System.out.println("[PASS] Zero leaked reader, cracker, or heartbeat threads across all runs");
    }

    private static void waitForHashingProgress(WorkerNode worker) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (worker.getTotalHashesComputed() == 0L && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(worker.getTotalHashesComputed() > 0L, "Worker did not start computing hashes in time");
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(message + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }
}
