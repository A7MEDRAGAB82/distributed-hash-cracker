package coordinator;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import network.TcpClient;
import protocol.ChunkTask;
import protocol.DeviceType;
import protocol.Message;
import worker.KeyspaceConverter;
import worker.WorkerNode;

/** End-to-end loopback tests: real CoordinatorServer + real WorkerNodes on 127.0.0.1 (ephemeral port). */
public class CoordinatorIntegrationTest {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final String ZERO_HASH = "0".repeat(64);
    private static final long AWAIT_SECONDS = 60;

    /** A WorkerNode running on its own thread. */
    private static final class RunningWorker {
        final WorkerNode node;
        final Thread thread;
        volatile Throwable failure;

        RunningWorker(int port, String id) {
            node = new WorkerNode("127.0.0.1", port, id, 2, DeviceType.DESKTOP);
            thread = new Thread(() -> {
                try {
                    node.run();
                } catch (Throwable t) {
                    failure = t;
                }
            }, "test-" + id);
            thread.start();
        }

        void join(long millis) throws InterruptedException {
            thread.join(millis);
            check(!thread.isAlive(), node.getWorkerId() + " did not terminate");
            check(failure == null, node.getWorkerId() + " failed: " + failure);
        }
    }

    public static void main(String[] args) throws Exception {
        testMultiWorkerFoundAndAbort();
        testExhaustionNotFound();
        testHeartbeatAccounting();
        testMidJobDisconnect();
        testNoLeakedThreads();
        System.out.println("All CoordinatorIntegrationTest suites passed.");
    }

    private static void testMultiWorkerFoundAndAbort() throws Exception {
        String plaintext = KeyspaceConverter.indexToString(5_000_000L, 5, CHARSET);
        String hash = KeyspaceConverter.sha256Hex(plaintext);
        try (CoordinatorServer coordinator = new CoordinatorServer(LOOPBACK, 0, hash, 5, CHARSET, 1_000_000L)) {
            coordinator.start();
            RunningWorker w1 = new RunningWorker(coordinator.port(), "w1");
            RunningWorker w2 = new RunningWorker(coordinator.port(), "w2");

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(AWAIT_SECONDS, TimeUnit.SECONDS);
            check(result != null, "job timed out");
            long foundAt = System.nanoTime();
            check(result.found(), "expected FOUND");
            check(plaintext.equals(result.plaintext()), "wrong plaintext: " + result.plaintext());
            check(result.winnerWorkerId().equals("w1") || result.winnerWorkerId().equals("w2"), "bad winner");

            w1.join(5000);
            w2.join(5000);
            long abortMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - foundAt);
            check(abortMillis < 1000, "workers took " + abortMillis + " ms to stop");
            WorkerNode loser = result.winnerWorkerId().equals("w1") ? w2.node : w1.node;
            check(loser.isAborted() && plaintext.equals(loser.getAbortedPlaintext()),
                    "other worker did not receive ABORT(plaintext)");
            System.out.println("[PASS] Test 1: multi-worker FOUND + ABORT, all stopped " + abortMillis + " ms after FOUND");
        }
    }

    private static void testExhaustionNotFound() throws Exception {
        try (CoordinatorServer coordinator = new CoordinatorServer(LOOPBACK, 0, ZERO_HASH, 3, CHARSET, 5_000L)) {
            coordinator.start();
            RunningWorker w1 = new RunningWorker(coordinator.port(), "x1");
            RunningWorker w2 = new RunningWorker(coordinator.port(), "x2");

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(AWAIT_SECONDS, TimeUnit.SECONDS);
            check(result != null, "job timed out (deadlock?)");
            check(!result.found(), "expected NOT_FOUND");
            check(result.totalHashesComputed() == 46_656L, "total hashes = " + result.totalHashesComputed());
            check(result.chunksCompleted() == 10, "chunks completed = " + result.chunksCompleted());
            w1.join(5000);
            w2.join(5000);
            System.out.println("[PASS] Test 2: exhaustion NOT_FOUND, 46656 hashes, 10 chunks, workers exited cleanly");
        }
    }

    private static void testHeartbeatAccounting() throws Exception {
        try (CoordinatorServer coordinator = new CoordinatorServer(LOOPBACK, 0, ZERO_HASH, 3, CHARSET, 5_000L)) {
            coordinator.start();
            try (TcpClient client = new TcpClient(coordinator.port())) {
                client.send(new Message.Register("hb", 4, DeviceType.MOBILE));
                client.send(new Message.Heartbeat("hb", 100));
                waitFor(() -> sessionHeartbeat(coordinator, "hb") == 100, "first heartbeat");
                WorkerSession session = coordinator.session("hb");
                check(session.getCores() == 4 && session.getDeviceType() == DeviceType.MOBILE, "session metadata");
                long seenBefore = session.getLastSeenAtMillis();

                client.send(new Message.GetChunk("hb"));
                Message reply = client.receive();
                check(reply instanceof Message.Chunk, "expected CHUNK, got " + reply);
                ChunkTask task = ((Message.Chunk) reply).task();

                client.send(new Message.Done("hb", task.chunkId(), task.leaseId(), 500));
                client.send(new Message.Done("hb", task.chunkId(), task.leaseId(), 500)); // duplicate
                Thread.sleep(5);
                client.send(new Message.Heartbeat("hb", 800));
                waitFor(() -> session.getLastHeartbeatHashes() == 800, "second heartbeat");

                check(session.getChunksCompleted() == 1, "duplicate DONE counted: " + session.getChunksCompleted());
                check(session.getHashesFromDone() == 500, "done hashes = " + session.getHashesFromDone());
                check(session.effectiveHashesComputed() == 800,
                        "effective must be max(500, 800), got " + session.effectiveHashesComputed());
                check(session.getLastSeenAtMillis() >= seenBefore, "lastSeen did not advance");
            }
            System.out.println("[PASS] Test 3: heartbeat/DONE accounting separated, duplicate DONE ignored");
        }
    }

    private static void testMidJobDisconnect() throws Exception {
        try (CoordinatorServer coordinator = new CoordinatorServer(LOOPBACK, 0, ZERO_HASH, 3, CHARSET, 10_000L)) {
            coordinator.start();
            TcpClient flaky = new TcpClient(coordinator.port());
            flaky.send(new Message.Register("flaky", 1, DeviceType.DESKTOP));
            flaky.send(new Message.GetChunk("flaky"));
            check(flaky.receive() instanceof Message.Chunk, "flaky should receive a chunk");

            // The good worker drains the rest, then waits (parked) because flaky's chunk is in flight.
            RunningWorker good = new RunningWorker(coordinator.port(), "good");
            Thread.sleep(500);
            check(coordinator.awaitCompletion(1, TimeUnit.MILLISECONDS) == null, "job ended before flaky disconnected");
            flaky.close();

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(AWAIT_SECONDS, TimeUnit.SECONDS);
            check(result != null, "job deadlocked after worker disconnect");
            check(!result.found(), "expected NOT_FOUND");
            check(result.chunksCompleted() == 5, "chunks completed = " + result.chunksCompleted());
            check(result.totalHashesComputed() == 46_656L, "total hashes = " + result.totalHashesComputed());
            check(!coordinator.session("flaky").isConnected(), "flaky should be marked disconnected");
            good.join(5000);
            System.out.println("[PASS] Test 4: abandoned chunk requeued, surviving worker finished the job");
        }
    }

    private static void testNoLeakedThreads() throws Exception {
        List<String> leaked = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 5000;
        do {
            leaked.clear();
            for (Thread t : Thread.getAllStackTraces().keySet()) {
                String n = t.getName();
                if (t.isAlive() && (n.equals("tcp-accept") || n.startsWith("worker-reader-")
                        || n.startsWith("cracker-worker-"))) {
                    leaked.add(n);
                }
            }
            if (!leaked.isEmpty()) {
                Thread.sleep(50);
            }
        } while (!leaked.isEmpty() && System.currentTimeMillis() < deadline);
        check(leaked.isEmpty(), "leaked threads: " + leaked);
        System.out.println("[PASS] Test 5: no leaked tcp-accept / worker-reader / cracker-worker threads");
    }

    private static long sessionHeartbeat(CoordinatorServer coordinator, String id) {
        WorkerSession s = coordinator.session(id);
        return s == null ? -1 : s.getLastHeartbeatHashes();
    }

    private static void waitFor(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (!condition.getAsBoolean()) {
            check(System.currentTimeMillis() < deadline, "timed out waiting for " + what);
            Thread.sleep(10);
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
