package coordinator;

import java.io.IOException;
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

/** Fast deterministic tests for heartbeat/lease expiry (heartbeat 300 ms, lease 600 ms, sweep 50 ms). */
public class LeaseAndHeartbeatTrackerTest {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final String ZERO_HASH = "0".repeat(64);
    private static final String PLAINTEXT = "abc";
    private static final long HEARTBEAT_MS = 300;
    private static final long LEASE_MS = 600;
    private static final long SWEEP_MS = 50;
    private static final long CHUNK_SIZE = 100_000L; // one chunk covers the whole L=3 keyspace

    /** Sends HEARTBEAT every 100 ms from a background thread. */
    private static final class Heartbeater {
        private final Thread thread;
        private volatile boolean running = true;

        Heartbeater(TcpClient client, String id) {
            thread = new Thread(() -> {
                try {
                    while (running) {
                        client.send(new Message.Heartbeat(id, 1));
                        Thread.sleep(100);
                    }
                } catch (IOException | InterruptedException ignored) {
                    // Connection closed or test over.
                }
            }, "test-heartbeater-" + id);
            thread.setDaemon(true);
            thread.start();
        }

        void stop() throws InterruptedException {
            running = false;
            thread.interrupt();
            thread.join(2000);
        }
    }

    public static void main(String[] args) throws Exception {
        Thread watchdog = new Thread(() -> {
            try {
                Thread.sleep(60_000);
            } catch (InterruptedException e) {
                return;
            }
            System.err.println("WATCHDOG: test hung");
            Runtime.getRuntime().halt(2);
        }, "test-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();

        testHeartbeatTimeoutRequeue();
        testLeaseTimeoutAndStaleDone();
        testStaleFoundRejected();
        testHeartbeatKeepsWorkerAlive();
        testNoLeakedThreads();
        System.out.println("All LeaseAndHeartbeatTrackerTest suites passed.");
    }

    private static CoordinatorServer newCoordinator(String hash) throws IOException {
        CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, hash, 3, CHARSET, CHUNK_SIZE,
                HEARTBEAT_MS, LEASE_MS, SWEEP_MS);
        c.start();
        return c;
    }

    private static TcpClient register(CoordinatorServer c, String id) throws IOException {
        TcpClient client = new TcpClient(c.port());
        client.send(new Message.Register(id, 1, DeviceType.DESKTOP));
        return client;
    }

    private static ChunkTask requestChunk(TcpClient client, String id) throws IOException {
        client.send(new Message.GetChunk(id));
        Message reply = client.receive();
        check(reply instanceof Message.Chunk, id + " expected CHUNK, got " + reply);
        return ((Message.Chunk) reply).task();
    }

    private static void testHeartbeatTimeoutRequeue() throws Exception {
        try (CoordinatorServer c = newCoordinator(ZERO_HASH)) {
            TcpClient silent = register(c, "worker-silent");
            ChunkTask first = requestChunk(silent, "worker-silent");
            check(first.chunkId() == 0 && first.leaseId() == 1, "unexpected first lease " + first);
            // Silent from now on, socket intentionally left open (half-open simulation).

            TcpClient healthy = register(c, "worker-healthy");
            Heartbeater hb = new Heartbeater(healthy, "worker-healthy");
            try {
                ChunkTask second = requestChunk(healthy, "worker-healthy"); // parked, then requeued chunk 0
                check(second.chunkId() == 0, "requeued chunk should be 0, got " + second.chunkId());
                check(second.leaseId() > 1, "expected new leaseId, got " + second.leaseId());
                check(c.session("worker-silent").isDead(), "silent worker should be DEAD");
                check(c.session("worker-silent").getStatus() == WorkerSession.Status.DEAD, "status DEAD");
                check(c.session("worker-healthy").getStatus() == WorkerSession.Status.ALIVE, "healthy ALIVE");

                healthy.send(new Message.Done("worker-healthy", second.chunkId(), second.leaseId(), 46_656));
                CoordinatorServer.JobResult r = c.awaitCompletion(10, TimeUnit.SECONDS);
                check(r != null && !r.found(), "job should finish NOT_FOUND");
                check(r.chunksCompleted() == 1 && r.totalHashesComputed() == 46_656, "result " + r);
            } finally {
                hb.stop();
            }
            // The coordinator closed the half-open socket of the dead worker.
            try {
                Message m = silent.receive();
                check(m == null, "dead worker's socket should be closed, got " + m);
            } catch (IOException expected) {
                // Reset is also an acceptable way of seeing the closed socket.
            }
            silent.close();
            healthy.close();
        }
        System.out.println("[PASS] Test 1: silent worker marked DEAD, chunk requeued with new lease, job completed");
    }

    private static void testLeaseTimeoutAndStaleDone() throws Exception {
        try (CoordinatorServer c = newCoordinator(ZERO_HASH)) {
            TcpClient slow = register(c, "worker-slow");
            ChunkTask old = requestChunk(slow, "worker-slow");
            check(old.leaseId() == 1, "slow lease should be 1");
            Heartbeater slowHb = new Heartbeater(slow, "worker-slow");

            TcpClient fast = register(c, "worker-fast");
            Heartbeater fastHb = new Heartbeater(fast, "worker-fast");
            try {
                ChunkTask fresh = requestChunk(fast, "worker-fast"); // parked until slow's lease expires
                check(fresh.chunkId() == old.chunkId() && fresh.leaseId() != old.leaseId(),
                        "fast should get chunk 0 with new lease, got " + fresh);
                check(c.session("worker-slow").getStatus() == WorkerSession.Status.ALIVE,
                        "slow worker must stay ALIVE after lease expiry");

                slowHb.stop();
                slow.send(new Message.Done("worker-slow", old.chunkId(), old.leaseId(), 46_656));
                slow.send(new Message.Heartbeat("worker-slow", 777)); // ordering marker
                waitFor(() -> c.session("worker-slow").getLastHeartbeatHashes() == 777, "marker heartbeat");
                check(c.session("worker-slow").getChunksCompleted() == 0, "stale DONE must not be counted");
                check(c.awaitCompletion(1, TimeUnit.MILLISECONDS) == null, "stale DONE must not finish job");

                fast.send(new Message.Done("worker-fast", fresh.chunkId(), fresh.leaseId(), 46_656));
                CoordinatorServer.JobResult r = c.awaitCompletion(10, TimeUnit.SECONDS);
                check(r != null && !r.found(), "job should finish NOT_FOUND");
                check(r.chunksCompleted() == 1, "chunks completed = " + r.chunksCompleted());
                check(c.session("worker-fast").getChunksCompleted() == 1, "fast should own the completion");
            } finally {
                slowHb.stop();
                fastHb.stop();
            }
            slow.close();
            fast.close();
        }
        System.out.println("[PASS] Test 2: lease expired on alive slow worker, stale DONE ignored, new lease completed");
    }

    private static void testStaleFoundRejected() throws Exception {
        try (CoordinatorServer c = newCoordinator(KeyspaceConverter.sha256Hex(PLAINTEXT))) {
            TcpClient slow = register(c, "worker-slow");
            ChunkTask old = requestChunk(slow, "worker-slow");
            Heartbeater slowHb = new Heartbeater(slow, "worker-slow");
            TcpClient fast = register(c, "worker-fast");
            Heartbeater fastHb = new Heartbeater(fast, "worker-fast");
            try {
                ChunkTask fresh = requestChunk(fast, "worker-fast");
                check(fresh.leaseId() != old.leaseId(), "lease should have been reissued");

                slowHb.stop();
                slow.send(new Message.Found("worker-slow", old.chunkId(), old.leaseId(), PLAINTEXT));
                slow.send(new Message.Heartbeat("worker-slow", 777)); // ordering marker
                waitFor(() -> c.session("worker-slow").getLastHeartbeatHashes() == 777, "marker heartbeat");
                check(c.awaitCompletion(1, TimeUnit.MILLISECONDS) == null, "stale FOUND must be ignored");

                fast.send(new Message.Found("worker-fast", fresh.chunkId(), fresh.leaseId(), PLAINTEXT));
                CoordinatorServer.JobResult r = c.awaitCompletion(10, TimeUnit.SECONDS);
                check(r != null && r.found() && PLAINTEXT.equals(r.plaintext()), "valid FOUND should win");
                check("worker-fast".equals(r.winnerWorkerId()), "winner = " + r.winnerWorkerId());
                check(r.winnerLeaseId() == fresh.leaseId(), "winner lease = " + r.winnerLeaseId());
            } finally {
                slowHb.stop();
                fastHb.stop();
            }
            slow.close();
            fast.close();
        }
        System.out.println("[PASS] Test 3: stale FOUND rejected, valid lease holder's FOUND accepted");
    }

    private static void testHeartbeatKeepsWorkerAlive() throws Exception {
        try (CoordinatorServer c = newCoordinator(ZERO_HASH)) {
            try (TcpClient client = register(c, "worker-steady")) {
                waitFor(() -> c.session("worker-steady") != null, "registration");
                Heartbeater hb = new Heartbeater(client, "worker-steady");
                Thread.sleep(HEARTBEAT_MS * 3 + 100); // many sweeps, several timeout periods
                check(c.session("worker-steady").getStatus() == WorkerSession.Status.ALIVE,
                        "heartbeating worker must stay ALIVE");
                hb.stop();
                waitFor(() -> c.session("worker-steady").isDead(), "silent worker to be marked DEAD");
            }
        }
        System.out.println("[PASS] Test 4: heartbeating worker stays ALIVE, goes DEAD once silent");
    }

    private static void testNoLeakedThreads() throws Exception {
        List<String> leaked = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 5000;
        do {
            leaked.clear();
            for (Thread t : Thread.getAllStackTraces().keySet()) {
                String n = t.getName();
                if (t.isAlive() && (n.equals("coordinator-lease-tracker") || n.equals("tcp-accept")
                        || n.startsWith("worker-reader-") || n.startsWith("cracker-worker-"))) {
                    leaked.add(n);
                }
            }
            if (!leaked.isEmpty()) {
                Thread.sleep(50);
            }
        } while (!leaked.isEmpty() && System.currentTimeMillis() < deadline);
        check(leaked.isEmpty(), "leaked threads: " + leaked);
        System.out.println("[PASS] Test 5: no leaked coordinator-lease-tracker / tcp-accept / worker threads");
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
