package coordinator;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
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

/**
 * End-to-end fault-tolerance and stress scenarios with a real CoordinatorServer and real WorkerNodes,
 * including separate OS processes that are killed abruptly.
 */
public class FaultToleranceStressTest {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final String ZERO_HASH = "0".repeat(64);
    private static final String HASH_Z9X2A = "4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f";
    private static final String HASH_99999 = "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145";

    private static final List<Process> CHILDREN = new ArrayList<>();
    private static Path logDir;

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
                    // Connection closed or scenario over.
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

    /** A WorkerNode running in this JVM on its own thread. */
    private static final class InProcessWorker {
        final WorkerNode node;
        final Thread thread;
        volatile Throwable failure;

        InProcessWorker(int port, String id, int threads, long heartbeatMs) {
            node = new WorkerNode("127.0.0.1", port, id, threads, DeviceType.DESKTOP, heartbeatMs);
            thread = new Thread(() -> {
                try {
                    node.run();
                } catch (Throwable t) {
                    failure = t;
                }
            }, "test-" + id);
            thread.start();
        }

        void join() throws InterruptedException {
            thread.join(15_000);
            check(!thread.isAlive(), node.getWorkerId() + " did not terminate");
            check(failure == null, node.getWorkerId() + " failed: " + failure);
        }
    }

    public static void main(String[] args) throws Exception {
        Thread watchdog = new Thread(() -> {
            try {
                Thread.sleep(300_000);
            } catch (InterruptedException e) {
                return;
            }
            System.err.println("WATCHDOG: stress test hung");
            CHILDREN.forEach(Process::destroyForcibly);
            Runtime.getRuntime().halt(2);
        }, "test-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();

        check(KeyspaceConverter.sha256Hex("z9x2a").equals(HASH_Z9X2A), "z9x2a hash constant");
        check(KeyspaceConverter.sha256Hex("99999").equals(HASH_99999), "99999 hash constant");
        logDir = Files.createTempDirectory("p33-workers-");

        try {
            scenarioAWorkerProcessKill();
            scenarioBSilentNetworkDrop();
            scenarioCSlowAliveWorker();
            scenarioDExhaustionWithCrash();
        } finally {
            for (Process p : CHILDREN) {
                p.destroyForcibly();
                p.waitFor(5, TimeUnit.SECONDS);
            }
        }
        for (Process p : CHILDREN) {
            check(!p.isAlive(), "child process leaked");
        }
        checkNoLeakedThreads();
        System.out.println("All FaultToleranceStressTest scenarios passed.");
    }

    // ------------------------------------------------------------------ Scenario A

    private static void scenarioAWorkerProcessKill() throws Exception {
        System.out.println("=== Scenario A: abrupt worker OS process kill");
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, HASH_Z9X2A, 5, CHARSET, 500_000L)) {
            c.start();
            Process p1 = spawnWorker(c.port(), "worker-proc-1");
            Process p2 = spawnWorker(c.port(), "worker-proc-2");
            try {
                waitFor(() -> c.activeLeaseCount("worker-proc-1") >= 1, 30_000, "worker-proc-1 to hold a chunk");
                p1.destroyForcibly();
                long killedAt = System.nanoTime();
                waitFor(() -> c.session("worker-proc-1").getStatus() == WorkerSession.Status.DISCONNECTED
                        && c.activeLeaseCount("worker-proc-1") == 0, 5_000, "disconnect detection + lease revoke");
                long detectMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - killedAt);
                check(detectMs < 3_000, "disconnect detection took " + detectMs + " ms");

                CoordinatorServer.JobResult r = c.awaitCompletion(120, TimeUnit.SECONDS);
                check(r != null, "job timed out");
                check(r.found() && "z9x2a".equals(r.plaintext()), "expected FOUND z9x2a, got " + r);
                check("worker-proc-2".equals(r.winnerWorkerId()), "winner should be worker-proc-2: " + r);
                check(p2.waitFor(15, TimeUnit.SECONDS), "worker-proc-2 did not exit after ABORT");
                System.out.println("[PASS] Scenario A: kill detected in " + detectMs + " ms, survivor found z9x2a in "
                        + r.elapsedMillis() + " ms");
            } finally {
                p1.destroyForcibly();
                p2.destroyForcibly();
            }
        }
    }

    // ------------------------------------------------------------------ Scenario B

    private static void scenarioBSilentNetworkDrop() throws Exception {
        System.out.println("=== Scenario B: silent network drop (half-open TCP)");
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, HASH_99999, 5, CHARSET, 1_000_000L,
                400, 2_000, 50)) {
            c.start();
            try (TcpClient drop = new TcpClient(c.port())) {
                drop.send(new Message.Register("worker-wifi-drop", 1, DeviceType.DESKTOP));
                drop.send(new Message.GetChunk("worker-wifi-drop"));
                Message first = drop.receive();
                check(first instanceof Message.Chunk, "wifi-drop expected CHUNK, got " + first);
                // From here on: total silence, socket left open.

                InProcessWorker survivor = new InProcessWorker(c.port(), "worker-survivor", 4, 100);
                waitFor(() -> c.session("worker-wifi-drop").isDead(), 5_000, "worker-wifi-drop to be marked DEAD");
                check(c.activeLeaseCount("worker-wifi-drop") == 0, "dead worker's lease must be revoked");
                WorkerSession survivorSession = c.session("worker-survivor");
                check(survivorSession.getStatus() == WorkerSession.Status.ALIVE,
                        "survivor must stay ALIVE, was " + survivorSession.getStatus());

                try {
                    Message closed = drop.receive();
                    check(closed == null, "coordinator should close the dead socket, got " + closed);
                } catch (IOException expectedReset) {
                    // Reset is equally a closed socket.
                }

                CoordinatorServer.JobResult r = c.awaitCompletion(180, TimeUnit.SECONDS);
                check(r != null && r.found() && "99999".equals(r.plaintext()), "expected FOUND 99999, got " + r);
                check("worker-survivor".equals(r.winnerWorkerId()), "winner: " + r.winnerWorkerId());
                // Chunks 0..59 completed (60 is the winning chunk): proves the requeued chunk 0 was redone.
                check(r.chunksCompleted() == 60, "chunks completed = " + r.chunksCompleted());
                check(survivorSession.getLastHeartbeatHashes() > 0, "survivor heartbeats not recorded");
                survivor.join();
                System.out.println("[PASS] Scenario B: DEAD detected, chunk requeued, survivor found 99999 in "
                        + r.elapsedMillis() + " ms");
            }
        }
    }

    // ------------------------------------------------------------------ Scenario C

    private static void scenarioCSlowAliveWorker() throws Exception {
        System.out.println("=== Scenario C: stalled-but-alive worker (lease timeout)");
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, ZERO_HASH, 3, CHARSET, 100_000L,
                1_000, 400, 50)) {
            c.start();
            try (TcpClient stalled = new TcpClient(c.port()); TcpClient fast = new TcpClient(c.port())) {
                stalled.send(new Message.Register("worker-stalled", 1, DeviceType.DESKTOP));
                stalled.send(new Message.GetChunk("worker-stalled"));
                Message m = stalled.receive();
                check(m instanceof Message.Chunk, "stalled expected CHUNK");
                ChunkTask old = ((Message.Chunk) m).task();
                check(old.chunkId() == 0 && old.leaseId() == 1, "expected chunk 0 lease 1, got " + old);
                Heartbeater stalledHb = new Heartbeater(stalled, "worker-stalled");

                fast.send(new Message.Register("worker-fast", 1, DeviceType.DESKTOP));
                Heartbeater fastHb = new Heartbeater(fast, "worker-fast");
                try {
                    fast.send(new Message.GetChunk("worker-fast"));
                    Message fm = fast.receive(); // parked until the lease expires
                    check(fm instanceof Message.Chunk, "fast expected CHUNK, got " + fm);
                    ChunkTask fresh = ((Message.Chunk) fm).task();
                    check(fresh.chunkId() == 0 && fresh.leaseId() != 1, "fast should get chunk 0 with new lease");
                    check(c.session("worker-stalled").getStatus() == WorkerSession.Status.ALIVE,
                            "stalled worker must remain ALIVE");

                    stalledHb.stop();
                    stalled.send(new Message.Done("worker-stalled", old.chunkId(), old.leaseId(), 46_656));
                    stalled.send(new Message.Heartbeat("worker-stalled", 777)); // ordering marker
                    waitFor(() -> c.session("worker-stalled").getLastHeartbeatHashes() == 777, 5_000, "marker");
                    check(c.session("worker-stalled").getChunksCompleted() == 0, "stale DONE was counted");
                    check(c.awaitCompletion(1, TimeUnit.MILLISECONDS) == null, "stale DONE finished the job");

                    fast.send(new Message.Done("worker-fast", fresh.chunkId(), fresh.leaseId(), 46_656));
                    CoordinatorServer.JobResult r = c.awaitCompletion(10, TimeUnit.SECONDS);
                    check(r != null && !r.found(), "expected NOT_FOUND");
                    check(r.chunksCompleted() == 1 && r.totalHashesComputed() == 46_656L, "result " + r);
                    check(c.session("worker-fast").getChunksCompleted() == 1, "fast owns the completion");
                } finally {
                    stalledHb.stop();
                    fastHb.stop();
                }
            }
        }
        System.out.println("[PASS] Scenario C: lease expired on alive worker, stale DONE ignored, new lease accepted");
    }

    // ------------------------------------------------------------------ Scenario D

    private static void scenarioDExhaustionWithCrash() throws Exception {
        System.out.println("=== Scenario D: full L=5 exhaustion, 3 workers, external worker killed mid-run");
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, ZERO_HASH, 5, CHARSET, 1_000_000L)) {
            c.start();
            InProcessWorker w1 = new InProcessWorker(c.port(), "worker-in-1", 2, 500);
            InProcessWorker w2 = new InProcessWorker(c.port(), "worker-in-2", 2, 500);
            Process external = spawnWorker(c.port(), "worker-ext");
            try {
                waitFor(() -> completedChunks(c) >= 15, 120_000, "15 chunks completed");
                check(completedChunks(c) >= 15, "job finished before the kill point (" + completedChunks(c) + ")");
                external.destroyForcibly();
                System.out.println("[test] killed worker-ext after " + completedChunks(c) + " completed chunks");

                CoordinatorServer.JobResult r = c.awaitCompletion(240, TimeUnit.SECONDS);
                check(r != null, "job timed out (deadlock?)");
                check(!r.found(), "expected NOT_FOUND");
                check(r.chunksCompleted() == 61, "chunks completed = " + r.chunksCompleted());
                check(r.totalHashesComputed() == 60_466_176L, "total hashes = " + r.totalHashesComputed());
                int sessionChunks = 0;
                for (WorkerSession s : c.sessions()) {
                    sessionChunks += s.getChunksCompleted();
                }
                check(sessionChunks == 61, "per-session chunk sum = " + sessionChunks + " (duplicates or losses)");
                w1.join();
                w2.join();
                check(external.waitFor(5, TimeUnit.SECONDS), "external worker still alive");
                System.out.println("[PASS] Scenario D: NOT_FOUND, 61 chunks, 60466176 hashes in "
                        + r.elapsedMillis() + " ms despite mid-run crash");
            } finally {
                external.destroyForcibly();
            }
        }
    }

    // ------------------------------------------------------------------ helpers

    private static int completedChunks(CoordinatorServer c) {
        int n = 0;
        for (WorkerSession s : c.sessions()) {
            n += s.getChunksCompleted();
        }
        return n;
    }

    private static Process spawnWorker(int port, String id) throws IOException {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder pb = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
                "worker.WorkerNode", "127.0.0.1", String.valueOf(port), id, "2", "DESKTOP");
        pb.redirectErrorStream(true);
        pb.redirectOutput(logDir.resolve(id + ".log").toFile());
        Process p = pb.start();
        synchronized (CHILDREN) {
            CHILDREN.add(p);
        }
        return p;
    }

    private static void checkNoLeakedThreads() throws InterruptedException {
        List<String> leaked = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 5000;
        do {
            leaked.clear();
            for (Thread t : Thread.getAllStackTraces().keySet()) {
                String n = t.getName();
                if (t.isAlive() && (n.equals("coordinator-lease-tracker") || n.equals("tcp-accept")
                        || n.startsWith("worker-reader-") || n.startsWith("worker-heartbeat-")
                        || n.startsWith("cracker-worker-"))) {
                    leaked.add(n);
                }
            }
            if (!leaked.isEmpty()) {
                Thread.sleep(50);
            }
        } while (!leaked.isEmpty() && System.currentTimeMillis() < deadline);
        check(leaked.isEmpty(), "leaked threads: " + leaked);
        System.out.println("[PASS] No leaked coordinator-lease-tracker / tcp-accept / worker-reader / "
                + "worker-heartbeat / cracker-worker threads, no leaked child processes");
    }

    private static void waitFor(BooleanSupplier condition, long timeoutMs, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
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
