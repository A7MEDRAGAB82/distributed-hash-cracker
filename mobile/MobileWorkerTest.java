package mobile;

import coordinator.CoordinatorServer;
import coordinator.WorkerSession;
import java.net.InetAddress;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import protocol.DeviceType;
import worker.KeyspaceConverter;
import worker.WorkerNode;

public class MobileWorkerTest {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final String HASH_UNMATCHABLE = "0".repeat(64);

    public static void main(String[] args) throws Exception {
        testSafeDefaultThreadCalculation();
        testMobileRegistrationAndFound();
        testMobileNotFoundExhaustion();
        testFastAbortAlongsideDesktopWorker();
        testZeroLeakedThreads();
        System.out.println("\nALL MOBILE WORKER TESTS PASSED!");
    }

    private static void testSafeDefaultThreadCalculation() {
        assertEquals(1, MobileWorker.computeSafeThreadCount(0), "0 cores should clamp to 1");
        assertEquals(1, MobileWorker.computeSafeThreadCount(1), "1 core should clamp to 1");
        assertEquals(1, MobileWorker.computeSafeThreadCount(2), "2 cores -> 1 thread");
        assertEquals(1, MobileWorker.computeSafeThreadCount(3), "3 cores -> 1 thread");
        assertEquals(2, MobileWorker.computeSafeThreadCount(4), "4 cores -> 2 threads");
        assertEquals(3, MobileWorker.computeSafeThreadCount(6), "6 cores -> 3 threads");
        assertEquals(4, MobileWorker.computeSafeThreadCount(8), "8 cores -> 4 threads");
        assertEquals(4, MobileWorker.computeSafeThreadCount(12), "12 cores should cap at 4");
        assertEquals(4, MobileWorker.computeSafeThreadCount(16), "16 cores should cap at 4");

        int detectedDefault = MobileWorker.computeSafeThreadCount();
        assertTrue(detectedDefault >= MobileWorker.MIN_DEFAULT_THREADS
                        && detectedDefault <= MobileWorker.MAX_DEFAULT_THREADS,
                "Default mobile threads must stay in 1..4, got " + detectedDefault);

        String defaultId = MobileWorker.defaultMobileWorkerId();
        assertTrue(defaultId.startsWith("mobile-"), "Default mobile workerId must start with 'mobile-': " + defaultId);
        assertTrue(!defaultId.contains("|") && defaultId.indexOf('\r') < 0 && defaultId.indexOf('\n') < 0,
                "Default mobile workerId must not contain protocol delimiters");

        System.out.println("[PASS] Safe mobile default thread bounds (1..4, detected="
                + detectedDefault + ", defaultId=" + defaultId + ")");
    }

    private static void testMobileRegistrationAndFound() throws Exception {
        // Index 46,655 in L=5 base-36 is "aa999". With base chunkSize 100,000, MOBILE gets 10,000/chunk
        // -> completes 4 DONE chunks and finds "aa999" in chunk 5.
        String targetPlaintext = "aa999";
        String targetHash = KeyspaceConverter.sha256Hex(targetPlaintext);

        try (CoordinatorServer coordinator = new CoordinatorServer(
                LOOPBACK, 0, targetHash, 5, CHARSET, 100_000L)) {
            coordinator.start();

            MobileWorker mobile = new MobileWorker("127.0.0.1", coordinator.port(), "mobile-found-1", 2);
            assertEquals(DeviceType.MOBILE, mobile.getDeviceType(), "MobileWorker must enforce DeviceType.MOBILE");

            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread mobileThread = startWorkerThread(mobile::run, error, "test-mobile-found");

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(15, TimeUnit.SECONDS);
            mobileThread.join(5_000L);

            assertTrue(result != null, "Coordinator timed out waiting for mobile FOUND");
            assertEquals(null, error.get(), "MobileWorker threw unexpected error during FOUND");
            assertTrue(!mobileThread.isAlive(), "MobileWorker thread did not exit cleanly after FOUND");
            assertTrue(result.found(), "Coordinator should report FOUND");
            assertEquals(targetPlaintext, result.plaintext(), "Coordinator plaintext mismatch");
            assertEquals("mobile-found-1", result.winnerWorkerId(), "Mobile worker should be winner");
            assertEquals(targetPlaintext, mobile.getFoundPlaintext(), "MobileWorker should record found plaintext");
            assertEquals(4, mobile.getChunksCompleted(), "Expected 4 completed chunks before chunk 5 FOUND");

            WorkerSession session = coordinator.session("mobile-found-1");
            assertTrue(session != null, "Coordinator must have session for mobile-found-1");
            assertEquals(DeviceType.MOBILE, session.getDeviceType(),
                    "Coordinator must record DeviceType.MOBILE for MobileWorker");
            assertEquals(10_000L, session.getCurrentChunkSize(),
                    "Adaptive sizer should give MOBILE worker smaller chunks (base/10 = 10,000)");

            System.out.println("[PASS] MobileWorker registered as MOBILE (chunkSize=" + session.getCurrentChunkSize()
                    + "), completed " + mobile.getChunksCompleted() + " chunks, and FOUND \"" + result.plaintext() + "\"");
        }
    }

    private static void testMobileNotFoundExhaustion() throws Exception {
        // L=4 with default base-36 charset has 36^4 = 1,679,616 candidates.
        // Base chunkSize 500,000 -> MOBILE gets 50,000/chunk -> 34 chunks total.
        long expectedKeyspace = 1_679_616L;

        try (CoordinatorServer coordinator = new CoordinatorServer(
                LOOPBACK, 0, HASH_UNMATCHABLE, 4, CHARSET, 500_000L)) {
            coordinator.start();

            MobileWorker mobile = new MobileWorker("127.0.0.1", coordinator.port(), "mobile-exhaust-1");
            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread mobileThread = startWorkerThread(mobile::run, error, "test-mobile-exhaust");

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(20, TimeUnit.SECONDS);
            mobileThread.join(5_000L);

            assertTrue(result != null, "Coordinator timed out waiting for NOT_FOUND exhaustion");
            assertEquals(null, error.get(), "MobileWorker threw unexpected error during exhaustion");
            assertTrue(!mobileThread.isAlive(), "MobileWorker thread did not exit cleanly after NO_MORE_WORK");
            assertTrue(!result.found(), "Coordinator should report NOT_FOUND");
            assertEquals(null, result.plaintext(), "Plaintext must be null on NOT_FOUND");
            assertEquals(expectedKeyspace, result.totalHashesComputed(), "Expected exact L=4 keyspace coverage");
            assertEquals(expectedKeyspace, mobile.getTotalHashesComputed(), "Mobile worker hash total mismatch");
            assertEquals(34, mobile.getChunksCompleted(), "Expected 34 mobile chunks for L=4");
            assertTrue(!mobile.isAborted(), "MobileWorker should not be marked aborted on NO_MORE_WORK");
            assertTrue(!mobile.isDisconnected(), "MobileWorker should not be marked disconnected on NO_MORE_WORK");

            WorkerSession session = coordinator.session("mobile-exhaust-1");
            assertTrue(session != null, "Coordinator must have session for mobile-exhaust-1");
            assertEquals(DeviceType.MOBILE, session.getDeviceType(),
                    "Coordinator must record DeviceType.MOBILE for exhaustion worker");

            System.out.println("[PASS] MobileWorker completed full NOT_FOUND exhaustion ("
                    + mobile.getChunksCompleted() + " chunks, " + mobile.getTotalHashesComputed() + " hashes)");
        }
    }

    private static void testFastAbortAlongsideDesktopWorker() throws Exception {
        // L=6 with base chunkSize 50,000,000:
        // Mobile gets chunk 0 [0, 5,000,000) on 1 thread while desktop gets chunk 1 [5,000,000, 55,000,000)
        // and finds target at index 5,100,000 almost immediately, triggering ABORT to the mobile worker.
        String targetPlaintext = KeyspaceConverter.indexToString(5_100_000L, 6, CHARSET);
        String targetHash = KeyspaceConverter.sha256Hex(targetPlaintext);

        try (CoordinatorServer coordinator = new CoordinatorServer(
                LOOPBACK, 0, targetHash, 6, CHARSET, 50_000_000L)) {
            coordinator.start();

            MobileWorker mobile = new MobileWorker("127.0.0.1", coordinator.port(), "mobile-abort-1", 1, 200L);
            AtomicReference<Throwable> mobileError = new AtomicReference<>();
            Thread mobileThread = startWorkerThread(mobile::run, mobileError, "test-mobile-abort");

            waitUntil(() -> coordinator.session("mobile-abort-1") != null
                    && mobile.getTotalHashesComputed() > 0L, 5_000L,
                    "MobileWorker did not register and start hashing in time");

            int desktopThreads = Math.max(2, Runtime.getRuntime().availableProcessors());
            WorkerNode desktop = new WorkerNode(
                    "127.0.0.1", coordinator.port(), "desktop-peer-1", desktopThreads, DeviceType.DESKTOP);
            AtomicReference<Throwable> desktopError = new AtomicReference<>();
            Thread desktopThread = startWorkerThread(desktop::run, desktopError, "test-desktop-peer");

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(15, TimeUnit.SECONDS);
            long jobCompletedAt = System.nanoTime();

            mobileThread.join(3_000L);
            long mobileStopMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - jobCompletedAt);
            desktopThread.join(3_000L);

            assertTrue(result != null, "Coordinator timed out waiting for desktop FOUND");
            assertEquals(null, mobileError.get(), "MobileWorker threw unexpected error during ABORT");
            assertEquals(null, desktopError.get(), "Desktop WorkerNode threw unexpected error");
            assertTrue(!mobileThread.isAlive(), "MobileWorker did not exit after ABORT");
            assertTrue(!desktopThread.isAlive(), "Desktop WorkerNode did not exit after FOUND");
            assertTrue(result.found(), "Coordinator should report FOUND");
            assertEquals(targetPlaintext, result.plaintext(), "Found plaintext mismatch");
            assertEquals("desktop-peer-1", result.winnerWorkerId(), "Desktop worker should win and abort mobile");
            assertTrue(mobile.isAborted(), "MobileWorker must be marked aborted");
            assertEquals(targetPlaintext, mobile.getAbortedPlaintext(), "MobileWorker aborted plaintext mismatch");
            assertTrue(mobileStopMs < 1_000L,
                    "MobileWorker must stop on ABORT in < 1000 ms, took " + mobileStopMs + " ms");

            WorkerSession mobileSession = coordinator.session("mobile-abort-1");
            WorkerSession desktopSession = coordinator.session("desktop-peer-1");
            assertTrue(mobileSession != null && desktopSession != null, "Both sessions must be registered");
            assertEquals(DeviceType.MOBILE, mobileSession.getDeviceType(), "Mobile session type mismatch");
            assertEquals(DeviceType.DESKTOP, desktopSession.getDeviceType(), "Desktop session type mismatch");
            assertTrue(mobileSession.getCurrentChunkSize() < desktopSession.getCurrentChunkSize(),
                    "Mobile chunk size must be strictly smaller than desktop chunk size");

            System.out.println("[PASS] MobileWorker stopped on ABORT in " + mobileStopMs
                    + " ms alongside desktop peer (mobileChunk=" + mobileSession.getCurrentChunkSize()
                    + ", desktopChunk=" + desktopSession.getCurrentChunkSize() + ")");
        }
    }

    private static void testZeroLeakedThreads() throws InterruptedException {
        // Give daemon threads a brief moment to finish unwinding after server.close().
        Thread.sleep(50L);
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            String name = thread.getName();
            if (name.startsWith("worker-reader-")
                    || name.startsWith("cracker-worker-")
                    || name.startsWith("worker-heartbeat-")
                    || name.startsWith("tcp-")
                    || name.startsWith("coordinator-")) {
                throw new AssertionError("Leaked thread still alive after MobileWorkerTest: " + name);
            }
        }
        System.out.println("[PASS] Zero leaked worker, heartbeat, cracker, or coordinator threads");
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static Thread startWorkerThread(ThrowingRunnable action, AtomicReference<Throwable> error, String name) {
        Thread thread = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable t) {
                error.set(t);
            }
        }, name);
        thread.start();
        return thread;
    }

    private static void waitUntil(java.util.function.BooleanSupplier condition, long timeoutMs, String failureMessage)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5L);
        }
        assertTrue(condition.getAsBoolean(), failureMessage);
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
