package network;

import java.net.InetAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import protocol.Message;

/** Loopback verification tests for HeartbeatSender. */
public final class HeartbeatSenderTest {
    public static void main(String[] args) throws Exception {
        testPeriodicHeartbeatsWithIncrementingProgress();
        testConcurrentSendsWithMainThread();
        testStopsCleanlyOnServerDisconnect();
        testZeroLeakedHeartbeatThreads();
        System.out.println("\nALL HEARTBEAT SENDER TESTS PASSED!");
    }

    private static void testPeriodicHeartbeatsWithIncrementingProgress() throws Exception {
        List<Message.Heartbeat> heartbeats = new CopyOnWriteArrayList<>();
        CountDownLatch receivedFour = new CountDownLatch(4);

        TcpServer.Handler handler = (client, message) -> {
            if (message instanceof Message.Heartbeat hb) {
                heartbeats.add(hb);
                receivedFour.countDown();
            } else {
                throw new AssertionError("Expected HEARTBEAT, got: " + message.type());
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler);
             TcpClient client = new TcpClient("127.0.0.1", server.port())) {
            AtomicLong progress = new AtomicLong(0L);
            HeartbeatSender sender = new HeartbeatSender(
                    client, "worker-hb", () -> progress.addAndGet(1_000L), 50L);
            sender.start();

            assertTrue(sender.isRunning(), "HeartbeatSender should be running after start()");
            assertTrue(receivedFour.await(5, TimeUnit.SECONDS), "Timed out waiting for 4 heartbeats");

            sender.close();
            sender.close(); // Idempotent close must be safe.
            assertTrue(!sender.isRunning(), "HeartbeatSender should stop after close()");

            int countRightAfterClose = heartbeats.size();
            Thread.sleep(200);
            assertEquals(countRightAfterClose, heartbeats.size(),
                    "No additional heartbeats should arrive after close()");

            assertTrue(heartbeats.size() >= 4, "Expected at least 4 heartbeats");
            long previous = 0L;
            for (Message.Heartbeat hb : heartbeats) {
                assertEquals("worker-hb", hb.workerId(), "Unexpected workerId in HEARTBEAT");
                assertTrue(hb.hashesComputed() > previous,
                        "Expected strictly increasing hashesComputed: previous=" + previous
                                + ", current=" + hb.hashesComputed());
                previous = hb.hashesComputed();
            }
            System.out.println("[PASS] Periodic HEARTBEAT frames received (" + heartbeats.size()
                    + " frames, last=" + previous + ") and idempotent close stopped scheduler cleanly");
        }
    }

    private static void testConcurrentSendsWithMainThread() throws Exception {
        List<Message> received = new CopyOnWriteArrayList<>();
        CountDownLatch heartbeatsArrived = new CountDownLatch(3);
        CountDownLatch doneMessagesArrived = new CountDownLatch(20);

        TcpServer.Handler handler = (client, message) -> {
            received.add(message);
            if (message instanceof Message.Heartbeat) {
                heartbeatsArrived.countDown();
            } else if (message instanceof Message.Done) {
                doneMessagesArrived.countDown();
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler);
             TcpClient client = new TcpClient("127.0.0.1", server.port())) {
            AtomicLong progress = new AtomicLong(0L);
            try (HeartbeatSender sender = new HeartbeatSender(
                    client, "worker-conc", progress::get, 25L)) {
                sender.start();
                for (int i = 1; i <= 20; i++) {
                    progress.addAndGet(500L);
                    client.send(new Message.Done("worker-conc", i, i, 500L));
                    Thread.sleep(5);
                }
                assertTrue(heartbeatsArrived.await(5, TimeUnit.SECONDS),
                        "Timed out waiting for concurrent heartbeats");
                assertTrue(doneMessagesArrived.await(5, TimeUnit.SECONDS),
                        "Timed out waiting for concurrent DONE messages");
            }
        }

        long doneCount = received.stream().filter(m -> m instanceof Message.Done).count();
        long hbCount = received.stream().filter(m -> m instanceof Message.Heartbeat).count();
        assertEquals(20L, doneCount, "Expected all 20 DONE messages intact");
        assertTrue(hbCount >= 3L, "Expected at least 3 HEARTBEAT messages intact");
        System.out.println("[PASS] Concurrent TcpClient.send() kept " + doneCount
                + " DONE and " + hbCount + " HEARTBEAT frames completely intact");
    }

    private static void testStopsCleanlyOnServerDisconnect() throws Exception {
        AtomicReference<LineConnection> serverSide = new AtomicReference<>();
        CountDownLatch firstHeartbeat = new CountDownLatch(1);

        TcpServer.Handler handler = (client, message) -> {
            serverSide.set(client);
            if (message instanceof Message.Heartbeat) {
                firstHeartbeat.countDown();
            }
        };

        try (TcpServer server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, handler);
             TcpClient client = new TcpClient("127.0.0.1", server.port())) {
            HeartbeatSender sender = new HeartbeatSender(client, "worker-drop", () -> 42L, 40L);
            try {
                sender.start();
                assertTrue(firstHeartbeat.await(5, TimeUnit.SECONDS), "Timed out waiting for first heartbeat");

                // Drop connection from server side and verify sender stops scheduling automatically.
                serverSide.get().close();

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (sender.isRunning() && System.nanoTime() < deadline) {
                    Thread.sleep(20);
                }
                assertTrue(!sender.isRunning(), "HeartbeatSender should stop automatically after disconnect");
            } finally {
                sender.close();
            }
            System.out.println("[PASS] HeartbeatSender stopped automatically on server disconnect");
        }
    }

    private static void testZeroLeakedHeartbeatThreads() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            boolean found = false;
            for (Thread thread : Thread.getAllStackTraces().keySet()) {
                if (thread.isAlive() && thread.getName().startsWith("worker-heartbeat-")) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                System.out.println("[PASS] Zero leaked worker-heartbeat-* threads across all runs");
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Leaked worker-heartbeat-* thread still alive after close");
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
