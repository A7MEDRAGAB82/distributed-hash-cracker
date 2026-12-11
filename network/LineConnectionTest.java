package network;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import protocol.Message;

public final class LineConnectionTest {
    public static void main(String[] args) throws Exception {
        verify();
        System.out.println("PASS: concurrent UTF-8 sends, EOF, disconnect isolation, and reader shutdown");
    }

    static void verify() throws Exception {
        var local = InetAddress.getLoopbackAddress();
        try (var listener = new ServerSocket(0, 1, local);
             var socket = new Socket(local, listener.getLocalPort());
             var peer = listener.accept();
             var sender = new LineConnection(socket);
             var receiver = new LineConnection(peer)) {
            peer.setSoTimeout(5000);
            var writers = Executors.newFixedThreadPool(2);
            var start = new CountDownLatch(1);
            try {
                var first = writers.submit(() -> sendLines(sender, start, "caf\u00e9"));
                var second = writers.submit(() -> sendLines(sender, start, "\u0645\u0631\u062d\u0628\u0627"));
                start.countDown();
                Set<Message> expected = new HashSet<>();
                for (int i = 0; i < 100; i++) {
                    expected.add(new Message.Heartbeat("caf\u00e9", i));
                    expected.add(new Message.Heartbeat("\u0645\u0631\u062d\u0628\u0627", i));
                }
                while (!expected.isEmpty()) {
                    if (!expected.remove(receiver.receive())) {
                        throw new AssertionError("Missing, duplicated, or corrupted line");
                    }
                }
                first.get(5, TimeUnit.SECONDS);
                second.get(5, TimeUnit.SECONDS);
                sender.close();
                if (receiver.receive() != null) {
                    throw new AssertionError("Expected EOF after close");
                }
            } finally {
                socket.close();
                writers.shutdownNow();
                if (!writers.awaitTermination(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("Writer threads still running");
                }
            }
        }
        testAbruptDisconnect();
    }

    private static void testAbruptDisconnect() throws Exception {
        var local = InetAddress.getLoopbackAddress();
        try (var listener = new ServerSocket(0, 2, local);
             var client = new Socket(local, listener.getLocalPort());
             var peer = listener.accept();
             var receiver = new LineConnection(peer);
             var otherSocket = new Socket(local, listener.getLocalPort());
             var otherPeer = listener.accept();
             var otherClient = new LineConnection(otherSocket);
             var otherReceiver = new LineConnection(otherPeer)) {
            peer.setSoTimeout(3000);
            otherPeer.setSoTimeout(3000);
            client.setSoLinger(true, 0);
            client.close();
            try {
                receiver.receive();
                throw new AssertionError("Expected a connection reset");
            } catch (java.net.SocketException expected) {
                // An abortive close reports a socket error to the reader.
            }

            var heartbeat = new Message.Heartbeat("still-connected", 1);
            otherClient.send(heartbeat);
            if (!heartbeat.equals(otherReceiver.receive())) {
                throw new AssertionError("Reset affected the other connection");
            }

            var started = new CountDownLatch(1);
            var reader = Executors.newSingleThreadExecutor();
            try {
                var task = reader.submit(() -> {
                    started.countDown();
                    try {
                        otherReceiver.receive();
                        throw new AssertionError("Expected the local socket to close");
                    } catch (java.net.SocketException expected) {
                        return true;
                    }
                });
                if (!started.await(3, TimeUnit.SECONDS)) {
                    throw new AssertionError("Reader did not start");
                }
                otherReceiver.close();
                task.get(3, TimeUnit.SECONDS);
            } finally {
                otherSocket.close();
                reader.shutdownNow();
                if (!reader.awaitTermination(3, TimeUnit.SECONDS)) {
                    throw new AssertionError("Reader thread did not terminate");
                }
            }
        }
    }

    private static Void sendLines(LineConnection sender, CountDownLatch start, String prefix)
            throws Exception {
        start.await();
        for (int i = 0; i < 100; i++) {
            sender.send(new Message.Heartbeat(prefix, i));
        }
        return null;
    }
}
