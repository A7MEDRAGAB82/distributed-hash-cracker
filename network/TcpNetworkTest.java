package network;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetAddress;
import java.net.Socket;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import protocol.ChunkTask;
import protocol.DeviceType;
import protocol.Message;
import protocol.MessageType;
import protocol.ProtocolConstants;

/** Loopback wire-format verification with inert fixtures and a plain echo handler. */
public final class TcpNetworkTest {
    public static void main(String[] args) throws Exception {
        verifyWireFormat(samples("fixture-\u03b1"));
        verifyConcurrentClients();
        LineConnectionTest.verify();
        TcpServerTest.verify();
        System.out.println("PASS: all eight message types, concurrent clients and sends, reset, and shutdown");
    }

    private static List<Message> samples(String id) {
        return List.of(
                new Message.Register(id, 1, DeviceType.DESKTOP),
                new Message.GetChunk(id),
                new Message.Chunk(new ChunkTask(1, 2, 0, 0, "fixture", 0, "")),
                new Message.Heartbeat(id, 0),
                new Message.Done(id, 1, 2, 0),
                new Message.Found(id, 1, 2, "sample"),
                new Message.Abort("sample"),
                new Message.NoMoreWork());
    }

    private static void verifyWireFormat(List<Message> samples) throws Exception {
        var covered = EnumSet.noneOf(MessageType.class);
        try (var server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, LineConnection::send);
             var socket = new Socket("127.0.0.1", server.port());
             var reader = new BufferedReader(new InputStreamReader(
                     socket.getInputStream(), ProtocolConstants.WIRE_CHARSET));
             var writer = new OutputStreamWriter(socket.getOutputStream(), ProtocolConstants.WIRE_CHARSET)) {
            socket.setSoTimeout(3000);
            for (Message sample : samples) {
                writer.write(sample.toWire());
            }
            writer.flush();
            socket.shutdownOutput();
            for (Message expected : samples) {
                String response = reader.readLine();
                if (response == null || !expected.equals(Message.parse(response))) {
                    throw new AssertionError("Round trip failed for " + expected.type());
                }
                covered.add(expected.type());
            }
            if (reader.readLine() != null || !covered.equals(EnumSet.allOf(MessageType.class))) {
                throw new AssertionError("Unexpected frame count or missing message type");
            }
        }
    }

    private static void verifyConcurrentClients() throws Exception {
        var workers = Executors.newFixedThreadPool(2);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try (var server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, LineConnection::send);
             var first = new TcpClient("127.0.0.1", server.port());
             var second = new TcpClient("127.0.0.1", server.port())) {
            var firstResult = workers.submit(() -> exchange(first, samples("worker-\u03b1"), ready, start));
            var secondResult = workers.submit(() -> exchange(second, samples("worker-\u03b2"), ready, start));
            if (!ready.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Clients did not start");
            }
            start.countDown();
            firstResult.get(5, TimeUnit.SECONDS);
            secondResult.get(5, TimeUnit.SECONDS);
        } finally {
            workers.shutdownNow();
            if (!workers.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Client threads did not terminate");
            }
        }
    }

    private static Void exchange(TcpClient client, List<Message> samples, CountDownLatch ready,
                                 CountDownLatch start) throws Exception {
        ready.countDown();
        start.await();
        for (Message expected : samples) {
            client.send(expected);
            if (!expected.equals(client.receive())) {
                throw new AssertionError("Round trip failed for " + expected);
            }
        }
        return null;
    }
}
