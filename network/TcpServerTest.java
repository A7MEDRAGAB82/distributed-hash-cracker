package network;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import protocol.Message;

public final class TcpServerTest {
    public static void main(String[] args) throws Exception {
        verify();
        System.out.println("PASS: local server, concurrent clients, reset callback, and shutdown");
    }

    static void verify() throws Exception {
        var connected = new CountDownLatch(2);
        var reset = new CountDownLatch(1);
        var disconnected = new AtomicInteger();
        var echo = new TcpServer.Handler() {
            public void connected(LineConnection client) {
                connected.countDown();
            }

            public void received(LineConnection client, Message message) throws IOException {
                client.send(message);
            }

            public void disconnected(LineConnection client) {
                disconnected.incrementAndGet();
                reset.countDown();
            }
        };
        try (var server = new TcpServer(InetAddress.getByName("127.0.0.1"), 0, echo);
             var client = new TcpClient(server.port());
             var dropping = new Socket("127.0.0.1", server.port())) {
            if (!connected.await(3, TimeUnit.SECONDS)) throw new AssertionError("Missing clients");
            dropping.setSoLinger(true, 0);
            dropping.close();
            if (!reset.await(3, TimeUnit.SECONDS)) throw new AssertionError("Missing disconnect");
            var heartbeat = new Message.Heartbeat("healthy-client", 1);
            client.send(heartbeat);
            if (!heartbeat.equals(client.receive())) throw new AssertionError("Missing echo");
            server.close();
            if (client.receive() != null || disconnected.get() != 2) {
                throw new AssertionError("Incomplete shutdown");
            }
        }
    }
}
