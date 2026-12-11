package network;

import java.io.IOException;
import java.net.Socket;
import protocol.Message;

/** Worker-side TCP transport with one reader and concurrent senders. */
public final class TcpClient implements AutoCloseable {
    private final LineConnection connection;

    public TcpClient(int port) throws IOException {
        this("127.0.0.1", port);
    }

    public TcpClient(String host, int port) throws IOException {
        connection = new LineConnection(new Socket(host, port));
    }

    public void send(Message message) throws IOException {
        connection.send(message);
    }

    /** Returns null at EOF. */
    public Message receive() throws IOException {
        return connection.receive();
    }

    @Override
    public void close() throws IOException {
        connection.close();
    }
}
