package network;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import protocol.Message;

/** Multi-client TCP server. The owner shuts it down by calling close outside callbacks. */
public final class TcpServer implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(TcpServer.class.getName());

    /** Callbacks run in order for each connection and concurrently across connections. */
    public interface Handler {
        default void connected(LineConnection client) throws IOException {}
        void received(LineConnection client, Message message) throws IOException;
        default void disconnected(LineConnection client) {}
    }

    private final ServerSocket listener;
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private final ExecutorService sessions = Executors.newCachedThreadPool();
    private final Thread acceptThread;
    private final Handler handler;
    private volatile boolean closing;

    public TcpServer(int port, Handler handler) throws IOException {
        this(null, port, handler);
    }

    /** Binds to the specified interface, or to all local interfaces if address is null. */
    public TcpServer(InetAddress address, int port, Handler handler) throws IOException {
        this.handler = Objects.requireNonNull(handler);
        listener = new ServerSocket(port, 0, address);
        acceptThread = new Thread(this::acceptClients, "tcp-accept");
        acceptThread.start();
    }

    public int port() {
        return listener.getLocalPort();
    }

    private void acceptClients() {
        try (listener) {
            while (!listener.isClosed()) {
                Socket socket = listener.accept();
                clients.add(socket);
                sessions.execute(() -> serve(socket));
            }
        } catch (IOException failure) {
            if (!closing) {
                LOG.log(System.Logger.Level.ERROR, "TCP accept loop failed", failure);
            }
        } finally {
            try {
                for (Socket client : clients) {
                    try {
                        client.close();
                    } catch (IOException failure) {
                        LOG.log(System.Logger.Level.WARNING, "Could not close client socket", failure);
                    }
                }
            } finally {
                sessions.shutdown();
            }
        }
    }

    private void serve(Socket socket) {
        try {
            var client = new LineConnection(socket);
            try (client) {
                handler.connected(client);
                Message message;
                while ((message = client.receive()) != null) {
                    handler.received(client, message);
                }
            } finally {
                handler.disconnected(client);
            }
        } catch (IOException disconnected) {
            // A reset, invalid message, or server shutdown ends this session.
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "TCP handler failed", failure);
        } finally {
            clients.remove(socket);
        }
    }

    @Override
    public void close() throws IOException {
        closing = true;
        listener.close();
        boolean interrupted = false;
        try {
            // Let the accept thread finish registering sockets before waiting for sessions.
            while (acceptThread.isAlive()) {
                try {
                    acceptThread.join();
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
            try {
                if (!sessions.awaitTermination(5, TimeUnit.SECONDS)) {
                    sessions.shutdownNow();
                    if (!sessions.awaitTermination(5, TimeUnit.SECONDS)) {
                        throw new IOException("TCP sessions did not terminate");
                    }
                }
            } catch (InterruptedException failure) {
                interrupted = true;
                sessions.shutdownNow();
                throw new IOException("Interrupted while waiting for TCP sessions", failure);
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
