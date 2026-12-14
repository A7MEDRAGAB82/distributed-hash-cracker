package network;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.Socket;
import protocol.Message;
import protocol.ProtocolConstants;

/** A protocol connection with one reader and any number of concurrent senders. */
public final class LineConnection implements AutoCloseable {
    private final Socket socket;
    private final BufferedReader reader;
    private final BufferedWriter writer;
    private final Object sendLock = new Object();

    public LineConnection(Socket socket) throws IOException {
        this.socket = socket;
        try {
            reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), ProtocolConstants.WIRE_CHARSET));
            writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), ProtocolConstants.WIRE_CHARSET));
        } catch (IOException failure) {
            throw closeAfterFailure(failure);
        }
    }

    public void send(Message message) throws IOException {
        String frame = message.toWire();
        synchronized (sendLock) {
            try {
                writer.write(frame);
                writer.flush();
            } catch (IOException failure) {
                throw closeAfterFailure(failure);
            }
        }
    }

    /** Returns null at EOF and closes the connection on EOF, I/O error, or invalid message. */
    public Message receive() throws IOException {
        try {
            String line = reader.readLine();
            if (line == null) {
                close();
                return null;
            }
            return Message.parse(line);
        } catch (IllegalArgumentException invalid) {
            throw closeAfterFailure(new IOException("Invalid protocol message", invalid));
        } catch (IOException failure) {
            throw closeAfterFailure(failure);
        }
    }

    private IOException closeAfterFailure(IOException failure) {
        try {
            close();
        } catch (IOException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
        return failure;
    }

    public String remoteIp() {
        return socket.getInetAddress() != null ? socket.getInetAddress().getHostAddress() : "unknown";
    }

    @Override
    public void close() throws IOException {
        // Closing the socket also unblocks a concurrent read or write.
        socket.close();
    }
}
