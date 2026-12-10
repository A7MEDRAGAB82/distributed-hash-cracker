package protocol;

import java.util.Objects;
import java.util.StringJoiner;
import java.util.regex.Pattern;

public sealed interface Message {
    MessageType type();

    /** Returns the complete frame, including its final LF. */
    String toWire();

    /**
     * Parses one message, with or without the final LF. A line read using
     * BufferedReader.readLine() can be passed directly to this method.
     *
     * @throws IllegalArgumentException if the message is malformed
     */
    static Message parse(String wire) {
        Objects.requireNonNull(wire, "wire");
        String line = wire.endsWith(ProtocolConstants.LINE_TERMINATOR)
                ? wire.substring(0, wire.length() - 1) : wire;
        if (line.indexOf('\r') >= 0 || line.indexOf('\n') >= 0) {
            throw new IllegalArgumentException("Expected a single protocol line");
        }

        String[] fields = line.split(Pattern.quote(ProtocolConstants.DELIMITER), -1);
        MessageType type = MessageType.valueOf(fields[0]);
        if (fields.length != type.fieldCount() + 1) {
            throw new IllegalArgumentException(type + " expects " + type.fieldCount() + " fields");
        }

        return switch (type) {
            case REGISTER -> new Register(fields[1], Integer.parseInt(fields[2]), DeviceType.valueOf(fields[3]));
            case GET_CHUNK -> new GetChunk(fields[1]);
            case CHUNK -> new Chunk(new ChunkTask(Long.parseLong(fields[1]), Long.parseLong(fields[2]),
                    Long.parseLong(fields[3]), Long.parseLong(fields[4]), fields[5],
                    Integer.parseInt(fields[6]), fields[7]));
            case HEARTBEAT -> new Heartbeat(fields[1], Long.parseLong(fields[2]));
            case DONE -> new Done(fields[1], Long.parseLong(fields[2]), Long.parseLong(fields[3]),
                    Long.parseLong(fields[4]));
            case FOUND -> new Found(fields[1], Long.parseLong(fields[2]), Long.parseLong(fields[3]), fields[4]);
            case ABORT -> new Abort(fields[1]);
            case NO_MORE_WORK -> new NoMoreWork();
        };
    }

    private static String format(MessageType type, Object... fields) {
        StringJoiner line = new StringJoiner(ProtocolConstants.DELIMITER);
        line.add(type.name());
        for (Object field : fields) {
            line.add(field.toString());
        }
        return line + ProtocolConstants.LINE_TERMINATOR;
    }

    private static void checkText(String name, String value) {
        Objects.requireNonNull(value, name);
        if (value.contains(ProtocolConstants.DELIMITER) || value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
            throw new IllegalArgumentException(name + " must not contain pipe, CR, or LF");
        }
    }

    private static void checkWorkerId(String workerId) {
        checkText("worker ID", workerId);
        if (workerId.isBlank()) {
            throw new IllegalArgumentException("Worker ID must not be blank");
        }
    }

    record Register(String workerName, int cores, DeviceType deviceType) implements Message {
        public Register {
            checkWorkerId(workerName);
            Objects.requireNonNull(deviceType, "deviceType");
        }

        /** The registered name is also the ID used on later messages. */
        public String workerId() {
            return workerName;
        }

        @Override
        public MessageType type() {
            return MessageType.REGISTER;
        }

        @Override
        public String toWire() {
            return format(type(), workerName, cores, deviceType);
        }
    }

    record GetChunk(String workerId) implements Message {
        public GetChunk {
            checkWorkerId(workerId);
        }

        @Override
        public MessageType type() {
            return MessageType.GET_CHUNK;
        }

        @Override
        public String toWire() {
            return format(type(), workerId);
        }
    }

    record Chunk(ChunkTask task) implements Message {
        public Chunk {
            Objects.requireNonNull(task, "task");
            checkText("targetHash", task.targetHash());
            checkText("charset", task.charset());
        }

        @Override
        public MessageType type() {
            return MessageType.CHUNK;
        }

        @Override
        public String toWire() {
            return format(type(), task.chunkId(), task.leaseId(), task.start(), task.end(),
                    task.targetHash(), task.length(), task.charset());
        }
    }

    record Heartbeat(String workerId, long hashesComputed) implements Message {
        public Heartbeat {
            checkWorkerId(workerId);
        }

        @Override
        public MessageType type() {
            return MessageType.HEARTBEAT;
        }

        @Override
        public String toWire() {
            return format(type(), workerId, hashesComputed);
        }
    }

    record Done(String workerId, long chunkId, long leaseId, long hashesComputed) implements Message {
        public Done {
            checkWorkerId(workerId);
        }

        @Override
        public MessageType type() {
            return MessageType.DONE;
        }

        @Override
        public String toWire() {
            return format(type(), workerId, chunkId, leaseId, hashesComputed);
        }
    }

    record Found(String workerId, long chunkId, long leaseId, String plaintext) implements Message {
        public Found {
            checkWorkerId(workerId);
            checkText("plaintext", plaintext);
        }

        @Override
        public MessageType type() {
            return MessageType.FOUND;
        }

        @Override
        public String toWire() {
            return format(type(), workerId, chunkId, leaseId, plaintext);
        }
    }

    record Abort(String plaintext) implements Message {
        public Abort {
            checkText("plaintext", plaintext);
        }

        @Override
        public MessageType type() {
            return MessageType.ABORT;
        }

        @Override
        public String toWire() {
            return format(type(), plaintext);
        }
    }

    record NoMoreWork() implements Message {
        @Override
        public MessageType type() {
            return MessageType.NO_MORE_WORK;
        }

        @Override
        public String toWire() {
            return format(type());
        }
    }
}
