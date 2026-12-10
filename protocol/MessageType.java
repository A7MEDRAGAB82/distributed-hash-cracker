package protocol;

public enum MessageType {
    REGISTER(3),
    GET_CHUNK(1),
    CHUNK(7),
    HEARTBEAT(2),
    DONE(4),
    FOUND(4),
    ABORT(1),
    NO_MORE_WORK(0);

    private final int fieldCount;

    MessageType(int fieldCount) {
        this.fieldCount = fieldCount;
    }

    public int fieldCount() {
        return fieldCount;
    }
}
