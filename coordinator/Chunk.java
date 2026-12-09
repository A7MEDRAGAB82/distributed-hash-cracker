package coordinator;

public class Chunk {
    private final long chunkId;
    private final long start;
    private final long end;
    private ChunkStatus status;

    public Chunk(long chunkId, long start, long end) {
        this.chunkId = chunkId;
        this.start = start;
        this.end = end;
        this.status = ChunkStatus.PENDING;
    }

    public long getChunkId() {
        return chunkId;
    }

    public long getStart() {
        return start;
    }

    public long getEnd() {
        return end;
    }

    public long getSize() {
        return end - start;
    }

    public ChunkStatus getStatus() {
        return status;
    }

    public void setStatus(ChunkStatus status) {
        this.status = status;
    }

    @Override
    public String toString() {
        return "Chunk{" +
                "id=" + chunkId +
                ", range=[" + start + ", " + end + ")" +
                ", status=" + status +
                '}';
    }
}