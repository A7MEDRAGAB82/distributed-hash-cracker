package coordinator;

public class KeyspaceManager {
    private final String charset;
    private final int length;
    private final long totalKeyspace;

    private long nextStart;
    private long nextChunkId;

    public KeyspaceManager(String charset, int length) {
        if (charset == null || charset.isEmpty()) {
            throw new IllegalArgumentException("Charset cannot be null or empty.");
        }
        if (length <= 0) {
            throw new IllegalArgumentException("Length must be greater than 0.");
        }

        this.charset = charset;
        this.length = length;
        this.totalKeyspace = calculateKeyspace(charset.length(), length);
        this.nextStart = 0;
        this.nextChunkId = 0;
    }

    private long calculateKeyspace(int base, int exponent) {
        long result = 1;
        for (int i = 0; i < exponent; i++) {
            result = Math.multiplyExact(result, base);
        }
        return result;
    }

    public synchronized boolean hasMoreChunks() {
        return nextStart < totalKeyspace;
    }

    public synchronized Chunk nextChunk(long chunkSize) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("Chunk size must be greater than 0.");
        }
        if (nextStart >= totalKeyspace) {
            return null;
        }

        long start = nextStart;
        long remaining = totalKeyspace - start;
        long actualSize = Math.min(chunkSize, remaining);
        long end = start + actualSize;

        nextStart = end;
        long chunkId = nextChunkId++;

        return new Chunk(chunkId, start, end);
    }

    public String getCharset() {
        return charset;
    }

    public int getLength() {
        return length;
    }

    public long getTotalKeyspace() {
        return totalKeyspace;
    }
}