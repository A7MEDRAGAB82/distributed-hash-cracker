package protocol;

import java.util.Objects;

/** An assigned half-open range: start is included and end is excluded. */
public record ChunkTask(long chunkId, long leaseId, long start, long end,
                        String targetHash, int length, String charset) {
    public ChunkTask {
        Objects.requireNonNull(targetHash, "targetHash");
        Objects.requireNonNull(charset, "charset");
        if (start < 0 || end < start) {
            throw new IllegalArgumentException("Expected 0 <= start <= end");
        }
    }
}
