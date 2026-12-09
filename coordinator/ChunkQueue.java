package coordinator;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;

public class ChunkQueue {
    private final KeyspaceManager keyspaceManager;
    private final Queue<Chunk> retryQueue;
    private final Map<Long, Chunk> inFlightChunks;
    private final Map<Long, Chunk> completedChunks;

    public ChunkQueue(KeyspaceManager keyspaceManager) {
        if (keyspaceManager == null) {
            throw new IllegalArgumentException("KeyspaceManager cannot be null.");
        }
        this.keyspaceManager = keyspaceManager;
        this.retryQueue = new ArrayDeque<>();
        this.inFlightChunks = new HashMap<>();
        this.completedChunks = new HashMap<>();
    }

    public synchronized Chunk getNextChunk(long requestedSize) {
        if (requestedSize <= 0) {
            throw new IllegalArgumentException("Requested chunk size must be greater than 0.");
        }

        Chunk chunk = retryQueue.poll();

        if (chunk == null) {
            chunk = keyspaceManager.nextChunk(requestedSize);
        }

        if (chunk == null) {
            return null;
        }

        chunk.setStatus(ChunkStatus.IN_FLIGHT);
        inFlightChunks.put(chunk.getChunkId(), chunk);
        return chunk;
    }

    public synchronized boolean markDone(long chunkId) {
        Chunk chunk = inFlightChunks.remove(chunkId);
        if (chunk == null) {
            return false;
        }

        chunk.setStatus(ChunkStatus.DONE);
        completedChunks.put(chunkId, chunk);
        return true;
    }

    public synchronized boolean requeueChunk(long chunkId) {
        Chunk chunk = inFlightChunks.remove(chunkId);
        if (chunk == null) {
            return false;
        }

        chunk.setStatus(ChunkStatus.PENDING);
        retryQueue.offer(chunk);
        return true;
    }

    public synchronized boolean isAllDone() {
        return !keyspaceManager.hasMoreChunks()
                && retryQueue.isEmpty()
                && inFlightChunks.isEmpty();
    }

    public synchronized int getPendingCount() {
        return retryQueue.size();
    }

    public synchronized int getInFlightCount() {
        return inFlightChunks.size();
    }

    public synchronized int getCompletedCount() {
        return completedChunks.size();
    }
}