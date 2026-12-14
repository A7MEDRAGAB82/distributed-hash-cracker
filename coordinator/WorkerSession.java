package coordinator;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import network.LineConnection;
import protocol.DeviceType;

/**
 * Thread-safe per-worker state held by the coordinator.
 *
 * <p>Accounting: {@code hashesFromDone} is the sum of per-chunk deltas reported by {@code DONE};
 * {@code lastHeartbeatHashes} is the worker's cumulative total reported by {@code HEARTBEAT}.
 * The two are never added together; {@link #effectiveHashesComputed()} takes the larger one.
 */
public final class WorkerSession {
    private final String workerId;
    private final LineConnection connection;
    private final String remoteIp;
    private final int cores;
    private final DeviceType deviceType;
    private final long connectedAtMillis;

    private volatile long lastSeenAtMillis;
    private volatile boolean connected = true;
    private volatile Status status = Status.ALIVE;
    private final AtomicInteger chunksCompleted = new AtomicInteger();
    private final AtomicLong hashesFromDone = new AtomicLong();
    private final AtomicLong lastHeartbeatHashes = new AtomicLong();

    private volatile long currentChunkSize;
    private volatile long chunkAssignedAtMillis;
    private volatile long lastChunkDurationMs;
    private volatile double lastChunkHashesPerSec;
    private volatile double liveHashesPerSec;
    private volatile int leaseExpirations;
    private volatile long prevHeartbeatAtMillis;
    private volatile long prevHeartbeatHashes;

    public WorkerSession(String workerId, LineConnection connection, int cores, DeviceType deviceType) {
        this.workerId = Objects.requireNonNull(workerId, "workerId");
        this.connection = Objects.requireNonNull(connection, "connection");
        this.remoteIp = connection.remoteIp();
        this.cores = cores;
        this.deviceType = Objects.requireNonNull(deviceType, "deviceType");
        this.connectedAtMillis = System.currentTimeMillis();
        this.lastSeenAtMillis = connectedAtMillis;
        this.prevHeartbeatAtMillis = connectedAtMillis;
    }

    /** Creates a session for an HTTP/browser worker without a persistent TCP socket. */
    public WorkerSession(String workerId, String remoteIp, int cores, DeviceType deviceType) {
        this.workerId = Objects.requireNonNull(workerId, "workerId");
        this.connection = null;
        this.remoteIp = (remoteIp == null || remoteIp.isBlank()) ? "unknown" : remoteIp;
        this.cores = cores;
        this.deviceType = Objects.requireNonNull(deviceType, "deviceType");
        this.connectedAtMillis = System.currentTimeMillis();
        this.lastSeenAtMillis = connectedAtMillis;
        this.prevHeartbeatAtMillis = connectedAtMillis;
    }

    public void touch() {
        lastSeenAtMillis = System.currentTimeMillis();
    }

    /** Records one completed chunk; {@code chunkHashes} is the delta for that single chunk. */
    public void recordDone(long chunkHashes) {
        long assigned = chunkAssignedAtMillis;
        long duration = assigned > 0 ? Math.max(1L, System.currentTimeMillis() - assigned) : 0L;
        recordDone(chunkHashes, duration);
    }

    /** Records one completed chunk with an explicit duration in milliseconds (for concurrent HTTP workers). */
    public void recordDone(long chunkHashes, long durationMs) {
        chunksCompleted.incrementAndGet();
        hashesFromDone.addAndGet(chunkHashes);
        if (durationMs > 0) {
            long duration = Math.max(1L, durationMs);
            double rate = chunkHashes * 1000.0 / duration;
            lastChunkDurationMs = duration;
            lastChunkHashesPerSec = rate;
            liveHashesPerSec = rate;
        }
        touch();
    }

    // ---- live metrics (dashboard / adaptive sizing) ----

    /** Called when a chunk is leased to this worker. */
    public void recordAssignedChunkSize(long size) {
        currentChunkSize = size;
        chunkAssignedAtMillis = System.currentTimeMillis();
    }

    public synchronized void recordLeaseExpiration() {
        leaseExpirations++;
    }

    public long getCurrentChunkSize() {
        return currentChunkSize;
    }

    public long getLastChunkDurationMs() {
        return lastChunkDurationMs;
    }

    /** Hashes/sec of the last completed chunk (0 if none yet); used by adaptive sizing. */
    public double getLastChunkHashesPerSec() {
        return lastChunkHashesPerSec;
    }

    public int getLeaseExpirations() {
        return leaseExpirations;
    }

    /** Recent rate; falls back to total hashes over connected time when no recent rate is known. */
    public double getLiveHashesPerSec() {
        double rate = liveHashesPerSec;
        if (rate > 0) {
            return rate;
        }
        long effective = effectiveHashesComputed();
        double activeSeconds = (System.currentTimeMillis() - connectedAtMillis) / 1000.0;
        return effective > 0 && activeSeconds > 0 ? effective / activeSeconds : 0.0;
    }

    public String getDisplayStatus() {
        return switch (status) {
            case ALIVE -> "ACTIVE";
            case DEAD -> "DEAD";
            case DISCONNECTED -> "DISCONNECTED";
        };
    }

    /** Overwrites the cumulative heartbeat counter (total since worker start). */
    public void recordHeartbeat(long cumulativeHashes) {
        long now = System.currentTimeMillis();
        long elapsed = now - prevHeartbeatAtMillis;
        long delta = cumulativeHashes - prevHeartbeatHashes;
        if (elapsed > 0 && delta >= 0) {
            liveHashesPerSec = delta * 1000.0 / elapsed;
        }
        prevHeartbeatAtMillis = now;
        prevHeartbeatHashes = cumulativeHashes;
        lastHeartbeatHashes.set(cumulativeHashes);
        touch();
    }

    public long effectiveHashesComputed() {
        return Math.max(hashesFromDone.get(), lastHeartbeatHashes.get());
    }

    public enum Status { ALIVE, DEAD, DISCONNECTED }

    /** Heartbeat timeout: the worker is considered dead (terminal state). */
    public synchronized void markDead() {
        status = Status.DEAD;
        connected = false;
    }

    /** TCP disconnect; does not downgrade an already DEAD session. */
    public synchronized void markDisconnected() {
        if (status != Status.DEAD) {
            status = Status.DISCONNECTED;
        }
        connected = false;
    }

    public Status getStatus() {
        return status;
    }

    public boolean isDead() {
        return status == Status.DEAD;
    }

    public String getWorkerId() {
        return workerId;
    }

    public LineConnection getConnection() {
        return connection;
    }

    public String getRemoteIp() {
        return remoteIp;
    }

    public int getCores() {
        return cores;
    }

    public DeviceType getDeviceType() {
        return deviceType;
    }

    public long getConnectedAtMillis() {
        return connectedAtMillis;
    }

    public long getLastSeenAtMillis() {
        return lastSeenAtMillis;
    }

    public int getChunksCompleted() {
        return chunksCompleted.get();
    }

    public long getHashesFromDone() {
        return hashesFromDone.get();
    }

    public long getLastHeartbeatHashes() {
        return lastHeartbeatHashes.get();
    }

    public boolean isConnected() {
        return connected;
    }

    @Override
    public String toString() {
        return "WorkerSession{" + workerId + ", cores=" + cores + ", " + deviceType
                + ", connected=" + connected + ", chunks=" + chunksCompleted.get()
                + ", hashes=" + effectiveHashesComputed() + '}';
    }
}
