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
    private final int cores;
    private final DeviceType deviceType;
    private final long connectedAtMillis;

    private volatile long lastSeenAtMillis;
    private volatile boolean connected = true;
    private volatile Status status = Status.ALIVE;
    private final AtomicInteger chunksCompleted = new AtomicInteger();
    private final AtomicLong hashesFromDone = new AtomicLong();
    private final AtomicLong lastHeartbeatHashes = new AtomicLong();

    public WorkerSession(String workerId, LineConnection connection, int cores, DeviceType deviceType) {
        this.workerId = Objects.requireNonNull(workerId, "workerId");
        this.connection = Objects.requireNonNull(connection, "connection");
        this.cores = cores;
        this.deviceType = Objects.requireNonNull(deviceType, "deviceType");
        this.connectedAtMillis = System.currentTimeMillis();
        this.lastSeenAtMillis = connectedAtMillis;
    }

    public void touch() {
        lastSeenAtMillis = System.currentTimeMillis();
    }

    /** Records one completed chunk; {@code chunkHashes} is the delta for that single chunk. */
    public void recordDone(long chunkHashes) {
        chunksCompleted.incrementAndGet();
        hashesFromDone.addAndGet(chunkHashes);
        touch();
    }

    /** Overwrites the cumulative heartbeat counter (total since worker start). */
    public void recordHeartbeat(long cumulativeHashes) {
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
