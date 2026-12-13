package coordinator;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Tracks active chunk leases and worker liveness. Performs no network I/O; the owner
 * ({@link CoordinatorServer}) calls it under its shared state lock and acts on the results.
 *
 * <p>Two independent timeouts:
 * <ul>
 *   <li><b>Heartbeat timeout</b> - a worker silent (no message at all) for too long is marked
 *       {@code DEAD} and all its leases are revoked.</li>
 *   <li><b>Lease timeout</b> - a chunk held too long is taken back even if the worker is still alive
 *       (slow worker); the worker stays connected, but its old {@code leaseId} becomes stale.</li>
 * </ul>
 */
public final class LeaseAndHeartbeatTracker implements AutoCloseable {
    public static final long DEFAULT_HEARTBEAT_TIMEOUT_MS = 10_000L;
    public static final long DEFAULT_LEASE_TIMEOUT_MS = 20_000L;
    public static final long DEFAULT_CHECK_INTERVAL_MS = 1_000L;

    public record Lease(long chunkId, long leaseId, WorkerSession session, long assignedAtMillis) {
    }

    public record DeadWorker(WorkerSession session, List<Long> chunkIds) {
    }

    public record Expiry(List<DeadWorker> deadWorkers, List<Lease> expiredLeases) {
    }

    private final long heartbeatTimeoutMs;
    private final long leaseTimeoutMs;
    private final long checkIntervalMs;
    private final LongSupplier clock;
    private final Map<Long, Lease> leases = new HashMap<>();
    private long nextLeaseId = 1;
    private ScheduledExecutorService sweeper;

    public LeaseAndHeartbeatTracker(long heartbeatTimeoutMs, long leaseTimeoutMs, long checkIntervalMs) {
        this(heartbeatTimeoutMs, leaseTimeoutMs, checkIntervalMs, System::currentTimeMillis);
    }

    /** The clock must use the same time base as {@link WorkerSession#getLastSeenAtMillis()}. */
    public LeaseAndHeartbeatTracker(long heartbeatTimeoutMs, long leaseTimeoutMs, long checkIntervalMs,
                                    LongSupplier clock) {
        if (heartbeatTimeoutMs <= 0 || leaseTimeoutMs <= 0 || checkIntervalMs <= 0) {
            throw new IllegalArgumentException("Timeouts and check interval must be greater than 0.");
        }
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        this.leaseTimeoutMs = leaseTimeoutMs;
        this.checkIntervalMs = checkIntervalMs;
        this.clock = clock;
    }

    public synchronized long issueLease(long chunkId, WorkerSession session) {
        long leaseId = nextLeaseId++;
        leases.put(chunkId, new Lease(chunkId, leaseId, session, clock.getAsLong()));
        return leaseId;
    }

    /** True (and the lease is removed) only for the exact active lease of a live worker. */
    public synchronized boolean validateAndComplete(long chunkId, long leaseId, WorkerSession session) {
        if (!isActive(chunkId, leaseId, session)) {
            return false;
        }
        leases.remove(chunkId);
        return true;
    }

    /** Non-destructive check used for FOUND. */
    public synchronized boolean isActive(long chunkId, long leaseId, WorkerSession session) {
        Lease lease = leases.get(chunkId);
        return lease != null && lease.leaseId() == leaseId && lease.session() == session && !session.isDead();
    }

    public synchronized List<Long> revokeAllForWorker(WorkerSession session) {
        List<Long> revoked = new ArrayList<>();
        for (Iterator<Lease> it = leases.values().iterator(); it.hasNext(); ) {
            Lease lease = it.next();
            if (lease.session() == session) {
                revoked.add(lease.chunkId());
                it.remove();
            }
        }
        return revoked;
    }

    public synchronized int leaseCountFor(WorkerSession session) {
        int n = 0;
        for (Lease lease : leases.values()) {
            if (lease.session() == session) {
                n++;
            }
        }
        return n;
    }

    public synchronized int activeLeaseCount() {
        return leases.size();
    }

    public synchronized Expiry findExpired(Collection<WorkerSession> activeSessions) {
        long now = clock.getAsLong();
        List<DeadWorker> dead = new ArrayList<>();
        for (WorkerSession session : activeSessions) {
            if (session.getStatus() == WorkerSession.Status.ALIVE && session.isConnected()
                    && now - session.getLastSeenAtMillis() > heartbeatTimeoutMs) {
                session.markDead();
                dead.add(new DeadWorker(session, revokeAllForWorker(session)));
            }
        }
        List<Lease> expired = new ArrayList<>();
        for (Iterator<Lease> it = leases.values().iterator(); it.hasNext(); ) {
            Lease lease = it.next();
            if (now - lease.assignedAtMillis() > leaseTimeoutMs) {
                expired.add(lease);
                it.remove();
            }
        }
        return new Expiry(dead, expired);
    }

    /** Starts the single sweeper thread. Exceptions from the task are logged, not fatal. */
    public synchronized void start(Runnable sweepTask) {
        if (sweeper != null) {
            throw new IllegalStateException("Tracker already started.");
        }
        sweeper = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "coordinator-lease-tracker"));
        sweeper.scheduleWithFixedDelay(() -> {
            try {
                sweepTask.run();
            } catch (RuntimeException e) {
                System.err.println("[coordinator] Sweep failed: " + e);
            }
        }, checkIntervalMs, checkIntervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        ScheduledExecutorService current;
        synchronized (this) {
            current = sweeper;
            sweeper = null;
        }
        if (current == null) {
            return;
        }
        current.shutdownNow();
        try {
            if (!current.awaitTermination(5, TimeUnit.SECONDS)) {
                System.err.println("[coordinator] Lease tracker did not terminate in time.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
