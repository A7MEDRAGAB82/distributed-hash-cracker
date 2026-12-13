package network;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import protocol.Message;

/**
 * Periodically sends HEARTBEAT|workerId|hashesComputed frames over a TcpClient
 * using a single daemon background thread.
 */
public final class HeartbeatSender implements AutoCloseable {
    public static final long DEFAULT_INTERVAL_MS = 2_000L;
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5L;

    private final TcpClient client;
    private final String workerId;
    private final LongSupplier progressSupplier;
    private final long intervalMs;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private ScheduledExecutorService scheduler;
    private ScheduledFuture<?> scheduledTask;

    public HeartbeatSender(TcpClient client, String workerId, LongSupplier progressSupplier) {
        this(client, workerId, progressSupplier, DEFAULT_INTERVAL_MS);
    }

    public HeartbeatSender(TcpClient client, String workerId, LongSupplier progressSupplier, long intervalMs) {
        this.client = Objects.requireNonNull(client, "client");
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("Worker ID must not be blank.");
        }
        if (workerId.contains("|") || workerId.indexOf('\r') >= 0 || workerId.indexOf('\n') >= 0) {
            throw new IllegalArgumentException("Worker ID must not contain '|', CR, or LF.");
        }
        this.workerId = workerId;
        this.progressSupplier = Objects.requireNonNull(progressSupplier, "progressSupplier");
        if (intervalMs <= 0L) {
            throw new IllegalArgumentException("Heartbeat interval must be greater than 0: " + intervalMs);
        }
        this.intervalMs = intervalMs;
    }

    public synchronized void start() {
        if (closed.get()) {
            throw new IllegalStateException("HeartbeatSender is already closed.");
        }
        if (scheduler != null) {
            throw new IllegalStateException("HeartbeatSender is already started.");
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "worker-heartbeat-" + workerId);
            thread.setDaemon(true);
            return thread;
        });
        scheduledTask = scheduler.scheduleWithFixedDelay(
                this::sendHeartbeat, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void sendHeartbeat() {
        if (closed.get()) {
            return;
        }
        try {
            long hashes = Math.max(0L, progressSupplier.getAsLong());
            client.send(new Message.Heartbeat(workerId, hashes));
        } catch (IOException e) {
            // Stop scheduling further heartbeats once the connection closes or fails.
            stopOnIoFailure();
        }
    }

    private void stopOnIoFailure() {
        closed.set(true);
        ScheduledFuture<?> currentTask;
        ScheduledExecutorService currentScheduler;
        synchronized (this) {
            currentTask = scheduledTask;
            currentScheduler = scheduler;
        }
        if (currentTask != null) {
            currentTask.cancel(false);
        }
        if (currentScheduler != null) {
            currentScheduler.shutdown();
        }
    }

    public long getIntervalMs() {
        return intervalMs;
    }

    public synchronized boolean isRunning() {
        return !closed.get() && scheduler != null && !scheduler.isShutdown();
    }

    @Override
    public void close() {
        closed.set(true);
        ScheduledFuture<?> currentTask;
        ScheduledExecutorService currentScheduler;
        synchronized (this) {
            currentTask = scheduledTask;
            currentScheduler = scheduler;
            scheduledTask = null;
            scheduler = null;
        }
        if (currentTask != null) {
            currentTask.cancel(true);
        }
        if (currentScheduler != null) {
            currentScheduler.shutdownNow();
            try {
                currentScheduler.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
