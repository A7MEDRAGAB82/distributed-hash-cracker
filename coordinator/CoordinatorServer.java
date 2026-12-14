package coordinator;

import java.io.IOException;
import java.net.InetAddress;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import network.LineConnection;
import network.TcpServer;
import protocol.ChunkTask;
import protocol.Message;
import worker.KeyspaceConverter;

/**
 * Coordinator TCP server: connects {@link TcpServer} to the Phase 1 {@link ChunkQueue}.
 *
 * <p>Handler callbacks never close the {@code TcpServer}; they only update state, send messages and
 * release {@code jobFinished}. The owner thread shuts the server down via {@link #stop()}/{@link #close()}.
 *
 * <p>The Phase 1 queue has no lease ids or owners, so this class tracks {@code chunkId -> (leaseId, session)}
 * itself. A worker that asks for work while the queue is empty but other chunks are still in flight is
 * "parked" (no reply yet), so a chunk requeued after another worker's disconnect is never orphaned. Parked
 * workers are answered when a chunk is requeued or when the job finishes.
 */
public final class CoordinatorServer implements AutoCloseable {
    public static final String DEFAULT_CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    public static final int DEFAULT_LENGTH = 5;
    public static final int DEFAULT_PORT = 5000;
    public static final long DEFAULT_CHUNK_SIZE = 1_000_000L;
    public static final int DEFAULT_DASHBOARD_PORT = 8080;

    /** Final outcome of a job. */
    public record JobResult(boolean found, String plaintext, String winnerWorkerId, long winnerChunkId,
                            long winnerLeaseId, long elapsedMillis, long totalHashesComputed,
                            int chunksCompleted) {
    }

    private record Parked(LineConnection connection, WorkerSession session) {
    }

    private final InetAddress bindAddress;
    private final int requestedPort;
    private final String targetHash;
    private final int length;
    private final String charset;
    private final long chunkSize;
    private final long totalKeyspace;

    private final ChunkQueue queue;
    private final Object lock = new Object();
    private final LeaseAndHeartbeatTracker tracker;
    private final Deque<Parked> parked = new ArrayDeque<>();

    private final Set<LineConnection> connections = ConcurrentHashMap.newKeySet();
    private final Map<LineConnection, WorkerSession> sessionsByConnection = new ConcurrentHashMap<>();
    private final Map<String, WorkerSession> sessionsById = new ConcurrentHashMap<>();
    private final Set<WorkerSession> mobileSessions = ConcurrentHashMap.newKeySet();
    private final AtomicLong mobileSeq = new AtomicLong();

    private final CountDownLatch jobFinished = new CountDownLatch(1);
    private final AtomicBoolean jobCompleted = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile JobResult result;
    private volatile TcpServer server;
    private final AtomicLong workStartedAtNanos = new AtomicLong(0L);

    private final AdaptiveChunkSizer adaptiveSizer;
    private final Map<Long, Long> chunkSizes = new HashMap<>();
    private final AtomicLong completedCandidates = new AtomicLong();
    private volatile String jobStatus = "RUNNING";
    private int dashboardPort = -1;
    private volatile DashboardServer dashboard;

    public CoordinatorServer(int port, String targetHash, int length, long chunkSize) {
        this(null, port, targetHash, length, DEFAULT_CHARSET, chunkSize);
    }

    public CoordinatorServer(InetAddress bindAddress, int port, String targetHash, int length,
                             String charset, long chunkSize) {
        this(bindAddress, port, targetHash, length, charset, chunkSize,
                LeaseAndHeartbeatTracker.DEFAULT_HEARTBEAT_TIMEOUT_MS,
                LeaseAndHeartbeatTracker.DEFAULT_LEASE_TIMEOUT_MS,
                LeaseAndHeartbeatTracker.DEFAULT_CHECK_INTERVAL_MS);
    }

    public CoordinatorServer(InetAddress bindAddress, int port, String targetHash, int length,
                             String charset, long chunkSize, long heartbeatTimeoutMs,
                             long leaseTimeoutMs, long checkIntervalMs) {
        if (heartbeatTimeoutMs <= 0 || leaseTimeoutMs <= 0 || checkIntervalMs <= 0) {
            throw new IllegalArgumentException("Timeouts and check interval must be greater than 0.");
        }
        this.tracker = new LeaseAndHeartbeatTracker(heartbeatTimeoutMs, leaseTimeoutMs, checkIntervalMs);
        Objects.requireNonNull(targetHash, "targetHash");
        if (!targetHash.matches("[0-9a-fA-F]{64}")) {
            throw new IllegalArgumentException("Target hash must be 64 hex characters (SHA-256).");
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("Port must be between 0 and 65535: " + port);
        }
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("Chunk size must be greater than 0.");
        }
        this.bindAddress = bindAddress;
        this.requestedPort = port;
        this.targetHash = targetHash.toLowerCase(Locale.ROOT);
        this.length = length;
        this.charset = Objects.requireNonNull(charset, "charset");
        this.chunkSize = chunkSize;
        this.adaptiveSizer = new AdaptiveChunkSizer(chunkSize);
        KeyspaceManager keyspace = new KeyspaceManager(charset, length);
        this.totalKeyspace = keyspace.getTotalKeyspace();
        this.queue = new ChunkQueue(keyspace);
    }

    // ---------------------------------------------------------------- lifecycle

    public void start() throws IOException {
        if (server != null) {
            throw new IllegalStateException("Coordinator already started.");
        }
        server = new TcpServer(bindAddress, requestedPort, new CoordinatorHandler());
        tracker.start(this::runSweep);
        if (dashboardPort >= 0) {
            try {
                DashboardServer d = new DashboardServer(bindAddress, dashboardPort,
                        this::getDashboardSnapshot, new MobileHandler());
                d.start();
                dashboard = d;
            } catch (IOException e) {
                System.err.println("[coordinator] Dashboard disabled (cannot bind port " + dashboardPort
                        + "): " + e.getMessage());
            }
        }
    }

    /** Enables the HTTP dashboard (0 = ephemeral port). Must be called before {@link #start()}. */
    public void enableDashboard(int httpPort) {
        if (server != null) {
            throw new IllegalStateException("Enable the dashboard before start().");
        }
        if (httpPort < 0 || httpPort > 65535) {
            throw new IllegalArgumentException("Dashboard port must be between 0 and 65535: " + httpPort);
        }
        this.dashboardPort = httpPort;
    }

    /** Actual dashboard port, or -1 if the dashboard is disabled / not running. */
    public int dashboardPort() {
        DashboardServer d = dashboard;
        return d == null ? -1 : d.port();
    }

    public DashboardServer.DashboardSnapshot getDashboardSnapshot() {
        long now = System.currentTimeMillis();
        JobResult finished = result;
        List<WorkerSession> all = new ArrayList<>(sessionsById.values());
        all.sort(Comparator.comparingLong(WorkerSession::getConnectedAtMillis)
                .thenComparing(WorkerSession::getWorkerId));

        List<DashboardServer.WorkerMetrics> workers = new ArrayList<>();
        int active = 0;
        int dead = 0;
        double liveRate = 0;
        long effective = 0;
        for (WorkerSession s : all) {
            if (s.getStatus() == WorkerSession.Status.ALIVE) {
                active++;
                liveRate += s.getLiveHashesPerSec();
            } else if (s.isDead()) {
                dead++;
            }
            effective += s.effectiveHashesComputed();
            workers.add(new DashboardServer.WorkerMetrics(s.getWorkerId(), s.getDeviceType().name(),
                    s.getDisplayStatus(), s.getCores(), s.getCurrentChunkSize(), s.getChunksCompleted(),
                    s.effectiveHashesComputed(), s.getLiveHashesPerSec(), Math.max(0, now - s.getLastSeenAtMillis()),
                    s.getLeaseExpirations(), s.getRemoteIp()));
        }
        long elapsed = finished != null ? finished.elapsedMillis() : elapsedWorkMillis();
        long completed = Math.min(totalKeyspace, completedCandidates.get());
        long effectiveCandidates = Math.min(totalKeyspace, effective);
        double progress = totalKeyspace == 0 ? 0 : Math.min(100.0, completed * 100.0 / totalKeyspace);
        double average = elapsed > 0 ? effective * 1000.0 / elapsed : 0.0;
        double cluster = finished == null ? liveRate : average;
        return new DashboardServer.DashboardSnapshot(jobStatus, targetHash, length,
                finished != null && finished.found() ? finished.plaintext() : null,
                finished != null ? finished.winnerWorkerId() : null,
                totalKeyspace, completed, effectiveCandidates, progress, queue.getCompletedCount(),
                queue.getInFlightCount(), chunkSize, elapsed, cluster, average, active, dead, all.size(), workers);
    }

    public int port() {
        TcpServer current = server;
        if (current == null) {
            throw new IllegalStateException("Coordinator not started.");
        }
        return current.port();
    }

    /** Blocks until the job is FOUND, exhausted, or stopped. */
    public JobResult awaitCompletion() throws InterruptedException {
        jobFinished.await();
        return result;
    }

    /** Returns null on timeout. */
    public JobResult awaitCompletion(long timeout, TimeUnit unit) throws InterruptedException {
        return jobFinished.await(timeout, unit) ? result : null;
    }

    /** Ends the job (if still running) and shuts the TCP server down. Never call from a handler callback. */
    public void stop() {
        if (jobCompleted.compareAndSet(false, true)) {
            result = buildResult(false, null, null, -1, -1, false);
            jobStatus = "STOPPED";
            jobFinished.countDown();
        }
        if (closed.compareAndSet(false, true)) {
            DashboardServer d = dashboard;
            if (d != null) {
                d.close();
            }
            tracker.close();
            TcpServer current = server;
            if (current != null) {
                try {
                    current.close();
                } catch (IOException e) {
                    System.err.println("[coordinator] Error closing server: " + e.getMessage());
                }
            }
        }
    }

    @Override
    public void close() {
        stop();
    }

    // ---------------------------------------------------------------- accessors

    public String targetHash() {
        return targetHash;
    }

    public long totalKeyspace() {
        return totalKeyspace;
    }

    public long chunkSize() {
        return chunkSize;
    }

    /** Number of chunk leases currently held by the given worker (0 if unknown). */
    public int activeLeaseCount(String workerId) {
        WorkerSession s = sessionsById.get(workerId);
        if (s == null) {
            return 0;
        }
        synchronized (lock) {
            return tracker.leaseCountFor(s);
        }
    }

    public WorkerSession session(String workerId) {
        return sessionsById.get(workerId);
    }

    public Collection<WorkerSession> sessions() {
        return List.copyOf(sessionsById.values());
    }

    // ---------------------------------------------------------------- handler

    private final class CoordinatorHandler implements TcpServer.Handler {
        @Override
        public void connected(LineConnection client) {
            connections.add(client);
        }

        @Override
        public void received(LineConnection client, Message message) throws IOException {
            if (message instanceof Message.Register register) {
                onRegister(client, register);
                return;
            }
            WorkerSession session = sessionsByConnection.get(client);
            if (session == null) {
                throw new IOException("Message " + message.type() + " before REGISTER");
            }
            if (session.isDead()) {
                if (message instanceof Message.Done || message instanceof Message.Found) {
                    System.out.println("[coordinator] Ignoring " + message.type() + " from DEAD worker "
                            + session.getWorkerId());
                }
                return;
            }
            session.touch();
            if (message instanceof Message.GetChunk) {
                onGetChunk(client, session);
            } else if (message instanceof Message.Done done) {
                onDone(session, done);
            } else if (message instanceof Message.Found found) {
                onFound(client, session, found);
            } else if (message instanceof Message.Heartbeat heartbeat) {
                session.recordHeartbeat(heartbeat.hashesComputed());
            } else {
                System.err.println("[coordinator] Ignoring unexpected " + message.type() + " from "
                        + session.getWorkerId());
            }
        }

        @Override
        public void disconnected(LineConnection client) {
            onDisconnected(client);
        }
    }

    private void onRegister(LineConnection client, Message.Register register) throws IOException {
        WorkerSession session = new WorkerSession(register.workerId(), client, register.cores(),
                register.deviceType());
        sessionsByConnection.put(client, session);
        sessionsById.put(session.getWorkerId(), session);
        System.out.println("[coordinator] Registered " + session.getWorkerId() + " (" + session.getCores()
                + " cores, " + session.getDeviceType() + ")");
        if (jobCompleted.get()) {
            sendFinalReply(client);
        } else {
            markWorkStarted();
        }
    }

    private void onGetChunk(LineConnection client, WorkerSession session) throws IOException {
        if (jobCompleted.get()) {
            sendFinalReply(client);
            return;
        }
        ChunkTask task = null;
        boolean exhausted = false;
        synchronized (lock) {
            if (session.isDead()) {
                return;
            }
            Chunk chunk = queue.getNextChunk(adaptiveSizer.chunkSizeFor(session));
            if (chunk != null) {
                task = lease(chunk, session);
            } else if (queue.getInFlightCount() > 0) {
                parked.add(new Parked(client, session));
            } else {
                exhausted = true;
            }
        }
        if (task != null) {
            client.send(new Message.Chunk(task));
        } else if (exhausted) {
            client.send(new Message.NoMoreWork());
            checkExhausted();
        } else if (jobCompleted.get()) {
            // Job finished between the check above and parking; make sure this worker is released.
            sendFinalReply(client);
        }
    }

    private void onDone(WorkerSession session, Message.Done done) {
        boolean valid;
        synchronized (lock) {
            valid = tracker.validateAndComplete(done.chunkId(), done.leaseId(), session);
            if (valid) {
                valid = queue.markDone(done.chunkId());
                Long size = chunkSizes.remove(done.chunkId());
                if (valid && size != null) {
                    completedCandidates.addAndGet(size);
                }
            }
        }
        if (!valid) {
            System.out.println("[coordinator] Ignoring stale/expired DONE for chunk " + done.chunkId()
                    + " lease " + done.leaseId() + " from " + session.getWorkerId());
            return;
        }
        session.recordDone(done.hashesComputed());
        checkExhausted();
    }

    private void onFound(LineConnection client, WorkerSession session, Message.Found found) {
        boolean active;
        synchronized (lock) {
            active = !session.isDead() && tracker.isActive(found.chunkId(), found.leaseId(), session);
        }
        if (!active) {
            System.out.println("[coordinator] Ignoring stale FOUND for chunk " + found.chunkId()
                    + " lease " + found.leaseId() + " from worker " + session.getWorkerId());
            return;
        }
        String candidate = found.plaintext();
        boolean matches = candidate.length() == length
                && KeyspaceConverter.sha256Hex(candidate).equalsIgnoreCase(targetHash);
        if (!matches) {
            System.err.println("[coordinator] Rejected FOUND from " + session.getWorkerId()
                    + ": plaintext does not hash to target.");
            return;
        }
        if (!jobCompleted.compareAndSet(false, true)) {
            return; // another worker already won
        }
        result = buildResult(true, candidate, session.getWorkerId(), found.chunkId(), found.leaseId(), false);
        jobStatus = "FOUND";
        System.out.println("[coordinator] FOUND \"" + candidate + "\" by " + session.getWorkerId()
                + " (chunk " + found.chunkId() + ", lease " + found.leaseId() + ")");
        broadcast(new Message.Abort(candidate), client);
        jobFinished.countDown();
    }

    private void onDisconnected(LineConnection client) {
        connections.remove(client);
        WorkerSession session = sessionsByConnection.remove(client);
        if (session == null) {
            return;
        }
        session.markDisconnected();
        // The session stays in sessionsById for final accounting and dashboards.
        System.out.println("[coordinator] Disconnected " + session.getWorkerId());
        if (jobCompleted.get()) {
            return;
        }
        List<Dispatch> dispatches;
        synchronized (lock) {
            parked.removeIf(p -> p.connection() == client);
            for (long chunkId : tracker.revokeAllForWorker(session)) {
                if (queue.requeueChunk(chunkId)) {
                    System.out.println("[coordinator] Requeued chunk " + chunkId + " from " + session.getWorkerId());
                }
            }
            dispatches = dispatchParkedLocked();
        }
        for (Dispatch d : dispatches) {
            try {
                d.connection().send(new Message.Chunk(d.task()));
            } catch (IOException e) {
                // That worker's own disconnect callback will requeue the chunk.
            }
        }
        checkExhausted();
    }

    // ---------------------------------------------------------------- helpers

    private record Dispatch(LineConnection connection, ChunkTask task) {
    }

    /** Must hold {@code lock}. Hands queued chunks to parked workers. */
    private List<Dispatch> dispatchParkedLocked() {
        List<Dispatch> out = new ArrayList<>();
        while (!parked.isEmpty()) {
            Parked next = parked.peek();
            Chunk chunk = queue.getNextChunk(adaptiveSizer.chunkSizeFor(next.session()));
            if (chunk == null) {
                break;
            }
            Parked waiter = parked.poll();
            waiter.session().touch();
            out.add(new Dispatch(waiter.connection(), lease(chunk, waiter.session())));
        }
        return out;
    }

    /** Must hold {@code lock}. */
    private ChunkTask lease(Chunk chunk, WorkerSession session) {
        markWorkStarted();
        long leaseId = tracker.issueLease(chunk.getChunkId(), session);
        chunkSizes.put(chunk.getChunkId(), chunk.getSize());
        session.recordAssignedChunkSize(chunk.getSize());
        return new ChunkTask(chunk.getChunkId(), leaseId, chunk.getStart(), chunk.getEnd(),
                targetHash, length, charset);
    }

    /** Periodic sweep: heartbeat timeouts (DEAD) and lease expirations. Runs on the tracker thread. */
    private void runSweep() {
        if (jobCompleted.get()) {
            return;
        }
        List<Dispatch> dispatches;
        List<WorkerSession> dead = new ArrayList<>();
        synchronized (lock) {
            // Parked workers are idle by design and hold no lease, so they are not liveness-checked.
            List<WorkerSession> candidates = new ArrayList<>(sessionsByConnection.values());
            candidates.removeIf(s -> parked.stream().anyMatch(p -> p.session() == s));
            candidates.addAll(mobileSessions);
            LeaseAndHeartbeatTracker.Expiry expiry = tracker.findExpired(candidates);

            for (LeaseAndHeartbeatTracker.DeadWorker d : expiry.deadWorkers()) {
                WorkerSession s = d.session();
                dead.add(s);
                if (s.getConnection() != null) {
                    connections.remove(s.getConnection());
                    sessionsByConnection.remove(s.getConnection());
                    parked.removeIf(p -> p.session() == s);
                } else {
                    mobileSessions.remove(s);
                }
                for (long chunkId : d.chunkIds()) {
                    if (queue.requeueChunk(chunkId)) {
                        System.out.println("[coordinator] [DEAD / heartbeat timeout] " + s.getWorkerId()
                                + ": requeued chunk " + chunkId);
                    }
                }
                if (d.chunkIds().isEmpty()) {
                    System.out.println("[coordinator] [DEAD / heartbeat timeout] " + s.getWorkerId());
                }
            }
            for (LeaseAndHeartbeatTracker.Lease l : expiry.expiredLeases()) {
                adaptiveSizer.recordLeaseExpired(l.session());
                l.session().recordLeaseExpiration();
                if (queue.requeueChunk(l.chunkId())) {
                    System.out.println("[coordinator] [LEASE EXPIRED] chunk " + l.chunkId() + " lease "
                            + l.leaseId() + " held by " + l.session().getWorkerId() + ": requeued");
                }
            }
            dispatches = dispatchParkedLocked();
        }
        for (Dispatch d : dispatches) {
            try {
                d.connection().send(new Message.Chunk(d.task()));
            } catch (IOException e) {
                // That worker's disconnect/timeout handling will requeue the chunk.
            }
        }
        for (WorkerSession s : dead) {
            if (s.getConnection() != null) {
                try {
                    s.getConnection().close();
                } catch (IOException ignored) {
                    // Already closed.
                }
            }
        }
        checkExhausted();
    }

    private void checkExhausted() {
        boolean done;
        synchronized (lock) {
            done = queue.isAllDone();
        }
        if (done && jobCompleted.compareAndSet(false, true)) {
            result = buildResult(false, null, null, -1, -1, true);
            jobStatus = "NOT_FOUND";
            System.out.println("[coordinator] Keyspace exhausted: NOT_FOUND");
            broadcast(new Message.NoMoreWork(), null);
            jobFinished.countDown();
        }
    }

    private void sendFinalReply(LineConnection client) throws IOException {
        JobResult finished = result;
        if (finished != null && finished.found()) {
            client.send(new Message.Abort(finished.plaintext()));
        } else {
            client.send(new Message.NoMoreWork());
        }
    }

    private void broadcast(Message message, LineConnection except) {
        for (LineConnection connection : connections) {
            if (connection == except) {
                continue;
            }
            try {
                connection.send(message);
            } catch (IOException e) {
                System.err.println("[coordinator] Broadcast of " + message.type() + " failed: " + e.getMessage());
            }
        }
    }

    /**
     * After exhaustion every chunk is DONE exactly once, so the sum of validated DONE deltas is the exact
     * keyspace coverage; heartbeat totals would also count partial work lost with crashed workers.
     */
    private JobResult buildResult(boolean found, String plaintext, String winner, long chunkId, long leaseId,
                                  boolean exhausted) {
        long hashes = 0;
        for (WorkerSession s : sessionsById.values()) {
            hashes += exhausted ? s.getHashesFromDone() : s.effectiveHashesComputed();
        }
        int chunks;
        synchronized (lock) {
            chunks = queue.getCompletedCount();
        }
        long elapsed = elapsedWorkMillis();
        return new JobResult(found, plaintext, winner, chunkId, leaseId, elapsed, hashes, chunks);
    }

    private void markWorkStarted() {
        if (workStartedAtNanos.get() == 0L) {
            long now = System.nanoTime();
            if (now == 0L) {
                now = 1L;
            }
            workStartedAtNanos.compareAndSet(0L, now);
        }
    }

    private long elapsedWorkMillis() {
        long started = workStartedAtNanos.get();
        return started == 0L ? 0L : Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
    }

    // ---------------------------------------------------------------- mobile HTTP API

    private final class MobileHandler implements DashboardServer.MobileWorkerApi {
        @Override
        public DashboardServer.MobileRegisterResponse register(String remoteIp, int cores, String requestedWorkerId) {
            String workerId = (requestedWorkerId != null && !requestedWorkerId.isBlank())
                    ? requestedWorkerId.trim()
                    : "mobile-web-" + mobileSeq.incrementAndGet();
            WorkerSession session = new WorkerSession(workerId, remoteIp, Math.max(1, cores),
                    protocol.DeviceType.MOBILE);
            sessionsById.put(workerId, session);
            if (!jobCompleted.get()) {
                mobileSessions.add(session);
                markWorkStarted();
            } else {
                session.markDisconnected();
            }
            System.out.println("[coordinator] Registered mobile browser worker " + workerId
                    + " (" + session.getCores() + " WebWorkers, IP " + session.getRemoteIp() + ")");
            JobResult finished = result;
            return new DashboardServer.MobileRegisterResponse(workerId, targetHash, charset, length, jobStatus,
                    finished != null && finished.found() ? finished.plaintext() : null);
        }

        @Override
        public DashboardServer.MobileChunkResponse nextChunk(String workerId, long chunkId, long leaseId,
                                                             String chunkResult, String plaintext,
                                                             long hashesDone, long durationMs) {
            WorkerSession session = sessionsById.get(workerId);
            if (session == null || session.isDead()) {
                JobResult finished = result;
                return new DashboardServer.MobileChunkResponse("ABORT", null, jobStatus,
                        finished != null && finished.found() ? finished.plaintext() : null, 0);
            }
            session.touch();

            if (chunkId >= 0 && leaseId >= 0 && chunkResult != null && !chunkResult.isBlank()) {
                if ("FOUND".equalsIgnoreCase(chunkResult) && plaintext != null) {
                    handleMobileFound(session, chunkId, leaseId, plaintext, hashesDone);
                } else if ("NOT_FOUND".equalsIgnoreCase(chunkResult) || "DONE".equalsIgnoreCase(chunkResult)) {
                    handleMobileDone(session, chunkId, leaseId, hashesDone, durationMs);
                }
            }

            if (jobCompleted.get()) {
                JobResult finished = result;
                return new DashboardServer.MobileChunkResponse("ABORT", null, jobStatus,
                        finished != null && finished.found() ? finished.plaintext() : null, 0);
            }

            ChunkTask task = null;
            boolean waitForInFlight = false;
            synchronized (lock) {
                if (session.isDead() || !session.isConnected()) {
                    JobResult finished = result;
                    return new DashboardServer.MobileChunkResponse("ABORT", null, jobStatus,
                            finished != null && finished.found() ? finished.plaintext() : null, 0);
                }
                long sized = adaptiveSizer.browserMobileChunkSizeFor(session);
                Chunk chunk = queue.getNextChunk(sized);
                if (chunk != null) {
                    task = lease(chunk, session);
                } else if (queue.getInFlightCount() > 0) {
                    waitForInFlight = true;
                }
            }

            if (task != null) {
                return new DashboardServer.MobileChunkResponse("CHUNK", task, jobStatus, null, 0);
            }
            if (waitForInFlight) {
                return new DashboardServer.MobileChunkResponse("WAIT", null, jobStatus, null, 300);
            }
            checkExhausted();
            JobResult finished = result;
            return new DashboardServer.MobileChunkResponse("ABORT", null, jobStatus,
                    finished != null && finished.found() ? finished.plaintext() : null, 0);
        }

        @Override
        public DashboardServer.MobileStatusResponse status(String workerId) {
            if (workerId != null && !workerId.isBlank()) {
                WorkerSession session = sessionsById.get(workerId);
                if (session != null && !session.isDead() && session.isConnected()) {
                    session.touch();
                }
            }
            JobResult finished = result;
            return new DashboardServer.MobileStatusResponse(jobStatus,
                    finished != null && finished.found() ? finished.plaintext() : null);
        }

        @Override
        public void stop(String workerId) {
            WorkerSession session = sessionsById.get(workerId);
            if (session == null) {
                return;
            }
            mobileSessions.remove(session);
            session.markDisconnected();
            System.out.println("[coordinator] Disconnected mobile browser worker " + workerId);
            if (jobCompleted.get()) {
                return;
            }
            List<Dispatch> dispatches;
            synchronized (lock) {
                for (long chunkId : tracker.revokeAllForWorker(session)) {
                    if (queue.requeueChunk(chunkId)) {
                        System.out.println("[coordinator] Requeued chunk " + chunkId + " from " + workerId);
                    }
                }
                dispatches = dispatchParkedLocked();
            }
            for (Dispatch d : dispatches) {
                try {
                    d.connection().send(new Message.Chunk(d.task()));
                } catch (IOException ignored) {
                    // That worker's own disconnect handling will requeue the chunk.
                }
            }
            checkExhausted();
        }
    }

    private void handleMobileDone(WorkerSession session, long chunkId, long leaseId,
                                  long hashesDone, long durationMs) {
        boolean valid;
        Long size = null;
        synchronized (lock) {
            valid = tracker.validateAndComplete(chunkId, leaseId, session);
            if (valid) {
                valid = queue.markDone(chunkId);
                size = chunkSizes.remove(chunkId);
                if (valid && size != null) {
                    completedCandidates.addAndGet(size);
                }
            }
        }
        if (!valid) {
            System.out.println("[coordinator] Ignoring stale/expired mobile DONE for chunk " + chunkId
                    + " lease " + leaseId + " from " + session.getWorkerId());
            return;
        }
        long reported = hashesDone > 0 ? hashesDone : (size != null ? size : 0L);
        session.recordDone(reported, durationMs);
        checkExhausted();
    }

    private void handleMobileFound(WorkerSession session, long chunkId, long leaseId,
                                   String candidate, long hashesDone) {
        boolean active;
        synchronized (lock) {
            active = !session.isDead() && tracker.isActive(chunkId, leaseId, session);
        }
        if (!active) {
            System.out.println("[coordinator] Ignoring stale mobile FOUND for chunk " + chunkId
                    + " lease " + leaseId + " from " + session.getWorkerId());
            return;
        }
        boolean matches = candidate.length() == length
                && KeyspaceConverter.sha256Hex(candidate).equalsIgnoreCase(targetHash);
        if (!matches) {
            System.err.println("[coordinator] Rejected mobile FOUND from " + session.getWorkerId()
                    + ": plaintext does not hash to target.");
            return;
        }
        if (hashesDone > 0) {
            session.recordHeartbeat(session.getHashesFromDone() + hashesDone);
        }
        if (!jobCompleted.compareAndSet(false, true)) {
            return;
        }
        result = buildResult(true, candidate, session.getWorkerId(), chunkId, leaseId, false);
        jobStatus = "FOUND";
        System.out.println("[coordinator] FOUND \"" + candidate + "\" by " + session.getWorkerId()
                + " (chunk " + chunkId + ", lease " + leaseId + ")");
        broadcast(new Message.Abort(candidate), null);
        jobFinished.countDown();
    }

    // ---------------------------------------------------------------- CLI

    private static void printUsage() {
        System.out.println("Usage: java -cp out coordinator.CoordinatorServer "
                + "<targetHash> [length] [port] [chunkSize] [charset] [dashboardPort]");
        System.out.println("  targetHash SHA-256 hex digest to crack (required)");
        System.out.println("  length     Plaintext length          (default: " + DEFAULT_LENGTH + ")");
        System.out.println("  port       TCP port, all interfaces  (default: " + DEFAULT_PORT + ")");
        System.out.println("  chunkSize  Candidates per chunk      (default: " + DEFAULT_CHUNK_SIZE + ")");
        System.out.println("  charset    Candidate alphabet        (default: " + DEFAULT_CHARSET + ")");
        System.out.println("  dashboardPort HTTP dashboard port, -1 disables (default: " + DEFAULT_DASHBOARD_PORT + ")");
    }

    public static void main(String[] args) {
        if (args.length == 0 || "-h".equals(args[0]) || "--help".equals(args[0])) {
            printUsage();
            return;
        }
        CoordinatorServer coordinator;
        try {
            String hash = args[0];
            int length = args.length >= 2 ? Integer.parseInt(args[1]) : DEFAULT_LENGTH;
            int port = args.length >= 3 ? Integer.parseInt(args[2]) : DEFAULT_PORT;
            long chunk = args.length >= 4 ? Long.parseLong(args[3]) : DEFAULT_CHUNK_SIZE;
            String charset = args.length >= 5 ? args[4] : DEFAULT_CHARSET;
            coordinator = new CoordinatorServer(null, port, hash, length, charset, chunk);
            int dashboardPort = args.length >= 6 ? Integer.parseInt(args[5]) : DEFAULT_DASHBOARD_PORT;
            if (dashboardPort >= 0) {
                coordinator.enableDashboard(dashboardPort);
            }
        } catch (IllegalArgumentException | ArithmeticException e) {
            System.err.println("Invalid arguments: " + e.getMessage());
            printUsage();
            System.exit(1);
            return;
        }

        Runtime.getRuntime().addShutdownHook(new Thread(coordinator::stop, "coordinator-shutdown-hook"));
        try {
            coordinator.start();
            System.out.println("[coordinator] Listening on port " + coordinator.port());
            System.out.println("[coordinator] Target hash : " + coordinator.targetHash());
            System.out.println("[coordinator] Keyspace    : " + coordinator.totalKeyspace() + " candidates");
            System.out.println("[coordinator] Chunk size  : " + coordinator.chunkSize());
            if (coordinator.dashboardPort() >= 0) {
                System.out.println("[coordinator] Live Dashboard: http://localhost:" + coordinator.dashboardPort());
                System.out.println("[coordinator] Mobile Worker : http://localhost:" + coordinator.dashboardPort() + "/mobile");
            }
            JobResult r = coordinator.awaitCompletion();
            printSummary(r);
            if (coordinator.dashboardPort() >= 0) {
                // Give open browser tabs time to fetch the final snapshot and stop polling.
                Thread.sleep(3_000L);
            }
        } catch (IOException e) {
            System.err.println("Coordinator failed to start: " + e.getMessage());
            System.exit(1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            coordinator.close();
        }
    }

    private static void printSummary(JobResult r) {
        double throughput = r.totalHashesComputed() > 0
                ? r.totalHashesComputed() / (Math.max(r.elapsedMillis(), 1L) / 1000.0)
                : 0.0;
        System.out.println("==================== RESULT ====================");
        if (r.found()) {
            System.out.println("FOUND     : " + r.plaintext());
            System.out.println("Winner    : " + r.winnerWorkerId() + " (chunk " + r.winnerChunkId()
                    + ", lease " + r.winnerLeaseId() + ")");
        } else {
            System.out.println("NOT_FOUND");
        }
        System.out.println("Elapsed   : " + r.elapsedMillis() + " ms");
        System.out.println("Hashes    : " + r.totalHashesComputed());
        System.out.println("Chunks    : " + r.chunksCompleted());
        System.out.printf("Throughput: %.0f H/s%n", throughput);
    }
}
