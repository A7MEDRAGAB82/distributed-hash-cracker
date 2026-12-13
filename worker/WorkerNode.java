package worker;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import network.HeartbeatSender;
import network.TcpClient;
import protocol.ChunkTask;
import protocol.DeviceType;
import protocol.Message;

public class WorkerNode {
    public static final String DEFAULT_HOST = "127.0.0.1";
    public static final int DEFAULT_PORT = 5000;
    public static final long DEFAULT_HEARTBEAT_INTERVAL_MS = HeartbeatSender.DEFAULT_INTERVAL_MS;
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5L;

    private final String host;
    private final int port;
    private final String workerId;
    private final int numThreads;
    private final DeviceType deviceType;
    private final long heartbeatIntervalMs;

    private final ParallelCracker cracker = new ParallelCracker();
    private final AtomicBoolean stopFlag = new AtomicBoolean(false);
    private final AtomicBoolean aborted = new AtomicBoolean(false);
    private final AtomicBoolean disconnected = new AtomicBoolean(false);
    private final AtomicBoolean closing = new AtomicBoolean(false);
    private final LongAdder totalHashesComputed = new LongAdder();
    private final BlockingQueue<Optional<Message>> incomingMessages = new LinkedBlockingQueue<>();

    private volatile TcpClient activeClient;
    private volatile String foundPlaintext;
    private volatile String abortedPlaintext;
    private volatile long abortReceivedNanos;
    private volatile int chunksCompleted;

    public WorkerNode(String host, int port, String workerId, int numThreads) {
        this(host, port, workerId, numThreads, DeviceType.DESKTOP, DEFAULT_HEARTBEAT_INTERVAL_MS);
    }

    public WorkerNode(String host, int port, String workerId, int numThreads, DeviceType deviceType) {
        this(host, port, workerId, numThreads, deviceType, DEFAULT_HEARTBEAT_INTERVAL_MS);
    }

    public WorkerNode(String host, int port, String workerId, int numThreads,
                      DeviceType deviceType, long heartbeatIntervalMs) {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Coordinator host must not be blank.");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Coordinator port must be between 1 and 65535: " + port);
        }
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("Worker ID must not be blank.");
        }
        if (workerId.contains("|") || workerId.indexOf('\r') >= 0 || workerId.indexOf('\n') >= 0) {
            throw new IllegalArgumentException("Worker ID must not contain '|', CR, or LF.");
        }
        if (numThreads <= 0) {
            throw new IllegalArgumentException("Thread count must be greater than 0: " + numThreads);
        }
        if (heartbeatIntervalMs <= 0L) {
            throw new IllegalArgumentException("Heartbeat interval must be greater than 0: " + heartbeatIntervalMs);
        }
        this.host = host;
        this.port = port;
        this.workerId = workerId;
        this.numThreads = numThreads;
        this.deviceType = Objects.requireNonNull(deviceType, "deviceType");
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public void run() throws IOException {
        ExecutorService crackerPool = Executors.newFixedThreadPool(numThreads, createCrackerThreadFactory());
        TcpClient client = null;
        HeartbeatSender heartbeatSender = null;
        Thread readerThread = null;

        try {
            client = new TcpClient(host, port);
            activeClient = client;

            TcpClient connectedClient = client;
            readerThread = new Thread(
                    () -> readIncomingMessages(connectedClient),
                    "worker-reader-" + workerId);
            readerThread.start();

            client.send(new Message.Register(workerId, numThreads, deviceType));
            System.out.println("[" + workerId + "] Registered with coordinator at "
                    + host + ":" + port + " (" + numThreads + " threads, " + deviceType + ")");

            heartbeatSender = new HeartbeatSender(
                    client, workerId, totalHashesComputed::sum, heartbeatIntervalMs);
            heartbeatSender.start();

            runWorkLoop(client, crackerPool);
        } finally {
            closing.set(true);
            stopFlag.set(true);
            activeClient = null;
            closeQuietly(client);
            if (heartbeatSender != null) {
                heartbeatSender.close();
            }
            joinQuietly(readerThread);
            shutdownExecutorCleanly(crackerPool);
            if (abortReceivedNanos > 0L) {
                long stopMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - abortReceivedNanos);
                System.out.println("[" + workerId + "] Stopped cleanly after ABORT in " + stopMs
                        + " ms (totalHashes=" + totalHashesComputed.sum()
                        + ", chunksCompleted=" + chunksCompleted + ").");
            }
        }
    }

    private void runWorkLoop(TcpClient client, ExecutorService crackerPool) {
        try {
            while (!stopFlag.get() && !aborted.get() && !disconnected.get()) {
                client.send(new Message.GetChunk(workerId));

                Message message = waitForNextMessage();
                if (message == null || aborted.get() || disconnected.get()) {
                    break;
                }

                if (message instanceof Message.Chunk chunkMessage) {
                    if (!processChunk(client, chunkMessage.task(), crackerPool)) {
                        break;
                    }
                } else if (message instanceof Message.NoMoreWork) {
                    System.out.println("[" + workerId + "] Received NO_MORE_WORK. Exiting cleanly.");
                    break;
                } else if (message instanceof Message.Abort abortMessage) {
                    System.out.println("[" + workerId + "] Received ABORT (plaintext="
                            + abortMessage.plaintext() + "). Exiting cleanly.");
                    break;
                } else {
                    System.err.println("[" + workerId + "] Unexpected message from coordinator: " + message.type());
                    break;
                }
            }
        } catch (IOException e) {
            if (!closing.get() && !aborted.get()) {
                disconnected.set(true);
                stopFlag.set(true);
                System.err.println("[" + workerId + "] Connection to coordinator lost: " + e.getMessage());
            }
        }
    }

    private boolean processChunk(TcpClient client, ChunkTask task, ExecutorService crackerPool) throws IOException {
        long hashesBeforeChunk = totalHashesComputed.sum();

        Optional<String> match = cracker.crack(
                task.start(),
                task.end(),
                task.targetHash(),
                task.length(),
                task.charset(),
                numThreads,
                stopFlag,
                totalHashesComputed,
                crackerPool);

        if (aborted.get()) {
            System.out.println("[" + workerId + "] Stopped mid-chunk due to ABORT (plaintext="
                    + abortedPlaintext + ").");
            return false;
        }
        if (disconnected.get()) {
            return false;
        }

        if (match.isPresent()) {
            foundPlaintext = match.get();
            client.send(new Message.Found(workerId, task.chunkId(), task.leaseId(), foundPlaintext));
            System.out.println("[" + workerId + "] FOUND match \"" + foundPlaintext
                    + "\" in chunk " + task.chunkId() + " (lease " + task.leaseId() + ").");
            return false;
        }

        long chunkHashes = totalHashesComputed.sum() - hashesBeforeChunk;
        chunksCompleted++;
        client.send(new Message.Done(workerId, task.chunkId(), task.leaseId(), chunkHashes));
        return true;
    }

    private void readIncomingMessages(TcpClient client) {
        try {
            while (!closing.get()) {
                Message message = client.receive();
                if (message == null) {
                    if (!closing.get()) {
                        disconnected.set(true);
                        stopFlag.set(true);
                        incomingMessages.offer(Optional.empty());
                    }
                    break;
                }

                if (message instanceof Message.Abort abortMessage) {
                    // Flip stopFlag right on the reader thread so active cracking stops immediately.
                    abortReceivedNanos = System.nanoTime();
                    abortedPlaintext = abortMessage.plaintext();
                    aborted.set(true);
                    stopFlag.set(true);
                    incomingMessages.offer(Optional.of(abortMessage));
                    break;
                }

                incomingMessages.offer(Optional.of(message));
            }
        } catch (IOException e) {
            if (!closing.get()) {
                disconnected.set(true);
                stopFlag.set(true);
                incomingMessages.offer(Optional.empty());
            }
        }
    }

    private Message waitForNextMessage() {
        try {
            Optional<Message> next = incomingMessages.take();
            return next.orElse(null);
        } catch (InterruptedException e) {
            stopFlag.set(true);
            Thread.currentThread().interrupt();
            return null;
        }
    }

    public void requestStop() {
        closing.set(true);
        aborted.set(true);
        stopFlag.set(true);
        incomingMessages.offer(Optional.empty());
        closeQuietly(activeClient);
    }

    public String getWorkerId() {
        return workerId;
    }

    public int getNumThreads() {
        return numThreads;
    }

    public DeviceType getDeviceType() {
        return deviceType;
    }

    public long getTotalHashesComputed() {
        return totalHashesComputed.sum();
    }

    public LongAdder getHashesComputedCounter() {
        return totalHashesComputed;
    }

    public int getChunksCompleted() {
        return chunksCompleted;
    }

    public String getFoundPlaintext() {
        return foundPlaintext;
    }

    public String getAbortedPlaintext() {
        return abortedPlaintext;
    }

    public boolean isAborted() {
        return aborted.get();
    }

    public boolean isDisconnected() {
        return disconnected.get();
    }

    private ThreadFactory createCrackerThreadFactory() {
        AtomicInteger threadNumber = new AtomicInteger(1);
        return runnable -> {
            Thread thread = new Thread(runnable, "cracker-worker-" + workerId + "-" + threadNumber.getAndIncrement());
            thread.setDaemon(false);
            return thread;
        };
    }

    private static void closeQuietly(TcpClient client) {
        if (client == null) {
            return;
        }
        try {
            client.close();
        } catch (IOException ignored) {
            // Closing during teardown may fail if the peer already closed the socket.
        }
    }

    private static void joinQuietly(Thread thread) {
        if (thread == null) {
            return;
        }
        try {
            thread.join(TimeUnit.SECONDS.toMillis(SHUTDOWN_TIMEOUT_SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void shutdownExecutorCleanly(ExecutorService executor) {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                System.err.println("Warning: worker thread pool did not terminate within timeout.");
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static String defaultWorkerName() {
        try {
            String hostName = InetAddress.getLocalHost().getHostName();
            String cleaned = hostName.replace("|", "_").replace("\r", "").replace("\n", "").trim();
            if (!cleaned.isEmpty()) {
                return "worker-" + cleaned;
            }
        } catch (UnknownHostException ignored) {
            // Fallback below if local hostname is unavailable.
        }
        return "worker-node";
    }

    private static void printUsage() {
        System.out.println("Usage: java -cp out worker.WorkerNode [host] [port] [workerName] [threads] [deviceType]");
        System.out.println("  host       Coordinator IP/hostname (default: " + DEFAULT_HOST + ")");
        System.out.println("  port       Coordinator TCP port    (default: " + DEFAULT_PORT + ")");
        System.out.println("  workerName Unique worker ID        (default: worker-<hostname>)");
        System.out.println("  threads    Worker thread count     (default: available CPU cores)");
        System.out.println("  deviceType DESKTOP or MOBILE       (default: DESKTOP)");
    }

    public static void main(String[] args) {
        if (args.length == 1 && ("-h".equals(args[0]) || "--help".equals(args[0]))) {
            printUsage();
            return;
        }

        try {
            String host = args.length >= 1 ? args[0] : DEFAULT_HOST;
            int port = args.length >= 2 ? Integer.parseInt(args[1]) : DEFAULT_PORT;
            String workerName = args.length >= 3 ? args[2] : defaultWorkerName();
            int threads = args.length >= 4
                    ? Integer.parseInt(args[3])
                    : Runtime.getRuntime().availableProcessors();
            DeviceType deviceType = args.length >= 5
                    ? DeviceType.valueOf(args[4].toUpperCase(Locale.ROOT))
                    : DeviceType.DESKTOP;

            WorkerNode worker = new WorkerNode(host, port, workerName, threads, deviceType);
            Runtime.getRuntime().addShutdownHook(new Thread(worker::requestStop, "worker-shutdown-hook"));
            worker.run();
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid arguments: " + e.getMessage());
            printUsage();
            System.exit(1);
        } catch (IOException e) {
            System.err.println("Worker failed to connect to coordinator: " + e.getMessage());
            System.exit(1);
        }
    }
}
