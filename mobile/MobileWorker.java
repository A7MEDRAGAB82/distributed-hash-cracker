package mobile;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import protocol.DeviceType;
import worker.WorkerNode;

public class MobileWorker {
    public static final int DEFAULT_PORT = WorkerNode.DEFAULT_PORT;
    public static final int MIN_DEFAULT_THREADS = 1;
    public static final int MAX_DEFAULT_THREADS = 4;

    private final String host;
    private final int port;
    private final WorkerNode workerNode;

    public MobileWorker(String host, int port, String workerId) {
        this(host, port, workerId, computeSafeThreadCount(), WorkerNode.DEFAULT_HEARTBEAT_INTERVAL_MS);
    }

    public MobileWorker(String host, int port, String workerId, int numThreads) {
        this(host, port, workerId, numThreads, WorkerNode.DEFAULT_HEARTBEAT_INTERVAL_MS);
    }

    public MobileWorker(String host, int port, String workerId, int numThreads, long heartbeatIntervalMs) {
        this.host = host;
        this.port = port;
        this.workerNode = new WorkerNode(
                host,
                port,
                workerId,
                numThreads,
                DeviceType.MOBILE,
                heartbeatIntervalMs);
    }

    public static int computeSafeThreadCount() {
        return computeSafeThreadCount(Runtime.getRuntime().availableProcessors());
    }

    public static int computeSafeThreadCount(int availableProcessors) {
        int halfCores = availableProcessors / 2;
        return Math.max(MIN_DEFAULT_THREADS, Math.min(MAX_DEFAULT_THREADS, halfCores));
    }

    public static String defaultMobileWorkerId() {
        try {
            String hostName = InetAddress.getLocalHost().getHostName();
            String cleaned = hostName.replace("|", "_").replace("\r", "").replace("\n", "").trim();
            if (!cleaned.isEmpty()) {
                return "mobile-" + cleaned;
            }
        } catch (UnknownHostException ignored) {
            // Fallback below if local hostname is unavailable on Android/Termux.
        }
        return "mobile-device";
    }

    public void run() throws IOException {
        System.out.println("[mobile] Starting mobile worker:");
        System.out.println("[mobile]   Coordinator : " + host + ":" + port);
        System.out.println("[mobile]   Worker ID   : " + workerNode.getWorkerId());
        System.out.println("[mobile]   Device Type : " + workerNode.getDeviceType());
        System.out.println("[mobile]   Threads     : " + workerNode.getNumThreads()
                + " (detected cores: " + Runtime.getRuntime().availableProcessors() + ")");
        workerNode.run();
    }

    public void requestStop() {
        workerNode.requestStop();
    }

    public WorkerNode getWorkerNode() {
        return workerNode;
    }

    public String getWorkerId() {
        return workerNode.getWorkerId();
    }

    public int getNumThreads() {
        return workerNode.getNumThreads();
    }

    public DeviceType getDeviceType() {
        return workerNode.getDeviceType();
    }

    public long getTotalHashesComputed() {
        return workerNode.getTotalHashesComputed();
    }

    public int getChunksCompleted() {
        return workerNode.getChunksCompleted();
    }

    public String getFoundPlaintext() {
        return workerNode.getFoundPlaintext();
    }

    public String getAbortedPlaintext() {
        return workerNode.getAbortedPlaintext();
    }

    public boolean isAborted() {
        return workerNode.isAborted();
    }

    public boolean isDisconnected() {
        return workerNode.isDisconnected();
    }

    private static int parsePort(String rawPort) {
        try {
            return Integer.parseInt(rawPort);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Port must be a valid integer: " + rawPort);
        }
    }

    private static int parseThreads(String rawThreads) {
        if ("auto".equalsIgnoreCase(rawThreads)) {
            return computeSafeThreadCount();
        }
        try {
            return Integer.parseInt(rawThreads);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Threads must be 'auto' or a positive integer: " + rawThreads);
        }
    }

    private static void printUsage() {
        System.out.println("Usage: java -cp out mobile.MobileWorker <coordinatorIp> [port=5000] "
                + "[workerId=mobile-<hostname>] [threads=auto]");
        System.out.println("  coordinatorIp  Coordinator LAN IP or hostname (required)");
        System.out.println("  port           Coordinator TCP port           (default: " + DEFAULT_PORT + ")");
        System.out.println("  workerId       Unique mobile worker ID        (default: mobile-<hostname>, or 'auto')");
        System.out.println("  threads        Worker thread count or 'auto'  (default: auto -> clamp(cores/2, 1..4))");
    }

    public static void main(String[] args) {
        if (args.length == 1 && ("-h".equals(args[0]) || "--help".equals(args[0]))) {
            printUsage();
            return;
        }
        if (args.length == 0 || args.length > 4) {
            System.err.println("Invalid arguments: expected 1 to 4 arguments.");
            printUsage();
            System.exit(1);
        }

        try {
            String host = args[0];
            int port = args.length >= 2 ? parsePort(args[1]) : DEFAULT_PORT;
            String workerId = (args.length >= 3 && !args[2].isBlank() && !"auto".equalsIgnoreCase(args[2]))
                    ? args[2]
                    : defaultMobileWorkerId();
            int threads = args.length >= 4 ? parseThreads(args[3]) : computeSafeThreadCount();

            MobileWorker mobileWorker = new MobileWorker(host, port, workerId, threads);
            Runtime.getRuntime().addShutdownHook(
                    new Thread(mobileWorker::requestStop, "mobile-worker-shutdown-hook"));
            mobileWorker.run();
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid arguments: " + e.getMessage());
            printUsage();
            System.exit(1);
        } catch (IOException e) {
            System.err.println("Mobile worker failed to connect to coordinator: " + e.getMessage());
            System.exit(1);
        }
    }
}
