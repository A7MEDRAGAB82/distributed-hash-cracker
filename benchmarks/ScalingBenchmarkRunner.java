package benchmarks;

import coordinator.CoordinatorServer;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import mobile.MobileWorker;
import protocol.DeviceType;
import worker.KeyspaceConverter;
import worker.WorkerNode;

/**
 * Local loopback dry-run benchmark runner for 1 vs 2 vs 3 (2 DESKTOP + 1 MOBILE) worker configs.
 * Writes standardized trial measurements into {@code benchmarks/results.csv}.
 *
 * <p>For single-machine dry-run testing without oversubscribing the host CPU, each simulated
 * desktop node uses {@code desktopThreads} (default 4) and the simulated mobile node uses
 * {@code mobileThreads} (default 2) with {@link DeviceType#MOBILE} adaptive chunking.
 * Replace rows in {@code benchmarks/results.csv} with {@code PHYSICAL_LAN} measurements during
 * the multi-laptop + Android Termux session and re-run {@link ReportChartGenerator}.
 */
public class ScalingBenchmarkRunner {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final long DESKTOP_CHUNK_SIZE = 1_000_000L;
    private static final long MOBILE_CHUNK_SIZE = 100_000L;
    private static final int DEFAULT_DESKTOP_THREADS = 4;
    private static final int DEFAULT_MOBILE_THREADS = 2;
    private static final int WARMUP_RUNS = 1;
    private static final int TIMED_TRIALS = 3;

    private static final String HASH_EXHAUSTION =
            "0000000000000000000000000000000000000000000000000000000000000000";
    private static final String HASH_Z9X2A =
            "4bb69746315810346f5e4262a0c4e3bc5ee6e609625c9afee2b32b9e06fbd75f";
    private static final String HASH_99999 =
            "fd5f56b40a79a385708428e7b32ab996a681080a166a2206e750eb4819186145";

    private record Workload(String id, String targetHash, int length, String expectedPlaintext) {
    }

    private record NodeConfig(int nodeCount, int desktopCount, int mobileCount,
                              String label, String workerTypes) {
    }

    private record TrialOutcome(long elapsedMs, long totalHashes, long abortLatencyMs) {
    }

    public static void main(String[] args) throws Exception {
        Path outputCsv = args.length >= 1 ? Path.of(args[0]) : Path.of("benchmarks", "results.csv");
        int desktopThreads = args.length >= 2 ? Integer.parseInt(args[1]) : DEFAULT_DESKTOP_THREADS;
        int mobileThreads = args.length >= 3 ? Integer.parseInt(args[2]) : DEFAULT_MOBILE_THREADS;
        if (desktopThreads <= 0 || mobileThreads <= 0) {
            throw new IllegalArgumentException("Thread counts must be > 0.");
        }

        List<Workload> workloads = List.of(
                new Workload("L5_EXHAUSTION", HASH_EXHAUSTION, 5, null),
                new Workload("L5_MEDIUM_Z9X2A", HASH_Z9X2A, 5, "z9x2a"),
                new Workload("L5_UPPER_99999", HASH_99999, 5, "99999"));

        List<NodeConfig> configs = List.of(
                new NodeConfig(1, 1, 0, "1 Node (Desktop)", "DESKTOP"),
                new NodeConfig(2, 2, 0, "2 Nodes (2 Desktop)", "DESKTOP+DESKTOP"),
                new NodeConfig(3, 2, 1, "3 Nodes (2 Desktop + 1 Mobile)", "DESKTOP+DESKTOP+MOBILE"));

        StringBuilder csv = new StringBuilder();
        csv.append("runMode,workload,nodeCount,configLabel,workerTypes,hardwareSummary,totalThreads,")
                .append("desktopChunkSize,mobileChunkSize,trial1Ms,trial2Ms,trial3Ms,meanElapsedMs,")
                .append("totalHashes,throughputHps,speedup,efficiencyPct,abortLatencyMs\n");

        System.out.println("=== Scaling Dry-Run Benchmark (L=5, chunkSize=" + DESKTOP_CHUNK_SIZE
                + ", desktopThreads=" + desktopThreads + ", mobileThreads=" + mobileThreads + ") ===");

        for (Workload workload : workloads) {
            double baselineMeanMs = 0.0;
            System.out.println("\n--- Workload: " + workload.id() + " ---");

            for (NodeConfig cfg : configs) {
                for (int w = 0; w < WARMUP_RUNS; w++) {
                    runSingleTrial(workload, cfg, desktopThreads, mobileThreads);
                }

                long[] trialMs = new long[TIMED_TRIALS];
                long sumHashes = 0L;
                long maxAbortMs = 0L;
                for (int t = 0; t < TIMED_TRIALS; t++) {
                    TrialOutcome outcome = runSingleTrial(workload, cfg, desktopThreads, mobileThreads);
                    trialMs[t] = outcome.elapsedMs();
                    sumHashes += outcome.totalHashes();
                    maxAbortMs = Math.max(maxAbortMs, outcome.abortLatencyMs());
                }

                double meanMs = (trialMs[0] + trialMs[1] + trialMs[2]) / (double) TIMED_TRIALS;
                long meanHashes = Math.round(sumHashes / (double) TIMED_TRIALS);
                if (cfg.nodeCount() == 1) {
                    baselineMeanMs = meanMs;
                }

                double throughputHps = meanHashes / (meanMs / 1000.0);
                double speedup = baselineMeanMs / meanMs;
                double efficiencyPct = (speedup / cfg.nodeCount()) * 100.0;
                int totalThreads = cfg.desktopCount() * desktopThreads + cfg.mobileCount() * mobileThreads;
                long mobileChunk = cfg.mobileCount() > 0 ? MOBILE_CHUNK_SIZE : 0L;
                String hwSummary = buildHardwareSummary(cfg, desktopThreads, mobileThreads);

                System.out.printf(Locale.ROOT,
                        "  %-30s | trials=[%d, %d, %d] ms | mean=%.1f ms | %,.0f H/s | S=%.2fx | E=%.1f%% | abort=%d ms%n",
                        cfg.label(), trialMs[0], trialMs[1], trialMs[2], meanMs,
                        throughputHps, speedup, efficiencyPct, maxAbortMs);

                csv.append(String.format(Locale.ROOT,
                        "DRY_RUN,%s,%d,%s,%s,%s,%d,%d,%d,%d,%d,%d,%.1f,%d,%.0f,%.3f,%.2f,%d%n",
                        workload.id(),
                        cfg.nodeCount(),
                        cfg.label(),
                        cfg.workerTypes(),
                        hwSummary,
                        totalThreads,
                        DESKTOP_CHUNK_SIZE,
                        mobileChunk,
                        trialMs[0],
                        trialMs[1],
                        trialMs[2],
                        meanMs,
                        meanHashes,
                        throughputHps,
                        speedup,
                        efficiencyPct,
                        maxAbortMs));
            }
        }

        if (outputCsv.getParent() != null) {
            Files.createDirectories(outputCsv.getParent());
        }
        Files.writeString(outputCsv, csv.toString(), StandardCharsets.UTF_8);
        System.out.println("\nWrote benchmark dataset to: " + outputCsv.toAbsolutePath());
    }

    private static TrialOutcome runSingleTrial(Workload workload, NodeConfig cfg,
                                               int desktopThreads, int mobileThreads) throws Exception {
        try (CoordinatorServer coordinator = new CoordinatorServer(
                LOOPBACK, 0, workload.targetHash(), workload.length(), CHARSET, DESKTOP_CHUNK_SIZE)) {
            coordinator.start();

            List<Thread> workerThreads = new ArrayList<>();
            AtomicReference<Throwable> workerError = new AtomicReference<>();

            long startNanos = System.nanoTime();

            for (int i = 1; i <= cfg.desktopCount(); i++) {
                String id = "bench-desktop-" + i;
                WorkerNode desktop = new WorkerNode(
                        "127.0.0.1", coordinator.port(), id, desktopThreads, DeviceType.DESKTOP);
                workerThreads.add(startThread(desktop::run, workerError, "bench-thread-" + id));
            }

            for (int i = 1; i <= cfg.mobileCount(); i++) {
                String id = "bench-mobile-" + i;
                MobileWorker mobile = new MobileWorker(
                        "127.0.0.1", coordinator.port(), id, mobileThreads);
                workerThreads.add(startThread(mobile::run, workerError, "bench-thread-" + id));
            }

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(60, TimeUnit.SECONDS);
            long doneNanos = System.nanoTime();

            for (Thread thread : workerThreads) {
                thread.join(5_000L);
                if (thread.isAlive()) {
                    throw new IllegalStateException("Worker thread did not exit cleanly: " + thread.getName());
                }
            }
            long allStoppedNanos = System.nanoTime();

            if (workerError.get() != null) {
                throw new IllegalStateException("Worker failed during benchmark", workerError.get());
            }
            if (result == null) {
                throw new IllegalStateException("Coordinator timed out on workload " + workload.id());
            }
            if (workload.expectedPlaintext() == null) {
                if (result.found()) {
                    throw new IllegalStateException("Expected NOT_FOUND for " + workload.id());
                }
            } else if (!result.found() || !workload.expectedPlaintext().equals(result.plaintext())) {
                throw new IllegalStateException("Expected FOUND=" + workload.expectedPlaintext()
                        + ", got found=" + result.found() + ", plaintext=" + result.plaintext());
            }

            long elapsedMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(doneNanos - startNanos));
            long abortLatencyMs = result.found()
                    ? TimeUnit.NANOSECONDS.toMillis(allStoppedNanos - doneNanos)
                    : 0L;
            return new TrialOutcome(elapsedMs, result.totalHashesComputed(), abortLatencyMs);
        }
    }

    private static String buildHardwareSummary(NodeConfig cfg, int desktopThreads, int mobileThreads) {
        if (cfg.mobileCount() == 0) {
            return String.format(Locale.ROOT, "Local Dry-Run (%dx %dT Desktop on Ryzen 7 7435HS)",
                    cfg.desktopCount(), desktopThreads);
        }
        return String.format(Locale.ROOT, "Local Dry-Run (%dx %dT Desktop + %dx %dT Mobile on Ryzen 7 7435HS)",
                cfg.desktopCount(), desktopThreads, cfg.mobileCount(), mobileThreads);
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws IOException;
    }

    private static Thread startThread(ThrowingRunnable action, AtomicReference<Throwable> error, String name) {
        Thread thread = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable t) {
                error.compareAndSet(null, t);
            }
        }, name);
        thread.start();
        return thread;
    }
}
