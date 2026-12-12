package worker;

import coordinator.CoordinatorServer;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import protocol.DeviceType;

public class ChunkSizeBenchmark {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final int LENGTH = 5;
    private static final long TOTAL_KEYSPACE = KeyspaceConverter.totalKeyspace(LENGTH, CHARSET);
    private static final String ZERO_HASH = "0".repeat(64);
    private static final int NUM_WORKERS = 2;
    private static final int WARMUP_RUNS = 1;
    private static final int MEASURED_RUNS = 3;
    private static final long AWAIT_SECONDS = 120L;

    private static final long[] CHUNK_SIZES = {
            10_000L,
            50_000L,
            250_000L,
            1_000_000L,
            5_000_000L,
            10_000_000L
    };

    private record TrialResult(int chunksCompleted, double elapsedMs) {
    }

    private record BenchmarkRow(
            long chunkSize,
            int chunksCompleted,
            double avgElapsedMs,
            double throughputHashesPerSec,
            double avgChunkMs,
            long avgLostHashesOnDrop) {
    }

    public static void main(String[] args) throws Exception {
        int availableCores = Runtime.getRuntime().availableProcessors();
        int threadsPerWorker = args.length >= 1
                ? Integer.parseInt(args[0])
                : Math.max(1, availableCores / NUM_WORKERS);

        System.out.println("=== Chunk Size Trade-off Benchmark (Loopback TCP) ===");
        System.out.println("Workload          : Full L=" + LENGTH + " NOT_FOUND (" + TOTAL_KEYSPACE + " candidates)");
        System.out.println("Topology          : 1 CoordinatorServer + " + NUM_WORKERS + " WorkerNodes on 127.0.0.1");
        System.out.println("Threads           : " + threadsPerWorker + " per worker ("
                + (threadsPerWorker * NUM_WORKERS) + " total, " + availableCores + " logical cores available)");
        System.out.println("Warm-up / Trials  : " + WARMUP_RUNS + " warm-up, " + MEASURED_RUNS + " measured per size");
        System.out.println();

        for (int w = 0; w < WARMUP_RUNS; w++) {
            System.out.println("[warmup] Running warm-up pass (chunkSize=1000000)...");
            runTrial(1_000_000L, threadsPerWorker);
        }

        List<BenchmarkRow> rows = new ArrayList<>();
        for (long chunkSize : CHUNK_SIZES) {
            double totalElapsedMs = 0.0;
            int chunks = 0;

            for (int run = 1; run <= MEASURED_RUNS; run++) {
                TrialResult trial = runTrial(chunkSize, threadsPerWorker);
                chunks = trial.chunksCompleted();
                totalElapsedMs += trial.elapsedMs();
            }

            double avgElapsedMs = totalElapsedMs / MEASURED_RUNS;
            double throughput = TOTAL_KEYSPACE / (avgElapsedMs / 1000.0);
            double avgChunkMs = (avgElapsedMs * NUM_WORKERS) / chunks;
            long avgLostHashes = chunkSize / 2L;

            rows.add(new BenchmarkRow(chunkSize, chunks, avgElapsedMs, throughput, avgChunkMs, avgLostHashes));
        }

        printSummaryTable(rows);
    }

    private static TrialResult runTrial(long chunkSize, int threadsPerWorker) throws Exception {
        try (CoordinatorServer coordinator = new CoordinatorServer(
                LOOPBACK, 0, ZERO_HASH, LENGTH, CHARSET, chunkSize)) {
            coordinator.start();
            int port = coordinator.port();

            Thread[] workerThreads = new Thread[NUM_WORKERS];
            Throwable[] workerErrors = new Throwable[NUM_WORKERS];

            long startNanos = System.nanoTime();
            for (int i = 0; i < NUM_WORKERS; i++) {
                int workerIndex = i;
                String workerId = "bench-w" + (i + 1);
                WorkerNode worker = new WorkerNode("127.0.0.1", port, workerId, threadsPerWorker, DeviceType.DESKTOP);
                workerThreads[i] = new Thread(() -> {
                    try {
                        worker.run();
                    } catch (Throwable t) {
                        workerErrors[workerIndex] = t;
                    }
                }, "bench-thread-" + workerId);
                workerThreads[i].start();
            }

            CoordinatorServer.JobResult result = coordinator.awaitCompletion(AWAIT_SECONDS, TimeUnit.SECONDS);
            long elapsedNanos = System.nanoTime() - startNanos;

            for (int i = 0; i < NUM_WORKERS; i++) {
                workerThreads[i].join(10_000L);
                if (workerThreads[i].isAlive()) {
                    throw new IllegalStateException("Worker thread " + (i + 1) + " did not terminate cleanly.");
                }
                if (workerErrors[i] != null) {
                    throw new IllegalStateException("Worker " + (i + 1) + " failed during benchmark.", workerErrors[i]);
                }
            }

            if (result == null) {
                throw new IllegalStateException("Benchmark timed out for chunkSize=" + chunkSize);
            }
            if (result.found()) {
                throw new IllegalStateException("Unexpected FOUND for ZERO_HASH.");
            }
            if (result.totalHashesComputed() != TOTAL_KEYSPACE) {
                throw new IllegalStateException("Expected " + TOTAL_KEYSPACE + " hashes, got "
                        + result.totalHashesComputed());
            }

            double elapsedMs = elapsedNanos / 1_000_000.0;
            return new TrialResult(result.chunksCompleted(), elapsedMs);
        }
    }

    private static void printSummaryTable(List<BenchmarkRow> rows) {
        System.out.println();
        System.out.println("========================================== BENCHMARK SUMMARY ==========================================");
        System.out.printf(Locale.US, "%-12s | %-7s | %-13s | %-16s | %-14s | %-18s%n",
                "Chunk Size", "Chunks", "Elapsed (ms)", "Throughput (H/s)", "Avg Chunk (ms)", "Avg Lost Work");
        System.out.println("-------------------------------------------------------------------------------------------------------");
        for (BenchmarkRow row : rows) {
            System.out.printf(Locale.US, "%,12d | %7d | %13.1f | %,16.0f | %14.2f | %,11d hashes%n",
                    row.chunkSize(),
                    row.chunksCompleted(),
                    row.avgElapsedMs(),
                    row.throughputHashesPerSec(),
                    row.avgChunkMs(),
                    row.avgLostHashesOnDrop());
        }
        System.out.println("=======================================================================================================");
    }
}
