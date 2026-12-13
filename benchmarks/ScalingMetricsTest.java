package benchmarks;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Verifies exact Throughput, Speedup, and Parallel Efficiency math in
 * {@link ReportChartGenerator} as well as generated CSV and SVG chart outputs.
 */
public class ScalingMetricsTest {
    public static void main(String[] args) throws Exception {
        testFormulas();
        testDatasetAndCharts();
        System.out.println("\nALL SCALING METRICS & CHART TESTS PASSED!");
    }

    private static void testFormulas() {
        double mean = ReportChartGenerator.computeMeanMs(1000.0, 1100.0, 1200.0);
        assertClose(1100.0, mean, 1e-6, "Mean calculation mismatch");

        double hps = ReportChartGenerator.computeThroughputHps(60_466_176L, 2000.0);
        assertClose(30_233_088.0, hps, 1e-3, "Throughput H/s formula mismatch");

        double speedup2 = ReportChartGenerator.computeSpeedup(2000.0, 1050.0);
        assertClose(2000.0 / 1050.0, speedup2, 1e-6, "Speedup S_N = T1 / TN mismatch");

        double eff2 = ReportChartGenerator.computeEfficiencyPct(speedup2, 2);
        assertClose((speedup2 / 2.0) * 100.0, eff2, 1e-6, "Efficiency E_N = (S_N / N) * 100 mismatch");

        System.out.println("[PASS] Formula verification (Mean, Throughput H/s, Speedup S_N, Efficiency E_N%)");
    }

    private static void testDatasetAndCharts() throws Exception {
        Path resultsCsv = Path.of("benchmarks", "results.csv");
        Path chartsDir = Path.of("docs", "charts");

        List<ReportChartGenerator.ScalingRow> rows = ReportChartGenerator.readScalingCsv(resultsCsv);
        List<ReportChartGenerator.ScalingRow> verified = ReportChartGenerator.recalculateMetrics(rows);
        if (rows.size() < 9) {
            throw new AssertionError("Expected at least 9 benchmark rows (3 workloads x 3 node counts), got " + rows.size());
        }

        for (int i = 0; i < rows.size(); i++) {
            ReportChartGenerator.ScalingRow stored = rows.get(i);
            ReportChartGenerator.ScalingRow expected = verified.get(i);
            assertClose(expected.meanElapsedMs(), stored.meanElapsedMs(), 0.2,
                    "CSV meanElapsedMs mismatch on " + stored.workload() + " N=" + stored.nodeCount());
            assertClose(expected.throughputHps(), stored.throughputHps(), 50_000.0,
                    "CSV throughputHps mismatch on " + stored.workload() + " N=" + stored.nodeCount());
            assertClose(expected.speedup(), stored.speedup(), 0.01,
                    "CSV speedup mismatch on " + stored.workload() + " N=" + stored.nodeCount());
            assertClose(expected.efficiencyPct(), stored.efficiencyPct(), 0.2,
                    "CSV efficiencyPct mismatch on " + stored.workload() + " N=" + stored.nodeCount());
        }

        List<String> expectedCharts = List.of(
                "execution_time_vs_nodes.svg",
                "throughput_vs_nodes.svg",
                "speedup_vs_ideal.svg",
                "chunk_size_tradeoff.svg");
        for (String chart : expectedCharts) {
            Path p = chartsDir.resolve(chart);
            if (!Files.exists(p)) {
                throw new AssertionError("Missing generated chart: " + p);
            }
            String content = Files.readString(p, StandardCharsets.UTF_8);
            if (!content.startsWith("<svg ") || !content.trim().endsWith("</svg>")) {
                throw new AssertionError("Invalid SVG document: " + p);
            }
        }
        System.out.println("[PASS] Dataset mathematical consistency (" + rows.size()
                + " rows) and all 4 SVG charts verified");
    }

    private static void assertClose(double expected, double actual, double tolerance, String message) {
        if (Math.abs(expected - actual) > tolerance) {
            throw new AssertionError(message + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }
}
