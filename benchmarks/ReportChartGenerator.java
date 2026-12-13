package benchmarks;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Reads {@code benchmarks/results.csv} and {@code benchmarks/chunk_results.csv},
 * verifies/calculates Throughput, Speedup, and Parallel Efficiency, and generates
 * 4 publication-ready SVG charts into {@code docs/charts/}.
 */
public class ReportChartGenerator {
    private static final int SVG_WIDTH = 840;
    private static final int SVG_HEIGHT = 480;
    private static final String FONT = "Segoe UI, Arial, Helvetica, sans-serif";

    public record ScalingRow(
            String runMode,
            String workload,
            int nodeCount,
            String configLabel,
            String workerTypes,
            String hardwareSummary,
            int totalThreads,
            long desktopChunkSize,
            long mobileChunkSize,
            double trial1Ms,
            double trial2Ms,
            double trial3Ms,
            double meanElapsedMs,
            long totalHashes,
            double throughputHps,
            double speedup,
            double efficiencyPct,
            double abortLatencyMs) {
    }

    public record ChunkRow(
            long chunkSize,
            int chunks,
            double elapsedMs,
            double throughputHps,
            double avgChunkMs,
            long avgLostHashes,
            String note) {
    }

    public static double computeMeanMs(double t1, double t2, double t3) {
        return (t1 + t2 + t3) / 3.0;
    }

    public static double computeThroughputHps(long totalHashes, double elapsedMs) {
        if (elapsedMs <= 0.0) {
            throw new IllegalArgumentException("Elapsed time must be > 0 ms: " + elapsedMs);
        }
        return totalHashes / (elapsedMs / 1000.0);
    }

    public static double computeSpeedup(double baselineMs, double measuredMs) {
        if (baselineMs <= 0.0 || measuredMs <= 0.0) {
            throw new IllegalArgumentException("Timings must be > 0 ms.");
        }
        return baselineMs / measuredMs;
    }

    public static double computeEfficiencyPct(double speedup, int nodeCount) {
        if (nodeCount <= 0) {
            throw new IllegalArgumentException("Node count must be > 0: " + nodeCount);
        }
        return (speedup / nodeCount) * 100.0;
    }

    public static void main(String[] args) throws IOException {
        Path resultsCsv = args.length >= 1 ? Path.of(args[0]) : Path.of("benchmarks", "results.csv");
        Path chunkCsv = args.length >= 2 ? Path.of(args[1]) : Path.of("benchmarks", "chunk_results.csv");
        Path chartsDir = args.length >= 3 ? Path.of(args[2]) : Path.of("docs", "charts");

        List<ScalingRow> rawRows = readScalingCsv(resultsCsv);
        List<ScalingRow> verifiedRows = recalculateMetrics(rawRows);
        List<ChunkRow> chunkRows = readChunkCsv(chunkCsv);

        writeScalingCsv(resultsCsv, verifiedRows);
        Files.createDirectories(chartsDir);

        Path timeChart = chartsDir.resolve("execution_time_vs_nodes.svg");
        Path throughputChart = chartsDir.resolve("throughput_vs_nodes.svg");
        Path speedupChart = chartsDir.resolve("speedup_vs_ideal.svg");
        Path chunkChart = chartsDir.resolve("chunk_size_tradeoff.svg");

        Files.writeString(timeChart, buildExecutionTimeSvg(verifiedRows), StandardCharsets.UTF_8);
        Files.writeString(throughputChart, buildThroughputSvg(verifiedRows), StandardCharsets.UTF_8);
        Files.writeString(speedupChart, buildSpeedupSvg(verifiedRows), StandardCharsets.UTF_8);
        Files.writeString(chunkChart, buildChunkTradeoffSvg(chunkRows), StandardCharsets.UTF_8);

        printVerifiedSummary(verifiedRows);
        System.out.println("\nGenerated 4 SVG charts in: " + chartsDir.toAbsolutePath());
        System.out.println("  - " + timeChart.getFileName());
        System.out.println("  - " + throughputChart.getFileName());
        System.out.println("  - " + speedupChart.getFileName());
        System.out.println("  - " + chunkChart.getFileName());
    }

    public static List<ScalingRow> readScalingCsv(Path csvPath) throws IOException {
        List<String> lines = Files.readAllLines(csvPath, StandardCharsets.UTF_8);
        List<ScalingRow> rows = new ArrayList<>();
        for (int i = 1; i < lines.size(); i++) {
            String line = lines.get(i).trim();
            if (line.isEmpty()) {
                continue;
            }
            String[] p = line.split(",", -1);
            if (p.length != 18) {
                throw new IllegalArgumentException("Expected 18 CSV columns on line " + (i + 1) + ", got " + p.length);
            }
            rows.add(new ScalingRow(
                    p[0].trim(),
                    p[1].trim(),
                    Integer.parseInt(p[2].trim()),
                    p[3].trim(),
                    p[4].trim(),
                    p[5].trim(),
                    Integer.parseInt(p[6].trim()),
                    Long.parseLong(p[7].trim()),
                    Long.parseLong(p[8].trim()),
                    Double.parseDouble(p[9].trim()),
                    Double.parseDouble(p[10].trim()),
                    Double.parseDouble(p[11].trim()),
                    Double.parseDouble(p[12].trim()),
                    Long.parseLong(p[13].trim()),
                    Double.parseDouble(p[14].trim()),
                    Double.parseDouble(p[15].trim()),
                    Double.parseDouble(p[16].trim()),
                    Double.parseDouble(p[17].trim())));
        }
        if (rows.isEmpty()) {
            throw new IllegalArgumentException("No data rows found in " + csvPath);
        }
        return rows;
    }

    public static List<ScalingRow> recalculateMetrics(List<ScalingRow> rows) {
        Map<String, Double> baselineByWorkload = new LinkedHashMap<>();
        for (ScalingRow row : rows) {
            if (row.nodeCount() == 1) {
                double meanMs = computeMeanMs(row.trial1Ms(), row.trial2Ms(), row.trial3Ms());
                baselineByWorkload.put(row.workload(), meanMs);
            }
        }

        List<ScalingRow> recalculated = new ArrayList<>();
        for (ScalingRow row : rows) {
            Double baselineMs = baselineByWorkload.get(row.workload());
            if (baselineMs == null) {
                throw new IllegalArgumentException("Missing 1-node baseline for workload: " + row.workload());
            }
            double meanMs = computeMeanMs(row.trial1Ms(), row.trial2Ms(), row.trial3Ms());
            double throughput = computeThroughputHps(row.totalHashes(), meanMs);
            double speedup = computeSpeedup(baselineMs, meanMs);
            double efficiency = computeEfficiencyPct(speedup, row.nodeCount());
            recalculated.add(new ScalingRow(
                    row.runMode(),
                    row.workload(),
                    row.nodeCount(),
                    row.configLabel(),
                    row.workerTypes(),
                    row.hardwareSummary(),
                    row.totalThreads(),
                    row.desktopChunkSize(),
                    row.mobileChunkSize(),
                    row.trial1Ms(),
                    row.trial2Ms(),
                    row.trial3Ms(),
                    meanMs,
                    row.totalHashes(),
                    throughput,
                    speedup,
                    efficiency,
                    row.abortLatencyMs()));
        }
        return recalculated;
    }

    public static void writeScalingCsv(Path csvPath, List<ScalingRow> rows) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("runMode,workload,nodeCount,configLabel,workerTypes,hardwareSummary,totalThreads,")
                .append("desktopChunkSize,mobileChunkSize,trial1Ms,trial2Ms,trial3Ms,meanElapsedMs,")
                .append("totalHashes,throughputHps,speedup,efficiencyPct,abortLatencyMs\n");
        for (ScalingRow r : rows) {
            sb.append(String.format(Locale.ROOT,
                    "%s,%s,%d,%s,%s,%s,%d,%d,%d,%.1f,%.1f,%.1f,%.1f,%d,%.0f,%.3f,%.2f,%.1f%n",
                    r.runMode(), r.workload(), r.nodeCount(), r.configLabel(), r.workerTypes(),
                    r.hardwareSummary(), r.totalThreads(), r.desktopChunkSize(), r.mobileChunkSize(),
                    r.trial1Ms(), r.trial2Ms(), r.trial3Ms(), r.meanElapsedMs(), r.totalHashes(),
                    r.throughputHps(), r.speedup(), r.efficiencyPct(), r.abortLatencyMs()));
        }
        Files.writeString(csvPath, sb.toString(), StandardCharsets.UTF_8);
    }

    public static List<ChunkRow> readChunkCsv(Path csvPath) throws IOException {
        List<String> lines = Files.readAllLines(csvPath, StandardCharsets.UTF_8);
        List<ChunkRow> rows = new ArrayList<>();
        for (int i = 1; i < lines.size(); i++) {
            String line = lines.get(i).trim();
            if (line.isEmpty()) {
                continue;
            }
            String[] p = line.split(",", 7);
            if (p.length != 7) {
                throw new IllegalArgumentException("Expected 7 CSV columns on line " + (i + 1) + ", got " + p.length);
            }
            rows.add(new ChunkRow(
                    Long.parseLong(p[0].trim()),
                    Integer.parseInt(p[1].trim()),
                    Double.parseDouble(p[2].trim()),
                    Double.parseDouble(p[3].trim()),
                    Double.parseDouble(p[4].trim()),
                    Long.parseLong(p[5].trim()),
                    p[6].trim()));
        }
        if (rows.isEmpty()) {
            throw new IllegalArgumentException("No data rows found in " + csvPath);
        }
        return rows;
    }

    private static void printVerifiedSummary(List<ScalingRow> rows) {
        System.out.println("=== Verified Scaling Metrics Summary ===");
        for (ScalingRow r : rows) {
            System.out.printf(Locale.ROOT,
                    "[%s] %-16s | N=%d (%-30s) | mean=%7.1f ms (%.3f s) | %,11.0f H/s | S=%.2fx | E=%5.1f%% | abort=%.0f ms%n",
                    r.runMode(), r.workload(), r.nodeCount(), r.configLabel(),
                    r.meanElapsedMs(), r.meanElapsedMs() / 1000.0,
                    r.throughputHps(), r.speedup(), r.efficiencyPct(), r.abortLatencyMs());
        }
    }

    // ------------------------------------------------------------------ Chart 1: Execution Time vs Nodes

    private static String buildExecutionTimeSvg(List<ScalingRow> rows) {
        String runMode = rows.get(0).runMode();
        List<String> workloads = List.of("L5_EXHAUSTION", "L5_MEDIUM_Z9X2A", "L5_UPPER_99999");
        List<String> workloadLabels = List.of("L=5 Exhaustion (NOT_FOUND)", "L=5 Medium (z9x2a)", "L=5 Upper (99999)");
        String[] colors = {"#2563eb", "#059669", "#d97706"};

        Map<Integer, String> configLabels = new LinkedHashMap<>();
        double maxSec = 0.0;
        for (ScalingRow r : rows) {
            configLabels.putIfAbsent(r.nodeCount(), r.configLabel());
            maxSec = Math.max(maxSec, r.meanElapsedMs() / 1000.0);
        }
        double yMax = niceCeiling(maxSec * 1.18);

        int plotLeft = 86;
        int plotRight = SVG_WIDTH - 40;
        int plotTop = 98;
        int plotBottom = SVG_HEIGHT - 84;
        int plotW = plotRight - plotLeft;
        int plotH = plotBottom - plotTop;

        StringBuilder svg = beginSvg(
                "Execution Time vs. Number of Nodes",
                "Lower is better | Mode: " + runMode + " | Desktop chunk = 1,000,000, Mobile chunk = 100,000");

        drawHorizontalGrid(svg, plotLeft, plotRight, plotTop, plotBottom, yMax, 5, "s");
        drawYAxisLabel(svg, plotTop, plotBottom, "Mean Execution Time (seconds)");

        List<Integer> nodeCounts = new ArrayList<>(configLabels.keySet());
        double groupW = plotW / (double) nodeCounts.size();
        double barW = Math.min(48.0, (groupW - 44.0) / workloads.size());
        double barGap = 8.0;

        for (int g = 0; g < nodeCounts.size(); g++) {
            int n = nodeCounts.get(g);
            double groupCenter = plotLeft + groupW * (g + 0.5);
            double totalBarsW = workloads.size() * barW + (workloads.size() - 1) * barGap;
            double startX = groupCenter - totalBarsW / 2.0;

            for (int w = 0; w < workloads.size(); w++) {
                ScalingRow row = findRow(rows, workloads.get(w), n);
                if (row == null) {
                    continue;
                }
                double sec = row.meanElapsedMs() / 1000.0;
                double barH = (sec / yMax) * plotH;
                double x = startX + w * (barW + barGap);
                double y = plotBottom - barH;
                svg.append(String.format(Locale.ROOT,
                        "  <rect x=\"%.1f\" y=\"%.1f\" width=\"%.1f\" height=\"%.1f\" rx=\"4\" fill=\"%s\"/>%n",
                        x, y, barW, barH, colors[w]));
                svg.append(String.format(Locale.ROOT,
                        "  <text x=\"%.1f\" y=\"%.1f\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"11\" font-weight=\"600\" fill=\"#1e293b\">%.2fs</text>%n",
                        x + barW / 2.0, y - 6.0, FONT, sec));
            }

            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%d\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" font-weight=\"600\" fill=\"#0f172a\">%s</text>%n",
                    groupCenter, plotBottom + 24, FONT, escapeXml(configLabels.get(n))));
        }

        // Legend at bottom
        double legendX = plotLeft + 20;
        int legendY = SVG_HEIGHT - 28;
        for (int w = 0; w < workloads.size(); w++) {
            svg.append(String.format(Locale.ROOT,
                    "  <rect x=\"%.1f\" y=\"%d\" width=\"14\" height=\"14\" rx=\"3\" fill=\"%s\"/>%n",
                    legendX, legendY - 11, colors[w]));
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%d\" font-family=\"%s\" font-size=\"12\" fill=\"#334155\">%s</text>%n",
                    legendX + 20, legendY, FONT, escapeXml(workloadLabels.get(w))));
            legendX += 235;
        }

        return endSvg(svg);
    }

    // ------------------------------------------------------------------ Chart 2: Aggregate Throughput vs Nodes

    private static String buildThroughputSvg(List<ScalingRow> rows) {
        List<ScalingRow> exhaustion = filterByWorkload(rows, "L5_EXHAUSTION");
        String runMode = exhaustion.get(0).runMode();
        double maxMhps = 0.0;
        for (ScalingRow r : exhaustion) {
            maxMhps = Math.max(maxMhps, r.throughputHps() / 1_000_000.0);
        }
        double yMax = niceCeiling(maxMhps * 1.2);

        int plotLeft = 86;
        int plotRight = SVG_WIDTH - 40;
        int plotTop = 98;
        int plotBottom = SVG_HEIGHT - 78;
        int plotW = plotRight - plotLeft;
        int plotH = plotBottom - plotTop;

        StringBuilder svg = beginSvg(
                "Aggregate Cluster Throughput vs. Number of Nodes",
                "Higher is better | Workload: Full L=5 Exhaustion (60,466,176 hashes) | Mode: " + runMode);

        drawHorizontalGrid(svg, plotLeft, plotRight, plotTop, plotBottom, yMax, 5, "M");
        drawYAxisLabel(svg, plotTop, plotBottom, "Aggregate Throughput (Million Hashes/sec)");

        String[] colors = {"#3b82f6", "#2563eb", "#059669"};
        double slotW = plotW / (double) exhaustion.size();
        double barW = Math.min(110.0, slotW * 0.48);

        for (int i = 0; i < exhaustion.size(); i++) {
            ScalingRow r = exhaustion.get(i);
            double mhps = r.throughputHps() / 1_000_000.0;
            double barH = (mhps / yMax) * plotH;
            double centerX = plotLeft + slotW * (i + 0.5);
            double x = centerX - barW / 2.0;
            double y = plotBottom - barH;
            String color = colors[Math.min(i, colors.length - 1)];

            svg.append(String.format(Locale.ROOT,
                    "  <rect x=\"%.1f\" y=\"%.1f\" width=\"%.1f\" height=\"%.1f\" rx=\"6\" fill=\"%s\"/>%n",
                    x, y, barW, barH, color));
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%.1f\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"13\" font-weight=\"700\" fill=\"#0f172a\">%.2f MH/s</text>%n",
                    centerX, y - 10.0, FONT, mhps));
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%d\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" font-weight=\"600\" fill=\"#0f172a\">%s</text>%n",
                    centerX, plotBottom + 24, FONT, escapeXml(r.configLabel())));
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%d\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"11\" fill=\"#64748b\">%d threads | Speedup %.2fx</text>%n",
                    centerX, plotBottom + 42, FONT, r.totalThreads(), r.speedup()));
        }

        return endSvg(svg);
    }

    // ------------------------------------------------------------------ Chart 3: Speedup vs Ideal Linear

    private static String buildSpeedupSvg(List<ScalingRow> rows) {
        List<ScalingRow> exhaustion = filterByWorkload(rows, "L5_EXHAUSTION");
        String runMode = exhaustion.get(0).runMode();
        int maxNodes = 1;
        double maxSpeedup = 1.0;
        for (ScalingRow r : exhaustion) {
            maxNodes = Math.max(maxNodes, r.nodeCount());
            maxSpeedup = Math.max(maxSpeedup, Math.max(r.nodeCount(), r.speedup()));
        }
        double yMax = Math.ceil(maxSpeedup * 1.15);

        int plotLeft = 86;
        int plotRight = SVG_WIDTH - 60;
        int plotTop = 98;
        int plotBottom = SVG_HEIGHT - 84;
        int plotW = plotRight - plotLeft;
        int plotH = plotBottom - plotTop;

        StringBuilder svg = beginSvg(
                "Measured Speedup vs. Ideal Linear Speedup",
                "S_N = T_1 / T_N | Workload: Full L=5 Exhaustion | Mode: " + runMode);

        drawHorizontalGrid(svg, plotLeft, plotRight, plotTop, plotBottom, yMax, (int) yMax, "x");
        drawYAxisLabel(svg, plotTop, plotBottom, "Speedup Factor (T1 / TN)");

        // X positions evenly spaced for each node count in dataset
        int count = exhaustion.size();
        double[] xs = new double[count];
        double[] idealYs = new double[count];
        double[] measuredYs = new double[count];
        for (int i = 0; i < count; i++) {
            ScalingRow r = exhaustion.get(i);
            xs[i] = count == 1 ? plotLeft + plotW / 2.0 : plotLeft + 70 + (plotW - 140) * (i / (double) (count - 1));
            idealYs[i] = plotBottom - (r.nodeCount() / yMax) * plotH;
            measuredYs[i] = plotBottom - (r.speedup() / yMax) * plotH;
        }

        // Ideal linear dashed line
        svg.append(polylineSvg(xs, idealYs, "#94a3b8", 2.5, "8,6"));
        // Measured speedup solid line
        svg.append(polylineSvg(xs, measuredYs, "#2563eb", 3.5, null));

        for (int i = 0; i < count; i++) {
            ScalingRow r = exhaustion.get(i);
            // Ideal point
            svg.append(String.format(Locale.ROOT,
                    "  <circle cx=\"%.1f\" cy=\"%.1f\" r=\"5\" fill=\"#ffffff\" stroke=\"#64748b\" stroke-width=\"2.5\"/>%n",
                    xs[i], idealYs[i]));
            if (i > 0) {
                svg.append(String.format(Locale.ROOT,
                        "  <text x=\"%.1f\" y=\"%.1f\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"11\" fill=\"#64748b\">Ideal %.0fx</text>%n",
                        xs[i], idealYs[i] - 10.0, FONT, (double) r.nodeCount()));
            }

            // Measured point (highlight heterogeneous mobile node in emerald)
            boolean hasMobile = r.workerTypes().contains("MOBILE");
            String fill = hasMobile ? "#059669" : "#2563eb";
            svg.append(String.format(Locale.ROOT,
                    "  <circle cx=\"%.1f\" cy=\"%.1f\" r=\"6.5\" fill=\"%s\" stroke=\"#ffffff\" stroke-width=\"2\"/>%n",
                    xs[i], measuredYs[i], fill));

            double labelY = measuredYs[i] + (i == 0 ? -14.0 : 22.0);
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%.1f\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" font-weight=\"700\" fill=\"%s\">%.2fx (E=%.1f%%)</text>%n",
                    xs[i], labelY, FONT, fill, r.speedup(), r.efficiencyPct()));
            if (hasMobile) {
                svg.append(String.format(Locale.ROOT,
                        "  <text x=\"%.1f\" y=\"%.1f\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"11\" font-weight=\"600\" fill=\"#047857\">Heterogeneous (+Mobile)</text>%n",
                        xs[i], labelY + 15.0, FONT));
            }

            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%d\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" font-weight=\"600\" fill=\"#0f172a\">%s</text>%n",
                    xs[i], plotBottom + 24, FONT, escapeXml(r.configLabel())));
        }

        // Legend at bottom
        int legendY = SVG_HEIGHT - 28;
        svg.append(String.format(Locale.ROOT,
                "  <line x1=\"%d\" y1=\"%d\" x2=\"%d\" y2=\"%d\" stroke=\"#94a3b8\" stroke-width=\"2.5\" stroke-dasharray=\"8,6\"/>%n",
                plotLeft + 20, legendY - 4, plotLeft + 52, legendY - 4));
        svg.append(String.format(Locale.ROOT,
                "  <text x=\"%d\" y=\"%d\" font-family=\"%s\" font-size=\"12\" fill=\"#334155\">Ideal Linear Speedup (S_N = N)</text>%n",
                plotLeft + 60, legendY, FONT));

        svg.append(String.format(Locale.ROOT,
                "  <line x1=\"%d\" y1=\"%d\" x2=\"%d\" y2=\"%d\" stroke=\"#2563eb\" stroke-width=\"3.5\"/>%n",
                plotLeft + 280, legendY - 4, plotLeft + 312, legendY - 4));
        svg.append(String.format(Locale.ROOT,
                "  <text x=\"%d\" y=\"%d\" font-family=\"%s\" font-size=\"12\" fill=\"#334155\">Measured Speedup</text>%n",
                plotLeft + 320, legendY, FONT));

        svg.append(String.format(Locale.ROOT,
                "  <circle cx=\"%d\" cy=\"%d\" r=\"5.5\" fill=\"#059669\"/>%n",
                plotLeft + 475, legendY - 4));
        svg.append(String.format(Locale.ROOT,
                "  <text x=\"%d\" y=\"%d\" font-family=\"%s\" font-size=\"12\" fill=\"#047857\">Heterogeneous Node (+Mobile)</text>%n",
                plotLeft + 488, legendY, FONT));

        return endSvg(svg);
    }

    // ------------------------------------------------------------------ Chart 4: Chunk Size Trade-off (P3-2)

    private static String buildChunkTradeoffSvg(List<ChunkRow> rows) {
        double maxMhps = 0.0;
        for (ChunkRow r : rows) {
            maxMhps = Math.max(maxMhps, r.throughputHps() / 1_000_000.0);
        }
        double yMax = niceCeiling(maxMhps * 1.18);

        int plotLeft = 86;
        int plotRight = SVG_WIDTH - 40;
        int plotTop = 98;
        int plotBottom = SVG_HEIGHT - 88;
        int plotW = plotRight - plotLeft;
        int plotH = plotBottom - plotTop;

        StringBuilder svg = beginSvg(
                "Chunk Size Trade-off: Throughput vs. Granularity (P3-2)",
                "Full L=5 Exhaustion (60,466,176 hashes) | Sweet Spot = 1,000,000 (97.3% peak, low crash loss)");

        drawHorizontalGrid(svg, plotLeft, plotRight, plotTop, plotBottom, yMax, 5, "M");
        drawYAxisLabel(svg, plotTop, plotBottom, "Throughput (Million Hashes/sec)");

        double slotW = plotW / (double) rows.size();
        double barW = Math.min(72.0, slotW * 0.58);

        for (int i = 0; i < rows.size(); i++) {
            ChunkRow r = rows.get(i);
            double mhps = r.throughputHps() / 1_000_000.0;
            double barH = (mhps / yMax) * plotH;
            double centerX = plotLeft + slotW * (i + 0.5);
            double x = centerX - barW / 2.0;
            double y = plotBottom - barH;

            String color;
            if (r.chunkSize() == 1_000_000L) {
                color = "#059669"; // Recommended desktop default
            } else if (r.chunkSize() == 10_000L) {
                color = "#dc2626"; // Severe TCP overhead
            } else if (r.chunkSize() >= 5_000_000L) {
                color = "#d97706"; // Coarse tail/crash recovery risk
            } else {
                color = "#3b82f6";
            }

            svg.append(String.format(Locale.ROOT,
                    "  <rect x=\"%.1f\" y=\"%.1f\" width=\"%.1f\" height=\"%.1f\" rx=\"5\" fill=\"%s\"/>%n",
                    x, y, barW, barH, color));
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%.1f\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" font-weight=\"700\" fill=\"#0f172a\">%.1fM</text>%n",
                    centerX, y - 8.0, FONT, mhps));
            if (r.chunkSize() == 1_000_000L) {
                svg.append(String.format(Locale.ROOT,
                        "  <text x=\"%.1f\" y=\"%.1f\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"11\" font-weight=\"700\" fill=\"#047857\">Default</text>%n",
                        centerX, y - 23.0, FONT));
            }

            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%d\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" font-weight=\"600\" fill=\"#0f172a\">%s</text>%n",
                    centerX, plotBottom + 22, FONT, formatChunkLabel(r.chunkSize())));
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%.1f\" y=\"%d\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"10\" fill=\"#64748b\">%d chunks</text>%n",
                    centerX, plotBottom + 38, FONT, r.chunks()));
        }

        // Bottom color legend
        int legendY = SVG_HEIGHT - 22;
        drawLegendItem(svg, plotLeft + 10, legendY, "#dc2626", "High TCP overhead");
        drawLegendItem(svg, plotLeft + 180, legendY, "#3b82f6", "Balanced / Mobile");
        drawLegendItem(svg, plotLeft + 350, legendY, "#059669", "Recommended Default (1M)");
        drawLegendItem(svg, plotLeft + 555, legendY, "#d97706", "High crash/straggler risk");

        return endSvg(svg);
    }

    // ------------------------------------------------------------------ SVG Helpers

    private static StringBuilder beginSvg(String title, String subtitle) {
        StringBuilder svg = new StringBuilder();
        svg.append(String.format(Locale.ROOT,
                "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"%d\" height=\"%d\" viewBox=\"0 0 %d %d\">%n",
                SVG_WIDTH, SVG_HEIGHT, SVG_WIDTH, SVG_HEIGHT));
        svg.append(String.format(Locale.ROOT,
                "  <rect x=\"1\" y=\"1\" width=\"%d\" height=\"%d\" rx=\"12\" fill=\"#ffffff\" stroke=\"#e2e8f0\" stroke-width=\"2\"/>%n",
                SVG_WIDTH - 2, SVG_HEIGHT - 2));
        svg.append(String.format(Locale.ROOT,
                "  <text x=\"%d\" y=\"38\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"19\" font-weight=\"700\" fill=\"#0f172a\">%s</text>%n",
                SVG_WIDTH / 2, FONT, escapeXml(title)));
        svg.append(String.format(Locale.ROOT,
                "  <text x=\"%d\" y=\"62\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" fill=\"#475569\">%s</text>%n",
                SVG_WIDTH / 2, FONT, escapeXml(subtitle)));
        return svg;
    }

    private static String endSvg(StringBuilder svg) {
        svg.append("</svg>\n");
        return svg.toString();
    }

    private static void drawHorizontalGrid(StringBuilder svg, int left, int right, int top, int bottom,
                                           double yMax, int steps, String unitSuffix) {
        int plotH = bottom - top;
        int safeSteps = Math.max(2, steps);
        for (int i = 0; i <= safeSteps; i++) {
            double val = (yMax * i) / safeSteps;
            double y = bottom - (i / (double) safeSteps) * plotH;
            String stroke = (i == 0) ? "#334155" : "#e2e8f0";
            String strokeW = (i == 0) ? "1.5" : "1";
            svg.append(String.format(Locale.ROOT,
                    "  <line x1=\"%d\" y1=\"%.1f\" x2=\"%d\" y2=\"%.1f\" stroke=\"%s\" stroke-width=\"%s\"/>%n",
                    left, y, right, y, stroke, strokeW));
            String tickText = (val == Math.rint(val))
                    ? String.format(Locale.ROOT, "%.0f%s", val, unitSuffix)
                    : String.format(Locale.ROOT, "%.1f%s", val, unitSuffix);
            svg.append(String.format(Locale.ROOT,
                    "  <text x=\"%d\" y=\"%.1f\" text-anchor=\"end\" font-family=\"%s\" font-size=\"11\" fill=\"#475569\">%s</text>%n",
                    left - 10, y + 4.0, FONT, escapeXml(tickText)));
        }
        svg.append(String.format(Locale.ROOT,
                "  <line x1=\"%d\" y1=\"%d\" x2=\"%d\" y2=\"%d\" stroke=\"#334155\" stroke-width=\"1.5\"/>%n",
                left, top, left, bottom));
    }

    private static void drawYAxisLabel(StringBuilder svg, int top, int bottom, String label) {
        int midY = (top + bottom) / 2;
        svg.append(String.format(Locale.ROOT,
                "  <text x=\"24\" y=\"%d\" text-anchor=\"middle\" font-family=\"%s\" font-size=\"12\" font-weight=\"600\" fill=\"#334155\" transform=\"rotate(-90 24 %d)\">%s</text>%n",
                midY, FONT, midY, escapeXml(label)));
    }

    private static void drawLegendItem(StringBuilder svg, int x, int y, String color, String text) {
        svg.append(String.format(Locale.ROOT,
                "  <rect x=\"%d\" y=\"%d\" width=\"12\" height=\"12\" rx=\"3\" fill=\"%s\"/>%n",
                x, y - 10, color));
        svg.append(String.format(Locale.ROOT,
                "  <text x=\"%d\" y=\"%d\" font-family=\"%s\" font-size=\"11\" fill=\"#334155\">%s</text>%n",
                x + 17, y, FONT, escapeXml(text)));
    }

    private static String polylineSvg(double[] xs, double[] ys, String color, double width, String dash) {
        StringBuilder pts = new StringBuilder();
        for (int i = 0; i < xs.length; i++) {
            if (i > 0) {
                pts.append(' ');
            }
            pts.append(String.format(Locale.ROOT, "%.1f,%.1f", xs[i], ys[i]));
        }
        String dashAttr = dash == null ? "" : " stroke-dasharray=\"" + dash + "\"";
        return String.format(Locale.ROOT,
                "  <polyline points=\"%s\" fill=\"none\" stroke=\"%s\" stroke-width=\"%.1f\"%s/>%n",
                pts, color, width, dashAttr);
    }

    private static List<ScalingRow> filterByWorkload(List<ScalingRow> rows, String workload) {
        List<ScalingRow> out = new ArrayList<>();
        for (ScalingRow r : rows) {
            if (workload.equals(r.workload())) {
                out.add(r);
            }
        }
        if (out.isEmpty()) {
            throw new IllegalArgumentException("No rows found for workload: " + workload);
        }
        return out;
    }

    private static ScalingRow findRow(List<ScalingRow> rows, String workload, int nodeCount) {
        for (ScalingRow r : rows) {
            if (workload.equals(r.workload()) && r.nodeCount() == nodeCount) {
                return r;
            }
        }
        return null;
    }

    private static double niceCeiling(double value) {
        if (value <= 0.0) {
            return 1.0;
        }
        double magnitude = Math.pow(10.0, Math.floor(Math.log10(value)));
        double normalized = value / magnitude;
        double step;
        if (normalized <= 1.2) {
            step = 1.2;
        } else if (normalized <= 1.5) {
            step = 1.5;
        } else if (normalized <= 2.0) {
            step = 2.0;
        } else if (normalized <= 2.5) {
            step = 2.5;
        } else if (normalized <= 3.0) {
            step = 3.0;
        } else if (normalized <= 4.0) {
            step = 4.0;
        } else if (normalized <= 5.0) {
            step = 5.0;
        } else if (normalized <= 6.0) {
            step = 6.0;
        } else if (normalized <= 8.0) {
            step = 8.0;
        } else {
            step = 10.0;
        }
        return step * magnitude;
    }

    private static String formatChunkLabel(long chunkSize) {
        if (chunkSize >= 1_000_000L && chunkSize % 1_000_000L == 0L) {
            return (chunkSize / 1_000_000L) + "M";
        }
        if (chunkSize >= 1_000L && chunkSize % 1_000L == 0L) {
            return (chunkSize / 1_000L) + "K";
        }
        return Long.toString(chunkSize);
    }

    private static String escapeXml(String text) {
        return text.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;");
    }
}
