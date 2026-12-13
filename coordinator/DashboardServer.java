package coordinator;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Tiny offline dashboard: {@code GET /} serves one self-contained HTML page, {@code GET /api/metrics}
 * serves the current {@link DashboardSnapshot} as JSON. Uses only the JDK's built-in HTTP server.
 */
public final class DashboardServer implements AutoCloseable {

    public record WorkerMetrics(String workerId, String deviceType, String status, int cores,
                                long currentChunkSize, int chunksCompleted, long hashesComputed,
                                double liveHashesPerSec, long lastSeenAgoMs, int leaseExpirations) {
    }

    public record DashboardSnapshot(String status, String targetHash, int length, String plaintext,
                                    String winnerWorkerId, long totalKeyspace, long completedCandidates,
                                    long effectiveCandidates, double progressPercent, int chunksCompleted,
                                    int inFlightChunks, long baseChunkSize, long elapsedMillis,
                                    double clusterHashesPerSec, double averageHashesPerSec,
                                    int activeWorkers, int deadWorkers, int totalWorkers,
                                    List<WorkerMetrics> workers) {
    }

    private final HttpServer http;
    private final ExecutorService executor;
    private final Supplier<DashboardSnapshot> snapshotSupplier;
    private boolean closed;

    public DashboardServer(InetAddress bindAddress, int port, Supplier<DashboardSnapshot> snapshotSupplier)
            throws IOException {
        this.snapshotSupplier = Objects.requireNonNull(snapshotSupplier, "snapshotSupplier");
        InetSocketAddress address = bindAddress == null ? new InetSocketAddress(port)
                : new InetSocketAddress(bindAddress, port);
        http = HttpServer.create(address, 0);
        AtomicInteger n = new AtomicInteger(1);
        executor = Executors.newFixedThreadPool(2,
                r -> new Thread(r, "coordinator-dashboard-http-" + n.getAndIncrement()));
        http.setExecutor(executor);
        http.createContext("/", this::handleRoot);
        http.createContext("/api/metrics", this::handleMetrics);
    }

    public void start() {
        http.start();
    }

    public int port() {
        return http.getAddress().getPort();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        http.stop(0);
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                System.err.println("[dashboard] HTTP threads did not terminate in time.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ---------------------------------------------------------------- handlers

    private void handleRoot(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, "text/plain; charset=utf-8", "Method Not Allowed");
            } else if (!"/".equals(exchange.getRequestURI().getPath())) {
                respond(exchange, 404, "text/plain; charset=utf-8", "Not Found");
            } else {
                respond(exchange, 200, "text/html; charset=utf-8", PAGE);
            }
        }
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, "text/plain; charset=utf-8", "Method Not Allowed");
                return;
            }
            String json;
            try {
                json = toJson(snapshotSupplier.get());
            } catch (RuntimeException e) {
                respond(exchange, 500, "text/plain; charset=utf-8", "Snapshot failed");
                return;
            }
            respond(exchange, 200, "application/json; charset=utf-8", json);
        }
    }

    private static void respond(HttpExchange exchange, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    // ---------------------------------------------------------------- JSON

    static String toJson(DashboardSnapshot s) {
        StringBuilder sb = new StringBuilder(512);
        sb.append('{');
        str(sb, "status", s.status()).append(',');
        str(sb, "targetHash", s.targetHash()).append(',');
        sb.append("\"length\":").append(s.length()).append(',');
        str(sb, "plaintext", s.plaintext()).append(',');
        str(sb, "winnerWorkerId", s.winnerWorkerId()).append(',');
        sb.append("\"totalKeyspace\":").append(s.totalKeyspace()).append(',');
        sb.append("\"completedCandidates\":").append(s.completedCandidates()).append(',');
        sb.append("\"effectiveCandidates\":").append(s.effectiveCandidates()).append(',');
        sb.append("\"progressPercent\":").append(num(s.progressPercent(), 3)).append(',');
        sb.append("\"chunksCompleted\":").append(s.chunksCompleted()).append(',');
        sb.append("\"inFlightChunks\":").append(s.inFlightChunks()).append(',');
        sb.append("\"baseChunkSize\":").append(s.baseChunkSize()).append(',');
        sb.append("\"elapsedMillis\":").append(s.elapsedMillis()).append(',');
        sb.append("\"clusterHashesPerSec\":").append(num(s.clusterHashesPerSec(), 1)).append(',');
        sb.append("\"averageHashesPerSec\":").append(num(s.averageHashesPerSec(), 1)).append(',');
        sb.append("\"activeWorkers\":").append(s.activeWorkers()).append(',');
        sb.append("\"deadWorkers\":").append(s.deadWorkers()).append(',');
        sb.append("\"totalWorkers\":").append(s.totalWorkers()).append(',');
        sb.append("\"workers\":[");
        boolean first = true;
        for (WorkerMetrics w : s.workers()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append('{');
            str(sb, "workerId", w.workerId()).append(',');
            str(sb, "deviceType", w.deviceType()).append(',');
            str(sb, "status", w.status()).append(',');
            sb.append("\"cores\":").append(w.cores()).append(',');
            sb.append("\"currentChunkSize\":").append(w.currentChunkSize()).append(',');
            sb.append("\"chunksCompleted\":").append(w.chunksCompleted()).append(',');
            sb.append("\"hashesComputed\":").append(w.hashesComputed()).append(',');
            sb.append("\"liveHashesPerSec\":").append(num(w.liveHashesPerSec(), 1)).append(',');
            sb.append("\"lastSeenAgoMs\":").append(w.lastSeenAgoMs()).append(',');
            sb.append("\"leaseExpirations\":").append(w.leaseExpirations());
            sb.append('}');
        }
        sb.append("]}");
        return sb.toString();
    }

    private static StringBuilder str(StringBuilder sb, String key, String value) {
        sb.append('"').append(key).append("\":");
        if (value == null) {
            return sb.append("null");
        }
        return sb.append('"').append(escape(value)).append('"');
    }

    private static String num(double value, int decimals) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return "0";
        }
        return String.format(Locale.ROOT, "%." + decimals + "f", value);
    }

    static String escape(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    // ---------------------------------------------------------------- page

    private static final String PAGE = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
            <meta charset="utf-8">
            <meta name="viewport" content="width=device-width, initial-scale=1">
            <title>Distributed Hash Cracker - Live Dashboard</title>
            <style>
            :root { --bg:#0f1218; --card:#181d27; --line:#262d3b; --text:#e6e9f0; --mute:#8b93a7;
                    --ok:#2fd27a; --bad:#ff5d6c; --warn:#f5b942; --acc:#5aa2ff; }
            * { box-sizing:border-box; }
            body { margin:0; background:var(--bg); color:var(--text);
                   font:14px/1.45 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
            main { max-width:1100px; margin:0 auto; padding:20px; }
            #banner { padding:16px 20px; border-radius:10px; background:var(--card); border-left:6px solid var(--acc);
                      display:flex; flex-wrap:wrap; gap:8px 24px; align-items:baseline; }
            #banner.found { border-color:var(--ok); } #banner.notfound { border-color:var(--bad); }
            #state { font-size:22px; font-weight:700; }
            .mono { font-family:ui-monospace, Consolas, monospace; color:var(--mute); word-break:break-all; }
            .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(220px,1fr)); gap:14px; margin:16px 0; }
            .card { background:var(--card); border:1px solid var(--line); border-radius:10px; padding:14px 16px; }
            .card h3 { margin:0 0 6px; font-size:12px; color:var(--mute); font-weight:600; text-transform:uppercase; }
            .big { font-size:26px; font-weight:700; }
            .bar { height:10px; background:var(--line); border-radius:6px; overflow:hidden; margin-top:10px; }
            #barFill { height:100%; width:0; background:linear-gradient(90deg,var(--acc),var(--ok)); transition:width .8s; }
            svg { width:100%; height:120px; display:block; }
            table { width:100%; border-collapse:collapse; }
            th, td { text-align:left; padding:8px 10px; border-bottom:1px solid var(--line); white-space:nowrap; }
            th { color:var(--mute); font-size:12px; text-transform:uppercase; }
            .wrap { overflow-x:auto; }
            .badge { padding:2px 8px; border-radius:20px; font-size:12px; font-weight:600; }
            .ACTIVE { background:#12392a; color:var(--ok); } .DEAD { background:#3f1820; color:var(--bad); }
            .DISCONNECTED { background:#3b3217; color:var(--warn); }
            .DESKTOP { background:#1b2a44; color:var(--acc); } .MOBILE { background:#2e2145; color:#c08bff; }
            </style>
            </head>
            <body>
            <main>
              <div id="banner"><span id="state">Connecting...</span><span id="detail"></span>
                <span class="mono" id="hash"></span><span id="elapsed"></span></div>
              <div class="grid">
                <div class="card"><h3>Overall Progress</h3><div class="big" id="pct">0%</div>
                  <div class="bar"><div id="barFill"></div></div><div class="mono" id="cands"></div></div>
                <div class="card"><h3>Live Cluster Speed</h3><div class="big" id="speed">0 H/s</div>
                  <div class="mono" id="avg"></div></div>
                <div class="card"><h3>Workers</h3><div class="big" id="workers">0 / 0</div>
                  <div class="mono" id="dead"></div></div>
                <div class="card"><h3>Chunks</h3><div class="big" id="chunks">0</div>
                  <div class="mono" id="inflight"></div></div>
              </div>
              <div class="card"><h3>Cluster throughput (last 60 s)</h3>
                <svg id="spark" viewBox="0 0 600 120" preserveAspectRatio="none"></svg></div>
              <div class="card" style="margin-top:16px"><h3>Workers</h3><div class="wrap"><table>
                <thead><tr><th>Worker</th><th>Status</th><th>Device</th><th>Threads</th><th>Adaptive chunk size</th>
                <th>Hashes/sec</th><th>Chunks done</th><th>Last seen</th></tr></thead>
                <tbody id="rows"></tbody></table></div></div>
            </main>
            <script>
            var hist = [];
            var timer = null;
            function $(id) { return document.getElementById(id); }
            function fmt(n) {
              var u = ['', ' K', ' M', ' G', ' T'], i = 0;
              while (n >= 1000 && i < u.length - 1) { n /= 1000; i++; }
              return (i ? n.toFixed(2) : Math.round(n)) + u[i];
            }
            function fmtTime(ms) {
              var s = Math.floor(ms / 1000), m = Math.floor(s / 60);
              return m + 'm ' + (s % 60) + 's';
            }
            function cell(tr, text, cls) {
              var td = document.createElement('td');
              if (cls) { var b = document.createElement('span'); b.className = 'badge ' + cls; b.textContent = text; td.appendChild(b); }
              else { td.textContent = text; }
              tr.appendChild(td);
            }
            function spark() {
              var max = 1; hist.forEach(function (v) { if (v > max) max = v; });
              var pts = hist.map(function (v, i) {
                return (i * 600 / 59).toFixed(1) + ',' + (115 - v / max * 105).toFixed(1);
              }).join(' ');
              $('spark').innerHTML = '<polyline fill="none" stroke="#5aa2ff" stroke-width="2" points="' + pts + '"/>';
            }
            function render(m) {
              var b = $('banner'); b.className = m.status === 'FOUND' ? 'found' : (m.status === 'NOT_FOUND' ? 'notfound' : '');
              $('state').textContent = m.status;
              $('detail').textContent = m.status === 'FOUND' ? 'Plaintext: ' + m.plaintext + ' (by ' + m.winnerWorkerId + ')' : '';
              $('hash').textContent = m.targetHash;
              $('elapsed').textContent = 'Elapsed ' + fmtTime(m.elapsedMillis);
              $('pct').textContent = m.progressPercent.toFixed(2) + '%';
              $('barFill').style.width = Math.min(100, m.progressPercent) + '%';
              $('cands').textContent = m.completedCandidates + ' / ' + m.totalKeyspace;
              $('speed').textContent = fmt(m.clusterHashesPerSec) + 'H/s';
              $('avg').textContent = 'average ' + fmt(m.averageHashesPerSec) + 'H/s';
              $('workers').textContent = m.activeWorkers + ' / ' + m.totalWorkers;
              $('dead').textContent = m.deadWorkers + ' dead';
              $('chunks').textContent = m.chunksCompleted;
              $('inflight').textContent = m.inFlightChunks + ' in flight (base ' + m.baseChunkSize + ')';
              hist.push(m.clusterHashesPerSec); if (hist.length > 60) hist.shift(); spark();
              var rows = $('rows'); rows.textContent = '';
              m.workers.forEach(function (w) {
                var tr = document.createElement('tr');
                cell(tr, w.workerId); cell(tr, w.status, w.status); cell(tr, w.deviceType, w.deviceType);
                cell(tr, w.cores); cell(tr, w.currentChunkSize);
                cell(tr, fmt(w.liveHashesPerSec) + 'H/s'); cell(tr, w.chunksCompleted);
                cell(tr, (w.lastSeenAgoMs / 1000).toFixed(1) + ' s ago');
                rows.appendChild(tr);
              });
              if (m.status !== 'RUNNING' && timer !== null) { clearInterval(timer); timer = null; }
            }
            function tick() {
              fetch('/api/metrics', { cache: 'no-store' }).then(function (r) { return r.json(); }).then(render)
                .catch(function () { if (timer !== null) { $('state').textContent = 'Connection lost'; } });
            }
            timer = setInterval(tick, 1000); tick();
            </script>
            </body>
            </html>
            """;
}
