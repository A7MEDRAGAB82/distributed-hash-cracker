package coordinator;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import protocol.ChunkTask;

/**
 * Tiny offline dashboard: {@code GET /} serves one self-contained HTML page, {@code GET /api/metrics}
 * serves the current {@link DashboardSnapshot} as JSON. Uses only the JDK's built-in HTTP server.
 */
public final class DashboardServer implements AutoCloseable {

    public record WorkerMetrics(String workerId, String deviceType, String status, int cores,
                                long currentChunkSize, int chunksCompleted, long hashesComputed,
                                double liveHashesPerSec, long lastSeenAgoMs, int leaseExpirations,
                                String remoteIp) {
    }

    public record MobileRegisterResponse(String workerId, String targetHash, String charset, int length,
                                         String status, String plaintext) {
    }

    public record MobileChunkResponse(String action, ChunkTask task, String status, String plaintext,
                                      long retryAfterMs) {
    }

    public record MobileStatusResponse(String status, String plaintext) {
    }

    public interface MobileWorkerApi {
        MobileRegisterResponse register(String remoteIp, int cores, String requestedWorkerId);

        MobileChunkResponse nextChunk(String workerId, long chunkId, long leaseId, String result,
                                      String plaintext, long hashesDone, long durationMs);

        MobileStatusResponse status(String workerId);

        void stop(String workerId);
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
    private final MobileWorkerApi mobileApi;
    private boolean closed;

    public DashboardServer(InetAddress bindAddress, int port, Supplier<DashboardSnapshot> snapshotSupplier)
            throws IOException {
        this(bindAddress, port, snapshotSupplier, null);
    }

    public DashboardServer(InetAddress bindAddress, int port, Supplier<DashboardSnapshot> snapshotSupplier,
                           MobileWorkerApi mobileApi) throws IOException {
        this.snapshotSupplier = Objects.requireNonNull(snapshotSupplier, "snapshotSupplier");
        this.mobileApi = mobileApi;
        InetSocketAddress address = bindAddress == null ? new InetSocketAddress(port)
                : new InetSocketAddress(bindAddress, port);
        http = HttpServer.create(address, 0);
        AtomicInteger n = new AtomicInteger(1);
        executor = Executors.newFixedThreadPool(4,
                r -> new Thread(r, "coordinator-dashboard-http-" + n.getAndIncrement()));
        http.setExecutor(executor);
        http.createContext("/", this::handleRoot);
        http.createContext("/api/metrics", this::handleMetrics);
        http.createContext("/mobile", this::handleMobilePage);
        http.createContext("/api/mobile/register", this::handleMobileRegister);
        http.createContext("/api/mobile/chunk", this::handleMobileChunk);
        http.createContext("/api/mobile/status", this::handleMobileStatus);
        http.createContext("/api/mobile/stop", this::handleMobileStop);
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

    private void handleMobilePage(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, "text/plain; charset=utf-8", "Method Not Allowed");
                return;
            }
            String path = exchange.getRequestURI().getPath();
            if (!"/mobile".equals(path) && !"/mobile/".equals(path)) {
                respond(exchange, 404, "text/plain; charset=utf-8", "Not Found");
                return;
            }
            respond(exchange, 200, "text/html; charset=utf-8", MOBILE_PAGE);
        }
    }

    private void handleMobileRegister(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"POST".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, "text/plain; charset=utf-8", "Method Not Allowed");
                return;
            }
            if (mobileApi == null) {
                respond(exchange, 503, "application/json; charset=utf-8", "{\"error\":\"Mobile API unavailable\"}");
                return;
            }
            Map<String, String> body = parseFlatJson(readBody(exchange));
            int cores = (int) parseLong(body.get("cores"), 2L);
            String requestedId = body.get("workerId");
            String remoteIp = remoteIpOf(exchange);
            MobileRegisterResponse r = mobileApi.register(remoteIp, cores, requestedId);
            StringBuilder sb = new StringBuilder(256);
            sb.append('{');
            str(sb, "workerId", r.workerId()).append(',');
            str(sb, "targetHash", r.targetHash()).append(',');
            str(sb, "charset", r.charset()).append(',');
            sb.append("\"length\":").append(r.length()).append(',');
            str(sb, "status", r.status()).append(',');
            str(sb, "plaintext", r.plaintext());
            sb.append('}');
            respond(exchange, 200, "application/json; charset=utf-8", sb.toString());
        }
    }

    private void handleMobileChunk(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"POST".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, "text/plain; charset=utf-8", "Method Not Allowed");
                return;
            }
            if (mobileApi == null) {
                respond(exchange, 503, "application/json; charset=utf-8", "{\"error\":\"Mobile API unavailable\"}");
                return;
            }
            Map<String, String> body = parseFlatJson(readBody(exchange));
            String workerId = body.get("workerId");
            if (workerId == null || workerId.isBlank()) {
                respond(exchange, 400, "application/json; charset=utf-8", "{\"error\":\"workerId required\"}");
                return;
            }
            long chunkId = parseLong(body.get("chunkId"), -1L);
            long leaseId = parseLong(body.get("leaseId"), -1L);
            String result = body.get("result");
            String plaintext = body.get("plaintext");
            long hashesDone = parseLong(body.get("hashesDone"), 0L);
            long durationMs = parseLong(body.get("durationMs"), 0L);

            MobileChunkResponse r = mobileApi.nextChunk(workerId, chunkId, leaseId, result, plaintext,
                    hashesDone, durationMs);
            StringBuilder sb = new StringBuilder(256);
            sb.append('{');
            str(sb, "action", r.action());
            if ("CHUNK".equals(r.action()) && r.task() != null) {
                ChunkTask t = r.task();
                sb.append(",\"chunkId\":").append(t.chunkId());
                sb.append(",\"leaseId\":").append(t.leaseId());
                sb.append(",\"start\":").append(t.start());
                sb.append(",\"end\":").append(t.end()).append(',');
                str(sb, "targetHash", t.targetHash()).append(',');
                sb.append("\"length\":").append(t.length()).append(',');
                str(sb, "charset", t.charset());
            } else if ("WAIT".equals(r.action())) {
                sb.append(",\"retryAfterMs\":").append(r.retryAfterMs());
            } else {
                sb.append(',');
                str(sb, "status", r.status()).append(',');
                str(sb, "plaintext", r.plaintext());
            }
            sb.append('}');
            respond(exchange, 200, "application/json; charset=utf-8", sb.toString());
        }
    }

    private void handleMobileStatus(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, "text/plain; charset=utf-8", "Method Not Allowed");
                return;
            }
            if (mobileApi == null) {
                respond(exchange, 503, "application/json; charset=utf-8", "{\"error\":\"Mobile API unavailable\"}");
                return;
            }
            String workerId = queryParam(exchange.getRequestURI().getRawQuery(), "workerId");
            MobileStatusResponse r = mobileApi.status(workerId);
            StringBuilder sb = new StringBuilder(128);
            sb.append('{');
            str(sb, "status", r.status()).append(',');
            str(sb, "plaintext", r.plaintext());
            sb.append('}');
            respond(exchange, 200, "application/json; charset=utf-8", sb.toString());
        }
    }

    private void handleMobileStop(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"POST".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, "text/plain; charset=utf-8", "Method Not Allowed");
                return;
            }
            if (mobileApi != null) {
                Map<String, String> body = parseFlatJson(readBody(exchange));
                String workerId = body.get("workerId");
                if (workerId != null && !workerId.isBlank()) {
                    mobileApi.stop(workerId);
                }
            }
            respond(exchange, 200, "application/json; charset=utf-8", "{\"ok\":true}");
        }
    }

    private static String remoteIpOf(HttpExchange exchange) {
        InetSocketAddress addr = exchange.getRemoteAddress();
        if (addr == null || addr.getAddress() == null) {
            return "unknown";
        }
        String ip = addr.getAddress().getHostAddress();
        return "0:0:0:0:0:0:0:1".equals(ip) ? "127.0.0.1" : ip;
    }

    private static String readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            byte[] data = in.readNBytes(16_384);
            return new String(data, StandardCharsets.UTF_8);
        }
    }

    private static String queryParam(String query, String key) {
        if (query == null || query.isEmpty()) {
            return null;
        }
        for (String part : query.split("&")) {
            int eq = part.indexOf('=');
            if (eq > 0 && part.substring(0, eq).equals(key)) {
                return part.substring(eq + 1);
            }
        }
        return null;
    }

    private static long parseLong(String value, long fallback) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** Parses a flat JSON object into stringified key-value pairs (zero external dependencies). */
    static Map<String, String> parseFlatJson(String json) {
        Map<String, String> map = new HashMap<>();
        if (json == null) {
            return map;
        }
        int i = 0;
        int n = json.length();
        while (i < n) {
            int keyStart = json.indexOf('"', i);
            if (keyStart < 0) {
                break;
            }
            StringBuilder key = new StringBuilder();
            i = readJsonString(json, keyStart + 1, key);
            while (i < n && json.charAt(i) != ':') {
                i++;
            }
            if (i >= n) {
                break;
            }
            i++;
            while (i < n && Character.isWhitespace(json.charAt(i))) {
                i++;
            }
            if (i >= n) {
                break;
            }
            if (json.charAt(i) == '"') {
                StringBuilder val = new StringBuilder();
                i = readJsonString(json, i + 1, val);
                map.put(key.toString(), val.toString());
            } else {
                int valStart = i;
                while (i < n && json.charAt(i) != ',' && json.charAt(i) != '}' && !Character.isWhitespace(json.charAt(i))) {
                    i++;
                }
                String raw = json.substring(valStart, i);
                if (!"null".equals(raw)) {
                    map.put(key.toString(), raw);
                }
            }
        }
        return map;
    }

    private static int readJsonString(String s, int pos, StringBuilder out) {
        int n = s.length();
        while (pos < n) {
            char c = s.charAt(pos++);
            if (c == '"') {
                return pos;
            }
            if (c == '\\' && pos < n) {
                char esc = s.charAt(pos++);
                switch (esc) {
                    case '"', '\\', '/' -> out.append(esc);
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case 't' -> out.append('\t');
                    default -> out.append(esc);
                }
            } else {
                out.append(c);
            }
        }
        return pos;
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
            sb.append("\"leaseExpirations\":").append(w.leaseExpirations()).append(',');
            str(sb, "ip", w.remoteIp());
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
                <thead><tr><th>Worker</th><th>IP</th><th>Status</th><th>Device</th><th>Threads</th><th>Adaptive chunk size</th>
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
                cell(tr, w.workerId); cell(tr, w.ip || '-'); cell(tr, w.status, w.status); cell(tr, w.deviceType, w.deviceType);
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

    private static final String MOBILE_PAGE = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
            <meta charset="utf-8">
            <meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1">
            <title>Mobile WebWorker Node</title>
            <style>
            :root { --bg:#0f1218; --card:#181d27; --line:#262d3b; --text:#e6e9f0; --mute:#8b93a7;
                    --ok:#2fd27a; --bad:#ff5d6c; --warn:#f5b942; --acc:#5aa2ff; }
            * { box-sizing:border-box; }
            body { margin:0; background:var(--bg); color:var(--text);
                   font:15px/1.45 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
            main { max-width:480px; margin:0 auto; padding:20px 16px; }
            h1 { margin:0 0 6px; font-size:20px; }
            .sub { color:var(--mute); font-size:13px; margin:0 0 18px; }
            .card { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:16px; margin-bottom:14px; }
            .row { display:flex; justify-content:space-between; align-items:center; gap:10px; }
            .badge { padding:4px 12px; border-radius:20px; font-size:12px; font-weight:700; }
            .IDLE { background:#232a3a; color:var(--mute); }
            .RUNNING { background:#12392a; color:var(--ok); }
            .FOUND { background:#12392a; color:var(--ok); }
            .ABORTED, .NOT_FOUND, .STOPPED { background:#3f1820; color:var(--bad); }
            .grid { display:grid; grid-template-columns:1fr 1fr; gap:12px; margin-bottom:14px; }
            .metric h3 { margin:0 0 4px; font-size:11px; color:var(--mute); text-transform:uppercase; }
            .big { font-size:24px; font-weight:700; }
            .mono { font-family:ui-monospace, Consolas, monospace; font-size:12px; color:var(--mute); word-break:break-all; }
            button { width:100%; padding:15px; border:0; border-radius:12px; font-size:16px; font-weight:700;
                     cursor:pointer; color:#0b1018; background:var(--ok); }
            button.stop { background:var(--bad); color:#fff; }
            </style>
            </head>
            <body>
            <main>
              <h1>Mobile Browser Worker</h1>
              <p class="sub">Zero-install LAN node (2 Pure-JS SHA-256 WebWorkers)</p>
              <div class="card">
                <div class="row"><strong>Status</strong><span id="badge" class="badge IDLE">IDLE</span></div>
                <div class="mono" id="info" style="margin-top:10px">Ready to join cluster</div>
              </div>
              <div class="grid">
                <div class="card metric"><h3>Live Speed</h3><div class="big" id="speed">0 H/s</div></div>
                <div class="card metric"><h3>Chunks Done</h3><div class="big" id="chunks">0</div></div>
              </div>
              <div class="card metric"><h3>Total Hashes</h3><div class="big" id="hashes">0</div>
                <div class="mono" id="wid" style="margin-top:6px"></div></div>
              <button id="btn">Join Cluster</button>
            </main>
            <script>
            var WORKER_SRC = [
              'var K = new Int32Array([',
              '0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,',
              '0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,',
              '0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,',
              '0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,',
              '0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,',
              '0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,',
              '0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,',
              '0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2',
              ']);',
              'var W = new Int32Array(64);',
              'function sha256Match(buf, len, t0,t1,t2,t3,t4,t5,t6,t7) {',
              '  for (var i = 0; i < 16; i++) W[i] = 0;',
              '  for (var i = 0; i < len; i++) W[i >> 2] |= (buf[i] & 0xff) << (24 - ((i & 3) << 3));',
              '  W[len >> 2] |= 0x80 << (24 - ((len & 3) << 3));',
              '  W[15] = len << 3;',
              '  for (var i = 16; i < 64; i++) {',
              '    var w15 = W[i - 15], w2 = W[i - 2];',
              '    var s0 = ((w15 >>> 7) | (w15 << 25)) ^ ((w15 >>> 18) | (w15 << 14)) ^ (w15 >>> 3);',
              '    var s1 = ((w2 >>> 17) | (w2 << 15)) ^ ((w2 >>> 19) | (w2 << 13)) ^ (w2 >>> 10);',
              '    W[i] = (W[i - 16] + s0 + W[i - 7] + s1) | 0;',
              '  }',
              '  var a=0x6a09e667,b=0xbb67ae85,c=0x3c6ef372,d=0xa54ff53a,e=0x510e527f,f=0x9b05688c,g=0x1f83d9ab,h=0x5be0cd19;',
              '  for (var i = 0; i < 64; i++) {',
              '    var S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));',
              '    var ch = (e & f) ^ ((~e) & g);',
              '    var x1 = (h + S1 + ch + K[i] + W[i]) | 0;',
              '    var S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));',
              '    var maj = (a & b) ^ (a & c) ^ (b & c);',
              '    var x2 = (S0 + maj) | 0;',
              '    h = g; g = f; f = e; e = (d + x1) | 0;',
              '    d = c; c = b; b = a; a = (x1 + x2) | 0;',
              '  }',
              '  return ((a+0x6a09e667)|0)===t0 && ((b+0xbb67ae85)|0)===t1 && ((c+0x3c6ef372)|0)===t2 && ((d+0xa54ff53a)|0)===t3 &&',
              '         ((e+0x510e527f)|0)===t4 && ((f+0x9b05688c)|0)===t5 && ((g+0x1f83d9ab)|0)===t6 && ((h+0x5be0cd19)|0)===t7;',
              '}',
              'self.onmessage = function(ev) {',
              '  var task = ev.data;',
              '  var t0 = parseInt(task.targetHash.slice(0,8),16)|0;',
              '  var t1 = parseInt(task.targetHash.slice(8,16),16)|0;',
              '  var t2 = parseInt(task.targetHash.slice(16,24),16)|0;',
              '  var t3 = parseInt(task.targetHash.slice(24,32),16)|0;',
              '  var t4 = parseInt(task.targetHash.slice(32,40),16)|0;',
              '  var t5 = parseInt(task.targetHash.slice(40,48),16)|0;',
              '  var t6 = parseInt(task.targetHash.slice(48,56),16)|0;',
              '  var t7 = parseInt(task.targetHash.slice(56,64),16)|0;',
              '  var cs = task.charset, base = cs.length, len = task.length;',
              '  var codes = new Uint8Array(base);',
              '  for (var i = 0; i < base; i++) codes[i] = cs.charCodeAt(i);',
              '  var buf = new Uint8Array(len);',
              '  var tStart = Date.now(), done = 0, sinceProg = 0;',
              '  for (var idx = task.start; idx < task.end; idx++) {',
              '    var rem = idx;',
              '    for (var pos = len - 1; pos >= 0; pos--) {',
              '      buf[pos] = codes[rem % base];',
              '      rem = Math.floor(rem / base);',
              '    }',
              '    done++; sinceProg++;',
              '    if (sha256Match(buf, len, t0,t1,t2,t3,t4,t5,t6,t7)) {',
              '      var plain = String.fromCharCode.apply(null, buf);',
              '      self.postMessage({type:"DONE", result:"FOUND", plaintext:plain, chunkId:task.chunkId, leaseId:task.leaseId, hashesDone:done, durationMs:Math.max(1,Date.now()-tStart)});',
              '      return;',
              '    }',
              '    if (sinceProg >= 5000) { self.postMessage({type:"PROGRESS", delta:sinceProg}); sinceProg = 0; }',
              '  }',
              '  if (sinceProg > 0) self.postMessage({type:"PROGRESS", delta:sinceProg});',
              '  self.postMessage({type:"DONE", result:"NOT_FOUND", chunkId:task.chunkId, leaseId:task.leaseId, hashesDone:done, durationMs:Math.max(1,Date.now()-tStart)});',
              '};'
            ].join(String.fromCharCode(10));

            var NUM_WORKERS = 2;
            var running = false, workerId = null, workers = [], statusTimer = null, uiTimer = null;
            var totalHashes = 0, chunksDone = 0, startMs = 0, lastHashes = 0, lastSpeedMs = 0;

            function $(id) { return document.getElementById(id); }
            function fmt(n) {
              var u = ['', ' K', ' M', ' G'], i = 0;
              while (n >= 1000 && i < u.length - 1) { n /= 1000; i++; }
              return (i ? n.toFixed(2) : Math.round(n)) + u[i];
            }
            function setBadge(state, text) {
              var b = $('badge'); b.className = 'badge ' + state; b.textContent = state;
              if (text !== undefined) $('info').textContent = text;
            }
            function terminateAll() {
              workers.forEach(function (w) { try { w.terminate(); } catch (e) {} });
              workers = [];
              if (statusTimer !== null) { clearInterval(statusTimer); statusTimer = null; }
              if (uiTimer !== null) { clearInterval(uiTimer); uiTimer = null; }
            }
            function stopWork(finalState, detail, notifyServer) {
              if (!running && !notifyServer) return;
              running = false;
              terminateAll();
              $('btn').textContent = 'Join Cluster'; $('btn').className = '';
              setBadge(finalState, detail);
              if (notifyServer && workerId) {
                fetch('/api/mobile/stop', { method:'POST', headers:{'Content-Type':'application/json'},
                  body: JSON.stringify({ workerId: workerId }) }).catch(function(){});
              }
            }
            function requestChunk(slot, payload) {
              if (!running) return;
              fetch('/api/mobile/chunk', {
                method: 'POST', headers: {'Content-Type':'application/json'},
                body: JSON.stringify(payload)
              }).then(function (r) { return r.json(); }).then(function (res) {
                if (!running) return;
                if (res.action === 'CHUNK') {
                  workers[slot].postMessage(res);
                } else if (res.action === 'WAIT') {
                  setTimeout(function () { requestChunk(slot, { workerId: workerId }); }, res.retryAfterMs || 300);
                } else {
                  var msg = res.status === 'FOUND' ? ('FOUND: ' + res.plaintext) : ('Job ' + (res.status || 'ABORTED'));
                  stopWork(res.status || 'ABORTED', msg, false);
                }
              }).catch(function () {
                if (running) stopWork('STOPPED', 'Disconnected from coordinator', false);
              });
            }
            function startWork() {
              running = true; totalHashes = 0; chunksDone = 0;
              startMs = Date.now(); lastHashes = 0; lastSpeedMs = startMs;
              $('speed').textContent = '0 H/s'; $('chunks').textContent = '0'; $('hashes').textContent = '0';
              $('btn').textContent = 'Stop'; $('btn').className = 'stop';
              setBadge('RUNNING', 'Registering...');
              fetch('/api/mobile/register', {
                method: 'POST', headers: {'Content-Type':'application/json'},
                body: JSON.stringify({ cores: NUM_WORKERS })
              }).then(function (r) { return r.json(); }).then(function (reg) {
                if (!running) return;
                workerId = reg.workerId;
                $('wid').textContent = 'ID: ' + workerId;
                if (reg.status !== 'RUNNING') {
                  stopWork(reg.status, reg.plaintext ? ('FOUND: ' + reg.plaintext) : ('Job ' + reg.status), false);
                  return;
                }
                setBadge('RUNNING', 'Cracking L=' + reg.length + ' (' + reg.targetHash.slice(0, 12) + '...)');
                var blobUrl = URL.createObjectURL(new Blob([WORKER_SRC], { type: 'application/javascript' }));
                for (var s = 0; s < NUM_WORKERS; s++) {
                  (function (slot) {
                    var w = new Worker(blobUrl);
                    w.onmessage = function (ev) {
                      if (!running) return;
                      var d = ev.data;
                      if (d.type === 'PROGRESS') {
                        totalHashes += d.delta;
                      } else if (d.type === 'DONE') {
                        chunksDone++;
                        $('chunks').textContent = String(chunksDone);
                        requestChunk(slot, {
                          workerId: workerId, chunkId: d.chunkId, leaseId: d.leaseId,
                          result: d.result, plaintext: d.plaintext || '',
                          hashesDone: d.hashesDone, durationMs: d.durationMs
                        });
                      }
                    };
                    workers[slot] = w;
                    requestChunk(slot, { workerId: workerId });
                  })(s);
                }
                statusTimer = setInterval(function () {
                  if (!running) return;
                  fetch('/api/mobile/status?workerId=' + encodeURIComponent(workerId), { cache: 'no-store' })
                    .then(function (r) { return r.json(); }).then(function (st) {
                      if (running && st.status !== 'RUNNING') {
                        var msg = st.status === 'FOUND' ? ('FOUND: ' + st.plaintext) : ('Job ' + st.status);
                        stopWork(st.status, msg, false);
                      }
                    }).catch(function () {});
                }, 300);
                uiTimer = setInterval(function () {
                  var now = Date.now(), dt = (now - lastSpeedMs) / 1000;
                  if (dt > 0) {
                    var hps = (totalHashes - lastHashes) / dt;
                    $('speed').textContent = fmt(hps) + 'H/s';
                    lastHashes = totalHashes; lastSpeedMs = now;
                  }
                  $('hashes').textContent = fmt(totalHashes);
                }, 500);
              }).catch(function () {
                stopWork('STOPPED', 'Failed to reach coordinator', false);
              });
            }
            $('btn').addEventListener('click', function () {
              if (running) stopWork('STOPPED', 'Stopped by user', true);
              else startWork();
            });
            window.addEventListener('beforeunload', function () {
              if (running && workerId && navigator.sendBeacon) {
                navigator.sendBeacon('/api/mobile/stop', JSON.stringify({ workerId: workerId }));
              }
            });
            </script>
            </body>
            </html>
            """;
}
