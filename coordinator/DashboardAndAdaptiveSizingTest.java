package coordinator;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import network.TcpClient;
import protocol.ChunkTask;
import protocol.DeviceType;
import protocol.Message;
import worker.KeyspaceConverter;

/** Tests for adaptive chunk sizing and the live HTTP dashboard. */
public class DashboardAndAdaptiveSizingTest {
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final String CHARSET = KeyspaceConverter.DEFAULT_CHARSET;
    private static final String ZERO_HASH = "0".repeat(64);
    private static final long BASE = 1_000_000L;

    /** Sends HEARTBEAT every 100 ms with an increasing cumulative counter. */
    private static final class Heartbeater {
        private final Thread thread;
        private volatile boolean running = true;

        Heartbeater(TcpClient client, String id) {
            thread = new Thread(() -> {
                long hashes = 0;
                try {
                    while (running) {
                        hashes += 1_000;
                        client.send(new Message.Heartbeat(id, hashes));
                        Thread.sleep(100);
                    }
                } catch (IOException | InterruptedException ignored) {
                    // Connection closed or test over.
                }
            }, "test-heartbeater-" + id);
            thread.setDaemon(true);
            thread.start();
        }

        void stop() throws InterruptedException {
            running = false;
            thread.interrupt();
            thread.join(2000);
        }
    }

    public static void main(String[] args) throws Exception {
        Thread watchdog = new Thread(() -> {
            try {
                Thread.sleep(60_000);
            } catch (InterruptedException e) {
                return;
            }
            System.err.println("WATCHDOG: test hung");
            Runtime.getRuntime().halt(2);
        }, "test-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();

        testMobileGetsSmallerChunks();
        testSlowWorkersShrink();
        testDashboardEndpoints();
        testBrowserMobileEndpointsAndIp();
        testElapsedExcludesIdleWaitBeforeFirstWorker();
        testNoLeakedThreads();
        System.out.println("All DashboardAndAdaptiveSizingTest suites passed.");
    }

    // ------------------------------------------------------------------ helpers

    private static TcpClient register(CoordinatorServer c, String id, int cores, DeviceType type) throws IOException {
        TcpClient client = new TcpClient(c.port());
        client.send(new Message.Register(id, cores, type));
        return client;
    }

    private static ChunkTask request(TcpClient client, String id) throws IOException {
        client.send(new Message.GetChunk(id));
        Message reply = client.receive();
        check(reply instanceof Message.Chunk, id + " expected CHUNK, got " + reply);
        return ((Message.Chunk) reply).task();
    }

    private static long size(ChunkTask t) {
        return t.end() - t.start();
    }

    private static String get(HttpClient http, String url, String[] contentType, int[] status) throws Exception {
        HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        status[0] = r.statusCode();
        contentType[0] = r.headers().firstValue("Content-Type").orElse("");
        return r.body();
    }

    private static String postJson(HttpClient http, String url, String body, int[] status) throws Exception {
        HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        status[0] = r.statusCode();
        return r.body();
    }

    // ------------------------------------------------------------------ tests

    private static void testMobileGetsSmallerChunks() throws Exception {
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, ZERO_HASH, 5, CHARSET, BASE)) {
            c.start();
            try (TcpClient desktop = register(c, "desk", 8, DeviceType.DESKTOP);
                 TcpClient mobile = register(c, "mob", 4, DeviceType.MOBILE)) {
                long d = size(request(desktop, "desk"));
                long m = size(request(mobile, "mob"));
                check(d == 1_000_000L, "desktop chunk = " + d);
                check(m == 100_000L, "mobile chunk = " + m);
                check(m < d, "mobile must receive a strictly smaller chunk");
                check(c.session("mob").getCurrentChunkSize() == 100_000L, "session chunk size not recorded");
            }
        }
        System.out.println("[PASS] Test 1: MOBILE gets 100000, DESKTOP gets 1000000");
    }

    private static void testSlowWorkersShrink() throws Exception {
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, ZERO_HASH, 5, CHARSET, BASE,
                5_000, 400, 50)) {
            c.start();
            try (TcpClient fast = register(c, "fast", 8, DeviceType.DESKTOP);
                 TcpClient slow = register(c, "slow", 2, DeviceType.DESKTOP);
                 TcpClient lazy = register(c, "lazy", 2, DeviceType.DESKTOP);
                 TcpClient taker = register(c, "taker", 2, DeviceType.DESKTOP)) {
                // Fast worker: completes a full chunk instantly, keeps receiving the base size.
                ChunkTask f1 = request(fast, "fast");
                fast.send(new Message.Done("fast", f1.chunkId(), f1.leaseId(), size(f1)));
                ChunkTask f2 = request(fast, "fast");
                check(size(f2) == BASE, "fast worker next chunk = " + size(f2));
                fast.send(new Message.Done("fast", f2.chunkId(), f2.leaseId(), size(f2)));

                // Slow worker: reports very few hashes for a chunk held 150 ms -> tiny measured rate.
                ChunkTask s1 = request(slow, "slow");
                Thread.sleep(150);
                slow.send(new Message.Done("slow", s1.chunkId(), s1.leaseId(), 1_000));
                ChunkTask s2 = request(slow, "slow");
                check(size(s2) == 50_000L, "slow worker should be clamped to min 50000, got " + size(s2));
                slow.send(new Message.Done("slow", s2.chunkId(), s2.leaseId(), 50_000));

                // Lease expiration halves the cap for the next fresh chunk.
                ChunkTask l1 = request(lazy, "lazy");
                check(size(l1) == BASE, "lazy first chunk = " + size(l1));
                waitFor(() -> c.session("lazy").getLeaseExpirations() == 1, "lazy lease to expire");
                check(c.session("lazy").getStatus() == WorkerSession.Status.ALIVE, "lazy must stay ALIVE");
                ChunkTask t1 = request(taker, "taker"); // takes the requeued chunk first
                check(t1.chunkId() == l1.chunkId(), "taker should receive the requeued chunk");
                ChunkTask l2 = request(lazy, "lazy");
                check(size(l2) == BASE / 2, "lazy next fresh chunk should be halved, got " + size(l2));

                ChunkTask f3 = request(fast, "fast");
                check(size(f3) == BASE, "fast worker must still receive base size, got " + size(f3));
            }
        }
        System.out.println("[PASS] Test 2: slow throughput -> 50000, lease expiry halves cap, fast stays at 1000000");
    }

    private static void testDashboardEndpoints() throws Exception {
        String plaintext = "aaaak";
        String hash = KeyspaceConverter.sha256Hex(plaintext);
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, hash, 5, CHARSET, BASE, 300, 10_000, 50)) {
            check(c.dashboardPort() == -1, "dashboard should be disabled by default");
            c.enableDashboard(0);
            c.start();
            check(c.dashboardPort() > 0, "dashboard should be running");
            HttpClient http = HttpClient.newHttpClient();
            String base = "http://127.0.0.1:" + c.dashboardPort();
            String[] type = new String[1];
            int[] status = new int[1];

            try (TcpClient desk = register(c, "d1", 8, DeviceType.DESKTOP);
                 TcpClient mob = register(c, "m1", 4, DeviceType.MOBILE);
                 TcpClient silent = register(c, "s1", 2, DeviceType.DESKTOP)) {
                ChunkTask dTask = request(desk, "d1");
                ChunkTask mTask = request(mob, "m1");
                request(silent, "s1"); // then total silence
                Heartbeater hbD = new Heartbeater(desk, "d1");
                Heartbeater hbM = new Heartbeater(mob, "m1");
                try {
                    waitFor(() -> c.session("s1").isDead(), "s1 to be marked DEAD");

                    String page = get(http, base + "/", type, status);
                    check(status[0] == 200 && type[0].startsWith("text/html"), "GET / -> " + status[0] + " " + type[0]);
                    check(page.contains("<html") && page.contains("/api/metrics") && page.contains("Live Cluster Speed"),
                            "dashboard markup missing");
                    check(!page.contains("http://") && !page.contains("https://"), "page must not use external links");
                    check(page.contains("clearInterval(timer)") && page.contains("m.status !== 'RUNNING'"),
                            "page must stop polling on terminal status");
                    check(page.contains("<th>IP</th>"), "dashboard table must have IP column");
                    get(http, base + "/nope", type, status);
                    check(status[0] == 404, "unknown path should be 404");

                    String json = get(http, base + "/api/metrics", type, status);
                    check(status[0] == 200 && type[0].startsWith("application/json"), "metrics -> " + status[0] + " " + type[0]);
                    for (String key : new String[] {"\"status\":\"RUNNING\"", "\"progressPercent\"", "\"clusterHashesPerSec\"",
                            "\"ACTIVE\"", "\"DEAD\"", "\"MOBILE\"", "\"DESKTOP\"", "\"activeWorkers\":2",
                            "\"deadWorkers\":1", "\"totalWorkers\":3"}) {
                        check(json.contains(key), "metrics missing " + key + " in " + json);
                    }
                    check(json.contains("\"workerId\":\"m1\",\"deviceType\":\"MOBILE\",\"status\":\"ACTIVE\","
                            + "\"cores\":4,\"currentChunkSize\":100000,"), "mobile worker entry wrong: " + json);
                    check(json.contains("\"workerId\":\"d1\",\"deviceType\":\"DESKTOP\",\"status\":\"ACTIVE\","
                            + "\"cores\":8,\"currentChunkSize\":1000000,"), "desktop worker entry wrong: " + json);
                    check(json.contains("\"ip\":\"127.0.0.1\""), "TCP worker IP missing: " + json);
                    check(json.contains("\"workerId\":\"s1\",\"deviceType\":\"DESKTOP\",\"status\":\"DEAD\""),
                            "dead worker entry wrong: " + json);

                    // Complete d1's chunk -> exactly 1,000,000 candidates done (1.654 %).
                    desk.send(new Message.Done("d1", dTask.chunkId(), dTask.leaseId(), size(dTask)));
                    waitFor(() -> c.getDashboardSnapshot().completedCandidates() == 1_000_000L, "DONE accounted");

                    // d1 takes the requeued chunk of the dead worker, then reports the match.
                    ChunkTask next = request(desk, "d1");
                    desk.send(new Message.Found("d1", next.chunkId(), next.leaseId(), plaintext));
                    CoordinatorServer.JobResult r = c.awaitCompletion(10, TimeUnit.SECONDS);
                    check(r != null && r.found(), "job should be FOUND");

                    json = get(http, base + "/api/metrics", type, status);
                    check(json.contains("\"status\":\"FOUND\""), "status not FOUND: " + json);
                    check(json.contains("\"plaintext\":\"aaaak\""), "plaintext missing: " + json);
                    check(json.contains("\"winnerWorkerId\":\"d1\""), "winner missing: " + json);
                    check(json.contains("\"completedCandidates\":1000000,"), "completed candidates: " + json);
                    check(json.contains("\"progressPercent\":1.654,"), "progress: " + json);
                    check(json.contains("\"chunksCompleted\":1,"), "chunks completed: " + json);
                    check(mTask.end() - mTask.start() == 100_000L, "mobile task size");
                } finally {
                    hbD.stop();
                    hbM.stop();
                }
            }
        }
        System.out.println("[PASS] Test 3: dashboard HTML + JSON (ACTIVE/DEAD/MOBILE/DESKTOP, chunk sizes, FOUND, progress)");
    }

    private static void testBrowserMobileEndpointsAndIp() throws Exception {
        String plaintext = "aaaaa";
        String hash = KeyspaceConverter.sha256Hex(plaintext);
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, hash, 5, CHARSET, BASE, 2_000, 10_000, 50)) {
            c.enableDashboard(0);
            c.start();
            HttpClient http = HttpClient.newHttpClient();
            String base = "http://127.0.0.1:" + c.dashboardPort();
            String[] type = new String[1];
            int[] status = new int[1];

            // 1. GET /mobile serves clean Pure-JS WebWorker page (no crypto.subtle, no external links).
            String mobileHtml = get(http, base + "/mobile", type, status);
            check(status[0] == 200 && type[0].startsWith("text/html"), "GET /mobile -> " + status[0]);
            check(mobileHtml.contains("Join Cluster") && mobileHtml.contains("new Worker(")
                    && mobileHtml.contains("w.terminate()") && mobileHtml.contains("300"),
                    "mobile page missing required WebWorker / abort controls");
            check(!mobileHtml.contains("crypto.subtle"), "mobile page must NOT use crypto.subtle");
            check(!mobileHtml.contains("http://") && !mobileHtml.contains("https://"),
                    "mobile page must not use external links");

            // 2. Register mobile HTTP worker + connect a TCP desktop worker to verify ABORT broadcast.
            try (TcpClient tcp = register(c, "tcp-desk", 4, DeviceType.DESKTOP)) {
                String regJson = postJson(http, base + "/api/mobile/register", "{\"cores\":2}", status);
                check(status[0] == 200, "register status " + status[0]);
                var reg = DashboardServer.parseFlatJson(regJson);
                String workerId = reg.get("workerId");
                check(workerId != null && workerId.startsWith("mobile-web-"), "bad workerId: " + regJson);
                check(hash.equals(reg.get("targetHash")) && CHARSET.equals(reg.get("charset"))
                        && "5".equals(reg.get("length")), "register payload mismatch: " + regJson);

                // 3. Verify mobile HTTP worker appears in /api/metrics with MOBILE + remote IP.
                String metrics = get(http, base + "/api/metrics", type, status);
                check(metrics.contains("\"workerId\":\"" + workerId + "\",\"deviceType\":\"MOBILE\""),
                        "mobile worker missing in metrics: " + metrics);
                check(metrics.contains("\"ip\":\"127.0.0.1\""), "mobile IP missing in metrics: " + metrics);

                // 4. Pull first small adaptive chunk (1_000_000 / 20 = 50_000).
                String c1Json = postJson(http, base + "/api/mobile/chunk",
                        "{\"workerId\":\"" + workerId + "\"}", status);
                check(status[0] == 200, "chunk 1 status " + status[0]);
                var c1 = DashboardServer.parseFlatJson(c1Json);
                check("CHUNK".equals(c1.get("action")), "expected CHUNK, got " + c1Json);
                long start1 = Long.parseLong(c1.get("start"));
                long end1 = Long.parseLong(c1.get("end"));
                check(end1 - start1 == 50_000L, "browser mobile chunk size = " + (end1 - start1));

                // 5. Status is RUNNING while active.
                String st1 = get(http, base + "/api/mobile/status?workerId=" + workerId, type, status);
                check(status[0] == 200 && st1.contains("\"status\":\"RUNNING\""), "expected RUNNING, got " + st1);

                // 6. Report NOT_FOUND on chunk 0 and pull chunk 1.
                String c2Json = postJson(http, base + "/api/mobile/chunk",
                        "{\"workerId\":\"" + workerId + "\",\"chunkId\":" + c1.get("chunkId")
                                + ",\"leaseId\":" + c1.get("leaseId")
                                + ",\"result\":\"NOT_FOUND\",\"hashesDone\":50000,\"durationMs\":500}",
                        status);
                var c2 = DashboardServer.parseFlatJson(c2Json);
                check("CHUNK".equals(c2.get("action")), "expected 2nd CHUNK, got " + c2Json);
                check(c.session(workerId).getChunksCompleted() == 1, "mobile chunk completion not recorded");

                // 7. Report FOUND on chunk 1 -> job completes, TCP worker gets ABORT, mobile gets ABORT.
                String doneJson = postJson(http, base + "/api/mobile/chunk",
                        "{\"workerId\":\"" + workerId + "\",\"chunkId\":" + c2.get("chunkId")
                                + ",\"leaseId\":" + c2.get("leaseId")
                                + ",\"result\":\"FOUND\",\"plaintext\":\"" + plaintext
                                + "\",\"hashesDone\":1000,\"durationMs\":20}",
                        status);
                check(doneJson.contains("\"action\":\"ABORT\"") && doneJson.contains("\"status\":\"FOUND\""),
                        "expected ABORT/FOUND, got " + doneJson);

                CoordinatorServer.JobResult r = c.awaitCompletion(10, TimeUnit.SECONDS);
                check(r != null && r.found() && plaintext.equals(r.plaintext())
                        && workerId.equals(r.winnerWorkerId()), "job result mismatch: " + r);

                Message tcpAbort = tcp.receive();
                check(tcpAbort instanceof Message.Abort a && plaintext.equals(a.plaintext()),
                        "TCP worker did not receive ABORT after mobile FOUND: " + tcpAbort);

                String st2 = get(http, base + "/api/mobile/status", type, status);
                check(st2.contains("\"status\":\"FOUND\"") && st2.contains("\"plaintext\":\"aaaaa\""),
                        "status after FOUND: " + st2);
            }
        }
        System.out.println("[PASS] Test 4: browser /mobile page, Pure-JS SHA-256, adaptive 50k chunks, IP column, FOUND/ABORT");
    }

    private static void testElapsedExcludesIdleWaitBeforeFirstWorker() throws Exception {
        String plaintext = "aaaaa";
        String hash = KeyspaceConverter.sha256Hex(plaintext);

        // Case 1: Stop before any worker ever joins -> elapsedMillis == 0.
        try (CoordinatorServer idleOnly = new CoordinatorServer(LOOPBACK, 0, hash, 5, CHARSET, BASE)) {
            idleOnly.start();
            Thread.sleep(150);
            idleOnly.stop();
            CoordinatorServer.JobResult r = idleOnly.awaitCompletion(5, TimeUnit.SECONDS);
            check(r != null && r.elapsedMillis() == 0, "expected 0 ms with no workers, got " + r);
        }

        // Case 2: Sleep 450 ms idle before first worker connects -> elapsed stays 0 while idle and excludes the wait.
        try (CoordinatorServer c = new CoordinatorServer(LOOPBACK, 0, hash, 5, CHARSET, BASE)) {
            c.enableDashboard(0);
            c.start();
            HttpClient http = HttpClient.newHttpClient();
            String metricsUrl = "http://127.0.0.1:" + c.dashboardPort() + "/api/metrics";
            String[] type = new String[1];
            int[] status = new int[1];

            Thread.sleep(450);
            String beforeJson = get(http, metricsUrl, type, status);
            check(status[0] == 200, "metrics status " + status[0]);
            check(beforeJson.contains("\"elapsedMillis\":0,"), "idle elapsed must be 0: " + beforeJson);
            check(beforeJson.contains("\"averageHashesPerSec\":0.0,"), "idle avg must be 0.0: " + beforeJson);

            try (TcpClient w = register(c, "late-worker", 2, DeviceType.DESKTOP)) {
                ChunkTask t = request(w, "late-worker");
                w.send(new Message.Found("late-worker", t.chunkId(), t.leaseId(), plaintext));
                CoordinatorServer.JobResult r = c.awaitCompletion(5, TimeUnit.SECONDS);
                check(r != null && r.found(), "expected FOUND");
                check(r.elapsedMillis() < 350, "idle 450ms wait polluted elapsedMillis: " + r.elapsedMillis());
            }
        }
        System.out.println("[PASS] Test 5: elapsed timer excludes idle wait before first worker (and 0 ms if none join)");
    }

    private static void testNoLeakedThreads() throws Exception {
        List<String> leaked = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 5000;
        do {
            leaked.clear();
            for (Thread t : Thread.getAllStackTraces().keySet()) {
                String n = t.getName();
                if (t.isAlive() && (n.startsWith("coordinator-dashboard-http-") || n.equals("coordinator-lease-tracker")
                        || n.equals("tcp-accept") || n.startsWith("worker-reader-")
                        || n.startsWith("worker-heartbeat-") || n.startsWith("cracker-worker-"))) {
                    leaked.add(n);
                }
            }
            if (!leaked.isEmpty()) {
                Thread.sleep(50);
            }
        } while (!leaked.isEmpty() && System.currentTimeMillis() < deadline);
        check(leaked.isEmpty(), "leaked threads: " + leaked);
        System.out.println("[PASS] Test 4: no leaked dashboard / lease-tracker / tcp / worker threads");
    }

    private static void waitFor(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (!condition.getAsBoolean()) {
            check(System.currentTimeMillis() < deadline, "timed out waiting for " + what);
            Thread.sleep(10);
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
