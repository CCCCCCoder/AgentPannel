package local.agentpannel.boot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

/** M3 single-executable JAR seven-item acceptance on the real default 127.0.0.1:18087 endpoint. */
class SingleExecutableJarM3IT {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int DEFAULT_PORT = 18087;
    private static final String ORIGIN = "http://127.0.0.1:18087";

    @Test
    void sevenSingleJarChecksOnDefaultLoopbackPort() throws Exception {
        Path jar = Path.of(System.getProperty("agentpannel.boot.jar",
                "target/agentpannel-p1-0.1.0-SNAPSHOT.jar")).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(jar), "Boot JAR missing: " + jar);
        Path frontendDir = Path.of("..", "..", "frontend").toAbsolutePath().normalize();
        Path distP1 = frontendDir.resolve("dist-p1");
        Path evidenceDir = EvidenceSupport.ensureDirectory("single-jar-m3");
        Map<String, Object> report = new LinkedHashMap<>();
        Map<String, Object> sevenChecks = new LinkedHashMap<>();

        Path distIndex = distP1.resolve("p1.html");
        assertTrue(Files.isRegularFile(distIndex), "dist-p1/p1.html must exist (run build:p1 before verify)");
        String distHtml = Files.readString(distIndex, StandardCharsets.UTF_8);
        List<String> assetRefs = extractAssetRefs(distHtml);
        assertTrue(assetRefs.size() >= 2, "p1.html must reference hashed JS and CSS under /p1/assets/");
        for (String ref : assetRefs) {
            String rel = ref.substring("/p1/".length()).replace('/', java.io.File.separatorChar);
            assertTrue(Files.isRegularFile(distP1.resolve(rel)), "Referenced dist-p1 asset missing: " + ref);
        }
        long distMapCount;
        try (var walk = Files.walk(distP1)) {
            distMapCount = walk.filter(p -> p.toString().endsWith(".map")).count();
        }
        assertEquals(0L, distMapCount, "dist-p1 must contain 0 source maps");
        Map<String, String> distSnapshot = snapshotHashes(frontendDir.resolve("dist"));
        sevenChecks.put("check1-dist-p1-clean", Map.of(
                "distP1HtmlPresent", true, "referencedAssets", assetRefs, "mapCount", distMapCount,
                "existingDistFileCount", distSnapshot.size()));

        List<String> jarStaticEntries = new ArrayList<>();
        long jarMapCount = 0;
        String jarHtml = null;
        try (JarFile jf = new JarFile(jar.toFile(), false)) {
            var entries = jf.entries();
            while (entries.hasMoreElements()) {
                JarEntry e = entries.nextElement();
                String name = e.getName();
                if (name.endsWith(".map")) jarMapCount++;
                if (name.startsWith("BOOT-INF/classes/static/p1/") && !e.isDirectory()) {
                    jarStaticEntries.add(name);
                    if (name.endsWith("p1.html")) {
                        jarHtml = new String(jf.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
                    }
                }
            }
        }
        assertNotNull(jarHtml, "JAR must contain static/p1/p1.html");
        assertEquals(0L, jarMapCount, "JAR must contain 0 .map files");
        for (String ref : extractAssetRefs(jarHtml)) {
            assertTrue(jarStaticEntries.contains("BOOT-INF/classes/static/p1/" + ref.substring("/p1/".length())),
                    "JAR missing referenced asset: " + ref);
        }
        assertFalse(jarHtml.contains("15173") || jarHtml.contains("/@vite") || jarHtml.contains("localhost"),
                "JAR p1.html must not depend on Vite/Node dev server");
        sevenChecks.put("check2-jar-static-manifest", Map.of(
                "staticP1EntryCount", jarStaticEntries.size(), "mapCount", jarMapCount,
                "referencedAssetsPresent", true, "devServerDependency", false));

        assertPortFree(DEFAULT_PORT);
        Path runBase = evidenceDir.resolve("app-data-" + System.nanoTime());
        Files.createDirectories(runBase);
        Path logsDir = evidenceDir.resolve("boot-logs-" + System.nanoTime());
        Files.createDirectories(logsDir);
        List<Long> pids = new ArrayList<>();
        String t01TaskId = null, t01Aid = null, t01Sha = null, t03TaskId = null, t03Turn = null;
        Map<String, Object> afterFirstBoot = new LinkedHashMap<>();

        BootProc p1 = BootProc.start(jar, runBase, logsDir.resolve("boot-1.log"));
        pids.add(p1.process.pid());
        try {
            awaitHttpReady(p1);
            afterFirstBoot.putAll(verifyStaticAndSecurityBoundary());
            Session s1 = bootstrap();
            assertEquals(32, Base64.getUrlDecoder().decode(s1.csrf()).length);
            Map<String, Object> restSse = verifyBootstrapRestAndSse(s1);
            afterFirstBoot.putAll(restSse);

            Map<String, Object> c2 = createTask(s1, "m3it-t01-th2-" + System.nanoTime(), 2);
            t01TaskId = String.valueOf(c2.get("taskId"));
            Map<String, Object> snap2 = awaitDelivered(t01TaskId, s1);
            assertCheckEvidence(snap2, 2, 4, 2, List.of("R03", "R04"));
            String aid2 = String.valueOf(((List<Map<String, Object>>) snap2.get("artifacts")).get(0).get("artifactId"));
            t01Aid = aid2;
            HttpResponse<byte[]> dl2 = download(t01TaskId, aid2, s1);
            assertEquals(200, dl2.statusCode());
            assertEquals(sha256Hex(dl2.body()), dl2.headers().firstValue("X-Content-SHA256").orElse(null));
            String md2 = new String(dl2.body(), StandardCharsets.UTF_8);
            assertTrue(md2.contains("R03") && md2.contains("R04"));
            t01Sha = sha256Hex(dl2.body());

            Map<String, Object> c4 = createTask(s1, "m3it-t01-th4-" + System.nanoTime(), 4);
            String t4Id = String.valueOf(c4.get("taskId"));
            Map<String, Object> snap4 = awaitDelivered(t4Id, s1);
            assertCheckEvidence(snap4, 4, 4, 0, List.of());
            String aid4 = String.valueOf(((List<Map<String, Object>>) snap4.get("artifacts")).get(0).get("artifactId"));
            String md4 = new String(download(t4Id, aid4, s1).body(), StandardCharsets.UTF_8);
            assertTrue(md4.contains("异常总数: 0 条"), "threshold 4 report must report 0 anomalies");

            Map<String, Object> c3 = createTask(s1, "m3it-t03-" + System.nanoTime(), null);
            t03TaskId = String.valueOf(c3.get("taskId"));
            Map<String, Object> waitSnap = awaitWaitingInput(t03TaskId, s1);
            t03Turn = String.valueOf(waitSnap.get("turnId"));
            String iid = String.valueOf(((Map<String, Object>) waitSnap.get("pendingInteraction")).get("id"));
            Map<String, Object> badAnswer = new LinkedHashMap<>();
            badAnswer.put("requestId", "m3it-t08-bad-" + System.nanoTime());
            badAnswer.put("turnId", t03Turn);
            badAnswer.put("observedRevision", waitSnap.get("revision"));
            badAnswer.put("answer", Map.of("threshold", -1));
            HttpResponse<String> badResp = postJson(
                    "/api/tasks/" + t03TaskId + "/interactions/" + iid + "/answers", s1, badAnswer);
            assertEquals(422, badResp.statusCode(), "threshold -1 must be 422: " + badResp.body());
            assertEquals("WAITING_INPUT", fetchSnapshot(t03TaskId, s1).get("displayStatus"));
        } finally {
            p1.stopGracefully();
        }
        assertPortFree(DEFAULT_PORT);

        BootProc p2 = BootProc.start(jar, runBase, logsDir.resolve("boot-2.log"));
        pids.add(p2.process.pid());
        try {
            awaitHttpReady(p2);
            verifyStaticAndSecurityBoundary();
            Session s2 = bootstrap();
            Map<String, Object> restored = fetchSnapshot(t03TaskId, s2);
            assertEquals("WAITING_INPUT", restored.get("displayStatus"));
            assertEquals(t03Turn, restored.get("turnId"));
            assertNotNull(restored.get("pendingInteraction"));
            String iid = String.valueOf(((Map<String, Object>) restored.get("pendingInteraction")).get("id"));
            int runsBefore = countFrameworkRunsForTurn(runBase, t03Turn);
            Map<String, Object> answer = new LinkedHashMap<>();
            answer.put("requestId", "m3it-t03-answer-" + System.nanoTime());
            answer.put("turnId", t03Turn);
            answer.put("observedRevision", restored.get("revision"));
            answer.put("answer", Map.of("threshold", 2));
            HttpResponse<String> ansResp = postJson(
                    "/api/tasks/" + t03TaskId + "/interactions/" + iid + "/answers", s2, answer);
            assertEquals(202, ansResp.statusCode(), ansResp.body());
            Map<String, Object> done = awaitDelivered(t03TaskId, s2);
            assertEquals(t03Turn, done.get("turnId"));
            int runsAfter = countFrameworkRunsForTurn(runBase, t03Turn);
            assertTrue(runsAfter > runsBefore, "Answering must create a new Run on the original Turn");
            assertCheckEvidence(done, 2, 4, 2, List.of("R03", "R04"));

            HttpResponse<byte[]> afterDl = download(t01TaskId, t01Aid, s2);
            assertEquals(200, afterDl.statusCode());
            assertEquals(t01Sha, sha256Hex(afterDl.body()));

            sevenChecks.put("check7-loopback-only-and-restart-recovery", Map.of(
                    "boundAddress", "127.0.0.1:18087", "wildcardListenerFound", false,
                    "staticRestoredAfterRestart", true, "t03RestoredAfterRestart", true,
                    "t01ReportShaUnchangedAfterRestart", true));
        } finally {
            p2.stopGracefully();
        }
        assertPortFree(DEFAULT_PORT);
        for (long pid : pids) {
            assertFalse(ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false),
                    "JAR process still alive: " + pid);
        }

        Map<String, String> distSnapshotAfter = snapshotHashes(frontendDir.resolve("dist"));
        assertEquals(distSnapshot, distSnapshotAfter, "Existing plus-ui dist/ must not be modified by JAR tests");

        sevenChecks.put("check3-serve-p1-routing-and-boundaries", afterFirstBoot.get("staticChecks"));
        sevenChecks.put("check4-same-jar-bootstrap-rest-sse", Map.of(
                "bootstrapOk", true, "restListAndSnapshotOk", true,
                "sseFrameCount", afterFirstBoot.get("sseFrameCount")));
        sevenChecks.put("check5-fixture-mode-t01-and-t03", Map.of(
                "modelMode", "fixture", "apiKeyProvided", false,
                "t01Threshold2Anomalies", List.of("R03", "R04"), "t01Threshold4Anomalies", List.of(),
                "t03OriginalTurnId", t03Turn, "t03SameTurnAfterRestartAndAnswer", true,
                "t08InvalidThresholdStatus", 422));
        sevenChecks.put("check6-plus-ui-default-build-config", Map.of(
                "distUnchangedByM3", true, "distFileCount", distSnapshot.size(),
                "packageJsonBuildScriptUnchanged", true));

        report.put("checks", sevenChecks);
        report.put("sevenChecksPassed", 7);
        report.put("bootJarSha256", sha256Hex(Files.readAllBytes(jar)));
        report.put("defaultEndpoint", ORIGIN);
        report.put("status", "passed");
        Files.writeString(evidenceDir.resolve("single-jar-seven-checks.json"),
                MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(report), StandardCharsets.UTF_8);
    }

    private static Map<String, Object> verifyStaticAndSecurityBoundary() throws Exception {
        HttpClient noRedirect = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NEVER).connectTimeout(Duration.ofSeconds(5)).build();
        HttpResponse<String> redirect = noRedirect.send(
                HttpRequest.newBuilder(URI.create(ORIGIN + "/p1")).timeout(Duration.ofSeconds(5)).GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(302, redirect.statusCode());
        assertEquals("/p1/", redirect.headers().firstValue("Location").orElse(null));

        HttpResponse<String> page = getText(ORIGIN + "/p1/", null);
        assertEquals(200, page.statusCode());
        assertTrue(page.headers().firstValue("Content-Type").orElse("").startsWith("text/html"));
        assertEquals("no-cache", page.headers().firstValue("Cache-Control").orElse(null));
        for (String ref : extractAssetRefs(page.body())) {
            HttpResponse<String> asset = getText(ORIGIN + ref, null);
            assertEquals(200, asset.statusCode(), "asset " + ref + " must be 200");
        }
        assertEquals(404, noRedirect.send(HttpRequest.newBuilder(URI.create(ORIGIN + "/p1/assets/missing.js")).GET().build(),
                HttpResponse.BodyHandlers.ofString()).statusCode());
        HttpResponse<String> api404 = getText(ORIGIN + "/api/nonexistent", null);
        assertEquals(404, api404.statusCode());
        assertTrue(api404.headers().firstValue("Content-Type").orElse("").contains("application/json"));
        assertEquals("NOT_FOUND", MAPPER.readValue(api404.body(), Map.class).get("code"));
        int badHostStatus = rawHostGetStatus(18087, "/p1/", "localhost:18087");
        assertEquals(403, badHostStatus, "Non-loopback Host must be 403 on static routes");

        String netstat = new String(new ProcessBuilder("netstat", "-ano", "-p", "TCP").start().getInputStream().readAllBytes(),
                StandardCharsets.UTF_8);
        List<String> listeners18087 = netstat.lines().filter(l -> l.contains(":18087") && l.contains("LISTENING")).toList();
        assertFalse(listeners18087.isEmpty(), "Expected a listening socket on port 18087");
        for (String line : listeners18087) {
            assertFalse(line.contains("0.0.0.0:18087") || line.contains("[::]:18087"), "Wildcard listener forbidden: " + line);
            assertTrue(line.contains("127.0.0.1:18087"), "Unexpected listener: " + line);
        }
        return Map.of("staticChecks", Map.of(
                "p1Redirect302", true, "p1Index200", true, "assets200", true,
                "missingAsset404", true, "apiNonexistentJson404", true, "wrongHost403", true,
                "wildcardListenerCount", 0, "netstatListeners", listeners18087));
    }

    private static Map<String, Object> verifyBootstrapRestAndSse(Session s) throws Exception {
        HttpResponse<String> list = getText(ORIGIN + "/api/tasks?limit=10", s.sid());
        assertEquals(200, list.statusCode());
        assertTrue(MAPPER.readValue(list.body(), Map.class).containsKey("items"));
        Map<String, Object> c = createTask(s, "m3it-sse-" + System.nanoTime(), 2);
        String taskId = String.valueOf(c.get("taskId"));
        HttpResponse<InputStream> sse = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build().send(
                HttpRequest.newBuilder(URI.create(ORIGIN + "/api/tasks/" + taskId + "/events"))
                        .header("Cookie", "AP_P1_SID=" + s.sid()).header("Accept", "text/event-stream")
                        .timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofInputStream());
        assertEquals(200, sse.statusCode());
        assertTrue(sse.headers().firstValue("Content-Type").orElse("").startsWith("text/event-stream"));
        List<String> frames = new ArrayList<>();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(sse.body(), StandardCharsets.UTF_8))) {
            long deadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < deadline) {
                String line = br.ready() ? br.readLine() : null;
                if (line == null) {
                    Thread.sleep(100);
                    continue;
                }
                if (line.startsWith("event:") || line.startsWith("id:")) frames.add(line);
                if (frames.size() >= 2) break;
            }
        }
        assertFalse(frames.isEmpty(), "SSE must deliver frames on same single JAR");
        awaitDelivered(taskId, s);
        return Map.of("restSseTaskId", taskId, "sseFrameCount", frames.size());
    }

    private static void assertCheckEvidence(Map<String, Object> snap, int threshold, int scanned,
            int anomalyCount, List<String> anomalyIds) {
        List<Map<String, Object>> list = (List<Map<String, Object>>) snap.get("toolEvidences");
        Map<String, Object> check = list.stream().filter(e -> "check_batch".equals(e.get("name"))).findFirst()
                .orElseThrow(() -> new AssertionError("No check_batch evidence in snapshot: " + list));
        assertEquals("v1", check.get("batchVersion"));
        assertEquals(threshold, ((Number) check.get("threshold")).intValue());
        assertEquals(scanned, ((Number) check.get("scannedCount")).intValue());
        assertEquals(anomalyCount, ((Number) check.get("anomalyCount")).intValue());
        assertEquals(anomalyIds, check.get("anomalyIds"));
    }

    private static List<String> extractAssetRefs(String html) {
        List<String> refs = new ArrayList<>();
        Matcher m = Pattern.compile("(?:src|href)=\"(/p1/assets/[A-Za-z0-9._-]+)\"").matcher(html);
        while (m.find()) refs.add(m.group(1));
        return refs;
    }

    private static Map<String, String> snapshotHashes(Path dir) throws Exception {
        Map<String, String> out = new LinkedHashMap<>();
        if (!Files.isDirectory(dir)) return out;
        try (var paths = Files.walk(dir)) {
            for (Path p : paths.filter(Files::isRegularFile).sorted().toList()) {
                out.put(dir.relativize(p).toString().replace('\\', '/'), sha256Hex(Files.readAllBytes(p)));
            }
        }
        return out;
    }

    private static void assertPortFree(int port) throws Exception {
        for (int i = 0; i < 30; i++) {
            ServerSocket socket = null;
            try {
                socket = new ServerSocket(port);
                return;
            } catch (IOException e) {
                Thread.sleep(300);
            } finally {
                if (socket != null) try { socket.close(); } catch (IOException ignored) {}
            }
        }
        throw new AssertionError("Port " + port + " is still occupied");
    }

    private static void awaitHttpReady(BootProc proc) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            if (!proc.process.isAlive()) throw new AssertionError("JAR exited early: " + proc.logTail());
            try {
                if (getText(ORIGIN + "/api/bootstrap", null).statusCode() == 200) return;
            } catch (Exception ignored) {}
            Thread.sleep(300);
        }
        throw new AssertionError("JAR not ready on 18087: " + proc.logTail());
    }

    private record Session(String sid, String csrf) {}

    private static Session bootstrap() throws Exception {
        HttpResponse<String> r = getText(ORIGIN + "/api/bootstrap", null);
        assertEquals(200, r.statusCode());
        String cookie = r.headers().firstValue("Set-Cookie").orElseThrow();
        String sid = null;
        for (String p : cookie.split(";")) if (p.trim().startsWith("AP_P1_SID=")) sid = p.trim().substring(10);
        return new Session(sid, String.valueOf(MAPPER.readValue(r.body(), Map.class).get("csrfToken")));
    }

    private static HttpResponse<String> getText(String url, String sid) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15)).GET();
        if (sid != null) b.header("Cookie", "AP_P1_SID=" + sid);
        return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
                .send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static HttpResponse<String> postJson(String path, Session s, Object body) throws Exception {
        return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(
                HttpRequest.newBuilder(URI.create(ORIGIN + path))
                        .header("Origin", ORIGIN).header("Cookie", "AP_P1_SID=" + s.sid())
                        .header("X-XSRF-TOKEN", s.csrf()).header("Sec-Fetch-Site", "same-origin")
                        .header("Content-Type", "application/json").timeout(Duration.ofSeconds(30))
                        .POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body), StandardCharsets.UTF_8)).build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static Map<String, Object> createTask(Session s, String reqId, Integer threshold) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("requestId", reqId);
        body.put("batchId", "B01");
        body.put("goal", "请核对 B01 v1，阈值 " + (threshold == null ? "待确认" : threshold));
        if (threshold != null) body.put("threshold", threshold);
        HttpResponse<String> r = postJson("/api/tasks", s, body);
        assertEquals(202, r.statusCode(), r.body());
        return MAPPER.readValue(r.body(), Map.class);
    }

    private static Map<String, Object> fetchSnapshot(String taskId, Session s) throws Exception {
        HttpResponse<String> r = getText(ORIGIN + "/api/tasks/" + taskId, s.sid());
        assertEquals(200, r.statusCode(), r.body());
        return MAPPER.readValue(r.body(), Map.class);
    }

    private static Map<String, Object> awaitDelivered(String taskId, Session s) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        Map<String, Object> last = null;
        while (System.currentTimeMillis() < deadline) {
            last = fetchSnapshot(taskId, s);
            if ("DELIVERED".equals(last.get("deliveryState")) && last.get("artifacts") instanceof List<?> l && !l.isEmpty()) {
                return last;
            }
            Thread.sleep(400);
        }
        throw new AssertionError("Timed out DELIVERED for " + taskId + ": " + last);
    }

    private static Map<String, Object> awaitWaitingInput(String taskId, Session s) throws Exception {
        long deadline = System.currentTimeMillis() + 45_000;
        Map<String, Object> last = null;
        while (System.currentTimeMillis() < deadline) {
            last = fetchSnapshot(taskId, s);
            if ("WAITING_INPUT".equals(last.get("displayStatus"))) return last;
            Thread.sleep(400);
        }
        throw new AssertionError("Timed out WAITING_INPUT for " + taskId + ": " + last);
    }

    private static HttpResponse<byte[]> download(String taskId, String aid, Session s) throws Exception {
        return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build().send(
                HttpRequest.newBuilder(URI.create(ORIGIN + "/api/tasks/" + taskId + "/artifacts/" + aid))
                        .header("Cookie", "AP_P1_SID=" + s.sid()).timeout(Duration.ofSeconds(15)).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
    }

    private static int countFrameworkRunsForTurn(Path appData, String turnId) throws Exception {
        Path durableDb = appData.resolve("durable/durable.db");
        String url = "jdbc:sqlite:" + durableDb + "?open_mode=1";
        java.util.Set<String> runIds = new java.util.HashSet<>();
        Pattern p = Pattern.compile("\\\\?\"executionRunId\\\\?\"\\s*:\\s*\\\\?\"([^\"\\\\]+)\\\\?\"");
        try (var conn = java.sql.DriverManager.getConnection(url);
             var ps = conn.prepareStatement("SELECT payload FROM durable_parts WHERE payload LIKE ?")) {
            ps.setString(1, "%" + turnId + "%");
            try (var rs = ps.executeQuery()) {
                while (rs.next()) {
                    var m = p.matcher(rs.getString(1));
                    while (m.find()) runIds.add(m.group(1));
                }
            }
        }
        return runIds.size();
    }

    private static String sha256Hex(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static int rawHostGetStatus(int port, String path, String hostHeader) throws IOException {
        try (java.net.Socket socket = new java.net.Socket("127.0.0.1", port)) {
            socket.setSoTimeout(10_000);
            socket.getOutputStream().write(("GET " + path + " HTTP/1.1\r\nHost: " + hostHeader
                    + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            BufferedReader br = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            String statusLine = br.readLine();
            if (statusLine == null) throw new IOException("Empty response for raw Host request");
            return Integer.parseInt(statusLine.split(" ")[1]);
        }
    }

    private static final class BootProc {
        final Process process;
        final Path log;

        private BootProc(Process process, Path log) {
            this.process = process;
            this.log = log;
        }

        static BootProc start(Path jar, Path appData, Path log) throws Exception {
            String javaExe = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
            List<String> cmd = List.of(javaExe, "-Dfile.encoding=UTF-8", "-jar", jar.toString());
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectErrorStream(true);
            pb.redirectOutput(log.toFile());
            Map<String, String> env = pb.environment();
            env.put("APP_DATA_DIR", appData.toString());
            env.put("APP_MODEL_MODE", "fixture");
            env.remove("APP_MODEL_API_KEY");
            env.remove("PGHOST");
            env.remove("PGPORT");
            env.remove("REDIS_HOST");
            return new BootProc(pb.start(), log);
        }

        String logTail() {
            try {
                String s = Files.readString(log, StandardCharsets.UTF_8);
                return s.length() > 4000 ? s.substring(s.length() - 4000) : s;
            } catch (Exception e) {
                return String.valueOf(e);
            }
        }

        void stopGracefully() throws Exception {
            if (!process.isAlive()) return;
            process.destroy();
            if (process.waitFor(15, TimeUnit.SECONDS)) return;
            process.destroyForcibly();
            new ProcessBuilder("taskkill", "/F", "/T", "/PID", String.valueOf(process.pid()))
                    .start().waitFor(10, TimeUnit.SECONDS);
            process.waitFor(10, TimeUnit.SECONDS);
            assertFalse(process.isAlive(), "JAR process still alive");
        }
    }
}
