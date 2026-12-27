package local.agentpannel.boot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

/**
 * G09 + six zero-pollution gates for the packaged Spring Boot 4.0.4 executable JAR. Executed by
 * maven-failsafe-plugin during integration-test / verify AFTER package repackages the Boot JAR.
 */
class BackendBootJarG09IT {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void executableBootJarPassesSixZeroPollutionGatesAndRealJavaJarT01T03Restart() throws Exception {
        Path jar = Path.of(System.getProperty("agentpannel.boot.jar",
                "target/agentpannel-p1-0.1.0-SNAPSHOT.jar")).toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(jar), "Executable Boot JAR must exist after package: " + jar);
        assertTrue(Files.isRegularFile(jar.resolveSibling(jar.getFileName() + ".original")),
                "Maven repackage must preserve .jar.original");

        Map<String, Object> scan = scanBootJar(jar);
        Path evidenceDir = EvidenceSupport.ensureDirectory("m2-5b-g09");
        writeJson(evidenceDir.resolve("g09-jar-pollution-scan.json"), scan);

        String jarSha = sha256Hex(Files.readAllBytes(jar));
        Map<String, Object> runtimeEvidence = runBootSmokeAndRestart(jar, evidenceDir);
        runtimeEvidence.put("bootJarSha256", jarSha);
        runtimeEvidence.put("jarFileSize", Files.size(jar));
        runtimeEvidence.put("pollutionScan", scan);
        runtimeEvidence.put("status", "passed");
        writeJson(evidenceDir.resolve("g09-runtime-summary.json"), runtimeEvidence);
    }

    private Map<String, Object> scanBootJar(Path jar) throws Exception {
        List<String> libEntries = new ArrayList<>();
        List<String> classEntries = new ArrayList<>();
        List<String> allEntries = new ArrayList<>();
        String applicationYml = null;
        try (JarFile jf = new JarFile(jar.toFile(), false)) {
            var it = jf.entries();
            while (it.hasMoreElements()) {
                JarEntry e = it.nextElement();
                String name = e.getName();
                allEntries.add(name);
                if (name.startsWith("BOOT-INF/lib/") && !e.isDirectory()) {
                    libEntries.add(name.substring("BOOT-INF/lib/".length()));
                }
                if (name.startsWith("BOOT-INF/classes/") && !e.isDirectory()) {
                    String rel = name.substring("BOOT-INF/classes/".length());
                    classEntries.add(rel);
                    if ("application.yml".equals(rel)) {
                        applicationYml = new String(jf.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8);
                    }
                }
            }
        }
        assertFalse(libEntries.isEmpty(), "BOOT-INF/lib must contain runtime dependencies");
        assertNotNull(applicationYml, "BOOT-INF/classes/application.yml must exist");

        // Required exact dependency versions.
        assertTrue(libEntries.contains("spring-boot-4.0.4.jar"), "spring-boot-4.0.4.jar present");
        assertTrue(libEntries.contains("spring-webflux-7.0.6.jar"), "spring-webflux-7.0.6.jar present");
        assertTrue(libEntries.contains("sqlite-jdbc-3.50.3.0.jar"), "sqlite-jdbc-3.50.3.0.jar present");
        assertTrue(libEntries.contains("jackson-databind-2.21.1.jar"), "jackson-databind-2.21.1.jar present");
        assertTrue(libEntries.contains("jackson-databind-3.1.0.jar"), "jackson-databind-3.1.0.jar present");
        long sqliteCount = libEntries.stream().filter(n -> n.startsWith("sqlite-jdbc-")).count();
        assertEquals(1L, sqliteCount, "only one sqlite-jdbc version allowed");

        // Forbidden servlet/webmvc/other infra stacks.
        List<String> forbiddenLibs = List.of(
                "spring-webmvc", "tomcat", "jetty", "undertow", "ruoyi", "postgresql",
                "redis", "jedis", "lettuce", "sa-token", "spring-security");
        Map<String, Integer> forbiddenLibHits = new LinkedHashMap<>();
        for (String token : forbiddenLibs) {
            long count = libEntries.stream().filter(n -> n.toLowerCase(Locale.ROOT).contains(token)).count();
            forbiddenLibHits.put(token, (int) count);
            assertEquals(0L, count, "Forbidden library in BOOT-INF/lib: " + token);
        }

        // Forbidden test / fault classes in BOOT-INF/classes (zero pollution gates 1 & 2).
        List<String> forbiddenClassTokens = List.of(
                "testprincipal", "test", "switchable", "fault", "crash", "kill", "sidecar", "barrier",
                "controllable", "recordingmodel", "unknowncrashchild", "projectioncrashchild");
        Map<String, Integer> forbiddenClassHits = new LinkedHashMap<>();
        for (String token : forbiddenClassTokens) {
            long count = classEntries.stream()
                    .filter(n -> n.toLowerCase(Locale.ROOT).contains(token))
                    .count();
            String label = switch (token) {
                case "testprincipal" -> "TestPrincipal";
                case "switchable" -> "Switchable";
                case "fault" -> "Fault";
                case "crash" -> "Crash";
                case "kill" -> "Kill";
                case "sidecar" -> "Sidecar";
                case "barrier" -> "Barrier";
                case "controllable" -> "Controllable";
                case "recordingmodel" -> "RecordingModel";
                case "test" -> "test-classes";
                default -> token;
            };
            forbiddenClassHits.put(label, (int) count);
            assertEquals(0L, count, "Forbidden token '" + token + "' found in BOOT-INF/classes");
        }
        // Also ensure zero classes outside local/agentpannel (except Spring Boot loader classes).
        long nonLocalClasses = classEntries.stream()
                .filter(n -> n.endsWith(".class") && !n.startsWith("local/agentpannel/"))
                .count();
        assertEquals(0L, nonLocalClasses, "Only local/agentpannel application classes expected in BOOT-INF/classes");

        // Gate 4 & config check: application.yml must bind 127.0.0.1:18087, dev-origin-allowed: false,
        // and must not contain 15173, wildcard '*', localhost, secrets or personal data.
        assertTrue(applicationYml.contains("address: 127.0.0.1"), "application.yml address=127.0.0.1");
        assertTrue(applicationYml.contains("port: 18087"), "application.yml port=18087");
        assertTrue(applicationYml.contains("dev-origin-allowed: false"), "dev-origin-allowed false");
        assertFalse(applicationYml.contains("15173"), "Vite origin 15173 forbidden");
        assertFalse(applicationYml.contains("*"), "wildcard '*' forbidden in application.yml");
        assertFalse(applicationYml.toLowerCase(Locale.ROOT).contains("localhost"), "localhost forbidden in application.yml");
        assertFalse(applicationYml.contains("sk-"), "API key literal forbidden");

        // Gate M3: P1 workbench embedded inside JAR with hashed assets and zero source maps.
        long frontendHits = allEntries.stream().filter(n ->
                n.startsWith("BOOT-INF/classes/static/p1/") && !n.endsWith("/")).count();
        assertTrue(frontendHits >= 3, "M3 single JAR must embed p1.html and hashed assets under static/p1/");
        assertTrue(allEntries.contains("BOOT-INF/classes/static/p1/p1.html"),
                "BOOT-INF/classes/static/p1/p1.html must exist");
        long sourceMapHits = allEntries.stream().filter(n -> n.endsWith(".map")).count();
        assertEquals(0L, sourceMapHits, "No .map source maps allowed in M3 single JAR");

        // Bytecode check: ATOMIC_MOVE forbidden in delivery classes.
        int atomicMoveHits = 0;
        try (JarFile jf = new JarFile(jar.toFile(), false)) {
            for (String cls : classEntries) {
                if (cls.startsWith("local/agentpannel/delivery/") && cls.endsWith(".class")) {
                    byte[] bytes = jf.getInputStream(jf.getJarEntry("BOOT-INF/classes/" + cls)).readAllBytes();
                    String ascii = new String(bytes, StandardCharsets.ISO_8859_1);
                    if (ascii.contains("ATOMIC_MOVE")) atomicMoveHits++;
                }
            }
        }
        assertEquals(0, atomicMoveHits, "ATOMIC_MOVE forbidden in delivery bytecode");

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("libCount", libEntries.size());
        out.put("classFileCount", classEntries.size());
        out.put("totalEntryCount", allEntries.size());
        out.put("requiredDependenciesPresent", true);
        out.put("sqliteJdbcVersionCount", sqliteCount);
        out.put("forbiddenLibHits", forbiddenLibHits);
        out.put("forbiddenClassTokenHits", forbiddenClassHits);
        out.put("nonLocalAgentpannelClassCount", nonLocalClasses);
        out.put("applicationYmlVerified", true);
        out.put("frontendArtifactHits", frontendHits);
        out.put("sourceMapHits", sourceMapHits);
        out.put("atomicMoveBytecodeHits", atomicMoveHits);
        return out;
    }

    private Map<String, Object> runBootSmokeAndRestart(Path jar, Path evidenceDir) throws Exception {
        Path appData = EvidenceSupport.ensureDirectory("m2-5b-g09/app-data-" + System.nanoTime());
        Path logsDir = evidenceDir.resolve("boot-logs");
        Files.createDirectories(logsDir);
        int port = freePort();
        List<Long> launchedPids = new ArrayList<>();

        BootProc p1 = BootProc.start(jar, appData, logsDir.resolve("boot-1.log"), port);
        launchedPids.add(p1.pid);
        String t01Aid;
        String t01Sha;
        String t01Turn;
        String t01TaskId;
        String t03TaskId;
        String t03TurnBefore;
        try {
            awaitHttpReady(port, p1);
            Session s1 = bootstrap(port);
            assertEquals(32, Base64.getUrlDecoder().decode(s1.csrf()).length, "CSRF token must be 32 bytes");
            assertNotNull(s1.sid());

            // T01 explicit threshold 2 with SSE subscription.
            Map<String, Object> c1 = createTask(port, s1, "g09-t01-create", 2, "请核对 B01 v1，阈值 2。");
            String task1 = String.valueOf(c1.get("taskId"));
            t01TaskId = task1;
            assertNotNull(task1);
            SseReader sse = openSse(port, task1, s1);
            Map<String, Object> snap1 = awaitDelivered(port, task1, s1, 60_000);
            assertTrue(sse.allData().stream().anyMatch(l -> l.startsWith("event:") || l.startsWith("id:")),
                    "SSE stream must deliver committed event frames");
            sse.close();
            String turn1 = String.valueOf(snap1.get("turnId"));
            t01Turn = turn1;
            List<Map<String, Object>> arts1 = (List<Map<String, Object>>) snap1.get("artifacts");
            t01Aid = String.valueOf(arts1.get(0).get("artifactId"));
            HttpResponse<byte[]> dl1 = download(port, task1, t01Aid, s1);
            assertEquals(200, dl1.statusCode());
            assertEquals(sha256Hex(dl1.body()), dl1.headers().firstValue("X-Content-SHA256").orElse(null));
            String text1 = new String(dl1.body(), StandardCharsets.UTF_8);
            assertTrue(text1.contains("R03") && text1.contains("R04"), "T01 report must contain R03 and R04");
            t01Sha = sha256Hex(dl1.body());

            // T03 missing threshold -> WAITING_INPUT.
            Map<String, Object> c3 = createTask(port, s1, "g09-t03-create", null, "请核对 B01 v1，确认后执行。");
            t03TaskId = String.valueOf(c3.get("taskId"));
            Map<String, Object> snap3Before = awaitWaitingInput(port, t03TaskId, s1, 45_000);
            t03TurnBefore = String.valueOf(snap3Before.get("turnId"));
            assertNotNull(snap3Before.get("pendingInteraction"));
        } finally {
            p1.stopGracefully();
        }

        // Restart same APP_DATA_DIR in a brand-new OS java -jar process on a fresh port.
        int port2 = freePort();
        BootProc p2 = BootProc.start(jar, appData, logsDir.resolve("boot-2.log"), port2);
        launchedPids.add(p2.pid);
        Map<String, Object> restartSummary = new LinkedHashMap<>();
        try {
            awaitHttpReady(port2, p2);
            Session s2 = bootstrap(port2);
            Map<String, Object> snap3Restored = fetchSnapshot(port2, t03TaskId, s2);
            assertEquals("WAITING_INPUT", snap3Restored.get("displayStatus"), "T03 must restore WAITING_INPUT after restart");
            int runsBeforeAnswer = countFrameworkRunsForTurn(appData, t03TurnBefore);
            assertTrue(runsBeforeAnswer >= 1, "original turn must have at least 1 run before answer");
            Map<String, Object> form = (Map<String, Object>) snap3Restored.get("pendingInteraction");
            assertNotNull(form, "pending form must be restored after restart");
            String interactionId = String.valueOf(form.get("id"));

            // Submit answer threshold=2 -> same original turnId, new Run, completes and delivers.
            Map<String, Object> answerBody = new LinkedHashMap<>();
            answerBody.put("requestId", "g09-t03-answer");
            answerBody.put("turnId", t03TurnBefore);
            answerBody.put("observedRevision", snap3Restored.get("revision"));
            answerBody.put("answer", Map.of("threshold", 2));
            HttpResponse<String> ansResp = httpJson("POST",
                    "http://127.0.0.1:" + port2 + "/api/tasks/" + t03TaskId + "/interactions/" + interactionId + "/answers",
                    s2, answerBody);
            assertEquals(202, ansResp.statusCode(), "answer must be accepted: " + ansResp.body());

            Map<String, Object> snap3Done = awaitDelivered(port2, t03TaskId, s2, 60_000);
            assertEquals(t03TurnBefore, snap3Restored.get("turnId"), "turnId must stay original");
            assertEquals(t03TurnBefore, snap3Done.get("turnId"), "answer must continue original turnId");
            int runsAfterAnswer = countFrameworkRunsForTurn(appData, t03TurnBefore);
            assertTrue(runsAfterAnswer > runsBeforeAnswer,
                    "answering on original turn must create a new Run (before=" + runsBeforeAnswer + ", after=" + runsAfterAnswer + ")");

            List<Map<String, Object>> arts3 = (List<Map<String, Object>>) snap3Done.get("artifacts");
            String t03Aid = String.valueOf(arts3.get(0).get("artifactId"));
            HttpResponse<byte[]> dl3 = download(port2, t03TaskId, t03Aid, s2);
            assertEquals(200, dl3.statusCode());
            assertEquals(sha256Hex(dl3.body()), dl3.headers().firstValue("X-Content-SHA256").orElse(null));

            // Both T01 and T03 reports still readable and downloadable after restart.
            HttpResponse<byte[]> t01After = download(port2, t01TaskId, t01Aid, s2);
            assertEquals(200, t01After.statusCode());
            assertEquals(t01Sha, sha256Hex(t01After.body()));

            restartSummary.put("t03FormRestored", true);
            restartSummary.put("t03OriginalTurnId", t03TurnBefore);
            restartSummary.put("t03PostAnswerTurnId", snap3Done.get("turnId"));
            restartSummary.put("t03TurnIdUnchanged", t03TurnBefore.equals(snap3Done.get("turnId")));
            restartSummary.put("t03RunsBeforeAnswer", runsBeforeAnswer);
            restartSummary.put("t03RunsAfterAnswer", runsAfterAnswer);
            restartSummary.put("t03DownloadSha256Verified", true);
            restartSummary.put("t01StillDownloadableAfterRestart", true);
            restartSummary.put("t01Sha256Unchanged", t01Sha);
        } finally {
            p2.stopGracefully();
        }

        // Verify zero residual child Java processes (both launched PIDs dead and no lingering child of controller).
        for (long pid : launchedPids) {
            boolean alive = ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false);
            assertFalse(alive, "Boot JAR child process still alive after stop: " + pid);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("t01TurnId", t01Turn);
        out.put("t01Sha256", t01Sha);
        out.put("t03TaskId", t03TaskId);
        out.putAll(restartSummary);
        out.put("zeroResidualJavaChildProcesses", true);
        return out;
    }

    private static int freePort() throws IOException {
        try (ServerSocket ss = new ServerSocket(0)) {
            ss.setReuseAddress(true);
            return ss.getLocalPort();
        }
    }

    private static void awaitHttpReady(int port, BootProc proc) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        Exception lastError = null;
        int lastStatus = -1;
        while (System.currentTimeMillis() < deadline) {
            if (!proc.process.isAlive()) {
                throw new AssertionError("Boot JAR exited early: " + proc.readLogTail());
            }
            try {
                HttpClient c = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(3)).build();
                HttpResponse<String> r = c.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/bootstrap"))
                        .timeout(Duration.ofSeconds(3)).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                if (r.statusCode() == 200) return;
                lastStatus = r.statusCode();
            } catch (Exception ignored) {
                lastError = ignored;
            }
            Thread.sleep(300);
        }
        throw new AssertionError("Boot JAR not ready on port " + port + " lastStatus=" + lastStatus
                + " lastError=" + lastError + ": " + proc.readLogTail());
    }

    private record Session(String sid, String csrf) {}

    private static Session bootstrap(int port) throws Exception {
        HttpClient c = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        HttpResponse<String> r = c.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/bootstrap"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, r.statusCode());
        String setCookie = r.headers().firstValue("Set-Cookie").orElseThrow();
        String sid = null;
        for (String part : setCookie.split(";")) {
            String p = part.trim();
            if (p.startsWith("AP_P1_SID=")) sid = p.substring("AP_P1_SID=".length());
        }
        assertNotNull(sid);
        Map<String, Object> body = MAPPER.readValue(r.body(), Map.class);
        return new Session(sid, String.valueOf(body.get("csrfToken")));
    }

    private static Map<String, Object> createTask(int port, Session s, String reqId, Integer threshold, String goal) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("requestId", reqId);
        body.put("batchId", "B01");
        body.put("goal", goal);
        if (threshold != null) body.put("threshold", threshold);
        HttpResponse<String> r = httpJson("POST", "http://127.0.0.1:" + port + "/api/tasks", s, body);
        assertEquals(202, r.statusCode(), "create task failed: " + r.body());
        Map<String, Object> map = MAPPER.readValue(r.body(), Map.class);
        if ("g09-t01-create".equals(reqId)) {
            Path dir = EvidenceSupport.ensureDirectory("m2-5b-g09");
            Files.writeString(dir.resolve("t01-task-id.txt"), String.valueOf(map.get("taskId")));
        }
        return map;
    }

    private static HttpResponse<String> httpJson(String method, String url, Session s, Object body) throws Exception {
        HttpClient c = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(url))

                .header("Origin", "http://" + URI.create(url).getAuthority())
                .header("Cookie", "AP_P1_SID=" + s.sid())
                .header("X-XSRF-TOKEN", s.csrf())
                .header("Sec-Fetch-Site", "same-origin")
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(30));
        if ("POST".equals(method)) {
            b.POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(body), StandardCharsets.UTF_8));
        } else {
            b.GET();
        }
        return c.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static Map<String, Object> fetchSnapshot(int port, String taskId, Session s) throws Exception {
        HttpResponse<String> r = get("http://127.0.0.1:" + port + "/api/tasks/" + taskId, s);
        assertEquals(200, r.statusCode(), r.body());
        return MAPPER.readValue(r.body(), Map.class);
    }

    private static HttpResponse<String> get(String url, Session s) throws Exception {
        HttpClient c = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        return c.send(HttpRequest.newBuilder(URI.create(url))

                .header("Cookie", "AP_P1_SID=" + s.sid())
                .timeout(Duration.ofSeconds(15)).GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static Map<String, Object> awaitDelivered(int port, String taskId, Session s, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        Map<String, Object> last = null;
        while (System.currentTimeMillis() < deadline) {
            last = fetchSnapshot(port, taskId, s);
            if ("DELIVERED".equals(last.get("deliveryState"))
                    && last.get("artifacts") instanceof List<?> l && !l.isEmpty()) {
                return last;
            }
            Thread.sleep(400);
        }
        throw new AssertionError("Timed out waiting DELIVERED for " + taskId + ": last=" + last);
    }

    private static Map<String, Object> awaitWaitingInput(int port, String taskId, Session s, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        Map<String, Object> last = null;
        while (System.currentTimeMillis() < deadline) {
            last = fetchSnapshot(port, taskId, s);
            if ("WAITING_INPUT".equals(last.get("displayStatus"))) {
                return last;
            }
            Thread.sleep(400);
        }
        throw new AssertionError("Timed out waiting WAITING_INPUT for " + taskId + ": last=" + last);
    }

    private static HttpResponse<byte[]> download(int port, String taskId, String aid, Session s) throws Exception {
        HttpClient c = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        return c.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/tasks/" + taskId + "/artifacts/" + aid))

                .header("Cookie", "AP_P1_SID=" + s.sid())
                .timeout(Duration.ofSeconds(15)).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static List<Map<String, Object>> listTasks(int port, Session s) throws Exception {
        HttpResponse<String> r = get("http://127.0.0.1:" + port + "/api/tasks", s);
        Map<String, Object> m = MAPPER.readValue(r.body(), Map.class);
        return (List<Map<String, Object>>) m.get("items");
    }

    private static final class SseReader implements AutoCloseable {
        private final HttpResponse<InputStream> resp;
        private final List<String> lines = new ArrayList<>();
        private volatile boolean running = true;
        private final Thread thread;

        SseReader(HttpResponse<InputStream> resp) {
            this.resp = resp;
            this.thread = new Thread(() -> {
                try (BufferedReader br = new BufferedReader(new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
                    String line;
                    while (running && (line = br.readLine()) != null) {
                        synchronized (lines) { lines.add(line); }
                    }
                } catch (Exception ignored) {
                }
            }, "g09-sse-reader");
            this.thread.setDaemon(true);
            this.thread.start();
        }

        String waitForEventContaining(String needle, long timeoutMs) throws Exception {
            long deadline = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < deadline) {
                synchronized (lines) {
                    for (String l : lines) if (l.contains(needle)) return l;
                }
                Thread.sleep(100);
            }
            return null;
        }

        List<String> allData() {
            synchronized (lines) { return List.copyOf(lines); }
        }

        @Override
        public void close() {
            running = false;
            try { resp.body().close(); } catch (Exception ignored) {}
        }
    }

    private static SseReader openSse(int port, String taskId, Session s) throws Exception {
        HttpClient c = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        HttpResponse<InputStream> r = c.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/tasks/" + taskId + "/events"))

                .header("Cookie", "AP_P1_SID=" + s.sid())
                .header("Accept", "text/event-stream")
                .timeout(Duration.ofSeconds(30)).GET().build(), HttpResponse.BodyHandlers.ofInputStream());
        assertEquals(200, r.statusCode());
        return new SseReader(r);
    }

    private static final class BootProc {
        final Process process;
        final long pid;
        final Path log;

        private BootProc(Process process, Path log) {
            this.process = process;
            this.pid = process.pid();
            this.log = log;
        }

        static BootProc start(Path jar, Path appData, Path log, int port) throws Exception {
            String javaExe = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
            List<String> cmd = List.of(
                    javaExe,
                    "-Dfile.encoding=UTF-8",
                    "-jar", jar.toString(),
                    "--server.port=" + port,
                    "--agentpannel.security.allowed-host=127.0.0.1:" + port,
                    "--agentpannel.security.allowed-origins=http://127.0.0.1:" + port);
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectErrorStream(true);
            pb.redirectOutput(log.toFile());
            Map<String, String> env = pb.environment();
            env.put("APP_DATA_DIR", appData.toString());
            env.put("APP_MODEL_MODE", "fixture");
            env.remove("APP_MODEL_API_KEY");
            Process p = pb.start();
            return new BootProc(p, log);
        }

        String readLogTail() {
            try {
                String s = Files.readString(log, StandardCharsets.UTF_8);
                return s.length() > 4000 ? s.substring(s.length() - 4000) : s;
            } catch (Exception e) {
                return String.valueOf(e);
            }
        }

        void stopGracefully() throws Exception {
            if (!process.isAlive()) return;
            // Graceful destroy (SIGTERM equivalent on Windows: CloseMainWindow if window, else destroy + taskkill fallback).
            process.destroy();
            if (process.waitFor(15, TimeUnit.SECONDS)) {
                assertNotEquals(120, process.exitValue(), "unexpected crash exit");
                return;
            }
            // Fallback force termination for lingering Netty threads, and verify no child remains.
            process.destroyForcibly();
            new ProcessBuilder("taskkill", "/F", "/T", "/PID", String.valueOf(pid)).start().waitFor(10, TimeUnit.SECONDS);
            process.waitFor(10, TimeUnit.SECONDS);
            assertFalse(process.isAlive(), "process still alive after stop");
        }
    }

    private static String sha256Hex(byte[] bytes) throws Exception {
        return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static int countFrameworkRunsForTurn(Path appData, String turnId) throws Exception {
        Path durableDb = appData.resolve("durable/durable.db");
        String url = "jdbc:sqlite:" + durableDb + "?open_mode=1";
        java.util.Set<String> runIds = new java.util.HashSet<>();
        java.util.regex.Pattern p = java.util.regex.Pattern.compile("\\\\?\"executionRunId\\\\?\"\\s*:\\s*\\\\?\"([^\"\\\\]+)\\\\?\"");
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

    private static void writeJson(Path path, Object value) throws Exception {
        Files.createDirectories(path.getParent());
        Files.writeString(path, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(value), StandardCharsets.UTF_8);
    }
}

