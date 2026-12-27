package local.agentpannel.live;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import local.agentpannel.runtime.agentscope.ModelRuntimeConfig;
import local.agentpannel.runtime.agentscope.OpenAiModelFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 100% offline deterministic verification of T16LiveModelRunnerMain against a loopback OpenAI SSE
 * stub. No real endpoint is contacted; SENTINEL_KEY is an offline test marker only.
 */
@SuppressWarnings("unchecked")
class T16LiveHarnessUnitTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String SENTINEL_KEY = "sk-t16-offline-sentinel-9a2f";

    @TempDir
    Path tempDir;

    @Test
    void threeScenariosRestartAndMissingUsageAndNoOverwriteAndZeroLeak() throws Exception {
        Path outDir = tempDir.resolve("attempt-green");
        try (FakeOpenAiServer server = new FakeOpenAiServer(Mode.GREEN)) {
            Map<String, String> env = liveEnv(server.baseUrl());
            int exitCode = T16LiveModelRunnerMain.runWithEnvironment(
                    new String[]{
                            "--out-dir", outDir.toString(),
                            "--restart-in-t16b", "true",
                            "--timeout-seconds", "60"
                    }, env);
            assertEquals(0, exitCode, "green offline T16 harness run must exit 0; see " + outDir);

            Map<String, Object> summary = readJson(outDir.resolve("summary.json"));
            List<Map<String, Object>> scenarios = (List<Map<String, Object>>) summary.get("scenarios");
            assertEquals(3, scenarios.size());
            assertEquals(Boolean.FALSE, summary.get("realModelEndpointTest"));
            assertEquals("LOOPBACK_OFFLINE_STUB", summary.get("endpointKind"));

            Map<String, Object> a = findScenario(scenarios, "T16-A");
            assertEquals("PASSED", a.get("status"), String.valueOf(a.get("errorSummary")));
            assertEquals("NONE", a.get("attribution"));
            assertEquals("SUCCEEDED", a.get("turnStatus"));
            assertEquals("COMPLETED", a.get("displayStatus"));
            assertEquals("DELIVERED", a.get("deliveryState"));
            assertTrue(((Number) a.get("toolEvidenceCount")).intValue() >= 2);
            assertTrue(((Number) a.get("reviewEvidenceRowCount")).intValue() >= 2);
            assertEquals(Boolean.TRUE, a.get("hasLookupEvidence"));
            assertEquals(Boolean.TRUE, a.get("hasCheckEvidence"));
            assertEquals("EXPLICIT_INPUT", a.get("thresholdSource"));
            assertEquals(2, ((Number) a.get("confirmedThreshold")).intValue());
            assertEquals(Boolean.TRUE, ((Map<String, Object>) a.get("reportVerificationGateSevenChecks")).get("allSevenPassed"));
            Map<String, Object> usageA = (Map<String, Object>) a.get("usageSummary");
            assertEquals("KNOWN", usageA.get("usageStatus"));
            assertTrue(((Number) usageA.get("inputTokens")).longValue() > 0);
            assertLoopbackEndpointEvidence(a);

            Map<String, Object> b = findScenario(scenarios, "T16-B");
            assertEquals("PASSED", b.get("status"), String.valueOf(b.get("errorSummary")));
            assertEquals(Boolean.FALSE, b.get("realModelEndpointTest"));
            assertEquals("LOOPBACK_OFFLINE_STUB", b.get("endpointKind"));
            assertEquals(Boolean.TRUE, b.get("turnIdUnchanged"));
            assertEquals(b.get("initialTurnId"), b.get("turnId"));
            assertNotNull(b.get("initialTurnId"));
            assertNotNull(b.get("interactionId"));
            assertTrue(((Number) b.get("runCount")).intValue() >= 2);
            assertEquals("CONFIRMED_INTERACTION", b.get("thresholdSource"));
            assertEquals(2, ((Number) b.get("confirmedThreshold")).intValue());
            assertEquals(Boolean.TRUE, b.get("hasLookupEvidence"));
            assertEquals(Boolean.TRUE, b.get("hasCheckEvidence"));
            assertNotNull(b.get("manualIntervention"));
            assertNotNull(b.get("answerRequestId"));
            assertEquals(Boolean.TRUE, ((Map<String, Object>) b.get("restartVerification")).get("performed"));
            assertEquals(Boolean.TRUE, ((Map<String, Object>) b.get("restartVerification")).get("originalTurnIdPreserved"));
            assertEquals(Boolean.TRUE, ((Map<String, Object>) b.get("restartVerification")).get("pendingFormRestored"));
            assertLoopbackEndpointEvidence(b);
            List<Map<String, Object>> bModelCalls = (List<Map<String, Object>>) b.get("modelCalls");
            assertTrue(bModelCalls.size() >= 4, "T16-B should make at least 4 model calls: " + bModelCalls.size());
            List<String> bModelCallIds = bModelCalls.stream()
                    .map(c -> String.valueOf(c.get("modelCallId")))
                    .toList();
            assertEquals(bModelCallIds.size(), bModelCallIds.stream().distinct().count(),
                    "T16-B modelCallId must be globally unique across restart: " + bModelCallIds);
            assertEquals(List.of("obs-model-1", "obs-model-2", "obs-model-3", "obs-model-4"),
                    bModelCallIds.subList(0, 4),
                    "T16-B observer call ids should increment continuously across restart");

            Map<String, Object> c = findScenario(scenarios, "T16-C");
            assertEquals("PASSED", c.get("status"), String.valueOf(c.get("errorSummary")));
            assertEquals("SUCCEEDED", c.get("turnStatus"));
            assertEquals("COMPLETED", c.get("displayStatus"));
            assertEquals("DELIVERED", c.get("deliveryState"));
            assertEquals(4, ((Number) c.get("confirmedThreshold")).intValue());
            assertTrue(((Number) c.get("toolEvidenceCount")).intValue() >= 2);
            assertTrue(((Number) c.get("reviewEvidenceRowCount")).intValue() >= 2);
            assertEquals(Boolean.TRUE, c.get("hasLookupEvidence"));
            assertEquals(Boolean.TRUE, c.get("hasCheckEvidence"));
            Map<String, Object> usageC = (Map<String, Object>) c.get("usageSummary");
            assertEquals("UNKNOWN", usageC.get("usageStatus"));
            assertEquals("未知", usageC.get("inputTokens"));
            assertEquals("未知", usageC.get("outputTokens"));
            assertEquals("未知", usageC.get("cost"));
            assertLoopbackEndpointEvidence(c);
            for (Map<String, Object> call : (List<Map<String, Object>>) c.get("modelCalls")) {
                assertEquals(Boolean.FALSE, call.get("usageKnown"));
                assertEquals("未知", call.get("inputTokens"));
                assertEquals("未知", call.get("outputTokens"));
            }
            String cReport = Files.readString(outDir.resolve("reports/T16-C-report.md"), StandardCharsets.UTF_8);
            assertTrue(cReport.contains("异常 0 条") || cReport.contains("异常总数: 0 条"));
            assertFalse(cReport.contains("| R03 |") || cReport.contains("| R04 |"));

            Map<String, Object> x04 = readJson(outDir.resolve("x04-leak-scan.json"));
            assertEquals(0, ((Number) x04.get("hitCount")).intValue(), "X04 hits: " + x04.get("hits"));
            assertTrue(((Number) x04.get("scannedFileCount")).intValue() > 20);
            assertTrue(((Number) x04.get("scannedSqliteTableCount")).intValue() > 10);

            verifySha256Sums(outDir);
            assertNoSentinelOnDisk(outDir);
            assertTrue(server.allAuthorizationsMatched());

            String summaryBefore = Files.readString(outDir.resolve("summary.json"), StandardCharsets.UTF_8);
            assertThrowsUnchecked(() -> T16LiveModelRunnerMain.runWithEnvironment(
                    new String[]{"--out-dir", outDir.toString(), "--scenarios", "T16-A"}, env));
            String summaryAfter = Files.readString(outDir.resolve("summary.json"), StandardCharsets.UTF_8);
            assertEquals(summaryBefore, summaryAfter, "refused overwrite must leave original bytes intact");
            Path selfCheck = Path.of("target", "t16-offline-selfcheck",
                    "green-" + UUID.randomUUID().toString().substring(0, 8));
            copyOfflineSelfCheck(outDir, selfCheck, List.of("T16-A", "T16-B", "T16-C"));
        }
    }

    @Test
    void deepSeekParametersAndModelFactoryContractVerifiedWithoutNetwork() throws Exception {
        ModelRuntimeConfig cfg = ModelRuntimeConfig.fromValues(
                "live", "https://api.deepseek.com", "deepseek-chat",
                tempDir.resolve("deepseek-data").toString(), SENTINEL_KEY);
        assertEquals(ModelRuntimeConfig.Mode.LIVE, cfg.mode());
        assertEquals("https://api.deepseek.com", cfg.baseUrl());
        assertEquals("deepseek-chat", cfg.modelId());
        assertEquals(SENTINEL_KEY, cfg.requireApiKey());
        Map<String, Object> summary = cfg.safeSummary();
        assertEquals("https://api.deepseek.com", summary.get("baseUrl"));
        assertEquals("deepseek-chat", summary.get("modelId"));
        assertEquals("configured", summary.get("apiKey"));
        assertFalse(cfg.toString().contains(SENTINEL_KEY));
        assertFalse(MAPPER.writeValueAsString(cfg).contains(SENTINEL_KEY));
        assertTrue(T16LiveModelRunnerMain.isRemoteModelEndpoint("https://api.deepseek.com"));
        assertFalse(T16LiveModelRunnerMain.isRemoteModelEndpoint("http://127.0.0.1:8080"));
        assertFalse(T16LiveModelRunnerMain.isRemoteModelEndpoint("http://localhost:8080"));
        assertFalse(T16LiveModelRunnerMain.isRemoteModelEndpoint("http://[::1]:8080"));
        assertFalse(T16LiveModelRunnerMain.isRemoteModelEndpoint("http://[0:0:0:0:0:0:0:1]:8080"));
        assertFalse(T16LiveModelRunnerMain.isRemoteModelEndpoint("http://localhost.:8080"));
        assertFalse(T16LiveModelRunnerMain.isRemoteModelEndpoint("http://[::ffff:127.0.0.1]:8080"));
        assertFalse(T16LiveModelRunnerMain.isRemoteModelEndpoint("http://[0:0:0:0:0:0:0:0]:8080"));

        try (FakeOpenAiServer server = new FakeOpenAiServer(Mode.GREEN)) {
            ModelRuntimeConfig loopbackCfg = ModelRuntimeConfig.fromValues(
                    "live", server.baseUrl(), "deepseek-chat",
                    tempDir.resolve("loopback-data").toString(), SENTINEL_KEY);
            var model = OpenAiModelFactory.create(loopbackCfg);
            assertEquals("deepseek-chat", model.getModelName());
            List<io.agentscope.core.model.ChatResponse> chunks = model.stream(
                    List.of(io.agentscope.core.message.Msg.builder()
                            .role(io.agentscope.core.message.MsgRole.USER)
                            .content(List.of(io.agentscope.core.message.TextBlock.builder()
                                    .text("你好").build()))
                            .build()),
                    List.of(), null).collectList().block();
            assertNotNull(chunks);
            assertEquals(1, server.requestPaths().size());
            assertEquals("/v1/chat/completions", server.requestPaths().getFirst());
            assertEquals("deepseek-chat", MAPPER.readTree(server.requestBodies().getFirst()).path("model").asText());
            assertTrue(server.allAuthorizationsMatched());
        }
    }

    @Test
    void failureAttributionForModelNoToolCallAndHttp400AreRedactedAndPreserved() throws Exception {
        Path outNoTool = tempDir.resolve("attempt-no-tool");
        try (FakeOpenAiServer server = new FakeOpenAiServer(Mode.NO_TOOL_CALL)) {
            Map<String, String> env = liveEnv(server.baseUrl());
            int exit = T16LiveModelRunnerMain.runWithEnvironment(
                    new String[]{"--out-dir", outNoTool.toString(), "--scenarios", "T16-A",
                            "--timeout-seconds", "40"},
                    env);
            assertEquals(2, exit);
            Map<String, Object> result = readJson(outNoTool.resolve("scenarios/T16-A-result.json"));
            assertEquals("FAILED", result.get("status"));
            assertEquals("MODEL_NO_TOOL_CALL", result.get("attribution"), String.valueOf(result.get("errorSummary")));
            assertEquals(Boolean.FALSE, result.get("realModelEndpointTest"));
            assertEquals("LOOPBACK_OFFLINE_STUB", result.get("endpointKind"));
            assertEquals("SUCCEEDED", result.get("turnStatus"));
            assertEquals(0, ((Number) result.get("reviewEvidenceRowCount")).intValue());
            assertNull(result.get("artifactId"));
            assertFalse(Files.exists(outNoTool.resolve("reports/T16-A-report.md")));
            assertNotNull(result.get("failurePreservation"));
            assertNotNull(result.get("requestId"));
            assertNotNull(result.get("taskId"));
            assertNotNull(result.get("turnId"));
            Map<String, Object> x04 = readJson(outNoTool.resolve("x04-leak-scan.json"));
            assertEquals(0, ((Number) x04.get("hitCount")).intValue(), "X04 hits: " + x04.get("hits"));
            assertNoSentinelOnDisk(outNoTool);
            verifySha256Sums(outNoTool);
            copyOfflineSelfCheck(outNoTool,
                    Path.of("target", "t16-offline-selfcheck",
                            "no-tool-" + UUID.randomUUID().toString().substring(0, 8)),
                    List.of("T16-A"));
        }

        Path outHttp400 = tempDir.resolve("attempt-http400");
        try (FakeOpenAiServer server = new FakeOpenAiServer(Mode.HTTP_400_ECHO_KEY)) {
            Map<String, String> env = liveEnv(server.baseUrl());
            int exit = T16LiveModelRunnerMain.runWithEnvironment(
                    new String[]{"--out-dir", outHttp400.toString(), "--scenarios", "T16-A",
                            "--timeout-seconds", "60"},
                    env);
            assertEquals(2, exit);
            Map<String, Object> result = readJson(outHttp400.resolve("scenarios/T16-A-result.json"));
            assertEquals("FAILED", result.get("status"));
            assertEquals("ENDPOINT_COMPATIBILITY", result.get("attribution"),
                    String.valueOf(result.get("errorSummary")));
            assertEquals(Boolean.FALSE, result.get("realModelEndpointTest"));
            assertEquals("LOOPBACK_OFFLINE_STUB", result.get("endpointKind"));
            String errorSummary = String.valueOf(result.get("errorSummary"));
            assertFalse(errorSummary.contains(SENTINEL_KEY), "error summary leaked sentinel");
            assertTrue(errorSummary.contains("400"), "expected HTTP 400 context: " + errorSummary);
            assertNull(result.get("artifactId"));
            assertFalse(Files.exists(outHttp400.resolve("reports/T16-A-report.md")));
            assertNotNull(result.get("turnId"));
            assertEquals("FAILED", result.get("turnStatus"),
                    "expected durable Turn to fail fast on non-retryable 400: " + result.get("turnStatus"));
            Map<String, Object> x04 = readJson(outHttp400.resolve("x04-leak-scan.json"));
            assertEquals(0, ((Number) x04.get("hitCount")).intValue(), "X04 hits: " + x04.get("hits"));
            assertNoSentinelOnDisk(outHttp400);
            verifySha256Sums(outHttp400);
            copyOfflineSelfCheck(outHttp400,
                    Path.of("target", "t16-offline-selfcheck",
                            "http400-" + UUID.randomUUID().toString().substring(0, 8)),
                    List.of("T16-A"));
        }
    }

    private static void copyOfflineSelfCheck(Path sourceDir, Path destDir, List<String> cases)
            throws IOException {
        Files.createDirectories(destDir);
        List<String> rels = new ArrayList<>(List.of("summary.json", "x04-leak-scan.json", "SHA256SUMS.txt"));
        for (String c : cases) {
            rels.add("scenarios/" + c + "-result.json");
        }
        for (String c : List.of("T16-A", "T16-B", "T16-C")) {
            if (Files.isRegularFile(sourceDir.resolve("reports/" + c + "-report.md"))) {
                rels.add("reports/" + c + "-report.md");
            }
        }
        for (String rel : rels) {
            Path src = sourceDir.resolve(rel);
            if (Files.isRegularFile(src)) {
                Path dest = destDir.resolve(rel);
                Files.createDirectories(dest.getParent());
                Files.copy(src, dest);
            }
        }
    }

    @Test
    void standaloneSubprocessMainExitCodeAndEnvContract() throws Exception {
        String javaExe = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
        Path outDir = tempDir.resolve("subprocess-missing-env");
        ProcessBuilder pb = new ProcessBuilder(
                javaExe, "-Dfile.encoding=UTF-8", "-cp", System.getProperty("java.class.path"),
                T16LiveModelRunnerMain.class.getName(), "--out-dir", outDir.toString());
        pb.environment().remove("APP_MODEL_MODE");
        pb.environment().remove("APP_MODEL_API_KEY");
        pb.redirectErrorStream(true);
        Path log = tempDir.resolve("subprocess.log");
        pb.redirectOutput(log.toFile());
        Process process = pb.start();
        int exit = process.waitFor();
            assertEquals(3, exit, "subprocess should refuse without APP_MODEL_MODE=live");
        assertFalse(process.isAlive());
        assertFalse(Files.readString(log, StandardCharsets.UTF_8).contains(SENTINEL_KEY), "log leaked sentinel");
    }

    @Test
    void t16bWithoutRestartUsesOriginalTurnAndDefaultFalseOption() throws Exception {
        Path outDir = tempDir.resolve("attempt-b-no-restart");
        try (FakeOpenAiServer server = new FakeOpenAiServer(Mode.GREEN)) {
            Map<String, String> env = liveEnv(server.baseUrl());
            int exit = T16LiveModelRunnerMain.runWithEnvironment(
                    new String[]{
                            "--out-dir", outDir.toString(),
                            "--scenarios", "T16-B",
                            "--restart-in-t16b", "false",
                            "--timeout-seconds", "60"
                    }, env);
            assertEquals(0, exit, "T16-B default non-restart path failed");
            Map<String, Object> b = readJson(outDir.resolve("scenarios/T16-B-result.json"));
            assertEquals("PASSED", b.get("status"), String.valueOf(b.get("errorSummary")));
            assertEquals(Boolean.FALSE, ((Map<String, Object>) b.get("restartVerification")).get("performed"));
            assertEquals(Boolean.TRUE, b.get("turnIdUnchanged"));
            assertEquals("CONFIRMED_INTERACTION", b.get("thresholdSource"));
            assertEquals(2, ((Number) b.get("confirmedThreshold")).intValue());
            assertTrue(((Number) b.get("runCount")).intValue() >= 2);
            Map<String, Object> x04 = readJson(outDir.resolve("x04-leak-scan.json"));
            assertEquals(0, ((Number) x04.get("hitCount")).intValue());
            verifySha256Sums(outDir);
        }
    }

    private static Map<String, String> liveEnv(String baseUrl) {
        Map<String, String> env = new LinkedHashMap<>();
        env.put("APP_MODEL_MODE", "live");
        env.put("APP_MODEL_BASE_URL", baseUrl);
        env.put("APP_MODEL_ID", "t16-offline-stub-model");
        env.put("APP_MODEL_API_KEY", SENTINEL_KEY);
        return env;
    }

    private static Map<String, Object> findScenario(List<Map<String, Object>> scenarios, String id) {
        return scenarios.stream().filter(s -> id.equals(s.get("caseId"))).findFirst().orElseThrow();
    }

    private static void assertLoopbackEndpointEvidence(Map<String, Object> scenario) {
        assertEquals(Boolean.FALSE, scenario.get("realModelEndpointTest"));
        assertEquals("LOOPBACK_OFFLINE_STUB", scenario.get("endpointKind"));
        List<String> platformRefs = (List<String>) scenario.get("platformExecutionRefs");
        assertNotNull(platformRefs);
        assertTrue(platformRefs.size() >= 2, "expected >=2 platformExecutionRefs: " + platformRefs);
        assertEquals(platformRefs.size(), platformRefs.stream().distinct().count(),
                "platformExecutionRefs must be unique: " + platformRefs);
        for (String ref : platformRefs) {
            assertTrue(ref.startsWith("native:"), "unexpected platform execution ref: " + ref);
        }
        List<String> frameworkIds = (List<String>) scenario.get("executionIds");
        if (frameworkIds.isEmpty()) {
            assertNotNull(scenario.get("frameworkExecutionIdNote"));
        }
    }

    private static Map<String, Object> readJson(Path path) throws IOException {
        return MAPPER.readValue(Files.readString(path, StandardCharsets.UTF_8), Map.class);
    }

    private static void assertNoSentinelOnDisk(Path root) throws Exception {
        byte[] needle = SENTINEL_KEY.getBytes(StandardCharsets.UTF_8);
        try (var walk = Files.walk(root)) {
            for (Path file : walk.filter(Files::isRegularFile).toList()) {
                byte[] bytes = Files.readAllBytes(file);
                assertEquals(-1, indexOf(bytes, needle), "sentinel leaked into " + file);
            }
        }
    }

    private static int indexOf(byte[] haystack, byte[] needle) {
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            boolean match = true;
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    match = false;
                    break;
                }
            }
            if (match) return i;
        }
        return -1;
    }

    private static void verifySha256Sums(Path outDir) throws Exception {
        List<String> lines = Files.readAllLines(outDir.resolve("SHA256SUMS.txt"), StandardCharsets.UTF_8);
        assertFalse(lines.isEmpty());
        for (String line : lines) {
            String hash = line.substring(0, 64);
            String rel = line.substring(66).trim();
            Path target = outDir.resolve(rel);
            assertTrue(Files.isRegularFile(target), "missing file in SHA256SUMS: " + rel);
            String actual = HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(target)));
            assertEquals(hash, actual, "SHA mismatch: " + rel);
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void assertThrowsUnchecked(ThrowingRunnable runnable) {
        try {
            runnable.run();
            throw new AssertionError("Expected IllegalStateException for non-empty --out-dir");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("Refusing to overwrite"));
        } catch (Exception e) {
            throw new AssertionError("Unexpected exception type", e);
        }
    }

    private enum Mode {
        GREEN,
        NO_TOOL_CALL,
        HTTP_400_ECHO_KEY
    }

    /** Loopback OpenAI SSE server simulating multi-turn tool calls from real HTTP requests. */
    private static final class FakeOpenAiServer implements AutoCloseable {
        private final HttpServer server;
        private final Mode mode;
        private final List<String> requestBodies = new CopyOnWriteArrayList<>();
        private final List<String> requestPaths = new CopyOnWriteArrayList<>();
        private final List<Boolean> authOk = new CopyOnWriteArrayList<>();

        FakeOpenAiServer(Mode mode) throws IOException {
            this.mode = mode;
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::handle);
            server.start();
        }

        String baseUrl() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        List<String> requestBodies() {
            return requestBodies;
        }

        List<String> requestPaths() {
            return requestPaths;
        }

        boolean allAuthorizationsMatched() {
            return !authOk.isEmpty() && authOk.stream().allMatch(Boolean::booleanValue);
        }

        private void handle(HttpExchange exchange) throws IOException {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            requestBodies.add(body);
            requestPaths.add(exchange.getRequestURI().getPath());
            authOk.add(("Bearer " + SENTINEL_KEY).equals(exchange.getRequestHeaders().getFirst("Authorization")));

            if (mode == Mode.HTTP_400_ECHO_KEY) {
                byte[] bytes = ("{\"error\":{\"message\":\"bad request key=" + SENTINEL_KEY + "\"}}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(400, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
                return;
            }

            JsonNode root = MAPPER.readTree(body);
            String userGoal = findInitialUserGoal(root);
            List<String> toolNames = new ArrayList<>();
            for (JsonNode tool : root.path("tools")) {
                toolNames.add(tool.path("function").path("name").asText(""));
            }
            Map<String, String> callIdToName = new LinkedHashMap<>();
            List<String> completedTools = new ArrayList<>();
            for (JsonNode msg : root.path("messages")) {
                String role = msg.path("role").asText();
                if ("assistant".equals(role) && msg.has("tool_calls")) {
                    for (JsonNode tc : msg.path("tool_calls")) {
                        callIdToName.put(tc.path("id").asText(),
                                tc.path("function").path("name").asText());
                    }
                } else if ("tool".equals(role)) {
                    String id = msg.path("tool_call_id").asText();
                    String name = callIdToName.getOrDefault(id, "");
                    if (!name.isEmpty()) {
                        completedTools.add(name);
                    }
                }
            }

            String response;
            if (mode == Mode.NO_TOOL_CALL) {
                response = sseText("我已经核对完成，异常为 R03、R04，不需要调用工具。", true, "chatcmpl-skip");
            } else {
                boolean missingThreshold = toolNames.contains("ask_user")
                        && userGoal.contains("当前未提供异常阈值");
                boolean thresholdFour = userGoal.contains("阈值为 4") || userGoal.contains("阈值 4");
                if (missingThreshold && !completedTools.contains("ask_user")) {
                    response = sseToolCall("call-ask-" + UUID.randomUUID(), "ask_user",
                            "{\"field\":\"threshold\"}", true, "chatcmpl-ask");
                } else if (!completedTools.contains("lookup_batch")) {
                    response = sseToolFragments("call-lookup-" + UUID.randomUUID(), "lookup_batch",
                            "{\"batchId\":\"B01\"}", !thresholdFour, "chatcmpl-lookup");
                } else if (!completedTools.contains("check_batch")) {
                    response = sseToolCall("call-check-" + UUID.randomUUID(), "check_batch",
                            "{}", !thresholdFour, "chatcmpl-check");
                } else if (thresholdFour) {
                    response = sseText("核对完成：扫描 4 条，异常 0 条，无异常记录。", false, "chatcmpl-final");
                } else {
                    response = sseText("核对完成：B01 v1 阈值 2，扫描 4 条，异常 2 条（R03、R04）。",
                            true, "chatcmpl-final");
                }
            }
            sendSse(exchange, response);
        }

        private static String findInitialUserGoal(JsonNode root) {
            for (JsonNode msg : root.path("messages")) {
                if ("user".equals(msg.path("role").asText())) {
                    String c = msg.path("content").asText("");
                    if (c.contains("B01")) {
                        return c;
                    }
                }
            }
            return "";
        }

        @SuppressWarnings("SameParameterValue")
        private static String sseToolFragments(String id, String name, String args, boolean usage, String chatId) {
            int half = args.length() / 2;
            String part1 = escapeJson(args.substring(0, half));
            String part2 = escapeJson(args.substring(half));
            String u = usage ? ",\"usage\":{\"prompt_tokens\":37,\"completion_tokens\":11,\"total_tokens\":48}" : "";
            return "data: {\"id\":\"" + chatId + "\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,"
                    + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\""
                    + id + "\",\"type\":\"function\",\"function\":{\"name\":\"" + name + "\",\"arguments\":\"" + part1
                    + "\"}}]},\"finish_reason\":null}]}\n\n"
                    + "data: {\"id\":\"" + chatId + "\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,"
                    + "\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\""
                    + part2 + "\"}}]},\"finish_reason\":null}]}\n\n"
                    + "data: {\"id\":\"" + chatId + "\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,"
                    + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]" + u + "}\n\n"
                    + "data: [DONE]\n\n";
        }

        private static String sseToolCall(String id, String name, String args, boolean usage, String chatId) {
            String u = usage ? ",\"usage\":{\"prompt_tokens\":29,\"completion_tokens\":8,\"total_tokens\":37}" : "";
            return "data: {\"id\":\"" + chatId + "\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,"
                    + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\""
                    + id + "\",\"type\":\"function\",\"function\":{\"name\":\"" + name + "\",\"arguments\":\""
                    + escapeJson(args) + "\"}}]},\"finish_reason\":null}]}\n\n"
                    + "data: {\"id\":\"" + chatId + "\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,"
                    + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]" + u + "}\n\n"
                    + "data: [DONE]\n\n";
        }

        private static String sseText(String text, boolean usage, String chatId) {
            String u = usage ? ",\"usage\":{\"prompt_tokens\":55,\"completion_tokens\":23,\"total_tokens\":78}" : "";
            return "data: {\"id\":\"" + chatId + "\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,"
                    + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"" + escapeJson(text)
                    + "\"},\"finish_reason\":null}]}\n\n"
                    + "data: {\"id\":\"" + chatId + "\",\"object\":\"chat.completion.chunk\",\"created\":1700000000,"
                    + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]" + u + "}\n\n"
                    + "data: [DONE]\n\n";
        }

        private static String escapeJson(String s) {
            return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
        }

        private static void sendSse(HttpExchange exchange, String sse) throws IOException {
            byte[] bytes = sse.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
            exchange.getResponseHeaders().set("Cache-Control", "no-cache");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.getResponseBody().flush();
            exchange.close();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
