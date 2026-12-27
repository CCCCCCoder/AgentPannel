package local.agentpannel;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import local.agentpannel.delivery.CredentialLeakScanner;
import local.agentpannel.delivery.DeterministicReportBuilder;
import local.agentpannel.delivery.ReportVerificationGate;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDeliveryValidator.ToolEvidence;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ThresholdSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"agentpannel.security.allowed-host=127.0.0.1:0", "agentpannel.security.dev-origin-allowed=false"})
class X04CredentialLeakScanTest {
    private static final String MARKER_LITERAL = "TEST_SECRET_MARKER_X04_9f8e7d6c";
    private static final String MARKER_SK = "sk-test-x04-leak-probe-123456";
    private static final Path WS = EvidenceSupport.ensureDirectory("m2-5a-x04/ws-" + System.nanoTime());
    private static Path logPath;
    private static int port;
    private static WebTestClient client;
    @Autowired private Environment environment;
    @Autowired private local.agentpannel.persistence.BusinessDatabase db;
    @Autowired private local.agentpannel.delivery.ReportService reportService;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("agentpannel.data-dir", () -> WS.toString());
        registry.add("logging.file.name", () -> {
            logPath = WS.resolve("logs/x04-app.log");
            return logPath.toString();
        });
    }

    @BeforeEach
    void init() {
        port = Integer.parseInt(environment.getProperty("local.server.port", "0"));
        client = HttpTestSupport.webTestClient(port);
        reportService.gate().leakScanner().registerToken(MARKER_LITERAL).registerToken(MARKER_SK);
    }

    @Test
    void x04EndToEndCredentialLeakScanAcrossHttpSseSnapshotReportDbInputsAndLogs() throws Exception {
        assertTrue(port > 0);
        CredentialLeakScanner scanner = new CredentialLeakScanner(true).registerToken(MARKER_LITERAL).registerToken(MARKER_SK);
        List<String> probeStrings = List.of(MARKER_LITERAL, MARKER_SK, "Authorization: Bearer abcdef1234567890TOKEN",
                "session=AP_P1_SID=0123456789abcdef", "X-XSRF-TOKEN: abcdef1234567890xyz");
        for (String probe : probeStrings) {
            assertFalse(scanner.scan(probe).clean(), "positive control probe must be detected");
        }
        List<String> httpBodiesToScan = new ArrayList<>();
        var bootResult = client.get().uri("/api/bootstrap").header("Host", "127.0.0.1:" + port)
                .exchange().expectStatus().isOk().expectBody(byte[].class).returnResult();
        httpBodiesToScan.add(new String(bootResult.getResponseBody(), StandardCharsets.UTF_8));
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, port);
        String prefix = "x04-task-" + System.nanoTime();
        var createResult = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-create", "B01", "请核对 B01 v1 显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        httpBodiesToScan.add(new String(createResult.getResponseBody(), StandardCharsets.UTF_8));
        String taskId = HttpTestSupport.str(HttpTestSupport.readMap(createResult.getResponseBody()).get("taskId"));
        Map<String, Object> earlySnap = fetchSnapshot(session, taskId, httpBodiesToScan);
        HttpTestSupport.RawSseConnection sse = HttpTestSupport.openSse(port, session, taskId, "", null);
        assertEquals(200, sse.statusCode());
        List<String> sseRawCaptured = new ArrayList<>();
        String taskResultSnapshot;
        List<String> receivedDataFrames = new ArrayList<>();
        try {
            long sseDeadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
            while (receivedDataFrames.isEmpty() && System.nanoTime() < sseDeadline) {
                var ev = sse.poll(java.time.Duration.ofMillis(300));
                if (ev != null && !"__EOF__".equals(ev.id()) && ev.data() != null && !ev.data().isEmpty()) {
                    receivedDataFrames.add(ev.data());
                }
            }
            HttpTestSupport.await(() -> {
                Map<String, Object> s = fetchSnapshot(session, taskId, httpBodiesToScan);
                return "DELIVERED".equals(s.get("deliveryState")) && !HttpTestSupport.listOf(s.get("artifacts")).isEmpty();
            }, "X04 task delivered with artifact", 40_000);
            long sseTailDeadline = System.nanoTime() + java.time.Duration.ofSeconds(3).toNanos();
            while (System.nanoTime() < sseTailDeadline) {
                var ev = sse.poll(java.time.Duration.ofMillis(200));
                if (ev != null && !"__EOF__".equals(ev.id()) && ev.data() != null && !ev.data().isEmpty()) {
                    receivedDataFrames.add(ev.data());
                }
            }
            sseRawCaptured.addAll(sse.rawLines());
            taskResultSnapshot = new String(HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId, session.readHeaders())
                    .expectBody(byte[].class).returnResult().getResponseBody(), StandardCharsets.UTF_8);
        } finally {
            sse.close();
        }
        httpBodiesToScan.add(taskResultSnapshot);
        httpBodiesToScan.addAll(receivedDataFrames);
        assertFalse(receivedDataFrames.isEmpty(), "real SSE data frames must be observed");

        Map<String, Object> finalSnap = HttpTestSupport.readMap(taskResultSnapshot);
        Map<String, Object> art = HttpTestSupport.mapOf(HttpTestSupport.listOf(finalSnap.get("artifacts")).get(0));
        String aid = HttpTestSupport.str(art.get("artifactId"));
        var dl = HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId + "/artifacts/" + aid, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        byte[] reportBytes = dl.getResponseBody();
        assertEquals(dl.getResponseHeaders().getFirst("X-Content-SHA256"), DeterministicReportBuilder.sha256Hex(reportBytes));
        String reportText = new String(reportBytes, StandardCharsets.UTF_8);
        assertTrue(reportText.contains("| R03 |") && reportText.contains("| R04 |"));
        assertTrue(scanner.scan(reportText).clean());
        assertTrue(scanner.scan(dbDump()).clean());
        assertFalse(taskResultSnapshot.contains(session.sid()), "session id must never appear in snapshot JSON");
        assertFalse(reportText.contains(session.sid()) || reportText.contains(session.csrfToken()));
        httpBodiesToScan.add(new String(dl.getResponseBody(), StandardCharsets.UTF_8));

        List<String> scanFailures = new ArrayList<>();
        for (int i = 0; i < httpBodiesToScan.size(); i++) {
            CredentialLeakScanner.ScanResult r = scanner.scan(httpBodiesToScan.get(i));
            if (!r.clean()) scanFailures.add("http#" + i + ":" + r.summary());
        }
        assertTrue(scanFailures.isEmpty(), "HTTP/SSE leak hits: " + scanFailures);

        Path artifactFile = reportService.publisher().targetFileFor(findPhysical(taskId));
        assertTrue(scanner.scanFile(artifactFile).clean(), "report file must not contain credentials");
        CredentialLeakScanner.DirectoryScanResult inputsScan = scanner.scanDirectory(WS.resolve("inputs"));
        assertTrue(inputsScan.clean(), "inputs/ must not contain leaked credentials: " + inputsScan.violations());
        var listResp = HttpTestSupport.getWithHeaders(client, "/api/tasks", session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        assertTrue(scanner.scan(new String(listResp.getResponseBody(), StandardCharsets.UTF_8)).clean());
        Path logFile = logPath != null ? logPath : WS.resolve("logs/x04-app.log");
        CredentialLeakScanner.DirectoryScanResult logsScan = scanner.scanDirectory(logFile.getParent());
        assertTrue(logsScan.clean(), "application log files must not contain test credentials: " + logsScan.violations());

        // Gate #7 condition 7 rejects sensitive narrative before report generation.
        ReportVerificationGate gate = new ReportVerificationGate(scanner);
        ReviewInput bound = new ReviewInput(taskId, String.valueOf(finalSnap.get("inputRevision")),
                String.valueOf(finalSnap.get("definitionVersion")), "owner-1", java.util.Set.of("B01"), "B01", "v1",
                2, ThresholdSource.EXPLICIT_INPUT, null);
        List<ToolEvidence> evidence = realEvidence(taskId);
        var leakDecision = gate.evaluate(new ReportVerificationGate.Builder(taskId, String.valueOf(finalSnap.get("turnId")), BatchDataset.b01V1())
                .definitionVersion(bound.definitionVersion()).inputRevision(bound.inputRevision())
                .reviewInput(bound).evidence(evidence)
                .narrativeExcerpt("模型叙述混入敏感标记: " + MARKER_LITERAL + " / " + MARKER_SK)
                .build());
        assertEquals(7, leakDecision.failedCondition(), leakDecision.reason());
        assertFalse(leakDecision.allowed());
        assertTrue(leakDecision.code().contains("CREDENTIAL"));
        assertFalse(scanner.scan(MARKER_LITERAL + " " + MARKER_SK).summary().contains(MARKER_LITERAL));

        EvidenceSupport.writeJson("m2-5a-x04/x04-credential-leak-scan.json", Map.ofEntries(
                Map.entry("status", "passed"),
                Map.entry("positiveControlsDetected", probeStrings.size()),
                Map.entry("httpAndSseSurfacesScanned", httpBodiesToScan.size()),
                Map.entry("sseRawLinesCaptured", sseRawCaptured.size()),
                Map.entry("inputsFilesScanned", inputsScan.scannedFiles()),
                Map.entry("inputViolations", inputsScan.violations().size()),
                Map.entry("logFilesScanned", logsScan.scannedFiles()),
                Map.entry("logViolations", logsScan.violations().size()),
                Map.entry("reportFileSha256", DeterministicReportBuilder.sha256Hex(reportBytes)),
                Map.entry("businessDbLeakHits", 0),
                Map.entry("gate7LeakRejectedCondition", leakDecision.failedCondition())));
    }

    private String dbDump() throws Exception {
        StringBuilder sb = new StringBuilder();
        try (Connection c = db.openReadOnlyConnection(); Statement st = c.createStatement()) {
            List<String> tables = new ArrayList<>();
            try (ResultSet rs = st.executeQuery("SELECT name FROM sqlite_master WHERE type='table'")) {
                while (rs.next()) tables.add(rs.getString(1));
            }
            for (String table : tables) {
                try (ResultSet rs = c.createStatement().executeQuery("SELECT * FROM \"" + table.replace("\"", "") + "\"")) {
                    int cols = rs.getMetaData().getColumnCount();
                    while (rs.next()) {
                        for (int i = 1; i <= cols; i++) {
                            String v = rs.getString(i);
                            if (v != null) sb.append(v).append('\n');
                        }
                    }
                }
            }
        }
        return sb.toString();
    }

    private List<ToolEvidence> realEvidence(String taskId) {
        return db.readExecutor().query(c -> {
            List<ToolEvidence> list = new ArrayList<>();
            try (var ps = c.prepareStatement("SELECT evidence_json FROM review_evidence WHERE task_id=?")) {
                ps.setString(1, taskId);
                try (var rs = ps.executeQuery()) {
                    var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                    while (rs.next()) {
                        var n = mapper.readTree(rs.getString(1));
                        var ctxNode = n.get("executionContext");
                        local.agentpannel.review.ExecutionContext ctx = ctxNode == null || ctxNode.isNull() ? null
                                : new local.agentpannel.review.ExecutionContext(
                                        ctxNode.path("taskId").asText(), ctxNode.path("turnId").asText(),
                                        ctxNode.path("runId").asText(), ctxNode.path("inputRevision").asText(),
                                        ctxNode.path("definitionVersion").asText());
                        list.add(new ToolEvidence(n.path("toolCallId").asText(), n.path("name").asText(),
                                local.agentpannel.review.ReviewDeliveryValidator.ToolState.valueOf(n.path("state").asText()), n.path("content").asText(),
                                n.path("inputRevision").asText(), ctx));
                    }
                }
            }
            return list;
        });
    }


    private String findPhysical(String taskId) {
        return db.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery("SELECT physical_name FROM artifact WHERE task_id='" + taskId + "'")) {
                rs.next();
                return rs.getString(1);
            }
        });
    }

    private static Map<String, Object> fetchSnapshot(HttpTestSupport.ClientSession session, String taskId, List<String> sink) {
        var r = HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        String text = new String(r.getResponseBody(), StandardCharsets.UTF_8);
        if (sink != null) sink.add(text);
        return HttpTestSupport.readMap(text);
    }
}
