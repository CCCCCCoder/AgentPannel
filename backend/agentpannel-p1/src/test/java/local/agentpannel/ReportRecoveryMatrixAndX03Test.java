package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import local.agentpannel.application.TaskArtifactService;
import local.agentpannel.delivery.ArtifactFilePublisher;
import local.agentpannel.delivery.DeliveryIntentStore;
import local.agentpannel.delivery.DeterministicReportBuilder;
import local.agentpannel.delivery.ReportService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "agentpannel.security.allowed-host=127.0.0.1:0",
                "agentpannel.security.dev-origin-allowed=false"
        })
class ReportRecoveryMatrixAndX03Test {
    private static final Path HTTP_WS = EvidenceSupport.ensureDirectory("m2-5a-http-x03/ws-" + System.nanoTime());
    private static int httpPort;
    private static WebTestClient httpClient;

    @Autowired private Environment environment;
    @Autowired private BusinessDatabase springDb;
    @Autowired private AgentScopeBridge springBridge;
    @Autowired private local.agentpannel.delivery.ReportService springReports;

    @DynamicPropertySource
    static void httpProps(DynamicPropertyRegistry registry) {
        registry.add("agentpannel.data-dir", () -> HTTP_WS.toString());
    }
    private record CallCounts(int modelCalls, int evidenceCount) {}

    private static CallCounts counts(RecordingModel model, AgentScopeBridge bridge, String taskId) {
        return new CallCounts(model.invocations().size(), bridge.evidenceLedger().evidence(taskId).size());
    }

    @org.junit.jupiter.api.BeforeEach
    void initHttp() {
        if (environment != null) {
            httpPort = Integer.parseInt(environment.getProperty("local.server.port", "0"));
            httpClient = HttpTestSupport.webTestClient(httpPort);
        }
    }

    @Test
    void x03HttpDownload409RetryDeliveryOnRealBootPortWithOldCorruptedBytesUntouched() throws Exception {
        initHttp();
        assertTrue(httpPort > 0, "real Boot HTTP port must be bound");
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(httpClient, httpPort);
        String prefix = "x03-http-" + System.nanoTime();
        var createResp = HttpTestSupport.postJson(httpClient, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-create", "B01", "请核对 B01 v1，阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String taskId = HttpTestSupport.str(HttpTestSupport.readMap(createResp.getResponseBody()).get("taskId"));

        HttpTestSupport.await(() -> {
            Map<String, Object> snap = fetchSnapshot(session, taskId);
            return "DELIVERED".equals(snap.get("deliveryState"))
                    && !HttpTestSupport.listOf(snap.get("artifacts")).isEmpty();
        }, "task DELIVERED with artifact over HTTP", 40_000);

        Map<String, Object> snap0 = fetchSnapshot(session, taskId);
        Map<String, Object> art0 = HttpTestSupport.mapOf(HttpTestSupport.listOf(snap0.get("artifacts")).get(0));
        String aid = HttpTestSupport.str(art0.get("artifactId"));
        String downloadUrl = "/api/tasks/" + taskId + "/artifacts/" + aid;
        var okResp = HttpTestSupport.getWithHeaders(httpClient, downloadUrl, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        String origSha = DeterministicReportBuilder.sha256Hex(okResp.getResponseBody());
        assertEquals(origSha, okResp.getResponseHeaders().getFirst("X-Content-SHA256"));
        String origContentDisposition = okResp.getResponseHeaders().getFirst("Content-Disposition");
        assertNotNull(origContentDisposition);

        // Count model invocations & tool executions via framework evidence ledger before any corruption/retry.
        long modelCallsBefore = springModelCount();
        int evidenceBefore = springBridge.evidenceLedger().evidence(taskId).size();
        long artifactRowsBefore = countArtifacts(springDb, taskId);

        // 1) X03 missing file -> GET 409 DELIVERY_CONFLICT, no silent regeneration, old path stays missing.
        Path artifactsDir = springReports.publisher().artifactsDir();
        String originalPhysical = findRegisteredPhysicalName(springDb, taskId);
        Path originalPath = artifactsDir.resolve(originalPhysical);
        Path movedAside = artifactsDir.resolve("preserved-original-" + originalPhysical);
        Files.move(originalPath, movedAside);
        assertFalse(Files.exists(originalPath));

        // Repeated GETs must return 409 DELIVERY_CONFLICT and never recreate/overwrite original path.
        for (int i = 0; i < 2; i++) {
            var cResp = HttpTestSupport.getWithHeaders(httpClient, downloadUrl, session.readHeaders())
                    .expectStatus().isEqualTo(409).expectBody(byte[].class).returnResult();
            assertEquals("DELIVERY_CONFLICT", HttpTestSupport.readMap(cResp.getResponseBody()).get("code"));
            assertFalse(Files.exists(originalPath), "HTTP download on missing artifact must never regenerate/overwrite original path");
        }
        Map<String, Object> missSnap = fetchSnapshot(session, taskId);
        assertEquals("DELIVERY_FAILED", missSnap.get("deliveryState"));
        assertEquals("DELIVERY_CONFLICT", missSnap.get("blockReason"));
        assertEquals("DELIVERY_ERROR", missSnap.get("displayStatus"));

        // POST retryDelivery via HTTP -> 202, restores downloadable new physical artifact.
        Map<String, Object> retryBody1 = new HashMap<>();
        retryBody1.put("requestId", prefix + "-retry-missing");
        retryBody1.put("action", "retryDelivery");
        retryBody1.put("observedRevision", missSnap.get("revision"));
        var retryResp1 = HttpTestSupport.postJson(httpClient, "/api/tasks/" + taskId + "/actions", session.writeHeaders(), retryBody1)
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        Map<String, Object> retryMap1 = HttpTestSupport.readMap(retryResp1.getResponseBody());
        assertEquals("APPLIED", retryMap1.get("commandState"));
        String newAidAfterMiss = HttpTestSupport.str(retryMap1.get("artifactId"));
        if (newAidAfterMiss == null) newAidAfterMiss = aid;
        var dlAfterMiss = HttpTestSupport.getWithHeaders(httpClient, "/api/tasks/" + taskId + "/artifacts/" + newAidAfterMiss, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        assertEquals(DeterministicReportBuilder.sha256Hex(dlAfterMiss.getResponseBody()), dlAfterMiss.getResponseHeaders().getFirst("X-Content-SHA256"));
        assertFalse(Files.exists(originalPath), "retryDelivery must not recreate/overwrite old missing path");

        // Replay same requestId -> 202 replayed=true, no second retry.
        Map<String, Object> replayBody = new HashMap<>(retryBody1);
        replayBody.put("observedRevision", HttpTestSupport.lng(fetchSnapshot(session, taskId).get("revision")) + 100);
        HttpTestSupport.postJson(httpClient, "/api/tasks/" + taskId + "/actions", session.writeHeaders(), replayBody)
                .expectStatus().isAccepted().expectBody(byte[].class).consumeWith(r -> {
                    assertEquals(Boolean.TRUE, HttpTestSupport.readMap(r.getResponseBody()).get("replayed"));
                });
        assertEquals(artifactRowsBefore, countArtifacts(springDb, taskId), "unique registration count stays 1 after retry");

        // 2) X03 corrupted file -> tamper current registered physical file, GET 409, old corrupted bytes unchanged after retryDelivery.
        String currentPhysical = findRegisteredPhysicalName(springDb, taskId);
        assertNotEquals(originalPhysical, currentPhysical, "retry must use a new physical name, not old path");
        Path currentPath = artifactsDir.resolve(currentPhysical);
        byte[] corruptedBytes = "X03-CORRUPTED-BYTES-DO-NOT-OVERWRITE-0123456789".getBytes(StandardCharsets.UTF_8);
        Files.write(currentPath, corruptedBytes, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        String corruptedSha = DeterministicReportBuilder.sha256Hex(Files.readAllBytes(currentPath));

        var corruptGet = HttpTestSupport.getWithHeaders(httpClient,
                "/api/tasks/" + taskId + "/artifacts/" + newAidAfterMiss, session.readHeaders())
                .expectStatus().isEqualTo(409).expectBody(byte[].class).returnResult();
        assertEquals("DELIVERY_CONFLICT", HttpTestSupport.readMap(corruptGet.getResponseBody()).get("code"));
        assertEquals(corruptedSha, DeterministicReportBuilder.sha256Hex(Files.readAllBytes(currentPath)));

        Map<String, Object> corruptSnap = fetchSnapshot(session, taskId);
        Map<String, Object> retryBody2 = new HashMap<>();
        retryBody2.put("requestId", prefix + "-retry-corrupted");
        retryBody2.put("action", "retryDelivery");
        retryBody2.put("observedRevision", corruptSnap.get("revision"));
        var retryResp2 = HttpTestSupport.postJson(httpClient, "/api/tasks/" + taskId + "/actions", session.writeHeaders(), retryBody2)
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        Map<String, Object> retryMap2 = HttpTestSupport.readMap(retryResp2.getResponseBody());
        assertEquals("APPLIED", retryMap2.get("commandState"));
        String finalAid = HttpTestSupport.str(retryMap2.get("artifactId"));
        var dlFinal = HttpTestSupport.getWithHeaders(httpClient,
                "/api/tasks/" + taskId + "/artifacts/" + finalAid, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        assertEquals(DeterministicReportBuilder.sha256Hex(dlFinal.getResponseBody()), dlFinal.getResponseHeaders().getFirst("X-Content-SHA256"));
        assertEquals(corruptedSha, DeterministicReportBuilder.sha256Hex(Files.readAllBytes(currentPath)),
                "old tampered file bytes must remain untouched after retryDelivery");

        long modelCallsAfter = springModelCount();
        int evidenceAfter = springBridge.evidenceLedger().evidence(taskId).size();
        assertEquals(modelCallsBefore, modelCallsAfter, "HTTP retryDelivery and recovery must have 0 model calls");
        assertEquals(evidenceBefore, evidenceAfter, "HTTP retryDelivery and recovery must have 0 new tool executions");

        Integer auditCount = springDb.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery(
                    "SELECT count(*) FROM artifact_audit WHERE task_id='" + taskId + "'")) {
                rs.next();
                return rs.getInt(1);
            }
        });
        assertTrue(auditCount >= 3, "expected REGISTERED_MISSING, RETRY_SUPERSEDED and REGISTERED_CORRUPTED audits");

        EvidenceSupport.writeJson("m2-5a-x03/http-x03-download-retry.json", Map.ofEntries(
                Map.entry("status", "passed"),
                Map.entry("port", httpPort),
                Map.entry("initialDownloadStatus", 200),
                Map.entry("initialSha256HeaderMatch", true),
                Map.entry("missingDownloadStatus", 409),
                Map.entry("corruptedDownloadStatus", 409),
                Map.entry("originalPathNotRecreated", true),
                Map.entry("oldCorruptedSha256UnchangedAfterRetry", true),
                Map.entry("modelCallsDelta", modelCallsAfter - modelCallsBefore),
                Map.entry("toolEvidenceDelta", evidenceAfter - evidenceBefore),
                Map.entry("auditRows", auditCount),
                Map.entry("finalArtifactId", finalAid)));
    }

    private long springModelCount() {
        // Count model_usage_record rows as persistent model invocation evidence.
        Integer cnt = springDb.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery("SELECT count(*) FROM model_usage_record")) {
                rs.next();
                return rs.getInt(1);
            }
        });
        return cnt == null ? 0 : cnt;
    }

    private static long countArtifacts(BusinessDatabase db, String taskId) {
        return db.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery("SELECT count(*) FROM artifact WHERE task_id='" + taskId + "'")) {
                rs.next();
                return rs.getLong(1);
            }
        });
    }

    private static String findRegisteredPhysicalName(BusinessDatabase db, String taskId) {
        return db.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery("SELECT physical_name FROM artifact WHERE task_id='" + taskId + "'")) {
                rs.next();
                return rs.getString(1);
            }
        });
    }

    private static Map<String, Object> fetchSnapshot(HttpTestSupport.ClientSession session, String taskId) {
        var r = HttpTestSupport.getWithHeaders(httpClient, "/api/tasks/" + taskId, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        return HttpTestSupport.readMap(r.getResponseBody());
    }

    private static Integer countAudits(BusinessDatabase db, String taskId, String eventType) {
        return db.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT count(*) FROM artifact_audit WHERE task_id=? AND event_type=?")) {
                ps.setString(1, taskId);
                ps.setString(2, eventType);
                try (var rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getInt(1);
                }
            }
        });
    }

    private static void deleteArtifactRowsAndResetState(BusinessDatabase db, String taskId) {
        db.writer().submitInternal("test-reset-artifact", taskId, c -> {
            try (var ps = c.prepareStatement("DELETE FROM artifact WHERE task_id=?")) {
                ps.setString(1, taskId);
                ps.executeUpdate();
            }
            try (var ps = c.prepareStatement("UPDATE task SET delivery_state='PREPARING', block_reason='NONE' WHERE task_id=?")) {
                ps.setString(1, taskId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    private static void awaitTurnSucceeded(AgentScopeBridge bridge, String taskId) throws Exception {
        bridge.turn(taskId).await(Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
        assertEquals(io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED, bridge.turn(taskId).status().status());
    }

    @Test
    void r1ThroughR6RecoveryMatrixZeroModelZeroToolAndDoubleIdempotency() throws Exception {
        RecordingModel model = RecordingModel.fixture();
        M25ReportTestSupport.Env env = M25ReportTestSupport.openFresh("r-matrix", model);
        try {
            List<Map<String, Object>> results = new ArrayList<>();
            DeliveryIntentStore intents = env.reports.intents();
            ArtifactFilePublisher files = env.reports.publisher();
            String r1Task = M25ReportTestSupport.createExplicitTask(env, "mx-r1-create", 2);
            awaitTurnSucceeded(env.bridge, r1Task);
            var r1 = env.reports.deliver(r1Task);
            assertTrue(r1.delivered(), r1.reason());
            assertEquals("R1", r1.matrixCase());
            results.add(Map.of("case", "R1", "outcome", r1.matrixCase(), "delivered", r1.delivered()));

            String r2Full = M25ReportTestSupport.createExplicitTask(env, "mx-r2full-create", 2);
            awaitTurnSucceeded(env.bridge, r2Full);
            var r2Seed = env.reports.deliver(r2Full);
            assertTrue(r2Seed.delivered());
            byte[] canonicalBytes = Files.readAllBytes(files.targetFileFor(r2Seed.physicalName()));
            deleteArtifactRowsAndResetState(env.db, r2Full);
            String r2Rev = env.tasks.getTask(r2Full).orElseThrow().inputRevision();
            String r2Target = files.targetPhysicalName(r2Full, "report", r2Rev);
            assertTrue(Files.deleteIfExists(files.targetFileFor(r2Seed.physicalName())));
            String r2Temp = files.newTempPhysicalName(r2Target);
            files.writeNewFileAndVerify(r2Temp, canonicalBytes);
            DeliveryIntentStore.Intent r2Int = intents.insertIntent(r2Full, "report", r2Rev, 0, r2Target, r2Temp, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
            intents.updateState(r2Int.intentId(), "TEMP_WRITTEN", DeterministicReportBuilder.sha256Hex(canonicalBytes), (long) canonicalBytes.length, "seed-r2");
            CallCounts beforeR2 = counts(model, env.bridge, r2Full);
            var r2Out1 = env.reports.deliver(r2Full);
            var r2Out2 = env.reports.deliver(r2Full);
            assertTrue(r2Out1.delivered() && r2Out2.delivered(), r2Out1.reason());
            assertEquals("R2", r2Out1.matrixCase());
            assertEquals(r2Target, r2Out1.physicalName());
            assertEquals(r2Out1.physicalName(), r2Out2.physicalName());
            assertEquals(beforeR2, counts(model, env.bridge, r2Full), "R2 complete resume must have 0 model/0 tool calls");
            assertFalse(Files.exists(files.tempFileFor(r2Temp)));
            results.add(Map.of("case", "R2-complete", "matrixCase", r2Out1.matrixCase(), "secondMatrixCase", r2Out2.matrixCase(), "modelDelta", 0, "toolDelta", 0));

            String r2Half = M25ReportTestSupport.createExplicitTask(env, "mx-r2half-create", 2);
            awaitTurnSucceeded(env.bridge, r2Half);
            var r2hSeed = env.reports.deliver(r2Half);
            byte[] halfBytes = Files.readAllBytes(files.targetFileFor(r2hSeed.physicalName()));
            deleteArtifactRowsAndResetState(env.db, r2Half);
            assertTrue(Files.deleteIfExists(files.targetFileFor(r2hSeed.physicalName())));
            String r2hRev = env.tasks.getTask(r2Half).orElseThrow().inputRevision();
            String r2hTarget = files.targetPhysicalName(r2Half, "report", r2hRev);
            String r2hTemp = files.newTempPhysicalName(r2hTarget);
            Path halfTempPath = files.tempFileFor(r2hTemp);
            Files.write(halfTempPath, java.util.Arrays.copyOf(halfBytes, Math.max(10, halfBytes.length / 3)), StandardOpenOption.CREATE_NEW);
            DeliveryIntentStore.Intent r2hInt = intents.insertIntent(r2Half, "report", r2hRev, 0, r2hTarget, r2hTemp, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
            intents.updateState(r2hInt.intentId(), "TEMP_WRITTEN", DeterministicReportBuilder.sha256Hex(halfBytes), (long) halfBytes.length, "seed-r2-half");
            Path unknownFile = files.artifactsDir().resolve("unknown-user-keep.md");
            Files.writeString(unknownFile, "do not delete me", StandardOpenOption.CREATE_NEW);
            CallCounts beforeR2h = counts(model, env.bridge, r2Half);
            var r2hOut1 = env.reports.deliver(r2Half);
            var r2hOut2 = env.reports.deliver(r2Half);
            assertTrue(r2hOut1.delivered() && r2hOut2.delivered(), r2hOut1.reason());
            assertFalse(Files.exists(halfTempPath), "own half-written temp must be cleaned");
            assertTrue(Files.exists(unknownFile), "unknown file must never be deleted");
            assertEquals(halfBytes.length, Files.size(files.targetFileFor(r2hOut1.physicalName())));
            assertEquals(beforeR2h, counts(model, env.bridge, r2Half), "R2 rebuild must have 0 model/0 tool calls");
            results.add(Map.of("case", "R2-half-written", "firstDelivered", r2hOut1.delivered(), "unknownFilePreserved", true));

            String r3Task = M25ReportTestSupport.createExplicitTask(env, "mx-r3-create", 4);
            awaitTurnSucceeded(env.bridge, r3Task);
            var r3Seed = env.reports.deliver(r3Task);
            String r3Physical = r3Seed.physicalName();
            Path r3Path = files.targetFileFor(r3Physical);
            byte[] r3Before = Files.readAllBytes(r3Path);
            long r3Mtime = Files.getLastModifiedTime(r3Path).toMillis();
            deleteArtifactRowsAndResetState(env.db, r3Task);
            CallCounts beforeR3 = counts(model, env.bridge, r3Task);
            var r3Out1 = env.reports.deliver(r3Task);
            var r3Out2 = env.reports.deliver(r3Task);
            assertTrue(r3Out1.delivered() && r3Out2.delivered());
            assertEquals("R3", r3Out1.matrixCase());
            assertEquals(r3Physical, r3Out1.physicalName());
            assertEquals(r3Physical, r3Out2.physicalName());
            assertTrue(java.util.Arrays.equals(r3Before, Files.readAllBytes(r3Path)));
            assertEquals(r3Mtime, Files.getLastModifiedTime(r3Path).toMillis(), "R3 must not rewrite target mtime");
            assertEquals(beforeR3, counts(model, env.bridge, r3Task), "R3 must have 0 model/0 tool calls");
            results.add(Map.of("case", "R3", "matrixCase", r3Out1.matrixCase(), "secondMatrixCase", r3Out2.matrixCase(), "targetMtimeUnchanged", true));

            TaskRecord r4TaskRec = env.tasks.getTask(r3Task).orElseThrow();
            String leftoverTemp = files.newTempPhysicalName(r3Physical);
            files.writeNewFileAndVerify(leftoverTemp, r3Before);
            intents.insertIntent(r3Task, "report", r4TaskRec.inputRevision(), 0, r3Physical, leftoverTemp, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
            CallCounts beforeR4 = counts(model, env.bridge, r3Task);
            var r4Out1 = env.reports.deliver(r3Task);
            var r4Out2 = env.reports.deliver(r3Task);
            assertTrue(r4Out1.delivered() && r4Out2.delivered());
            assertEquals("R4", r4Out1.matrixCase());
            assertEquals(r3Physical, r4Out2.physicalName());
            assertFalse(Files.exists(files.tempFileFor(leftoverTemp)));
            assertEquals(beforeR4, counts(model, env.bridge, r3Task));
            results.add(Map.of("case", "R4", "matrixCase", r4Out1.matrixCase(), "tempCleaned", true));

            String r5Task = M25ReportTestSupport.createExplicitTask(env, "mx-r5-create", 2);
            awaitTurnSucceeded(env.bridge, r5Task);
            String r5Target = files.targetPhysicalName(r5Task, "report", env.tasks.getTask(r5Task).orElseThrow().inputRevision());
            Path r5Path = files.targetFileFor(r5Target);
            byte[] r5Foreign = "R5 conflict foreign bytes - must remain byte-identical".getBytes(StandardCharsets.UTF_8);
            Files.write(r5Path, r5Foreign, StandardOpenOption.CREATE_NEW);
            CallCounts beforeR5 = counts(model, env.bridge, r5Task);
            var r5Out1 = env.reports.deliver(r5Task);
            var r5Out2 = env.reports.deliver(r5Task);
            assertFalse(r5Out1.delivered() || r5Out2.delivered());
            assertTrue(r5Out1.conflict());
            TaskRecord r5Row = env.tasks.getTask(r5Task).orElseThrow();
            assertEquals("DELIVERY_CONFLICT", r5Row.blockReason());
            assertEquals("RECONCILING", r5Row.deliveryState());
            assertTrue(java.util.Arrays.equals(r5Foreign, Files.readAllBytes(r5Path)));
            assertEquals(beforeR5, counts(model, env.bridge, r5Task));
            results.add(Map.of("case", "R5", "blockReason", r5Row.blockReason(), "deliveryState", r5Row.deliveryState(), "bytesUnchanged", true));

            String r6Miss = M25ReportTestSupport.createExplicitTask(env, "mx-r6miss-create", 2);
            awaitTurnSucceeded(env.bridge, r6Miss);
            var r6mSeed = env.reports.deliver(r6Miss);
            Path r6mPath = files.targetFileFor(r6mSeed.physicalName());
            assertTrue(Files.deleteIfExists(r6mPath));
            CallCounts beforeR6m = counts(model, env.bridge, r6Miss);
            var r6mOut1 = env.reports.deliver(r6Miss);
            var r6mOut2 = env.reports.deliver(r6Miss);
            assertTrue(r6mOut1.conflict() && r6mOut2.conflict());
            assertEquals("R6", r6mOut1.matrixCase());
            TaskRecord r6mRow = env.tasks.getTask(r6Miss).orElseThrow();
            assertEquals("DELIVERY_FAILED", r6mRow.deliveryState());
            assertEquals("DELIVERY_CONFLICT", r6mRow.blockReason());
            assertFalse(Files.exists(r6mPath));
            TaskArtifactService artifactReader = new TaskArtifactService(env.db, env.tasks, env.reports);
            var exMiss = assertThrows(TaskArtifactService.DeliveryArtifactConflictException.class,
                    () -> artifactReader.readOwnedArtifact("owner-1", r6Miss, r6mSeed.artifactId()));
            assertEquals(409, exMiss.statusCode());
            var retryMiss = env.reports.retryDelivery(r6Miss);
            assertTrue(retryMiss.delivered(), retryMiss.reason());
            assertNotEquals(r6mSeed.physicalName(), retryMiss.physicalName());
            assertFalse(Files.exists(r6mPath));
            var r6mRepeatA = env.reports.deliver(r6Miss);
            var r6mRepeatB = env.reports.deliver(r6Miss);
            assertTrue(r6mRepeatA.delivered() && r6mRepeatB.delivered());
            assertEquals(retryMiss.physicalName(), r6mRepeatB.physicalName());
            assertEquals(beforeR6m, counts(model, env.bridge, r6Miss));
            Integer missAudits = countAudits(env.db, r6Miss, "REGISTERED_MISSING");
            Integer supersededAudits = countAudits(env.db, r6Miss, "RETRY_SUPERSEDED");
            assertTrue(missAudits >= 1 && supersededAudits >= 1);
            results.add(Map.of("case", "R6-missing", "oldPhysicalUnchangedAbsent", true, "newPhysicalDiffers", true, "missAuditRows", missAudits, "retryAuditRows", supersededAudits));

            String r6Corr = M25ReportTestSupport.createExplicitTask(env, "mx-r6corr-create", 2);
            awaitTurnSucceeded(env.bridge, r6Corr);
            var r6cSeed = env.reports.deliver(r6Corr);
            Path r6cPath = files.targetFileFor(r6cSeed.physicalName());
            byte[] tampered = "TAMPERED CORRUPTED REPORT CONTENT - MUST NOT BE OVERWRITTEN".getBytes(StandardCharsets.UTF_8);
            Files.write(r6cPath, tampered, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            String tamperedSha = DeterministicReportBuilder.sha256Hex(Files.readAllBytes(r6cPath));
            CallCounts beforeR6c = counts(model, env.bridge, r6Corr);
            var r6cOut1 = env.reports.deliver(r6Corr);
            var r6cOut2 = env.reports.deliver(r6Corr);
            assertTrue(r6cOut1.conflict() && r6cOut2.conflict());
            assertEquals(tamperedSha, DeterministicReportBuilder.sha256Hex(Files.readAllBytes(r6cPath)));
            var exCorrupt = assertThrows(TaskArtifactService.DeliveryArtifactConflictException.class,
                    () -> artifactReader.readOwnedArtifact("owner-1", r6Corr, r6cSeed.artifactId()));
            assertEquals(409, exCorrupt.statusCode());
            var retryCorr = env.reports.retryDelivery(r6Corr);
            assertTrue(retryCorr.delivered(), retryCorr.reason());
            assertNotEquals(r6cSeed.physicalName(), retryCorr.physicalName());
            assertEquals(tamperedSha, DeterministicReportBuilder.sha256Hex(Files.readAllBytes(r6cPath)), "old corrupted file bytes must remain untouched");
            var dlNew = artifactReader.readOwnedArtifact("owner-1", r6Corr, retryCorr.artifactId());
            assertEquals(retryCorr.digest(), dlNew.sha256());
            assertTrue(new String(dlNew.content(), StandardCharsets.UTF_8).contains("R03"));
            var corrRepA = env.reports.deliver(r6Corr);
            var corrRepB = env.reports.deliver(r6Corr);
            assertTrue(corrRepA.delivered() && corrRepB.delivered());
            assertEquals(retryCorr.physicalName(), corrRepB.physicalName());
            assertEquals(beforeR6c, counts(model, env.bridge, r6Corr));
            results.add(Map.of("case", "R6-corrupted", "oldTamperedShaUnchanged", true, "oldTamperedSha256", tamperedSha, "newPhysicalName", retryCorr.physicalName(), "corruptedAuditRows", countAudits(env.db, r6Corr, "REGISTERED_CORRUPTED")));

            Map<String, ReportService.ReportOutcome> startupOutcomes = env.reports.recoverPendingOnStartup();
            assertTrue(startupOutcomes.values().stream().anyMatch(o -> "R4".equals(o.matrixCase())));
            EvidenceSupport.writeJson("m2-5a-matrix/r1-r6-recovery-matrix.json", Map.of("status", "passed", "results", results, "startupRecoveryHookChecked", startupOutcomes.size()));
        } finally {
            env.close();
        }
    }
}
