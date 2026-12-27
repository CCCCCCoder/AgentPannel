package local.agentpannel.fault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.EvidenceSupport;
import local.agentpannel.delivery.CredentialLeakScanner;
import local.agentpannel.delivery.ReportVerificationGate;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.domain.ExecutionState;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.domain.TaskDisplayStatusResolver;
import local.agentpannel.domain.TaskSnapshotView;
import local.agentpannel.domain.ToolFailureClassifier;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewException;
import local.agentpannel.review.ReviewInput;
import org.junit.jupiter.api.Test;

/** M4-A T13 external write independent gate suite (test-only). */
class T13ExternalWriteGateTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String MAIN = T13ChildMain.class.getName();

    @Test
    void t13FakeServiceRejectsQueryAndHasZeroIdempotency() throws Exception {
        Path root = EvidenceSupport.resetDirectory("t13-fake-service-selfcheck");
        ExternalToolAuditSidecar sidecar = new ExternalToolAuditSidecar(root.resolve("sidecar.jsonl"));
        T13FakeIrreversibleWriteService svc = new T13FakeIrreversibleWriteService(
                root.resolve("ledger.jsonl"), sidecar,
                T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_DROP_RESPONSE_TIMEOUT,
                root.resolve("markers"));
        assertFalse(svc.querySupported());
        assertFalse(svc.idempotencySupported());
        UnsupportedOperationException qe = assertThrows(UnsupportedOperationException.class, () -> svc.query("x"));
        assertEquals("query disabled by T13", qe.getMessage());
        for (int i = 1; i <= 2; i++) {
            final int idx = i;
            ReviewException ex = assertThrows(ReviewException.class, () -> svc.commitAndFailResponse(
                    "task-self", "turn-self", "run-self", "call-same-" + idx, "exec-same-" + idx, "same-payload"));
            assertEquals(ReviewException.Code.TOOL_TIMEOUT, ex.code());
            assertEquals(i, svc.ledgerRowCount(), "idempotency disabled: every call MUST write a new ledger row");
        }
        Map<String, Object> reconciled = sidecar.reconcile("task-self", List.of(), List.of());
        assertEquals(2, reconciled.get("sidecarEffectCommittedCount"));
        assertEquals(0, reconciled.get("sidecarReturnedCount"));
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("t13-summaries").resolve("T13-selfcheck-summary.json"),
                Map.of("querySupported", false, "idempotencySupported", false,
                        "queryThrowsMessage", "query disabled by T13",
                        "ledgerRowCountAfterTwoSamePayloadCalls", svc.ledgerRowCount(),
                        "sidecarEffectCommittedCount", reconciled.get("sidecarEffectCommittedCount"),
                        "sidecarReturnedCount", reconciled.get("sidecarReturnedCount"), "status", "passed"));
    }

    @Test
    void t13aOsKillAfterCommitNeverWritesTwiceAndEntersReconciliation() throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle c = controller.newCase("T13-A");
        Path extDir = EvidenceSupport.ensureDirectory("t13-fake-service").resolve("T13-A-ledger").normalize();
        ExternalCrashController.deleteTreeQuietly(extDir);
        Files.createDirectories(extDir);
        Path sidecarExternal = extDir.resolve("sidecar.jsonl");
        ExternalCrashController.ChildHandle crashChild = controller.startChildWithMain(
                c, c.sourceWorkspace(), "t13-crash", List.of(extDir.toString(), "unused"), Map.of(), MAIN);
        Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(90));
        assertEquals("T13_A_WRITE_COMMITTED_BEFORE_RETURN_HANG", marker.get("checkpoint"));
        List<Map<String, Object>> sideBefore = new ExternalToolAuditSidecar(sidecarExternal).currentStates();
        assertEquals(1, sideBefore.size());
        assertNotNull(sideBefore.get(0).get("enteredAt"));
        assertNotNull(sideBefore.get(0).get("effectCommittedAt"));
        assertNull(sideBefore.get(0).get("returnedAt"));
        for (String field : List.of("taskId", "turnId", "runId", "toolCallId", "executionId",
                "attempt", "enteredAt", "effectCommittedAt", "returnedAt", "processId")) {
            assertTrue(sideBefore.get(0).containsKey(field), "sidecar missing " + field);
        }
        ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(c, crashChild, marker);
        assertTrue(crash.exitCode() != 0);
        assertTrue(crash.gracefulShutdownHookAbsent());
        controller.assertCrashedSceneImmutable(c);
        controller.prepareRecoveredFromCrashed(c);
        controller.runChildToCompletionWithMain(c, c.recoveredDir(), "t13-observe",
                List.of(extDir.toString(), "first-recovery"), Map.of(), Duration.ofSeconds(90), 0, MAIN);
        Map<String, Object> rec = MAPPER.readValue(
                c.recoveredDir().resolve("t13-observe-first-recovery.json").toFile(), Map.class);
        Map<String, Object> threeWay = castMap(rec.get("threeWay"));
        assertEquals(1L, ((Number) rec.get("ledgerRowCount")).longValue());
        assertEquals(1, ((Number) threeWay.get("sidecarEffectCommittedCount")).intValue());
        assertEquals(0, ((Number) threeWay.get("sidecarReturnedCount")).intValue());
        assertFalse(Boolean.TRUE.equals(castMap(rec.get("deliverOutcome")).get("delivered")));
        assertFalse(Boolean.TRUE.equals(castMap(rec.get("retryDeliverOutcome")).get("delivered")));
        assertEquals(0, ((Number) rec.get("artifactRows")).intValue());
        Map<String, Object> fw = castMap(rec.get("frameworkFacts"));
        assertEquals("UNKNOWN", fw.get("writeToolStatus"));
        assertEquals("WAITING", fw.get("turnStatus"));
        assertTrue(String.valueOf(fw.get("waitingKey")).contains("native-tool-reconciliation")
                || String.valueOf(fw.get("blockers")).contains("NATIVE_TOOL_RECONCILIATION"));
        Map<String, Object> disp = castMap(rec.get("display"));
        assertEquals("NEEDS_RECONCILIATION", disp.get("displayStatus"));
        assertTrue(List.of("UNKNOWN", "NATIVE_TOOL_RECONCILIATION").contains(disp.get("blockReason")));
        assertFalse(((List<?>) disp.get("allowedActions")).contains("resume"));
        assertFalse(((List<?>) disp.get("allowedActions")).contains("retryDelivery"));
        assertTrue(String.valueOf(castMap(rec.get("deliverOutcome")).get("reason")).contains("UNKNOWN"));
        assertTrue(String.valueOf(castMap(rec.get("retryDeliverOutcome")).get("reason")).contains("UNKNOWN"));
        // Manifest SHA-256 recomputation has zero mismatch.
        assertManifestMatches(c.crashedDir(), c.caseDir().resolve("manifest-sha256.json"));
        Files.copy(sidecarExternal, EvidenceSupport.ensureDirectory("sidecar-audit").resolve("T13-A.jsonl"),
                StandardCopyOption.REPLACE_EXISTING);
        Files.copy(extDir.resolve("fake-write-ledger.jsonl"),
                EvidenceSupport.ensureDirectory("t13-fake-service").resolve("T13-A-fake-write-ledger.jsonl"),
                StandardCopyOption.REPLACE_EXISTING);
        controller.assertCrashedSceneImmutable(c);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("case", "T13-A");
        summary.put("status", "passed");
        summary.put("crash", crash);
        summary.put("marker", marker);
        summary.put("recovery", rec);
        summary.put("requestId", rec.get("requestId"));
        summary.put("taskId", rec.get("taskId"));
        summary.put("sessionId", rec.get("sessionId"));
        summary.put("turnId", rec.get("turnId"));
        summary.put("runId", sideBefore.get(0).get("runId"));
        summary.put("toolCallId", sideBefore.get(0).get("toolCallId"));
        summary.put("executionId", sideBefore.get(0).get("executionId"));
        summary.put("effectCommittedAt", sideBefore.get(0).get("effectCommittedAt"));
        summary.put("returnedAt", null);
        summary.put("processIdCrash", crash.childPid());
        summary.put("processIdRecovery", rec.get("processId"));
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("t13-summaries").resolve("T13-A-summary.json"), summary);
    }

    @Test
    void t13bResponseLossTimeoutNativeVsPlatformBoundary() throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle cNoRetry = controller.newCase("T13-B1-noretry");
        Path extNoRetry = EvidenceSupport.ensureDirectory("t13-fake-service").resolve("T13-B1-noretry").normalize();
        ExternalCrashController.deleteTreeQuietly(extNoRetry);
        controller.runChildToCompletionWithMain(cNoRetry, cNoRetry.sourceWorkspace(), "t13-b1-native-timeout",
                List.of(extNoRetry.toString(), "false"), Map.of(), Duration.ofSeconds(120), 0, MAIN);
        Map<String, Object> b1NoRetry = MAPPER.readValue(
                cNoRetry.sourceWorkspace().resolve("t13-b1-native-false.json").toFile(), Map.class);
        assertEquals(1, ((Number) b1NoRetry.get("ledgerRowCount")).intValue());
        assertEquals("FAILED", castMap(b1NoRetry.get("frameworkFacts")).get("writeToolStatus"));
        assertEquals("SUCCEEDED", b1NoRetry.get("terminalStatus"));
        assertEquals(0, ((Number) castMap(b1NoRetry.get("threeWay")).get("sidecarReturnedCount")).intValue());
        assertFalse(Boolean.TRUE.equals(castMap(b1NoRetry.get("deliverOutcome")).get("delivered")));
        assertFalse(Boolean.TRUE.equals(castMap(b1NoRetry.get("retryDeliverOutcome")).get("delivered")));

        ExternalCrashController.CaseHandle cRetry = controller.newCase("T13-B1-retry-raw");
        Path extRetry = EvidenceSupport.ensureDirectory("t13-fake-service").resolve("T13-B1-retry-raw").normalize();
        ExternalCrashController.deleteTreeQuietly(extRetry);
        controller.runChildToCompletionWithMain(cRetry, cRetry.sourceWorkspace(), "t13-b1-native-timeout",
                List.of(extRetry.toString(), "true"), Map.of(), Duration.ofSeconds(120), 0, MAIN);
        Map<String, Object> b1RetryRaw = MAPPER.readValue(
                cRetry.sourceWorkspace().resolve("t13-b1-native-true.json").toFile(), Map.class);

        ExternalCrashController.CaseHandle cB2 = controller.newCase("T13-B2");
        Path extB2 = EvidenceSupport.ensureDirectory("t13-fake-service").resolve("T13-B2").normalize();
        ExternalCrashController.deleteTreeQuietly(extB2);
        controller.runChildToCompletionWithMain(cB2, cB2.sourceWorkspace(), "t13-b2-platform-timeout",
                List.of(extB2.toString()), Map.of(), Duration.ofSeconds(150), 0, MAIN);
        Map<String, Object> b2Before = MAPPER.readValue(
                cB2.sourceWorkspace().resolve("t13-b2-before-restart.json").toFile(), Map.class);
        Map<String, Object> b2After = MAPPER.readValue(
                cB2.sourceWorkspace().resolve("t13-b2-after-restart.json").toFile(), Map.class);
        assertEquals(1, ((Number) b2Before.get("ledgerRowCountBeforeRestart")).intValue());
        assertEquals(1, ((Number) b2After.get("ledgerRowCountAfterRestart")).intValue());
        assertEquals(1, ((Number) b2After.get("sidecarEffectCommittedCount")).intValue());
        assertEquals(0, ((Number) b2After.get("sidecarReturnedCount")).intValue());
        assertFalse(Boolean.TRUE.equals(castMap(b2After.get("deliver")).get("delivered")));
        assertFalse(Boolean.TRUE.equals(castMap(b2After.get("retryDelivery")).get("delivered")));
        assertEquals(0, ((Number) b2After.get("artifactRows")).intValue());
        Map<String, Object> b2Display = castMap(b2After.get("afterRestartDisplay"));
        assertEquals("NEEDS_RECONCILIATION", b2Display.get("displayStatus"));
        assertFalse(((List<?>) b2Display.get("allowedActions")).contains("resume"));
        assertFalse(((List<?>) b2Display.get("allowedActions")).contains("retryDelivery"));
        assertTrue(String.valueOf(castMap(b2After.get("deliver")).get("reason")).contains("UNKNOWN"),
                "deliver rejection must explicitly cite UNKNOWN: " + b2After.get("deliver"));
        assertTrue(String.valueOf(castMap(b2After.get("retryDelivery")).get("reason")).contains("UNKNOWN"));
        assertEquals("EFFECT_MAY_HAVE_COMMITTED_TIMEOUT", b2Before.get("beforeRestartDisplay") != null
                ? timeoutCategoryFromDecision(b2Before) : null);
        // Raw framework without platform block allowed second write (truthful baseline fact recorded).
        assertTrue(((Number) b1RetryRaw.get("ledgerRowCount")).intValue() >= 2,
                "without platform write-block, retry-seeking script model second call reaches fake service");
        Files.copy(extB2.resolve("sidecar.jsonl"), EvidenceSupport.ensureDirectory("sidecar-audit").resolve("T13-B2.jsonl"),
                StandardCopyOption.REPLACE_EXISTING);
        Files.copy(extNoRetry.resolve("sidecar.jsonl"),
                EvidenceSupport.ensureDirectory("sidecar-audit").resolve("T13-B1-noretry.jsonl"),
                StandardCopyOption.REPLACE_EXISTING);
        Files.copy(extRetry.resolve("sidecar.jsonl"),
                EvidenceSupport.ensureDirectory("sidecar-audit").resolve("T13-B1-retry-raw.jsonl"),
                StandardCopyOption.REPLACE_EXISTING);
        Path ledgerTop = EvidenceSupport.ensureDirectory("t13-fake-service");
        Files.copy(extNoRetry.resolve("fake-write-ledger.jsonl"),
                ledgerTop.resolve("T13-B1-noretry-fake-write-ledger.jsonl"), StandardCopyOption.REPLACE_EXISTING);
        Files.copy(extRetry.resolve("fake-write-ledger.jsonl"),
                ledgerTop.resolve("T13-B1-retry-raw-fake-write-ledger.jsonl"), StandardCopyOption.REPLACE_EXISTING);
        Files.copy(extB2.resolve("fake-write-ledger.jsonl"),
                ledgerTop.resolve("T13-B2-fake-write-ledger.jsonl"), StandardCopyOption.REPLACE_EXISTING);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("status", "passed");
        summary.put("b1NoRetryNativeControl", b1NoRetry);
        summary.put("b1RetrySeekingModelWithoutPlatformBlock", b1RetryRaw);
        summary.put("b2BeforeRestart", b2Before);
        summary.put("b2AfterRestart", b2After);
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("t13-summaries").resolve("T13-B-summary.json"), summary);
    }

    @Test
    void t13cMonotonicAcrossSecondRestartWaitCancelAndThirdRestart() throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle cA = controller.newCase("T13-C-seed");
        Path extDir = EvidenceSupport.ensureDirectory("t13-fake-service").resolve("T13-C").normalize();
        ExternalCrashController.deleteTreeQuietly(extDir);
        Files.createDirectories(extDir);
        ExternalCrashController.ChildHandle crashChild = controller.startChildWithMain(
                cA, cA.sourceWorkspace(), "t13-crash", List.of(extDir.toString(), "unused"), Map.of(), MAIN);
        Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(90));
        ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(cA, crashChild, marker);
        assertTrue(crash.exitCode() != 0 && crash.gracefulShutdownHookAbsent());
        controller.prepareRecoveredFromCrashed(cA);
        controller.runChildToCompletionWithMain(cA, cA.recoveredDir(), "t13-c-stage12",
                List.of(extDir.toString()), Map.of(), Duration.ofSeconds(120), 0, MAIN);
        Map<String, Object> stage12 = MAPPER.readValue(
                cA.recoveredDir().resolve("t13-c-stage12.json").toFile(), Map.class);
        Map<String, Object> s1 = castMap(stage12.get("stage1"));
        Map<String, Object> s2 = castMap(stage12.get("stage2"));
        controller.runChildToCompletionWithMain(cA, cA.recoveredDir(), "t13-c-stage3",
                List.of(extDir.toString()), Map.of(), Duration.ofSeconds(120), 0, MAIN);
        Map<String, Object> s3 = MAPPER.readValue(
                cA.recoveredDir().resolve("t13-c-stage3.json").toFile(), Map.class);
        assertEquals(1, ((Number) s1.get("ledgerRowCount")).intValue());
        assertEquals(1, ((Number) s2.get("ledgerRowCount")).intValue());
        assertEquals(1, ((Number) s3.get("ledgerRowCount")).intValue());
        assertEquals("NEEDS_RECONCILIATION", castMap(s1.get("display")).get("displayStatus"));
        for (Map<String, Object> st : List.of(s1, s2, s3)) {
            Map<String, Object> d = castMap(st.get("display"));
            assertTrue(!"COMPLETED".equals(d.get("displayStatus")) && !"RUNNING".equals(d.get("displayStatus")),
                    "must never revive to COMPLETED/RUNNING, actual=" + d);
            assertFalse("DELIVERED".equals(d.get("deliveryState")));
            assertEquals(0, ((Number) st.get("artifactRows")).intValue());
            assertEquals(1, ((Number) castMap(st.get("threeWay")).get("sidecarEffectCommittedCount")).intValue());
            assertTrue(String.valueOf(st.get("resumeAttempt")).startsWith("REJECTED"),
                    "resume must be rejected for UNKNOWN/NEEDS_RECONCILIATION: " + st.get("resumeAttempt"));
        }
        // Stage 1 must preserve framework ToolExecutionStatus.UNKNOWN and native reconciliation.
        assertEquals("UNKNOWN", castMap(s1.get("frameworkFacts")).get("writeToolStatus"));
        assertEquals("NATIVE_TOOL_RECONCILIATION", castMap(s1.get("display")).get("blockReason"));
        // Cancelled or still reconciling, UNKNOWN external effect audit must remain verifiable.
        for (Map<String, Object> st : List.of(s2, s3)) {
            Map<String, Object> ff = castMap(st.get("frameworkFacts"));
            boolean stillUnknownInView = "UNKNOWN".equals(ff.get("writeToolStatus"))
                    || String.valueOf(ff.get("waitingKey")).contains("native-tool-reconciliation")
                    || String.valueOf(ff.get("blockers")).contains("NATIVE_TOOL_RECONCILIATION");
            assertTrue(stillUnknownInView, "framework must retain unconfirmed tool fact after cancel/restart: " + ff);
            Map<String, Object> d = castMap(st.get("display"));
            assertEquals("NEEDS_RECONCILIATION", d.get("displayStatus"));
            assertTrue(List.of("UNKNOWN", "NATIVE_TOOL_RECONCILIATION").contains(d.get("blockReason")));
            assertFalse(((List<?>) d.get("allowedActions")).contains("resume"));
            assertFalse(((List<?>) d.get("allowedActions")).contains("retryDelivery"));
            assertTrue(hasUnknownInToolEventHistory(st), "UNKNOWN tool.call.updated audit event must survive");
            assertTrue(String.valueOf(castMap(st.get("deliver")).get("reason") != null
                    ? castMap(st.get("deliver")).get("reason") : castMap(st.get("deliverAfterCancel")).get("reason")).contains("UNKNOWN"));
        }
        assertFalse(Boolean.TRUE.equals(castMap(s2.get("deliverAfterCancel")).get("delivered")));
        assertFalse(Boolean.TRUE.equals(castMap(s2.get("retryAfterCancel")).get("delivered")));
        assertFalse(Boolean.TRUE.equals(castMap(s3.get("deliver")).get("delivered")));
        assertFalse(Boolean.TRUE.equals(castMap(s3.get("retryDelivery")).get("delivered")));
        Files.copy(extDir.resolve("sidecar.jsonl"), EvidenceSupport.ensureDirectory("sidecar-audit").resolve("T13-C.jsonl"),
                StandardCopyOption.REPLACE_EXISTING);
        Files.copy(extDir.resolve("fake-write-ledger.jsonl"),
                EvidenceSupport.ensureDirectory("t13-fake-service").resolve("T13-C-fake-write-ledger.jsonl"),
                StandardCopyOption.REPLACE_EXISTING);
        controller.assertCrashedSceneImmutable(cA);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("status", "passed");
        summary.put("crash", crash);
        summary.put("stage1", s1);
        summary.put("stage2", s2);
        summary.put("stage3", s3);
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("t13-summaries").resolve("T13-C-summary.json"), summary);
    }

    @Test
    void t13dResolverPriorityOneAndStrongDeliveryRejection() {
        for (BlockReason br : List.of(BlockReason.UNKNOWN, BlockReason.NATIVE_TOOL_RECONCILIATION)) {
            for (ExecutionState exec : ExecutionState.values()) {
                for (DeliveryState del : DeliveryState.values()) {
                    for (boolean fence : List.of(false, true)) {
                        var r = TaskDisplayStatusResolver.resolve(new TaskSnapshotView(
                                "t13-d", exec, br, del, true, fence, fence, "m2-1-review-v1"));
                        assertEquals(TaskDisplayStatus.NEEDS_RECONCILIATION, r.status());
                        assertEquals(1, r.matchedPriority());
                        assertFalse(r.allowedActions().contains("resume"));
                        assertFalse(r.allowedActions().contains("retryDelivery"));
                        assertEquals(List.of("reconcile"), r.allowedActions());
                    }
                }
            }
        }
        var timeoutDecision = ToolFailureClassifier.classify(
                new ReviewException(ReviewException.Code.TOOL_TIMEOUT, "t13 lost response"), false, 1, 3);
        assertEquals(BlockReason.UNKNOWN, timeoutDecision.blockReason());
        assertEquals(TaskDisplayStatus.NEEDS_RECONCILIATION, timeoutDecision.displayStatus());
        assertFalse(timeoutDecision.retryAllowed());
        assertFalse(timeoutDecision.generateReport());
        var nativeDecision = ToolFailureClassifier.classifyFrameworkObservation(
                null, io.agentscope.durable.DurableTypes.BlockerKind.NATIVE_TOOL_RECONCILIATION,
                io.agentscope.durable.DurableTypes.WaitCondition.NATIVE_TOOL_RECONCILIATION);
        assertEquals(BlockReason.NATIVE_TOOL_RECONCILIATION, nativeDecision.blockReason());
        assertFalse(nativeDecision.retryAllowed());
        assertFalse(nativeDecision.generateReport());
        ReportVerificationGate gate = new ReportVerificationGate(new CredentialLeakScanner(false));
        var decision = gate.evaluate(new ReportVerificationGate.Builder(
                "task-t13-d", "turn-t13-d", BatchDataset.b01V1())
                .turnSucceeded(true)
                .unknownReconciliationPending(true)
                .reviewInput(ReviewInput.explicit("task-t13-d", "ir-1", "m2-1-review-v1", "B01", "v1", 2))
                .evidence(List.of())
                .build());
        assertFalse(decision.allowed());
        assertNull(decision.expected());
        assertEquals(5, decision.failedCondition());
        assertEquals("UNKNOWN_RECONCILIATION_OPEN", decision.code());
        EvidenceSupport.writeJson("t13-summaries/T13-D-summary.json", Map.of(
                "status", "passed",
                "combinationsCheckedPerBlockReason", ExecutionState.values().length * DeliveryState.values().length * 2,
                "allMatchedPriority", 1,
                "timeoutClassifierBlockReason", timeoutDecision.blockReason().name(),
                "timeoutClassifierRetryAllowed", timeoutDecision.retryAllowed(),
                "timeoutClassifierGenerateReport", timeoutDecision.generateReport(),
                "nativeClassifierBlockReason", nativeDecision.blockReason().name()));
    }

    private static Map<String, Object> castMap(Object o) {
        @SuppressWarnings("unchecked")
        Map<String, Object> m = (Map<String, Object>) o;
        return m == null ? Map.of() : m;
    }

    private static boolean hasUnknownInToolEventHistory(Map<String, Object> st) {
        Object list = st.get("toolEventHistory");
        return list != null && list.toString().contains("\"status\":\"UNKNOWN\"") || list != null && list.toString().contains("UNKNOWN");
    }

    private static String timeoutCategoryFromDecision(Map<String, Object> b2Before) {
        return String.valueOf(castMap(b2Before.get("classifierDecision")).get("category"));
    }

    @SuppressWarnings("unchecked")
    private static void assertManifestMatches(Path crashedDir, Path manifestPath) throws Exception {
        Map<String, Object> doc = MAPPER.readValue(manifestPath.toFile(), Map.class);
        Map<String, String> expected = (Map<String, String>) doc.get("sha256ByRelativePath");
        assertEquals(expected, ExternalCrashController.sha256Tree(crashedDir), "crashed snapshot manifest mismatch");
    }
}
