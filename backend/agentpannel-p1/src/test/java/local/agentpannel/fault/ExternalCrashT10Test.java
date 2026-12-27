package local.agentpannel.fault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

class ExternalCrashT10Test {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void t10aEnteredBeforeEffectExternalOsKillDoesNotMarkUncommittedEffectAsDone() throws Exception {
        Map<String, Object> result = runSubcase("t10-a", "T10-A");
        assertEquals(1, ((Number) result.get("sidecarDistinctToolCalls")).intValue());
        assertEquals(0, ((Number) result.get("sidecarEffectCommittedCount")).intValue(),
                "T10-A effectCommittedAt must be null (effect not committed)");
        assertEquals(0, ((Number) result.get("sidecarReturnedCount")).intValue());
        // docs/03 12.2 T10-A: 重启不把未调用记为已执行；可安全受控恢复。
        // The crashed attempt's sidecar entry never committed and never returned; on lease expiry the
        // framework safely re-executes the read-only lookup to convergence. Verify sidecar never backfills
        // effectCommitted/returned for the crashed attempt and evidence only belongs to completed lookups.
        assertEquals(0, ((Number) result.get("sidecarStateDeltaDuringRecovery")).intValue(),
                "external sidecar is independent; recovery must not retroactively edit crashed attempt");
        Map<String, Object> threeWay = (Map<String, Object>) result.get("threeWayReconciliation");
        assertNotNull(threeWay);
    }

    @Test
    void t10bEffectCommittedBeforeReturnExternalOsKillEntersReconciliationAndNeverRetriesOrDelivers() throws Exception {
        Map<String, Object> result = runSubcase("t10-b", "T10-B");
        assertEquals(1, ((Number) result.get("sidecarDistinctToolCalls")).intValue());
        assertEquals(1, ((Number) result.get("sidecarEffectCommittedCount")).intValue(),
                "T10-B external sidecar effectCommitted count must be strictly 1 (never auto-retried)");
        assertEquals(0, ((Number) result.get("sidecarReturnedCount")).intValue(),
                "T10-B returnedAt must remain null (result never returned)");
        assertTrue((Boolean) result.get("reconcilingOrUnknownOrBlocked"), "must enter UNKNOWN/reconciliation: " + result);
        assertFalse((Boolean) result.get("reportDelivered"), "T10-B must NEVER deliver report");
    }

    @Test
    void t10cToolReturnedBeforeFrameworkStepCommitExternalOsKillConvergesFromCheckpointWithoutFakeComplete() throws Exception {
        Map<String, Object> result = runSubcase("t10-c", "T10-C");
        assertEquals(1, ((Number) result.get("sidecarDistinctToolCalls")).intValue());
        assertEquals(1, ((Number) result.get("sidecarReturnedCount")).intValue());
        assertTrue((Boolean) result.get("notFalselyCompleted"), "business DB must never fake COMPLETED: " + result);
    }

    @Test
    void t10dFrameworkCommittedBeforeBusinessProjectionExternalOsKillDeliversWithoutCallingToolAgain() throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle c = controller.newCase("T10-D");
        ExternalCrashController.ChildHandle crashChild = controller.startChild(
                c, c.sourceWorkspace(), "t10-crash",
                List.of("t10-d", c.sidecarPath().toString()), Map.of());
        Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(90));
        assertEquals("T10_D_FRAMEWORK_COMMITTED_TURN_SUCCEEDED_BEFORE_BUSINESS_PROJECTION", marker.get("checkpoint"));
        Map<String, Object> extra = (Map<String, Object>) marker.get("extra");
        assertEquals("SUCCEEDED", extra.get("frameworkTurnStatus"));
        assertTrue(((Number) extra.get("artifactRowsBeforeCrash")).intValue() == 0,
                "business artifact must not be registered before crash");

        ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(c, crashChild, marker);
        assertTrue(crash.exitCode() != 0);
        assertTrue(crash.gracefulShutdownHookAbsent());

        // Count sidecar tool records present before restart.
        List<Map<String, Object>> beforeRecords = new ExternalToolAuditSidecar(c.sidecarPath()).currentStates();
        controller.prepareRecoveredFromCrashed(c);
        controller.runChildToCompletion(c, c.recoveredDir(), "t10d-recover",
                List.of(c.sidecarPath().toString()), Map.of(), Duration.ofSeconds(90), 0);
        Map<String, Object> rec = MAPPER.readValue(c.recoveredDir().resolve("t10-recovery-summary.json").toFile(), Map.class);
        assertEquals(Boolean.TRUE, rec.get("delivered"), "T10-D must deliver unique report after restart");
        assertEquals(0, ((Number) rec.get("sidecarCallsDeltaAfterRestart")).intValue(),
                "sidecar tool invocation delta after restart must be 0");
        assertEquals("SUCCEEDED", rec.get("turnStatus"));
        List<Map<String, Object>> afterRecords = new ExternalToolAuditSidecar(c.sidecarPath()).currentStates();
        assertEquals(beforeRecords.size(), afterRecords.size(), "no new sidecar tool entries after restart");
        controller.assertCrashedSceneImmutable(c);

        writeSummary("T10-D", Map.of("status", "passed", "crash", crash, "marker", marker, "recovery", rec));
    }

    private Map<String, Object> runSubcase(String subcase, String caseLabel) throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle c = controller.newCase(caseLabel);
        ExternalCrashController.ChildHandle crashChild = controller.startChild(
                c, c.sourceWorkspace(), "t10-crash",
                List.of(subcase, c.sidecarPath().toString()), Map.of());
        Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(90));
        Map<String, Object> markerExtra = (Map<String, Object>) marker.get("extra");
        assertEquals(subcase, markerExtra.get("subcase"));

        // Verify sidecar file on disk already has exact 10 fields and expected null semantics BEFORE killing JVM.
        Path jsonl = c.sidecarPath();
        assertTrue(Files.isRegularFile(jsonl));
        List<String> lines = Files.readAllLines(jsonl);
        assertFalse(lines.isEmpty());
        Map<String, Object> lastEvent = MAPPER.readValue(lines.get(lines.size() - 1), Map.class);
        for (String field : List.of("taskId", "turnId", "runId", "toolCallId", "executionId",
                "attempt", "enteredAt", "effectCommittedAt", "returnedAt", "processId")) {
            assertTrue(lastEvent.containsKey(field), "missing sidecar field " + field);
        }
        assertNotNull(lastEvent.get("enteredAt"));

        ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(c, crashChild, marker);
        assertTrue(crash.exitCode() != 0);
        assertTrue(crash.gracefulShutdownHookAbsent());

        controller.prepareRecoveredFromCrashed(c);
        controller.runChildToCompletion(c, c.recoveredDir(), "t10-recover",
                List.of(subcase, c.sidecarPath().toString()), Map.of(), Duration.ofSeconds(90), 0);
        Map<String, Object> rec = MAPPER.readValue(c.recoveredDir().resolve("t10-recovery-summary.json").toFile(), Map.class);
        Map<String, Object> threeWay = (Map<String, Object>) rec.get("threeWayReconciliation");
        Map<String, Object> combined = new LinkedHashMap<>();
        combined.putAll(rec);
        combined.putAll(threeWay);
        combined.put("crashExitCode", crash.exitCode());
        combined.put("gracefulShutdownHookAbsent", crash.gracefulShutdownHookAbsent());
        combined.put("crashedDir", c.crashedDir().toString());
        combined.put("recoveredDir", c.recoveredDir().toString());
        combined.put("sidecarJsonl", c.sidecarPath().toString());

        String display = String.valueOf(rec.get("displayStatus"));
        String block = String.valueOf(rec.get("blockReason"));
        String turnStatus = String.valueOf(rec.get("turnStatus"));
        String waitingKey = rec.get("turnWaitingKey") == null ? "" : String.valueOf(rec.get("turnWaitingKey"));
        boolean reconciling = "NEEDS_RECONCILIATION".equals(display)
                || "UNKNOWN".equals(block)
                || "NATIVE_TOOL_RECONCILIATION".equals(block)
                || waitingKey.contains("NATIVE_TOOL_RECONCILIATION")
                || String.valueOf(threeWay.get("frameworkToolCallStatuses")).contains("UNKNOWN");
        boolean reportDelivered = "DELIVERED".equals(String.valueOf(rec.get("deliveryState")));
        combined.put("reconcilingOrUnknownOrBlocked", reconciling);
        combined.put("notFalselyCompleted", !"COMPLETED".equals(display) && !reportDelivered && !"SUCCEEDED".equals(turnStatus));
        combined.put("reportDelivered", reportDelivered);

        // Preserve sidecar JSONL copy alongside the case summary in evidence root.
        Path preservedJsonl = EvidenceSupport.ensureDirectory("m2-5b-summaries/sidecar-jsonl").resolve(caseLabel + "-sidecar-audit.jsonl");
        Files.copy(jsonl, preservedJsonl, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        controller.assertCrashedSceneImmutable(c);
        writeSummary(caseLabel, combined);
        return combined;
    }

    private static void writeSummary(String name, Object content) throws Exception {
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("m2-5b-summaries").resolve(name + "-summary.json"), content);
    }
}
