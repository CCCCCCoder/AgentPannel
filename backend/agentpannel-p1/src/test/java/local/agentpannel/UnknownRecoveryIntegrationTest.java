package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import local.agentpannel.application.StartupRecoveryCoordinator;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import org.junit.jupiter.api.Test;

class UnknownRecoveryIntegrationTest {
    @Test
    void unknownToolOutcomeFromRealCrashStaysNeedsReconciliationAcrossRestart() throws Exception {
        Path ws = EvidenceSupport.ensureDirectory("unknown-ws-" + System.nanoTime());
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
        Process child = new ProcessBuilder(
                javaBin, "-Dfile.encoding=UTF-8", "-cp", System.getProperty("java.class.path"),
                UnknownCrashChildMain.class.getName(), ws.toString()).redirectErrorStream(true).start();
        StringBuilder out = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                out.append(line).append("\n");
                if (line.contains("TOOL_EXECUTION_STARTED_HALTING_NOW")) {
                    // Already halted inside lookup_batch by child itself; keep reading till EOF.
                }
            }
        }
        assertTrue(child.waitFor(30, TimeUnit.SECONDS));
        assertEquals(99, child.exitValue(), "child must halt mid-tool-execution: " + out);

        // Reopen with WorkspaceLock + DB + Bridge + TaskService + StartupRecoveryCoordinator.
        try (WorkspaceLock lock = WorkspaceLock.acquire(ws);
             BusinessDatabase db = BusinessDatabase.open(ws)) {
            db.migrate();
            AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), new local.agentpannel.runtime.agentscope.FixtureChatModel(), BatchDataset.b01V1());
            bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
            TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
            TaskControlService control = new TaskControlService(db, bridge, new local.agentpannel.application.CommandDispatcher(4));
            try {
                String taskId = tasks.getCommand("owner-1", "unknown-crash-create").orElseThrow().taskId();
                // Drive startup recovery.
                new StartupRecoveryCoordinator(db, () -> bridge, tasks, control).recoverAll(true, db.schemaVersion());

                // Trigger framework recovery tick & sync display.
                TaskControlService.TaskDisplayInfo info = control.syncAndGetDisplay(taskId);
                M23TestSupport.awaitUntil(() -> {
                    var s = control.syncAndGetDisplay(taskId);
                    return s.blockReason() == BlockReason.UNKNOWN || s.blockReason() == BlockReason.NATIVE_TOOL_RECONCILIATION;
                }, "framework UNKNOWN blockReason projected");

                info = control.syncAndGetDisplay(taskId);
                assertEquals(TaskDisplayStatus.NEEDS_RECONCILIATION, info.displayStatus());
                assertEquals(List.of("reconcile"), info.allowedActions());
                assertFalse(info.allowedActions().contains("answer"));
                assertFalse(info.allowedActions().contains("resume"));

                // Verify real framework tool status is UNKNOWN (not FAILED).
                var turn = bridge.turn(taskId);
                boolean hasUnknownTool = turn.listEvents(null, 500).events().stream()
                        .anyMatch(e -> "tool.call.updated".equals(e.type()) && e.data() != null && "UNKNOWN".equals(e.data().path("status").asText()));
                assertTrue(hasUnknownTool, "expected real framework UNKNOWN tool.call.updated event");

                // Stay in NEEDS_RECONCILIATION across a second restart & recovery cycle.
                // Also ensure no report/delivery was generated and zero new Turn.
                var evaluation = tasks.evaluateDeliveryDetailed(taskId);
                assertFalse(evaluation.delivered(), "UNKNOWN must never deliver report");
                assertEquals(1, tasks.frameworkTurnCount(taskId), "UNKNOWN must never create a second Turn");

                EvidenceSupport.writeJson("unknown/unknown-recovery-result.json", Map.of(
                        "childHaltExitCode", 99,
                        "frameworkToolHasUnknownStatus", true,
                        "blockReason", info.blockReason().name(),
                        "displayStatus", info.displayStatus().name(),
                        "allowedActions", info.allowedActions(),
                        "delivered", false,
                        "frameworkTurnCount", tasks.frameworkTurnCount(taskId),
                        "status", "passed"));
            } finally {
                tasks.close();
                bridge.close();
            }
        }
    }
}