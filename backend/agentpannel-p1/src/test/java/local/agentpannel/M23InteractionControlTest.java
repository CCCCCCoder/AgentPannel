package local.agentpannel;
import java.nio.file.Path;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.application.TaskService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.InvalidCommandException;
import local.agentpannel.task.RevisionConflictException;
import local.agentpannel.task.SemanticValidationException;
import org.junit.jupiter.api.Test;

class M23InteractionControlTest {
    @Test
    void t03MissingThresholdRestartAnswerSameTurnNewRunDelivered() throws Exception {
        String taskId;
        String originalTurnId;
        int runsBefore;
        String persistedWorkspaceKey;
        M23TestSupport.Env env1 = M23TestSupport.openFresh("t03", RecordingModel.thresholdRequired());
        Path savedPath = env1.db.workspace();
        try {
            taskId = M23TestSupport.createAskTask(env1, "t03-create-1");
            originalTurnId = env1.control.syncAndGetDisplay(taskId).turnId();
            assertNotNull(originalTurnId);
            M23TestSupport.awaitUntil(() -> env1.control.syncAndGetDisplay(taskId).displayStatus() == TaskDisplayStatus.WAITING_INPUT, "T03 WAITING_INPUT");
            var waiting = env1.control.getDisplayInfo(taskId);
            assertEquals(List.of("answer", "cancel"), waiting.allowedActions());
            runsBefore = waiting.runCount();
        } finally {
            env1.close();
        }

        // Reopen fresh objects on the exact same workspace path after full close (simulates restart).
        WorkspaceLock lock2 = WorkspaceLock.acquire(savedPath);
        BusinessDatabase db2 = BusinessDatabase.open(savedPath);
        db2.migrate();
        AgentScopeBridge bridge2 = AgentScopeBridge.openSqlite(db2, M23TestSupport.bridgeConfig(savedPath), RecordingModel.thresholdRequired(), BatchDataset.b01V1());
        bridge2.setAvailableDefinitionVersions(java.util.Set.of(local.agentpannel.runtime.agentscope.AgentDefinition.DEFINITION_VERSION));
        TaskService ts2 = new TaskService(db2, bridge2, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        TaskControlService control2 = new TaskControlService(db2, bridge2, new local.agentpannel.application.CommandDispatcher(8));
        try {
            TaskControlService.TaskDisplayInfo afterRestart = control2.syncAndGetDisplay(taskId);
            assertEquals(TaskDisplayStatus.WAITING_INPUT, afterRestart.displayStatus(), "pending form must survive restart: " + afterRestart);
            assertEquals(originalTurnId, afterRestart.turnId());

            var answer = control2.answerInteraction("owner-1", taskId, "t03-answer-2", afterRestart.revision(), Map.of("threshold", 2));
            assertTrue(List.of("ACCEPTED", "APPLIED").contains(answer.commandState()), "answer state: " + answer);

            M23TestSupport.awaitUntil(() -> {
                var snap = bridge2.confirmationStateMachine().current(taskId).orElse(null);
                return snap != null && snap.state() == InteractionConfirmationState.CONFIRMED;
            }, "confirmation projected");

            var turn = bridge2.turn(taskId);
            turn.await(java.time.Duration.ofSeconds(30)).toCompletableFuture().get(35, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED, turn.status().status());

            var runs = turn.listRuns(null, 50).items().stream()
                    .sorted(java.util.Comparator.comparingLong(io.agentscope.durable.DurableTypes.RunView::preparedAt)).toList();
            assertTrue(runs.size() > runsBefore, "answering must produce a new Run on the same Turn");
            assertEquals(originalTurnId, turn.turnId());
            assertNotNull(runs.get(runs.size() - 1).previousRunId());

            var evaluation = ts2.evaluateDeliveryDetailed(taskId);
            StringBuilder debugTrace = new StringBuilder();
            for (var ev : turn.listEvents(null, 500).events()) {
                if ("tool.call.updated".equals(ev.type()) || "turn.failed".equals(ev.type())) {
                    debugTrace.append(ev.type()).append("=").append(ev.data()).append("\n");
                }
            }
            assertTrue(evaluation.delivered(), "delivery must succeed: " + evaluation.reason() + "\n" + debugTrace);
            assertEquals(List.of("R03", "R04"), evaluation.anomalyIds());

            EvidenceSupport.writeJson("t03/t03-result.json", Map.of(
                    "taskId", taskId,
                    "originalTurnId", originalTurnId,
                    "turnIdAfterRestartAndAnswer", turn.turnId(),
                    "runsBeforeAnswer", runsBefore,
                    "runsAfterAnswer", runs.size(),
                    "anomalyIds", evaluation.anomalyIds(),
                    "delivered", true,
                    "status", "passed"));
        } finally {
            ts2.close();
            bridge2.close();
            db2.close();
            lock2.close();
        }
    }

    @Test
    void t08Schema422ReplayConcurrencyWinnerAndLateReceiptNeverDowngrades() throws Exception {
        var env = M23TestSupport.openFresh("t08", RecordingModel.thresholdRequired());
        try {
            String taskId = M23TestSupport.createAskTask(env, "t08-create-1");
            M23TestSupport.awaitUntil(() -> env.control.syncAndGetDisplay(taskId).displayStatus() == TaskDisplayStatus.WAITING_INPUT, "WAITING_INPUT");
            long rev = env.control.getDisplayInfo(taskId).revision();

            // 1. Invalid thresholds rejected with 422 semantic error, form remains WAITING_INPUT.
            for (Object bad : List.of(Map.of("threshold", -1), Map.of("threshold", 10001), Map.of("threshold", "2"), Map.of("threshold", 2, "extra", true), Map.of("other", 2))) {
                assertThrows(SemanticValidationException.class, () ->
                        env.control.answerInteraction("owner-1", taskId, "t08-bad-" + bad.hashCode(), rev, bad));
                assertEquals(TaskDisplayStatus.WAITING_INPUT, env.control.syncAndGetDisplay(taskId).displayStatus());
            }

            // 2. Two windows concurrently submit DIFFERENT requestIds on the same active slot -> exactly 1 winner, other 409.
            ExecutorService pool = Executors.newFixedThreadPool(2);
            var f1 = CompletableFuture.supplyAsync(() -> {
                try { return (Object) env.control.answerInteraction("owner-1", taskId, "t08-win-a", rev, Map.of("threshold", 2)); }
                catch (Throwable t) { return t; }
            }, pool);
            var f2 = CompletableFuture.supplyAsync(() -> {
                try { return (Object) env.control.answerInteraction("owner-1", taskId, "t08-win-b", rev, Map.of("threshold", 4)); }
                catch (Throwable t) { return t; }
            }, pool);
            pool.shutdown();
            Object r1 = f1.get(30, java.util.concurrent.TimeUnit.SECONDS);
            Object r2 = f2.get(30, java.util.concurrent.TimeUnit.SECONDS);
            int successCount = (r1 instanceof TaskControlService.ControlCommandResult ? 1 : 0) + (r2 instanceof TaskControlService.ControlCommandResult ? 1 : 0);
            int conflictCount = (r1 instanceof CommandConflictException ? 1 : 0) + (r2 instanceof CommandConflictException ? 1 : 0);
            assertEquals(1, successCount, "only one concurrent answer may occupy the slot: r1=" + r1 + " r2=" + r2);
            assertEquals(1, conflictCount, "losing answer must receive 409 conflict: r1=" + r1 + " r2=" + r2);

            // Confirm winner.
            M23TestSupport.awaitUntil(() -> {
                var snap = env.bridge.confirmationStateMachine().current(taskId).orElse(null);
                return snap != null && snap.state() == InteractionConfirmationState.CONFIRMED;
            }, "winner confirmation");
            var confirmedSnap = env.bridge.confirmationStateMachine().current(taskId).orElseThrow();
            String winnerRequestId = confirmedSnap.command().answerRequestId();
            int confirmedThreshold = confirmedSnap.reviewInput().threshold();
            assertTrue(confirmedThreshold == 2 || confirmedThreshold == 4);

            // Same requestId replay after revision advanced returns original result (no 409 observedRevision error).
            long revAfter = env.control.getDisplayInfo(taskId).revision();
            assertTrue(revAfter > rev);
            var replay = env.control.answerInteraction("owner-1", taskId, winnerRequestId, 999999L, Map.of("threshold", confirmedThreshold));
            assertEquals(winnerRequestId, replay.requestId());

            // Same requestId with changed threshold -> 409 conflict.
            assertThrows(CommandConflictException.class, () ->
                    env.control.answerInteraction("owner-1", taskId, winnerRequestId, revAfter, Map.of("threshold", confirmedThreshold == 2 ? 4 : 2)));

            // X05-D: late ACCEPTED receipt / reconcileNow after CONFIRMED must never downgrade CONFIRMED.
            env.bridge.reconcileNow(taskId);
            env.bridge.confirmationStateMachine().accepted(taskId,
                    new local.agentpannel.task.AcceptedAnswerReceipt(winnerRequestId, confirmedSnap.command().turnId(), "respond", "accepted", "0", 123L));
            var afterLate = env.bridge.confirmationStateMachine().current(taskId).orElseThrow();
            assertEquals(InteractionConfirmationState.CONFIRMED, afterLate.state(), "X05-D: late ACCEPTED must never downgrade CONFIRMED");
            assertEquals(confirmedThreshold, afterLate.reviewInput().threshold());

            // Missing observedRevision (400) for new key.
            assertThrows(InvalidCommandException.class, () ->
                    env.control.answerInteraction("owner-1", taskId, "t08-missing-rev", null, Map.of("threshold", 2)));

            EvidenceSupport.writeJson("x05/x05-d-result.json", Map.of(
                    "stateAfterLateAccepted", afterLate.state().name(),
                    "thresholdUnchanged", afterLate.reviewInput().threshold(),
                    "notDowngraded", true,
                    "status", "passed"));
            EvidenceSupport.writeJson("t08/t08-result.json", Map.of(
                    "invalidPayloadsRejected422", 5,
                    "formPreservedAfter422", true,
                    "concurrentTwoWindowsSuccessCount", successCount,
                    "concurrentTwoWindowsConflictCount", conflictCount,
                    "winnerRequestId", winnerRequestId,
                    "sameRequestIdReplayAfterRevisionAdvance", true,
                    "changedPayloadSameKeyConflict", true,
                    "x05dLateAcceptedKeptConfirmed", afterLate.state().name(),
                    "missingObservedRevisionRejected400", true,
                    "status", "passed"));
        } finally {
            env.close();
        }
    }
}
