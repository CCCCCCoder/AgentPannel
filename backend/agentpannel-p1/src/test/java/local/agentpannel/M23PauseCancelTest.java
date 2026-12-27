package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.InvalidCommandException;
import local.agentpannel.task.RevisionConflictException;
import reactor.core.publisher.Flux;
import org.junit.jupiter.api.Test;
import local.agentpannel.runtime.agentscope.FixtureChatModel;

class M23PauseCancelTest {
    /** Model that blocks its first call on a latch so we can deterministically pause an in-flight turn. */
    static final class GateModel implements Model {
        final CountDownLatch firstCallStarted = new CountDownLatch(1);
        final CountDownLatch releaseFirstCall = new CountDownLatch(1);
        final AtomicInteger calls = new AtomicInteger();

        @Override public String getModelName() { return "test-gate-model"; }

        @Override
        public Flux<ChatResponse> stream(List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            int n = calls.incrementAndGet();
            if (n == 1) {
                firstCallStarted.countDown();
                try { releaseFirstCall.await(15, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
            return new FixtureChatModel().stream(messages, tools, options);
        }
    }

    @Test
    void t07PauseRestartStaysPausedParallelTaskBResumeOriginalTurnAndWaitingInputResumeForbidden() throws Exception {
        GateModel gateModel = new GateModel();
        M23TestSupport.Env env = M23TestSupport.openFresh("t07", gateModel);
        Path ws = env.db.workspace();
        String taskA;
        String turnA;
        String pauseRequestId = "t07-pause-A";
        try {
            taskA = M23TestSupport.createExplicitTask(env, "t07-create-A", 2);
            turnA = env.control.getDisplayInfo(taskA).turnId();
            assertTrue(gateModel.firstCallStarted.await(15, TimeUnit.SECONDS), "model must be executing before pause");
            // Release model latch after a short delay while pause command is being dispatched: framework
            // sets PAUSING under ownership and completes PAUSED at the model step boundary.
            Thread modelReleaser = new Thread(() -> {
                long deadline = System.nanoTime() + java.time.Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline) {
                    boolean requested = env.bridge.turn(taskA).listEvents(null, 200).events().stream()
                            .anyMatch(ev -> "turn.pause_requested".equals(ev.type()));
                    if (requested) break;
                    try { Thread.sleep(20); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); break; }
                }
                gateModel.releaseFirstCall.countDown();
            });
            modelReleaser.start();
            TaskControlService.ControlCommandResult pauseRes = env.control.pauseTask("owner-1", taskA, pauseRequestId, env.control.getDisplayInfo(taskA).revision());
            modelReleaser.join(5000);
            gateModel.releaseFirstCall.countDown();
            // If A finished too fast before pause latched, verify terminal guard; here latch ensures step boundary pause.
            TaskControlService.TaskDisplayInfo infoA = env.control.syncAndGetDisplay(taskA);
            if (infoA.displayStatus() != TaskDisplayStatus.PAUSED) {
                // Pause queued/running right at turn level if still active; if SUCCEEDED already, assert conflict instead.
                throw new AssertionError("expected task A PAUSED, got " + infoA + " pauseRes=" + pauseRes);
            }
            assertEquals(List.of("resume", "cancel"), infoA.allowedActions());
        } finally {
            env.close();
        }

        // Restart service on same workspace -> A must remain PAUSED and NOT auto-continue.
        WorkspaceLock lock2 = WorkspaceLock.acquire(ws);
        BusinessDatabase db2 = BusinessDatabase.open(ws);
        db2.migrate();
        Model freshModel = RecordingModel.fixture();
        AgentScopeBridge bridge2 = AgentScopeBridge.openSqlite(db2, M23TestSupport.bridgeConfig(ws), freshModel, BatchDataset.b01V1());
        bridge2.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService ts2 = new TaskService(db2, bridge2, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        TaskControlService ctrl2 = new TaskControlService(db2, bridge2, new local.agentpannel.application.CommandDispatcher(8));
        try {
            TaskControlService.TaskDisplayInfo restartedA = ctrl2.syncAndGetDisplay(taskA);
            assertEquals(TaskDisplayStatus.PAUSED, restartedA.displayStatus(), "restarted A must remain PAUSED: " + restartedA);
            assertEquals(turnA, restartedA.turnId());
            Thread.sleep(500);
            assertEquals(TaskDisplayStatus.PAUSED, ctrl2.syncAndGetDisplay(taskA).displayStatus(), "A must NOT auto-resume after restart");

            // Start independent new task B -> completes and delivers while A is still PAUSED.
            String taskB = ts2.createTask(new local.agentpannel.application.CreateTaskCommand(
                    "owner-1", "t07-create-B", "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)).taskId();
            bridge2.turn(taskB).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            assertTrue(ts2.evaluateDeliveryDetailed(taskB).delivered(), "independent task B must deliver while A paused");
            assertEquals(TaskDisplayStatus.PAUSED, ctrl2.syncAndGetDisplay(taskA).displayStatus(), "A must remain PAUSED while B runs");

            // Resume A with frameworkControlVersion (via resumeTask verifying current control version).
            int runsBefore = ctrl2.getDisplayInfo(taskA).runCount();
            var resumeRes = ctrl2.resumeTask("owner-1", taskA, "t07-resume-A", ctrl2.getDisplayInfo(taskA).revision());
            assertEquals("APPLIED", resumeRes.commandState());
            bridge2.turn(taskA).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            assertEquals(io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED, bridge2.turn(taskA).status().status());
            assertEquals(turnA, bridge2.turn(taskA).turnId());
            var runs = bridge2.turn(taskA).listRuns(null, 50).items();
            assertTrue(runs.size() >= 2, "resume must create a new Run on the original Turn");
            var evalA = ts2.evaluateDeliveryDetailed(taskA);
            assertTrue(evalA.delivered(), "taskA resume delivery failed: " + evalA.reason());

            // Resume on WAITING_INPUT task must be rejected (separate Env using thresholdRequired model).
            try (var envW = M23TestSupport.openFresh("t07-wait", RecordingModel.thresholdRequired())) {
                String taskW = M23TestSupport.createAskTask(envW, "t07-create-wait");
                M23TestSupport.awaitUntil(() -> envW.control.syncAndGetDisplay(taskW).displayStatus() == TaskDisplayStatus.WAITING_INPUT, "taskW WAITING_INPUT");
                long revW = envW.control.getDisplayInfo(taskW).revision();
                assertThrows(CommandConflictException.class, () -> envW.control.resumeTask("owner-1", taskW, "t07-resume-forbidden", revW));
            }

            Map<String, Object> r = new java.util.LinkedHashMap<>();
            r.put("pausedBeforeRestart", true);
            r.put("pausedAfterRestart", true);
            r.put("notAutoResumedOnRestart", true);
            r.put("independentTaskBDeliveredWhileAPaused", true);
            r.put("taskAOriginalTurnId", turnA);
            r.put("taskAAfterResumeTurnId", bridge2.turn(taskA).turnId());
            r.put("taskARunsBeforeResume", runsBefore);
            r.put("taskARunsAfterResume", runs.size());
            r.put("taskADeliveredAfterResume", true);
            r.put("waitingInputResumeRejected409", true);
            r.put("status", "passed");
            EvidenceSupport.writeJson("t07/t07-result.json", r);
        } finally {
            ts2.close();
            bridge2.close();
            db2.close();
            lock2.close();
        }
    }

    @Test
    void t09CancelConcurrencyMonotonicTerminalNeverRevivesAndRevisionChecks() throws Exception {
        M23TestSupport.Env env = M23TestSupport.openFresh("t09", RecordingModel.thresholdRequired());
        try {
            String taskId = M23TestSupport.createAskTask(env, "t09-create-1");
            M23TestSupport.awaitUntil(() -> env.control.syncAndGetDisplay(taskId).displayStatus() == TaskDisplayStatus.WAITING_INPUT, "WAITING_INPUT");
            long rev = env.control.getDisplayInfo(taskId).revision();

            // Missing observedRevision -> 400
            assertThrows(InvalidCommandException.class, () -> env.control.cancelTask("owner-1", taskId, "t09-miss-rev", null));
            // Stale observedRevision -> 409 with currentRevision
            RevisionConflictException revErr = assertThrows(RevisionConflictException.class, () ->
                    env.control.cancelTask("owner-1", taskId, "t09-stale-rev", rev + 100));
            assertEquals(rev, revErr.currentRevision());

            // Cross-owner access -> 404
            assertThrows(local.agentpannel.task.TaskNotFoundException.class, () ->
                    env.control.cancelTask("other-owner", taskId, "t09-cross-owner", rev));

            // Concurrent cancel + answer: terminal state must converge monotonically and never revive.
            ExecutorService pool = Executors.newFixedThreadPool(3);
            CompletableFuture<Object> cancelF = CompletableFuture.supplyAsync(() -> {
                try { return (Object) env.control.cancelTask("owner-1", taskId, "t09-cancel-1", env.control.getDisplayInfo(taskId).revision()); }
                catch (Throwable t) { return t; }
            }, pool);
            CompletableFuture<Object> answerF = CompletableFuture.supplyAsync(() -> {
                try { return (Object) env.control.answerInteraction("owner-1", taskId, "t09-late-answer", env.control.getDisplayInfo(taskId).revision(), Map.of("threshold", 2)); }
                catch (Throwable t) { return t; }
            }, pool);
            pool.shutdown();
            cancelF.get(20, TimeUnit.SECONDS);
            answerF.get(20, TimeUnit.SECONDS);

            // Ensure cancel completes framework side.
            env.control.cancelTask("owner-1", taskId, "t09-cancel-1", env.control.getDisplayInfo(taskId).revision());
            TaskControlService.TaskDisplayInfo afterCancel = env.control.syncAndGetDisplay(taskId);
            M23TestSupport.awaitUntil(() -> {
                var s = env.control.syncAndGetDisplay(taskId);
                return s.displayStatus() == TaskDisplayStatus.CANCELED || s.displayStatus() == TaskDisplayStatus.CANCELING;
            }, "cancel terminal");

            // Late answer after cancel terminal: rejected (409/422/conflict) or ignored without reviving task.
            try {
                env.control.answerInteraction("owner-1", taskId, "t09-late-answer-2", env.control.getDisplayInfo(taskId).revision(), Map.of("threshold", 2));
            } catch (RuntimeException expected) {
                // Expected: cancelled slot closed / 409.
            }
            // Same cancel requestId replay even with bogus observedRevision -> idempotent success (same key before version check).
            var replay = env.control.cancelTask("owner-1", taskId, "t09-cancel-1", 1L);
            assertEquals("t09-cancel-1", replay.requestId());
            Thread.sleep(500);
            TaskControlService.TaskDisplayInfo finalState = env.control.getDisplayInfo(taskId);
            assertTrue(finalState.displayStatus() == TaskDisplayStatus.CANCELED || finalState.displayStatus() == TaskDisplayStatus.CANCELING
                    || finalState.allowedActions().isEmpty(), "cancelled task must never revive: " + finalState);
            assertFalse(env.bridge.deliveries().recorded(taskId).map(o -> o.delivered()).orElse(false), "cancelled task must never deliver success report");

            Map<String, Object> r = new java.util.LinkedHashMap<>();
            r.put("missingObservedRevision400", true);
            r.put("staleObservedRevision409WithCurrentRevision", revErr.currentRevision());
            r.put("crossOwner404BeforeIdempotency", true);
            r.put("sameKeyReplayAfterRevisionAdvance", true);
            r.put("concurrentCancelAndAnswerConvergedState", finalState.displayStatus().name());
            r.put("terminalNotRevivedByLateAnswer", true);
            r.put("noSuccessDeliveryAfterCancel", true);
            r.put("status", "passed");
            EvidenceSupport.writeJson("t09/t09-result.json", r);
        } finally {
            env.close();
        }
    }
}
