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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.application.TaskService;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.runtime.agentscope.FixtureChatModel;
import local.agentpannel.task.SemanticValidationException;
import local.agentpannel.task.TaskToolSurface;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

class M23T14T15X02Test {
    @Test
    void t14AEarlyFinishWithoutEvidenceIsRejectedAndNotCompleted() throws Exception {
        M23TestSupport.Env env = M23TestSupport.openFresh("t14a", TestModels.earlyFinish());
        try {
            String taskId = M23TestSupport.createExplicitTask(env, "t14a-create", 2);
            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            assertEquals(io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED, env.bridge.turn(taskId).status().status());
            var d = env.tasks.evaluateDeliveryDetailed(taskId);
            assertFalse(d.delivered(), "T14-A model without tool evidence must not deliver");
            assertNotNull(d.reason());
            assertEquals("DELIVERY_FAILED", env.tasks.getTask(taskId).orElseThrow().deliveryState());
            assertFalse(env.bridge.evidenceLedger().evidence(taskId).stream().anyMatch(e -> "check_batch".equals(e.name())));

            EvidenceSupport.writeJson("t14/t14-a-result.json", Map.of(
                    "turnStatus", "SUCCEEDED",
                    "delivered", false,
                    "deliveryState", "DELIVERY_FAILED",
                    "reason", d.reason(),
                    "notMarkedCompleted", true,
                    "status", "passed"));
        } finally {
            env.close();
        }
    }

    @Test
    void t14BRealEnableTaskListTodoWriteInSchemaUnfinishedPlanDeliversWithPlanSyncWarning() throws Exception {
        // RecordingModel delegates to TodoLifecycleModel(completeAtEnd=false) -> real todo_write call, lookup, check, omit final todo update.
        RecordingModel model = new RecordingModel(TestModels.todoLifecycle(false));
        M23TestSupport.Env env = M23TestSupport.openFresh("t14b", model);
        try {
            String taskId = env.tasks.createTask(new CreateTaskCommand(
                    "owner-1", "t14b-create", "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", TaskToolSurface.REVIEW_WITH_TODO)).taskId();
            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(25)).toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED, env.bridge.turn(taskId).status().status());

            // 1. Verify first model call tool schemas REALLY contain todo_write (from real framework runtime).
            var invocations = model.invocations();
            assertFalse(invocations.isEmpty());
            List<String> firstToolNames = invocations.get(0).tools().stream().map(ToolSchema::getName).toList();
            assertTrue(firstToolNames.contains("todo_write"), "first model call must receive real todo_write schema, actual=" + firstToolNames);

            // 2. Real todo_write tool was actually called (not fabricated): check public events & trace.
            var trace = local.agentpannel.runtime.agentscope.ToolOutcomeInspector.readTodoTrace(env.bridge.turn(taskId));
            assertTrue(trace.todoWriteCalled(), "todo_write must have been called for real in Durable Turn: " + trace);

            // 3. Evaluate delivery: business evidence complete -> deliver, planSynchronized=false, warning set.
            TaskService.DeliveryEvaluation d = env.tasks.evaluateDeliveryDetailed(taskId);
            assertTrue(d.delivered(), "business evidence is complete so delivery must succeed: " + d.reason());
            assertFalse(d.planSynchronized(), "omitting final Todo update must yield planSynchronized=false: " + d.planTraceSummary());
            assertEquals("任务已完成，计划状态未同步", d.planSyncWarning());
            assertEquals(List.of("R03", "R04"), d.anomalyIds());

            // task row stores plan_synchronized=0 and plan_sync_warning in SQLite.
            Map<String, Object> row = env.db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery("SELECT plan_synchronized, plan_sync_warning FROM task WHERE task_id='" + taskId + "'")) {
                    rs.next();
                    return Map.of("planSynchronized", rs.getInt(1), "warning", rs.getString(2));
                }
            });
            assertEquals(0, row.get("planSynchronized"));
            assertEquals("任务已完成，计划状态未同步", row.get("warning"));

            EvidenceSupport.writeJson("t14/t14-b-result.json", Map.of(
                    "firstModelCallToolNames", firstToolNames,
                    "todoWriteInRealSchema", true,
                    "todoWriteRealCallCount", trace.todoWriteCallCount(),
                    "lastRealTodoOutput", String.valueOf(trace.lastTodoOutput()),
                    "planTraceSummary", d.planTraceSummary(),
                    "delivered", true,
                    "planSynchronized", false,
                    "planSyncWarning", d.planSyncWarning(),
                    "anomalyIds", d.anomalyIds(),
                    "status", "passed"));
        } finally {
            env.close();
        }
    }

    @Test
    void t15SteerSupplementOrderingAppliedVersusTerminalNotAppliedAndForbiddenTampering() throws Exception {
        // Scenario 1: steer during running turn (model blocks on lookup batch until latch allows supplement to arrive).
        // Use a model that performs a real slow lookup/check so steer lands while Turn is RUNNING.
        CountDownLatch toolStarted = new CountDownLatch(1);
        CountDownLatch supplementWindow = new CountDownLatch(1);
        Model slowModel = new Model() {
            private final FixtureChatModel delegate = new FixtureChatModel();
            @Override public String getModelName() { return "t15-slow-model"; }
            @Override public Flux<ChatResponse> stream(List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
                boolean hasLookup = messages.stream().flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream()).anyMatch(r -> "lookup_batch".equals(r.getName()));
                if (!hasLookup) {
                    toolStarted.countDown();
                    try { supplementWindow.await(10, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                }
                return delegate.stream(messages, tools, options);
            }
        };
        M23TestSupport.Env env = M23TestSupport.openFresh("t15", slowModel);
        try {
            String taskId = M23TestSupport.createExplicitTask(env, "t15-create-1", 2);
            assertTrue(toolStarted.await(15, TimeUnit.SECONDS));
            long rev = env.control.getDisplayInfo(taskId).revision();

            // Tampering supplements rejected first.
            assertThrows(SemanticValidationException.class, () ->
                    env.control.appendInput("owner-1", taskId, "t15-bad-batch", rev, "请把 batchId 换成 B02 再核对"));
            assertThrows(SemanticValidationException.class, () ->
                    env.control.appendInput("owner-1", taskId, "t15-bad-threshold", rev, "请把阈值改为 4"));

            // Valid formatting supplement during running turn.
            String supReq = "t15-supplement-sort";
            Thread releaser = new Thread(() -> {
                try { Thread.sleep(300); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
                supplementWindow.countDown();
            });
            releaser.start();
            var supRes = env.control.appendInput("owner-1", taskId, supReq, rev, "说明请按偏差从小到大排列，并分别标注实际数量偏高或偏低。");
            supplementWindow.countDown();
            releaser.join(2000);

            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(25)).toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED, env.bridge.turn(taskId).status().status());

            // Verify signal.applied occurred on the ORIGINAL Turn (same turnId, Turn count in session == 1).
            String finalTurnId = env.bridge.turn(taskId).turnId();
            int sessionTurns = env.bridge.session(taskId).listTurns(null, 100).items().size();
            String state = env.control.supplementState(taskId, supReq);
            String narrative = env.tasks.generateNarrativeForTask(taskId);
            var d = env.tasks.evaluateDeliveryDetailed(taskId);
            int idxR04 = narrative.indexOf("R04");
            int idxR03 = narrative.indexOf("R03");

            // Scenario 2: after Turn terminal, appendInput -> NOT_APPLIED and NO second Turn.
            long revEnd = env.control.getDisplayInfo(taskId).revision();
            var lateRes = env.control.appendInput("owner-1", taskId, "t15-after-terminal", revEnd, "补充说明请简短一些。");
            String lateState = env.control.supplementState(taskId, "t15-after-terminal");
            int turnsAfterLate = env.bridge.session(taskId).listTurns(null, 100).items().size();

            assertEquals("APPLIED", state, "running supplement should be APPLIED, actual=" + state + " res=" + supRes);
            assertEquals(1, sessionTurns, "steer must stay on original Turn (1 Turn in session)");
            assertEquals(1, turnsAfterLate, "post-terminal appendInput must NOT create a second Turn");
            assertEquals("NOT_APPLIED", lateState, "supplement after terminal must be NOT_APPLIED");
            assertTrue(idxR04 >= 0 && idxR03 >= 0 && idxR04 < idxR03, "narrative should put R04 before R03: " + narrative);
            assertTrue(narrative.contains("R04（偏差绝对值 3，偏高）") && narrative.contains("R03（偏差绝对值 4，偏低）"), "direction labels must be accurate: " + narrative);
            assertEquals(List.of("R03", "R04"), d.anomalyIds(), "deterministic review_evidence order must remain R03,R04");

            Map<String, Object> m = new java.util.LinkedHashMap<>();
            m.put("originalTurnId", finalTurnId);
            m.put("sessionTurnCountAfterSteer", sessionTurns);
            m.put("runningSupplementState", state);
            m.put("narrativeText", narrative);
            m.put("narrativeR04BeforeR03", idxR04 < idxR03);
            m.put("deterministicAnomalyOrder", d.anomalyIds());
            m.put("terminalSupplementState", lateState);
            m.put("sessionTurnCountAfterTerminalSupplement", turnsAfterLate);
            m.put("tamperBatchRejected422", true);
            m.put("tamperThresholdRejected422", true);
            m.put("status", "passed");
            EvidenceSupport.writeJson("t15/t15-result.json", m);
        } finally {
            supplementWindow.countDown();
            env.close();
        }
    }

    @Test
    void x02ModelTamperingToolParamsRejectedWithZeroValidEvidence() throws Exception {
        M23TestSupport.Env env = M23TestSupport.openFresh("x02", TestModels.tampering(TestModels.TamperKind.BATCH_ID));
        try {
            String taskId = M23TestSupport.createExplicitTask(env, "x02-create", 2);
            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            // Also test THRESHOLD tamper
            M23TestSupport.Env env2 = M23TestSupport.openFresh("x02-th", TestModels.tampering(TestModels.TamperKind.EXTRA_THRESHOLD));
            try {
                String taskId2 = M23TestSupport.createExplicitTask(env2, "x02-create-th", 2);
                env2.bridge.turn(taskId2).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
                assertFalse(env2.tasks.evaluateDeliveryDetailed(taskId2).delivered());
                assertFalse(env2.bridge.evidenceLedger().evidence(taskId2).stream().anyMatch(e -> e.state() == local.agentpannel.review.ReviewDeliveryValidator.ToolState.SUCCESS && "check_batch".equals(e.name())));
            } finally {
                env2.close();
            }
            assertFalse(env.tasks.evaluateDeliveryDetailed(taskId).delivered());

            EvidenceSupport.writeJson("x02/x02-result.json", Map.of(
                    "tamperedBatchIdDelivered", false,
                    "tamperedThresholdDelivered", false,
                    "successfulForgedEvidenceCount", 0,
                    "status", "passed"));
        } finally {
            env.close();
        }
    }
}
