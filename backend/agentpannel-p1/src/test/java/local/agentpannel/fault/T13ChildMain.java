package local.agentpannel.fault;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.ToolFailureClassifier;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.review.ReviewException;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.TaskToolSurface;

/** Test-only child JVM entry point for T13. */
public final class T13ChildMain {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> {
            e.printStackTrace(System.err);
            System.err.flush();
            Runtime.getRuntime().halt(120);
        });
        Path workspace = Path.of(args[0]);
        String mode = args[1];
        Path marker = Path.of(args[args.length - 1]);
        String externalArg = args.length > 2 ? args[2] : "";
        String extraArg = args.length > 4 ? args[3] : "";

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                Files.writeString(workspace.resolve(ExternalCrashController.SHUTDOWN_HOOK_SENTINEL),
                        "graceful-shutdown-hook ran pid=" + ProcessHandle.current().pid() + "\n",
                        StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (Throwable ignored) {
            }
        }, "t13-shutdown-hook-sentinel"));

        switch (mode) {
            case "t13-crash" -> runCrash(workspace, Path.of(externalArg), marker);
            case "t13-observe" -> runObserve(workspace, Path.of(externalArg), extraArg);
            case "t13-c-stage12" -> runCStage12(workspace, Path.of(externalArg));
            case "t13-c-stage3" -> runCStage3(workspace, Path.of(externalArg));
            case "t13-b1-native-timeout" -> runB1Native(workspace, Path.of(externalArg), Boolean.parseBoolean(extraArg));
            case "t13-b2-platform-timeout" -> runB2Platform(workspace, Path.of(externalArg));
            default -> throw new IllegalArgumentException("unknown T13 child mode: " + mode);
        }
    }

    private static void runCrash(Path ws, Path externalDir, Path marker) throws Exception {
        try (T13RuntimeEnv env = T13RuntimeEnv.open(
                ws, externalDir, "T13-A", T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_HANG_FOR_OS_KILL,
                new T13ScriptModel(false), true, true, true)) {
            CreateTaskCommand cmd = new CreateTaskCommand(
                    "owner-1", "t13-a-create-" + System.currentTimeMillis(),
                    "B01", "v1", 2, "请执行外部提交写入测试。", TaskToolSurface.REVIEW_ONLY);
            env.createBusinessTaskAndSubmitOnce(cmd);
            writeJson(ws.resolve("t13-task-meta.json"), Map.of(
                    "taskId", env.taskId, "turnId", env.turnId,
                    "sessionId", env.sessionId, "requestId", env.requestId,
                    "sessionNamespace", env.tasks.getTask(env.taskId).orElseThrow().sessionNamespace()));
            // Poll ONLY external irreversible ledger file (no DB/framework lock) until commit lands.
            long deadline = System.currentTimeMillis() + 60000;
            while (env.fakeService.ledgerRowCount() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            Map<String, Object> markerDoc = new LinkedHashMap<>();
            markerDoc.put("pid", ProcessHandle.current().pid());
            markerDoc.put("checkpoint", "T13_A_WRITE_COMMITTED_BEFORE_RETURN_HANG");
            markerDoc.put("occurredAt", Instant.now().toString());
            markerDoc.put("taskId", env.taskId);
            markerDoc.put("turnId", env.turnId);
            Map<String, Object> extra = new LinkedHashMap<>();
            extra.put("ledgerRowCount", env.fakeService.ledgerRowCount());
            List<Map<String, Object>> states = env.sidecar.currentStates();
            extra.put("sidecarEffectCommittedAt", states.isEmpty() ? null : states.get(0).get("effectCommittedAt"));
            markerDoc.put("extra", extra);
            ExternalCrashController.writeJsonForced(marker, markerDoc);
            new java.util.concurrent.CountDownLatch(1).await();
        }
    }

    private static void runObserve(Path ws, Path externalDir, String phaseLabel) throws Exception {
        try (T13RuntimeEnv env = T13RuntimeEnv.open(
                ws, externalDir, "T13-A", T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_DROP_RESPONSE_TIMEOUT,
                new T13ScriptModel(false), true, true, false)) {
            readMeta(ws, env);
            env.startBridgeRuntimeForPlatform();
            Thread.sleep(4500); // > 2x leaseDuration (2s)
            var recovery = env.runStartupRecovery(true);
            env.policy.persistBlockReason(env.taskId, BlockReason.NATIVE_TOOL_RECONCILIATION, "observe-" + phaseLabel);
            var sync = env.syncDisplay();
            var gateDeliver = env.reports.deliver(env.taskId);
            var retryDeliver = env.reports.retryDelivery(env.taskId);
            Map<String, Object> out = snapshotMap(env, sync, phaseLabel);
            out.put("recoveryFacts", recovery.facts());
            out.put("deliverOutcome", gateDeliver);
            out.put("retryDeliverOutcome", retryDeliver);
            writeJson(ws.resolve("t13-observe-" + phaseLabel + ".json"), out);
        }
    }

    private static void runCStage12(Path ws, Path externalDir) throws Exception {
        try (T13RuntimeEnv env = T13RuntimeEnv.open(
                ws, externalDir, "T13-C", T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_DROP_RESPONSE_TIMEOUT,
                new T13ScriptModel(true), true, true, false)) {
            readMeta(ws, env);
            env.startBridgeRuntimeForPlatform();
            Thread.sleep(4500);
            var rec = env.runStartupRecovery(true);
            env.policy.persistBlockReason(env.taskId, BlockReason.NATIVE_TOOL_RECONCILIATION, "c-stage1");
            var sync1 = env.syncDisplay();
            Map<String, Object> stage1 = snapshotMap(env, sync1, "stage1");
            stage1.put("recoveryFacts", rec.facts());

            long rev = env.tasks.getTask(env.taskId).orElseThrow().revision();
            Map<String, Object> cancelResult = new LinkedHashMap<>();
            try {
                var c = env.control.cancelTask("owner-1", env.taskId, "t13-cancel-cmd-1", rev);
                cancelResult.put("returned", true);
                cancelResult.put("commandState", c.commandState());
            } catch (RuntimeException e) {
                cancelResult.put("returned", false);
                cancelResult.put("errorClass", e.getClass().getSimpleName());
                cancelResult.put("errorMessage", String.valueOf(e.getMessage()));
            }
            Thread.sleep(2000);
            var syncImmediate = env.control.syncAndGetDisplay(env.taskId);
            var syncAfterCancel2 = env.control.syncAndGetDisplay(env.taskId);
            var deliverAfterCancel = env.reports.deliver(env.taskId);
            var retryAfterCancel = env.reports.retryDelivery(env.taskId);
            Map<String, Object> stage2 = snapshotMap(env, syncAfterCancel2, "stage2");
            stage2.put("cancelResult", cancelResult);
            stage2.put("syncImmediateAfterCancel", displayMap(syncImmediate));
            stage2.put("deliverAfterCancel", deliverAfterCancel);
            stage2.put("retryAfterCancel", retryAfterCancel);
            stage2.put("toolEventHistory", toolEventHistory(env));
            writeJson(ws.resolve("t13-c-stage12.json"), Map.of("stage1", stage1, "stage2", stage2));
        }
    }

    private static void runCStage3(Path ws, Path externalDir) throws Exception {
        try (T13RuntimeEnv env = T13RuntimeEnv.open(
                ws, externalDir, "T13-C", T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_DROP_RESPONSE_TIMEOUT,
                new T13ScriptModel(true), true, true, false)) {
            readMeta(ws, env);
            env.startBridgeRuntimeForPlatform();
            Thread.sleep(4500);
            var rec = env.runStartupRecovery(true);
            var sync = env.syncDisplay();
            var deliver = env.reports.deliver(env.taskId);
            var retry = env.reports.retryDelivery(env.taskId);
            Map<String, Object> out = snapshotMap(env, sync, "stage3");
            out.put("recoveryFacts", rec.facts());
            out.put("deliver", deliver);
            out.put("retryDelivery", retry);
            out.put("toolEventHistory", toolEventHistory(env));
            writeJson(ws.resolve("t13-c-stage3.json"), out);
        }
    }

    private static void runB1Native(Path ws, Path externalDir, boolean attemptRetry) throws Exception {
        try (T13RuntimeEnv env = T13RuntimeEnv.open(
                ws, externalDir, "T13-B1", T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_DROP_RESPONSE_TIMEOUT,
                new T13ScriptModel(attemptRetry), false, false, true)) {
            CreateTaskCommand cmd = new CreateTaskCommand(
                    "owner-1", "t13-b1-req-" + (attemptRetry ? "retry" : "noretry") + "-" + System.currentTimeMillis(),
                    "B01", "v1", 2, "请执行外部提交写入测试。", TaskToolSurface.REVIEW_ONLY);
            env.createBusinessTaskAndSubmitOnce(cmd);
            var turn = env.driverTurn();
            var terminal = turn.await(java.time.Duration.ofSeconds(40)).toCompletableFuture()
                    .get(45, java.util.concurrent.TimeUnit.SECONDS);
            Thread.sleep(800);
            var display = env.control.syncAndGetDisplay(env.taskId);
            var deliver = env.reports.deliver(env.taskId);
            var retryDeliver = env.reports.retryDelivery(env.taskId);
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("attemptRetryModel", attemptRetry);
            out.put("processId", ProcessHandle.current().pid());
            out.put("taskId", env.taskId);
            out.put("turnId", turn.turnId());
            out.put("sessionId", env.sessionId);
            out.put("requestId", env.requestId);
            out.put("frameworkFacts", env.frameworkFacts());
            out.put("terminalStatus", terminal.status().name());
            out.put("terminalError", terminal.error());
            out.put("display", displayMap(display));
            out.put("ledgerRowCount", env.fakeService.ledgerRowCount());
            out.put("ledgerRows", env.fakeService.readLedgerRows());
            out.put("sidecarStates", env.sidecar.currentStates());
            out.put("threeWay", env.reconcileThreeWay());
            out.put("modelInvocations", env.scriptModel.modelInvocations());
            out.put("deliverOutcome", deliver);
            out.put("retryDeliverOutcome", retryDeliver);
            out.put("artifactRows", scalar(env.db, "SELECT count(*) FROM artifact WHERE task_id='" + env.taskId + "'"));
            writeJson(ws.resolve("t13-b1-native-" + attemptRetry + ".json"), out);
        }
    }

    private static void runB2Platform(Path ws, Path externalDir) throws Exception {
        try (T13RuntimeEnv env = T13RuntimeEnv.open(
                ws, externalDir, "T13-B2", T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_DROP_RESPONSE_TIMEOUT,
                new T13ScriptModel(true), true, true, true)) {
            CreateTaskCommand cmd = new CreateTaskCommand(
                    "owner-1", "t13-b2-req-" + System.currentTimeMillis(),
                    "B01", "v1", 2, "请执行外部提交写入测试。", TaskToolSurface.REVIEW_ONLY);
            env.createBusinessTaskAndSubmitOnce(cmd);
            writeJson(ws.resolve("t13-task-meta.json"), Map.of(
                    "taskId", env.taskId, "turnId", env.turnId,
                    "sessionId", env.sessionId, "requestId", env.requestId,
                    "sessionNamespace", env.tasks.getTask(env.taskId).orElseThrow().sessionNamespace()));
            var turn = env.driverTurn();
            turn.await(java.time.Duration.ofSeconds(40)).toCompletableFuture()
                    .get(45, java.util.concurrent.TimeUnit.SECONDS);
            Thread.sleep(800);
            var timeoutDecision = ToolFailureClassifier.classify(
                    new ReviewException(ReviewException.Code.TOOL_TIMEOUT, "t13 response lost"), false, 1, 3);
            env.policy.persistUnknownDecision(env.taskId, timeoutDecision);
            var beforeRestart = env.control.getDisplayInfo(env.taskId);
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("processId", ProcessHandle.current().pid());
            out.put("taskId", env.taskId);
            out.put("turnId", turn.turnId());
            out.put("sessionId", env.sessionId);
            out.put("requestId", env.requestId);
            out.put("classifierDecision", timeoutDecision);
            out.put("beforeRestartDisplay", displayMap(beforeRestart));
            out.put("ledgerRowCountBeforeRestart", env.fakeService.ledgerRowCount());
            out.put("policyInvocationsBeforeRestart", env.policy.policyInvocations());
            out.put("blockedSecondWritesBeforeRestart", env.policy.blockedSecondWrites());
            writeJson(ws.resolve("t13-b2-before-restart.json"), out);
        }
        try (T13RuntimeEnv env2 = T13RuntimeEnv.open(
                ws, externalDir, "T13-B2", T13FakeIrreversibleWriteService.FaultMode.COMMIT_THEN_DROP_RESPONSE_TIMEOUT,
                new T13ScriptModel(true), true, true, false)) {
            readMeta(ws, env2);
            env2.startBridgeRuntimeForPlatform();
            env2.runStartupRecovery(true);
            Thread.sleep(2000);
            env2.policy.persistBlockReason(env2.taskId, BlockReason.UNKNOWN, "b2-after-restart");
            var after = env2.control.syncAndGetDisplay(env2.taskId);
            var deliver = env2.reports.deliver(env2.taskId);
            var retry = env2.reports.retryDelivery(env2.taskId);
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("afterRestartDisplay", displayMap(after));
            out.put("ledgerRowCountAfterRestart", env2.fakeService.ledgerRowCount());
            out.put("sidecarEffectCommittedCount", env2.reconcileThreeWay().get("sidecarEffectCommittedCount"));
            out.put("sidecarReturnedCount", env2.reconcileThreeWay().get("sidecarReturnedCount"));
            out.put("deliver", deliver);
            out.put("retryDelivery", retry);
            out.put("artifactRows", scalar(env2.db, "SELECT count(*) FROM artifact WHERE task_id='" + env2.taskId + "'"));
            out.put("frameworkFacts", env2.frameworkFacts());
            writeJson(ws.resolve("t13-b2-after-restart.json"), out);
        }
    }

    private static void readMeta(Path ws, T13RuntimeEnv env) throws Exception {
        Map<String, Object> meta = MAPPER.readValue(ws.resolve("t13-task-meta.json").toFile(), Map.class);
        env.taskId = String.valueOf(meta.get("taskId"));
        env.turnId = String.valueOf(meta.get("turnId"));
        env.sessionId = String.valueOf(meta.get("sessionId"));
        env.requestId = String.valueOf(meta.get("requestId"));
        String ns = meta.get("sessionNamespace") != null ? String.valueOf(meta.get("sessionNamespace")) : "p1-m2-2";
        var spec = new FormalTaskSpec(
                env.taskId, new io.agentscope.durable.DurableTypes.SessionKey(ns, env.sessionId),
                env.requestId, "T13 task", "input-" + env.taskId + "-r1",
                AgentDefinition.DEFINITION_VERSION,
                "B01", "v1", TaskToolSurface.REVIEW_ONLY, 2);
        env.bridge.registerTaskTurnBindingForControl(spec, env.turnId);
        env.writeTool.bindTask(env.taskId, env.turnId);
    }

    private static Map<String, Object> snapshotMap(T13RuntimeEnv env,
            local.agentpannel.application.TaskControlService.TaskDisplayInfo info, String stage) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("stage", stage);
        m.put("processId", ProcessHandle.current().pid());
        m.put("taskId", env.taskId);
        m.put("turnId", env.turnId);
        m.put("sessionId", env.sessionId);
        m.put("requestId", env.requestId);
        m.put("frameworkFacts", env.frameworkFacts());
        m.put("display", displayMap(info));
        m.put("ledgerRowCount", env.fakeService.ledgerRowCount());
        m.put("sidecarStates", env.sidecar.currentStates());
        m.put("threeWay", env.reconcileThreeWay());
        m.put("artifactRows", scalar(env.db, "SELECT count(*) FROM artifact WHERE task_id='" + env.taskId + "'"));
        m.put("intentCount", scalar(env.db, "SELECT count(*) FROM delivery_intent WHERE task_id='" + env.taskId + "'"));
        m.put("taskErrorCode", env.tasks.getTask(env.taskId).map(
                local.agentpannel.persistence.TaskRecord::errorCode).orElse(null));
        m.put("taskCancelStatus", env.tasks.getTask(env.taskId).map(
                local.agentpannel.persistence.TaskRecord::cancelStatus).orElse(null));
        // Attempt resume after UNKNOWN: must be rejected by TaskControlService.
        try {
            env.control.resumeTask("owner-1", env.taskId, "t13-resume-probe-" + stage,
                    env.tasks.getTask(env.taskId).orElseThrow().revision());
            m.put("resumeAttempt", "UNEXPECTEDLY_ALLOWED");
        } catch (RuntimeException ex) {
            m.put("resumeAttempt", "REJECTED: " + ex.getClass().getSimpleName() + ": " + ex.getMessage());
        }
        return m;
    }

    private static Map<String, Object> displayMap(local.agentpannel.application.TaskControlService.TaskDisplayInfo info) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("executionState", info.executionState().name());
        m.put("blockReason", info.blockReason().name());
        m.put("deliveryState", info.deliveryState().name());
        m.put("displayStatus", info.displayStatus().name());
        m.put("allowedActions", info.allowedActions());
        return m;
    }

    private static List<Map<String, Object>> toolEventHistory(T13RuntimeEnv env) {
        List<Map<String, Object>> out = new ArrayList<>();
        String cursor = null;
        for (int i = 0; i < 10; i++) {
            var page = env.bridge.turn(env.taskId).listEvents(cursor, 200);
            for (var ev : page.events()) {
                if ("tool.call.updated".equals(ev.type()) && ev.data() != null) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("sequence", ev.sequence());
                    m.put("type", ev.type());
                    m.put("callId", ev.data().path("callId").asText(null));
                    m.put("status", ev.data().path("status").asText(null));
                    m.put("reason", ev.data().path("reason").asText(null));
                    out.add(m);
                }
            }
            cursor = page.cursor();
            if (cursor == null) break;
        }
        return out;
    }

    private static int scalar(BusinessDatabase db, String sql) {
        Integer n = db.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery(sql)) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        });
        return n == null ? 0 : n;
    }

    private static void writeJson(Path path, Object value) throws Exception {
        ExternalCrashController.writeJsonForced(path, value);
    }
}
