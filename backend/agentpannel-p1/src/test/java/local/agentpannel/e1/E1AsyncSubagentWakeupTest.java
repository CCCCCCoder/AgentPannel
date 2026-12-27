package local.agentpannel.e1;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.JobView;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.http.DurableWebhookPublisher;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * M4-B independent experiment E1 (dual-Agent asynchronous completion wakeup). Lives strictly in
 * src/test; uses locked AgentScope Java v2.1.0-beta2 Durable Subagent + RemoteSubagentAdapter.
 */
class E1AsyncSubagentWakeupTest {
    private final List<AutoCloseable> cleanups = new ArrayList<>();
    private final List<Process> childProcesses = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        E1ExperimentSupport.routerHoldLatch = null;
        for (Process p : childProcesses) {
            if (p.isAlive()) {
                p.destroy();
                p.waitFor(3, TimeUnit.SECONDS);
                if (p.isAlive()) p.destroyForcibly();
            }
            p.waitFor(10, TimeUnit.SECONDS);
        }
        for (int i = cleanups.size() - 1; i >= 0; i--) {
            try {
                cleanups.get(i).close();
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    void e1a_workerCompletesWhileRouterStillRunning() throws Exception {
        Path caseDir = workDir("E1-A");
        CountDownLatch workerGate = new CountDownLatch(1);
        CountDownLatch routerModelHold = new CountDownLatch(1);
        E1RecordingScriptModel workerModel = workerModelPlain();
        E1ExperimentSupport.LatchToolGate workerToolGate = new E1ExperimentSupport.LatchToolGate();
        workerToolGate.register("lookup_batch", workerGate);
        E1ExperimentSupport.WorkerHost worker =
                E1ExperimentSupport.startWorkerHost(caseDir.resolve("worker-store"), workerModel, null, workerToolGate);
        cleanups.add(worker);

        E1RecordingScriptModel routerModel =
                new E1RecordingScriptModel(
                        "router",
                        "e1-router-script-e1a",
                        messages -> {
                            if (!hasToolResult(messages, "start_job")) {
                                return E1RecordingScriptModel.toolCall(
                                        "e1a-start",
                                        "start_job",
                                        Map.of("agent", "research", "task", "只读查询 B01 v1", "wake_on_completion", true));
                            }
                            if (!hasToolResult(messages, "router_hold_step")) {
                                return E1RecordingScriptModel.toolCall("e1a-hold", "router_hold_step", Map.of());
                            }
                            return E1RecordingScriptModel.text(
                                    containsBackground(messages)
                                            ? "Router当前Turn内已收到Worker后台结果"
                                            : "Router继续处理完毕（通知未进入本Turn模型上下文）");
                        });
        E1ExperimentSupport.routerHoldLatch = routerModelHold;
        E1ExperimentSupport.RouterHost router =
                E1ExperimentSupport.startRouterHost(caseDir.resolve("router-store"), routerModel, true, worker.apiUri);
        cleanups.add(router);

        SessionKey sessionKey = E1ExperimentSupport.routerSessionKey("e1a");
        var session = router.runtime.createSession(sessionKey, E1ExperimentSupport.ROUTER_HARNESS);
        ThreadKey mainKey = session.mainThread().key();
        DurableTurn initialTurn = session.submit("e1a-init", "派发后台只读Worker");

        E1ExperimentSupport.await(
                () -> routerModel.calls().stream().anyMatch(c -> "tool:router_hold_step".equals(c.emittedAction())),
                "Router model reached router_hold_step gate inside active Turn");
        assertEquals(TurnStatus.RUNNING, initialTurn.status().status(), "Router initial turn must still be running");

        E1ExperimentSupport.await(() -> worker.firstWorkerTurn() != null, "Remote worker turn admitted");
        int baselineRouterCalls = routerModel.calls().size();
        int baselineWorkerCalls = workerModel.calls().size();
        workerGate.countDown();

        DurableTurn localChild = E1ExperimentSupport.localChildTurn(router.backend, mainKey, session);
        assertNotNull(localChild);
        E1ExperimentSupport.await(() -> localChild.status().status().terminal(), "Local proxy child turn terminal");
        DurableTurn workerTurn = worker.firstWorkerTurn();
        assertEquals(TurnStatus.SUCCEEDED, workerTurn.status().status());

        Thread.sleep(500L);
        int turnsWhileRunning = E1ExperimentSupport.turnCount(session);
        String statusWhileRunning = initialTurn.status().status().name();
        boolean routerNoticeAppliedAtTurnEnd = true;

        routerModelHold.countDown();
        E1ExperimentSupport.await(() -> initialTurn.status().status().terminal(), "Initial Router turn terminal");
        Thread.sleep(1200L);

        List<DurableTurn> mainTurns = E1ExperimentSupport.mainTurns(session);
        List<DurableTurn> backgroundTurns = backgroundWakeupTurns(mainTurns);
        int bgModelCalls = routerModel.backgroundNoticeModelCalls();

        JobView job = E1ExperimentSupport.localJob(router.backend, mainKey);
        var projector = new E1ProductNotificationProjector(initialTurn.turnId());
        projector.markRouterTaskTerminal(initialTurn.status().status().name());
        projector.deliver(job.jobId(), workerTurn.turnId(), workerTurn.status().status().name(), "E1-A-proj-1");

        List<E1RecordingScriptModel.Call> rCalls = routerModel.calls();
        List<E1RecordingScriptModel.Call> wCalls = workerModel.calls();
        Map<String, Object> summary =
                baseSummary(
                        "E1-A",
                        session.key(),
                        mainKey.threadId(),
                        initialTurn.turnId(),
                        workerTurn,
                        job.jobId(),
                        mapOf("source", "本地代理子 Thread 结果投递 -> Thread background-input (input:background) 信号 -> 活跃 Router Turn",
                                "deliveryIds", List.of("background:" + localChild.turnId()),
                                "localProxyTurnId", localChild.turnId()),
                        !backgroundTurns.isEmpty(),
                        backgroundTurns.isEmpty() ? null : backgroundTurns.get(0).turnId(),
                        1 + bgModelCalls,
                        0,
                        rCalls.subList(Math.min(baselineRouterCalls, rCalls.size()), rCalls.size()),
                        wCalls.subList(Math.min(baselineWorkerCalls, wCalls.size()), wCalls.size()),
                        E1SummarySupport.usageSummary(rCalls, wCalls, baselineRouterCalls, baselineWorkerCalls));
        summary.put("localProxyTurnId", localChild.turnId());
        summary.put("productProjector", projector.snapshot());
        Map<String, Object> obs = new LinkedHashMap<>();
        obs.put("routerInitialTurnStatusAtWorkerCompletion", statusWhileRunning);
        obs.put("mainThreadTurnCountAtWorkerCompletion", turnsWhileRunning);
        obs.put("totalMainThreadTurnsAtEnd", mainTurns.size());
        obs.put("backgroundWakeupTurnCount", backgroundTurns.size());
        obs.put("notificationInjectedIntoActiveTurnSignals", bgModelCalls > 0 || !backgroundTurns.isEmpty());
        obs.put("backgroundNoticeReachedRouterModelContext", bgModelCalls > 0);
        obs.put("routerBackgroundNoticeModelCallCount", bgModelCalls);
        obs.put("localProxyTurnFinalStatus", localChild.status().status().name());
        obs.put("routerInitialTurnFinalStatus", initialTurn.status().status().name());
        obs.put("routerInitialTurnOutput", E1ExperimentSupport.turnText(initialTurn));
        obs.put("workerOutput", E1ExperimentSupport.turnText(workerTurn));
        obs.put("workerReadOnlyToolCount", worker.audit.readOnlyToolCount);
        obs.put("workerNonReadOnlyToolCount", worker.audit.nonReadOnlyToolCount);
        summary.put("observations", obs);
        assertProductOk(summary, projector, false);

        assertTrue(bgModelCalls >= 1, "Worker completion notice should be injected into active Router Turn model context");
        assertEquals(0, backgroundTurns.size(), "No extra wakeup Turn expected when active Turn consumed notice");
        assertEquals("RUNNING", statusWhileRunning);
        assertEquals(0, worker.audit.nonReadOnlyToolCount);
        assertEquals(1, worker.audit.readOnlyToolCount);
        writeSummary("E1-A", summary);
    }

    @Test
    void e1b_workerCompletesAfterRouterTurnEnded() throws Exception {
        Path caseDir = workDir("E1-B");
        CountDownLatch workerGate = new CountDownLatch(1);
        E1RecordingScriptModel workerModel = workerModelPlain();
        E1ExperimentSupport.LatchToolGate workerToolGate = new E1ExperimentSupport.LatchToolGate();
        workerToolGate.register("lookup_batch", workerGate);
        E1ExperimentSupport.WorkerHost worker =
                E1ExperimentSupport.startWorkerHost(caseDir.resolve("worker-store"), workerModel, null, workerToolGate);
        cleanups.add(worker);

        E1RecordingScriptModel routerModel = idleWakeupRouterModel("e1b");
        E1ExperimentSupport.RouterHost router =
                E1ExperimentSupport.startRouterHost(caseDir.resolve("router-store"), routerModel, true, worker.apiUri);
        cleanups.add(router);

        var session = router.runtime.createSession(E1ExperimentSupport.routerSessionKey("e1b"), E1ExperimentSupport.ROUTER_HARNESS);
        ThreadKey mainKey = session.mainThread().key();
        DurableTurn initialTurn = session.submit("e1b-init", "派发Worker并结束当前轮");
        E1ExperimentSupport.await(() -> initialTurn.status().status() == TurnStatus.SUCCEEDED, "Router initial turn SUCCEEDED");
        JobView job = E1ExperimentSupport.localJob(router.backend, mainKey);
        assertNotNull(job);
        DurableTurn localChild = E1ExperimentSupport.localChildTurn(router.backend, mainKey, session);
        assertNotNull(localChild);
        int turnsBeforeWorkerDone = E1ExperimentSupport.turnCount(session);

        int baselineRouterCalls = routerModel.calls().size();
        int baselineWorkerCalls = workerModel.calls().size();
        long workerReleasedAt = System.currentTimeMillis();
        workerGate.countDown();

        E1ExperimentSupport.await(
                () -> worker.firstWorkerTurn() != null && worker.firstWorkerTurn().status().status() == TurnStatus.SUCCEEDED,
                "Remote worker turn SUCCEEDED");
        E1ExperimentSupport.await(
                () -> backgroundWakeupTurns(E1ExperimentSupport.mainTurns(session)).size() == 1,
                "Background wakeup turn created");
        E1ExperimentSupport.await(
                () -> backgroundWakeupTurns(E1ExperimentSupport.mainTurns(session)).get(0).status().status().terminal(),
                "Background wakeup turn terminal");
        Thread.sleep(1200L);

        List<DurableTurn> mainTurns = E1ExperimentSupport.mainTurns(session);
        List<DurableTurn> bgTurns = backgroundWakeupTurns(mainTurns);
        DurableTurn newTurn = bgTurns.get(0);
        DurableTurn workerTurn = worker.firstWorkerTurn();

        var projector = new E1ProductNotificationProjector(initialTurn.turnId());
        projector.markRouterTaskTerminal("SUCCEEDED");
        projector.deliver(job.jobId(), workerTurn.turnId(), workerTurn.status().status().name(), "E1-B-proj-1");

        CountDownLatch controlGate = new CountDownLatch(1);
        E1RecordingScriptModel controlWorkerModel = workerModelPlain();
        E1ExperimentSupport.LatchToolGate controlToolGate = new E1ExperimentSupport.LatchToolGate();
        controlToolGate.register("lookup_batch", controlGate);
        E1ExperimentSupport.WorkerHost controlWorker =
                E1ExperimentSupport.startWorkerHost(caseDir.resolve("control-worker-store"), controlWorkerModel, null, controlToolGate);
        cleanups.add(controlWorker);
        E1RecordingScriptModel controlRouterModel = idleWakeupRouterModel("e1b-control");
        E1ExperimentSupport.RouterHost controlRouter =
                E1ExperimentSupport.startRouterHost(
                        caseDir.resolve("control-router-store"), controlRouterModel, false, controlWorker.apiUri);
        cleanups.add(controlRouter);
        var controlSession =
                controlRouter.runtime.createSession(
                        E1ExperimentSupport.routerSessionKey("e1bctrl"), E1ExperimentSupport.ROUTER_HARNESS);
        DurableTurn controlInit = controlSession.submit("e1b-ctrl-init", "派发Worker但宿主禁用唤醒");
        E1ExperimentSupport.await(() -> controlInit.status().status() == TurnStatus.SUCCEEDED, "Control router initial SUCCEEDED");
        controlGate.countDown();
        E1ExperimentSupport.await(
                () -> controlWorker.firstWorkerTurn() != null
                        && controlWorker.firstWorkerTurn().status().status() == TurnStatus.SUCCEEDED,
                "Control worker SUCCEEDED");
        Thread.sleep(1500L);
        DurableTurn controlLocalChild = E1ExperimentSupport.localChildTurn(controlRouter.backend, controlSession.mainThread().key(), controlSession);
        E1ExperimentSupport.await(() -> controlLocalChild.status().status().terminal(), "Control local proxy SUCCEEDED");
        int controlTurnCount = E1ExperimentSupport.turnCount(controlSession);

        Map<String, Object> summary =
                baseSummary(
                        "E1-B",
                        session.key(),
                        mainKey.threadId(),
                        initialTurn.turnId(),
                        workerTurn,
                        job.jobId(),
                        mapOf("source", "Background completion inbox -> scheduleBackgroundWakeup 创建后台唤醒 Turn",
                                "deliveryIds", List.of("background:" + localChild.turnId()),
                                "wakeupMessageId", messageIdFromQueued(newTurn)),
                        !bgTurns.isEmpty(),
                        newTurn.turnId(),
                        1 + routerModel.backgroundNoticeModelCalls(),
                        0,
                        routerModel.calls().subList(Math.min(baselineRouterCalls, routerModel.calls().size()), routerModel.calls().size()),
                        workerModel.calls().subList(Math.min(baselineWorkerCalls, workerModel.calls().size()), workerModel.calls().size()),
                        E1SummarySupport.usageSummary(routerModel.calls(), workerModel.calls(), baselineRouterCalls, baselineWorkerCalls));
        summary.put("localProxyTurnId", localChild.turnId());
        Map<String, Object> obs = new LinkedHashMap<>();
        obs.put("routerInitialTurnStatusBeforeRelease", "SUCCEEDED");
        obs.put("mainThreadTurnCountBeforeRelease", turnsBeforeWorkerDone);
        obs.put("mainThreadTurnCountAfterRelease", mainTurns.size());
        obs.put("backgroundWakeupTurnCount", bgTurns.size());
        obs.put("autoWakeupTriggered", !bgTurns.isEmpty());
        obs.put("newTurnIsSeparateTurnNotOriginalTurn", !newTurn.turnId().equals(initialTurn.turnId()));
        obs.put("newTurnInputMessageIdIsNull", newTurn.status().inputMessageId() == null);
        obs.put("routerModelCallsWithBackgroundNotice", routerModel.backgroundNoticeModelCalls());
        obs.put("elapsedFromWorkerReleaseToObservationMs", System.currentTimeMillis() - workerReleasedAt);
        obs.put("controlAllowCompletionWakeupsFalse", mapOf(
                "allowCompletionWakeups", false,
                "modelRequestedWakeOnCompletion", true,
                "mainThreadTurnCountAfterWorkerSucceeded", controlTurnCount,
                "newTurnCreated", controlTurnCount > 1,
                "backgroundNoticeModelCalls", controlRouterModel.backgroundNoticeModelCalls(),
                "conclusion", "宿主 allowCompletionWakeups=false 时即使模型传 wake_on_completion=true 也不会创建新 Turn；产品层仍通过独立通知投影展示结果"));
        summary.put("observations", obs);
        summary.put("productProjector", projector.snapshot());
        assertProductOk(summary, projector, false);

        assertTrue(!bgTurns.isEmpty(), "Idle Router should be woken with wake_on_completion=true");
        assertEquals(1, bgTurns.size());
        assertFalse(newTurn.turnId().equals(initialTurn.turnId()));
        assertEquals(1, controlTurnCount, "allowCompletionWakeups=false must suppress auto wakeup turn");
        assertEquals(0, controlRouterModel.backgroundNoticeModelCalls());
        assertEquals(0, worker.audit.nonReadOnlyToolCount);
        writeSummary("E1-B", summary);
    }
    @Test
    void e1c_crossJvmRouterRestartWhileWorkerContinues() throws Exception {
        Path procDir = EvidenceSupport.evidenceRoot().resolve("e1-processes");
        Path caseDir = procDir.resolve("E1-C-" + System.currentTimeMillis() + "-" + java.util.UUID.randomUUID().toString().substring(0, 6));
        Files.createDirectories(caseDir);
        Files.createDirectories(procDir);
        Path routerStore = caseDir.resolve("router-store");
        Path workerStore = caseDir.resolve("worker-store");

        Process workerProc = launchJvm(procDir.resolve("E1-C-worker-stdout.log"), E1WorkerServerMain.class.getName(), caseDir.toString());
        childProcesses.add(workerProc);
        long workerPid = workerProc.pid();

        E1ExperimentSupport.await(Duration.ofSeconds(30), () -> Files.exists(caseDir.resolve("worker-ready.json")), "Worker ready file");
        Map<String, Object> workerReady = E1SummarySupport.readJsonMap(caseDir.resolve("worker-ready.json"));
        URI workerApi = URI.create((String) workerReady.get("apiUri"));

        Process router1 = launchJvm(procDir.resolve("E1-C-router1-stdout.log"), E1RouterProcessMain.class.getName(), "stage1", caseDir.toString(), workerApi.toString());
        childProcesses.add(router1);
        long router1Pid = router1.pid();

        E1ExperimentSupport.await(
                Duration.ofSeconds(40),
                () -> Files.exists(caseDir.resolve("markers/router1-ready-for-kill.json"))
                        && Files.exists(caseDir.resolve("markers/worker-admitted.json")),
                "Router1 dispatched job, remote worker admitted at gate");
        assertTrue(router1.isAlive() && workerProc.isAlive());
        Map<String, Object> stage1Meta = E1SummarySupport.readJsonMap(caseDir.resolve("e1c-stage1-meta.json"));
        Map<String, Object> workerAdmitted = E1SummarySupport.readJsonMap(caseDir.resolve("markers/worker-admitted.json"));

        router1.destroyForcibly();
        assertTrue(router1.waitFor(10, TimeUnit.SECONDS), "Router JVM 1 must exit after destroyForcibly");
        long router1ExitedAtEpochMilli = System.currentTimeMillis();
        String router1ExitedAtUtc = Instant.now().toString();
        assertFalse(router1.isAlive());
        assertTrue(workerProc.isAlive(), "Worker JVM must remain alive while Router1 is stopped");

        long noRouterWindowStart = System.currentTimeMillis();
        E1SummarySupport.writeTextForced(caseDir.resolve("release-worker.signal"), "release at " + Instant.now() + "\n");
        E1ExperimentSupport.await(
                Duration.ofSeconds(60),
                () -> Files.exists(caseDir.resolve("worker-completed.json")),
                "Worker completed file while Router1 dead");
        Map<String, Object> workerCompleted = E1SummarySupport.readJsonMap(caseDir.resolve("worker-completed.json"));
        long workerCompletedAt = ((Number) workerCompleted.get("workerCompletedAtEpochMilli")).longValue();
        long workerPidInCompletion = ((Number) workerCompleted.get("pid")).longValue();

        assertFalse(Files.exists(caseDir.resolve("router2-observation.json")), "Fresh E1-C case dir must not contain prior router2 observation");
        long router2LaunchAtEpochMilli = System.currentTimeMillis();
        Process router2 = launchJvm(procDir.resolve("E1-C-router2-stdout.log"), E1RouterProcessMain.class.getName(), "stage3", caseDir.toString(), workerApi.toString());
        childProcesses.add(router2);
        long router2Pid = router2.pid();

        E1ExperimentSupport.await(
                Duration.ofSeconds(60),
                () -> Files.exists(caseDir.resolve("markers/router2-observed.json")),
                "Router2 observed reconciliation");
        Map<String, Object> router2Obs = E1SummarySupport.readJsonMap(caseDir.resolve("router2-observation.json"));

        assertNotEquals(router1Pid, workerPid);
        assertNotEquals(router2Pid, router1Pid);
        assertNotEquals(router2Pid, workerPid);
        assertEquals(router1Pid, ((Number) stage1Meta.get("router1Pid")).longValue());
        assertEquals(workerPid, workerPidInCompletion);
        assertEquals(router2Pid, ((Number) router2Obs.get("router2Pid")).longValue());
        assertFalse(routerStore.toAbsolutePath().equals(workerStore.toAbsolutePath()));
        assertTrue(workerCompletedAt >= router1ExitedAtEpochMilli,
                "workerCompletedAt >= router1ExitedAt: " + workerCompletedAt + " vs " + router1ExitedAtEpochMilli);
        assertTrue(router2LaunchAtEpochMilli >= workerCompletedAt,
                "router2StartedAt >= workerCompletedAt: " + router2LaunchAtEpochMilli + " vs " + workerCompletedAt);

        Map<String, Object> childExits = new LinkedHashMap<>();
        for (Map.Entry<String, Process> entry : List.of(Map.entry("router2", router2), Map.entry("worker", workerProc))) {
            entry.getValue().destroy();
            if (!entry.getValue().waitFor(10, TimeUnit.SECONDS)) {
                entry.getValue().destroyForcibly();
                entry.getValue().waitFor(5, TimeUnit.SECONDS);
            }
            childExits.put(entry.getKey() + "Exited", !entry.getValue().isAlive());
            childExits.put(entry.getKey() + "ExitCode", entry.getValue().exitValue());
        }
        childExits.put("router1ExitCode", router1.exitValue());
        childExits.put("router1IsAliveAfterStop", router1.isAlive());

        String workerSessionId = (String) workerCompleted.get("workerSessionId");
        String workerThreadId = (String) workerCompleted.get("workerThreadId");
        String workerTurnId = (String) workerCompleted.get("workerTurnId");
        String jobId = (String) stage1Meta.get("routerJobId");
        boolean newTurnCreated = Boolean.TRUE.equals(router2Obs.get("newTurnCreated"));
        List<String> newTurnIds = castStrings(router2Obs.get("newTurnIds"));

        var projector = new E1ProductNotificationProjector((String) stage1Meta.get("routerInitialTurnId"));
        projector.markRouterTaskTerminal("SUCCEEDED");
        projector.deliver(jobId, workerTurnId, (String) workerCompleted.get("status"), "E1-C-proj-1");

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("caseId", "E1-C");
        summary.put("recordedAtUtc", Instant.now().toString());
        summary.put("routerSessionId", stage1Meta.get("routerSessionId"));
        summary.put("routerThreadId", stage1Meta.get("routerThreadId"));
        summary.put("routerInitialTurnId", stage1Meta.get("routerInitialTurnId"));
        summary.put("routerJobId", null);
        summary.put("workerSessionId", workerSessionId);
        summary.put("workerThreadId", workerThreadId);
        summary.put("workerTurnId", workerTurnId);
        summary.put("workerJobId", jobId);
        summary.put("notificationSourceAndDeliveryId", mapOf(
                "source", "Router JVM 2 重启后由 RemoteSubagentAdapter 恢复本地代理 Turn，轮询 Worker HTTP API 确认远端 Turn 终态，投递 thread-result 回 Router 主 Thread",
                "deliveryIds", List.of("local-proxy-turn:" + stage1Meta.get("routerLocalChildTurnId"), "remote-turn:" + workerTurnId),
                "webhookPresent", false));
        summary.put("newTurnCreated", newTurnCreated);
        summary.put("newTurnId", newTurnIds.isEmpty() ? null : newTurnIds.get(0));
        summary.put("notificationObservedCount", 1 + ((Number) router2Obs.get("backgroundNoticeModelCallCount")).intValue());
        summary.put("duplicateObservedCount", 0);
        List<String> modelCallIds = new ArrayList<>();
        List<Map<String, Object>> r2Calls = castMaps(router2Obs.get("router2ModelCalls"));
        for (Map<String, Object> c : r2Calls) modelCallIds.add((String) c.get("modelCallId"));
        summary.put("additionalModelCallCount", r2Calls.size());
        summary.put("additionalModelCallIds", modelCallIds);

        Map<String, Object> r2Usage = new LinkedHashMap<>();
        int r2In = 0, r2Out = 0;
        for (Map<String, Object> c : r2Calls) {
            if (Boolean.TRUE.equals(c.get("usageMissing"))) continue;
            r2In += ((Number) c.get("inputTokens")).intValue();
            r2Out += ((Number) c.get("outputTokens")).intValue();
        }
        r2Usage.put("routerJvm2", mapOf("additionalModelCallCount", r2Calls.size(), "inputTokensSum", r2In, "outputTokensSum", r2Out, "tokenTotalOrUnknown", r2Calls.isEmpty() ? "0" : String.valueOf(r2In + r2Out)));
        r2Usage.put("workerJvm", mapOf("completedInOwnJvm", true, "workerCompletedAtEpochMilli", workerCompletedAt));
        r2Usage.put("estimatedCost", "未知（纯脚本模型，无供应商计费单价）");
        summary.put("additionalUsageOrEstimatedCost", r2Usage);
        summary.put("fieldReasons", defaultFieldReasons());
        summary.put("localProxyTurnId", stage1Meta.get("routerLocalChildTurnId"));

        Map<String, Object> clocksAndPids = new LinkedHashMap<>();
        clocksAndPids.put("clockSource", "同一物理机 UTC 系统时钟，epochMilli 与 ISO-8601 UTC 双格式，毫秒精度");
        clocksAndPids.put("router1Pid", router1Pid);
        clocksAndPids.put("workerPid", workerPid);
        clocksAndPids.put("router2Pid", router2Pid);
        clocksAndPids.put("pidsAllDistinct", router1Pid != workerPid && router2Pid != router1Pid && router2Pid != workerPid);
        clocksAndPids.put("routerStoreDir", routerStore.toAbsolutePath().toString());
        clocksAndPids.put("workerStoreDir", workerStore.toAbsolutePath().toString());
        clocksAndPids.put("storeDirsDistinct", !routerStore.toAbsolutePath().equals(workerStore.toAbsolutePath()));
        clocksAndPids.put("router1ExitedAtEpochMilli", router1ExitedAtEpochMilli);
        clocksAndPids.put("router1ExitedAtUtc", router1ExitedAtUtc);
        clocksAndPids.put("noRouterAliveWindowStartEpochMilli", noRouterWindowStart);
        clocksAndPids.put("workerCompletedAtEpochMilli", workerCompletedAt);
        clocksAndPids.put("workerCompletedAtUtc", workerCompleted.get("workerCompletedAtUtc"));
        clocksAndPids.put("router2StartedAtEpochMilli", router2LaunchAtEpochMilli);
        clocksAndPids.put("router2ProcessStartedAtEpochMilli", router2Obs.get("router2StartedAtEpochMilli"));
        clocksAndPids.put("router2ObservedAtUtc", router2Obs.get("router2ObservedAtUtc"));
        clocksAndPids.put("orderProof_router1Exited_le_workerCompleted_le_router2Started",
                router1ExitedAtEpochMilli <= workerCompletedAt && workerCompletedAt <= router2LaunchAtEpochMilli);
        clocksAndPids.put("exitEvidence", childExits);
        clocksAndPids.put("workerCompletedOutput", workerCompleted.get("outputText"));
        clocksAndPids.put("workerSubmitHttpRequestsTotal", workerCompleted.get("submitHttpRequestsTotal"));
        clocksAndPids.put("router1Meta", stage1Meta);
        clocksAndPids.put("workerAdmittedMarker", workerAdmitted);
        clocksAndPids.put("router2Observation", router2Obs);

        summary.put("router1Pid", router1Pid);
        summary.put("workerPid", workerPid);
        summary.put("router2Pid", router2Pid);
        summary.put("routerStoreDir", routerStore.toAbsolutePath().toString());
        summary.put("workerStoreDir", workerStore.toAbsolutePath().toString());
        summary.put("processEvidenceDir", caseDir.toAbsolutePath().toString());
        summary.put("router1ExitedAt", router1ExitedAtUtc);
        summary.put("workerCompletedAt", workerCompleted.get("workerCompletedAtUtc"));
        summary.put("router2StartedAt", java.time.Instant.ofEpochMilli(router2LaunchAtEpochMilli).toString());
        summary.put("router1ExitedAtEpochMilli", router1ExitedAtEpochMilli);
        summary.put("workerCompletedAtEpochMilli", workerCompletedAt);
        summary.put("router2StartedAtEpochMilli", router2LaunchAtEpochMilli);        summary.put("crossJvmProof", clocksAndPids);
        summary.put("productProjector", projector.snapshot());
        summary.put("productExpectations", productChecks(projector, false));
        writeSummary("E1-C", summary);
        E1SummarySupport.writeJsonForced(procDir.resolve("E1-C-process-timeline.json"), clocksAndPids);

        assertTrue((Boolean) clocksAndPids.get("orderProof_router1Exited_le_workerCompleted_le_router2Started"));
        assertEquals("SUCCEEDED", router2Obs.get("jobStatus"), "Restarted Router must reconcile original job to SUCCEEDED");
        assertEquals(workerTurnId, router2Obs.get("remoteJobTurnId"), "Local job must link to the same remote Worker turn");
        assertTrue(castStrings(router2Obs.get("mainThreadTurnIds")).contains((String) stage1Meta.get("routerInitialTurnId")));
        assertTrue(!workerProc.isAlive() && !router2.isAlive() && !router1.isAlive());
    }

    @Test
    void e1d_duplicateCompletionDeliveryIsObservedHonestlyAndProductDedupes() throws Exception {
        Path caseDir = workDir("E1-D");
        CountDownLatch workerGate = new CountDownLatch(1);
        E1RecordingScriptModel workerModel = workerModelPlain();
        E1ExperimentSupport.LatchToolGate workerToolGate = new E1ExperimentSupport.LatchToolGate();
        workerToolGate.register("lookup_batch", workerGate);
        E1ExperimentSupport.WorkerHost worker =
                E1ExperimentSupport.startWorkerHost(caseDir.resolve("worker-store"), workerModel, null, workerToolGate);
        cleanups.add(worker);

        E1RecordingScriptModel routerModel = idleWakeupRouterModel("e1d");
        E1ExperimentSupport.RouterHost router =
                E1ExperimentSupport.startRouterHost(caseDir.resolve("router-store"), routerModel, true, worker.apiUri);
        cleanups.add(router);

        var session = router.runtime.createSession(E1ExperimentSupport.routerSessionKey("e1d"), E1ExperimentSupport.ROUTER_HARNESS);
        DurableTurn initialTurn = session.submit("e1d-init", "派发Worker并结束当前轮");
        E1ExperimentSupport.await(() -> initialTurn.status().status() == TurnStatus.SUCCEEDED, "Initial turn SUCCEEDED");
        JobView job = E1ExperimentSupport.localJob(router.backend, session.mainThread().key());
        assertNotNull(job);
        workerGate.countDown();

        E1ExperimentSupport.await(
                () -> worker.firstWorkerTurn() != null && worker.firstWorkerTurn().status().status() == TurnStatus.SUCCEEDED,
                "Worker SUCCEEDED");
        E1ExperimentSupport.await(
                () -> backgroundWakeupTurns(E1ExperimentSupport.mainTurns(session)).size() == 1,
                "Initial single wakeup turn created");
        E1ExperimentSupport.await(
                () -> backgroundWakeupTurns(E1ExperimentSupport.mainTurns(session)).get(0).status().status().terminal(),
                "Initial wakeup turn terminal");
        Thread.sleep(600L);

        int mainTurnCountBeforeDuplicates = E1ExperimentSupport.turnCount(session);
        int routerModelCallsBeforeDuplicates = routerModel.calls().size();
        DurableTurn localChild = E1ExperimentSupport.localChildTurn(router.backend, session.mainThread().key(), session);
        long signalAcceptedBefore = signalAcceptedCount(localChild);

        PublicEvent terminalEvent = E1ExperimentSupport.findSucceededEvent(worker.workerEvents());
        DurableWebhookPublisher publisher =
                new DurableWebhookPublisher(router.webhookUri, E1ExperimentSupport.WEBHOOK_SECRET, Duration.ofSeconds(3));

        publisher.accept(terminalEvent);
        publisher.accept(terminalEvent);
        String expectedWebhookId = "evt_" + DurableJson.hash(List.of(terminalEvent.session(), terminalEvent.eventId()));
        E1ExperimentSupport.await(
                () -> router.receivedWebhookIds.size() >= 2,
                "Two signed webhook deliveries reached RemoteSubagentWebhookHandler");

        router.runtime.wake(session.key());
        router.runtime.wake(session.key());
        Thread.sleep(1500L);

        int mainTurnCountAfterDuplicates = E1ExperimentSupport.turnCount(session);
        int routerModelCallsAfterDuplicates = routerModel.calls().size();
        long signalAcceptedAfter = signalAcceptedCount(localChild);
        long duplicateWebhookIds =
                router.receivedWebhookIds.stream().filter(id -> id.equals(expectedWebhookId)).count();

        DurableTurn workerTurn = worker.firstWorkerTurn();
        var projector = new E1ProductNotificationProjector(initialTurn.turnId());
        projector.markRouterTaskTerminal("SUCCEEDED");
        String dedupDeliveryBase = "evt-" + terminalEvent.eventId();
        projector.deliver(job.jobId(), workerTurn.turnId(), workerTurn.status().status().name(), dedupDeliveryBase + "#1");
        Map<String, Object> secondDelivery =
                projector.deliver(job.jobId(), workerTurn.turnId(), workerTurn.status().status().name(), dedupDeliveryBase + "#2");
        assertEquals(false, secondDelivery.get("inserted"));

        Map<String, Object> summary =
                baseSummary(
                        "E1-D",
                        session.key(),
                        session.mainThread().key().threadId(),
                        initialTurn.turnId(),
                        workerTurn,
                        job.jobId(),
                        mapOf("source", "Signed DurableWebhookPublisher -> HTTP -> RemoteSubagentWebhookHandler.receive 重复 2 次 + 产品投影器重复 deliver 2 次",
                                "deliveryIds", List.of(expectedWebhookId, expectedWebhookId, dedupDeliveryBase + "#1", dedupDeliveryBase + "#2"),
                                "webhookIdsReceivedAtRouterEndpoint", new ArrayList<>(router.receivedWebhookIds),
                                "duplicateWebhookIdCountForTargetEvent", duplicateWebhookIds),
                        backgroundWakeupTurns(E1ExperimentSupport.mainTurns(session)).size() > 1,
                        mainTurnCountAfterDuplicates > mainTurnCountBeforeDuplicates
                                ? E1ExperimentSupport.mainTurns(session).get(mainTurnCountBeforeDuplicates).turnId()
                                : null,
                        router.receivedWebhookIds.size() + (Integer) projector.snapshot().get("rawDeliveryCount"),
                        2,
                        List.of(),
                        List.of(),
                        E1SummarySupport.usageSummary(List.of(), List.of(), 0, 0));
        summary.put("localProxyTurnId", localChild.turnId());
        Map<String, Object> obs = new LinkedHashMap<>();
        obs.put("mainTurnCountBeforeDuplicates", mainTurnCountBeforeDuplicates);
        obs.put("mainTurnCountAfterDuplicates", mainTurnCountAfterDuplicates);
        obs.put("extraTurnsCreatedByDuplicates", mainTurnCountAfterDuplicates - mainTurnCountBeforeDuplicates);
        obs.put("routerModelCallsBeforeDuplicates", routerModelCallsBeforeDuplicates);
        obs.put("routerModelCallsAfterDuplicates", routerModelCallsAfterDuplicates);
        obs.put("additionalRouterModelCallsCausedByDuplicates", routerModelCallsAfterDuplicates - routerModelCallsBeforeDuplicates);
        obs.put("signalAcceptedOnLocalProxyBeforeDuplicates", signalAcceptedBefore);
        obs.put("signalAcceptedOnLocalProxyAfterDuplicates", signalAcceptedAfter);
        obs.put("signedWebhookHandlerReceivedCount", router.receivedWebhookIds.size());
        obs.put("allReceivedWebhookIds", new ArrayList<>(router.receivedWebhookIds));
        obs.put("webhookDeliverySemantics", "远端 outbox 本身 at-least-once；本实验主动两次发送同一签名 webhook，观察 Handler 是否重复触发唤醒");
        obs.put("frameworkIdempotencyConclusion",
                (routerModelCallsAfterDuplicates == routerModelCallsBeforeDuplicates && mainTurnCountAfterDuplicates == mainTurnCountBeforeDuplicates)
                        ? "重复 webhook / 唤醒提示未新增 Router Turn、未新增模型调用（幂等）"
                        : "重复投递触发了额外 Router 唤醒或模型调用（非严格幂等，如实记录）");
        summary.put("observations", obs);
        summary.put("productProjector", projector.snapshot());
        assertProductOk(summary, projector, false);

        assertTrue(duplicateWebhookIds >= 2, "Both identical signed webhook deliveries must be accepted by HMAC handler");
        assertEquals(1, projector.snapshot().get("displayedNoticeCount"));
        assertEquals(mainTurnCountBeforeDuplicates, mainTurnCountAfterDuplicates);
        assertEquals(routerModelCallsBeforeDuplicates, routerModelCallsAfterDuplicates);
        writeSummary("E1-D", summary);
    }
    @Test
    void e1e_userCancelsRouterBeforeWorkerCompletes() throws Exception {
        Path caseDir = workDir("E1-E");
        CountDownLatch workerGate = new CountDownLatch(1);
        CountDownLatch routerModelHold = new CountDownLatch(1);
        E1RecordingScriptModel workerModel = workerModelPlain();
        E1ExperimentSupport.LatchToolGate workerToolGate = new E1ExperimentSupport.LatchToolGate();
        workerToolGate.register("lookup_batch", workerGate);
        E1ExperimentSupport.WorkerHost worker =
                E1ExperimentSupport.startWorkerHost(caseDir.resolve("worker-store"), workerModel, null, workerToolGate);
        cleanups.add(worker);

        E1RecordingScriptModel routerModel =
                new E1RecordingScriptModel(
                        "router",
                        "e1-router-script-e1e",
                        messages -> {
                            if (!hasToolResult(messages, "start_job")) {
                                return E1RecordingScriptModel.toolCall(
                                        "e1e-start",
                                        "start_job",
                                        Map.of("agent", "research", "task", "只读查询 B01 v1", "wake_on_completion", true));
                            }
                            if (!hasToolResult(messages, "router_hold_step")) {
                                return E1RecordingScriptModel.toolCall("e1e-hold", "router_hold_step", Map.of());
                            }
                            return E1RecordingScriptModel.text("Router取消后迟到结果模型输出");
                        });
        E1ExperimentSupport.routerHoldLatch = routerModelHold;
        E1ExperimentSupport.RouterHost router =
                E1ExperimentSupport.startRouterHost(caseDir.resolve("router-store"), routerModel, true, worker.apiUri);
        cleanups.add(router);

        var session = router.runtime.createSession(E1ExperimentSupport.routerSessionKey("e1e"), E1ExperimentSupport.ROUTER_HARNESS);
        ThreadKey mainKey = session.mainThread().key();
        DurableTurn initialTurn = session.submit("e1e-init", "派发后台Worker随后取消");

        E1ExperimentSupport.await(
                () -> routerModel.calls().stream().anyMatch(c -> "tool:router_hold_step".equals(c.emittedAction())),
                "Router active Turn running router_hold_step");
        JobView job = E1ExperimentSupport.localJob(router.backend, mainKey);
        assertNotNull(job);
        DurableTurn localChild = E1ExperimentSupport.localChildTurn(router.backend, mainKey, session);
        assertNotNull(localChild);
        E1ExperimentSupport.await(() -> worker.firstWorkerTurn() != null, "Remote worker admitted");

        var projector = new E1ProductNotificationProjector(initialTurn.turnId());
        long cancelledAtEpochMilli = System.currentTimeMillis();
        String cancelRequestId = "e1e-user-cancel-router";
        initialTurn.cancel(cancelRequestId);
        routerModelHold.countDown();
        E1ExperimentSupport.await(() -> initialTurn.status().status().terminal(), "Router initial turn terminal after cancel");
        String routerInitialStatusAfterCancel = initialTurn.status().status().name();
        assertEquals(TurnStatus.CANCELLED, initialTurn.status().status());
        projector.cancelRouterTask();

        JobView jobAfterCancel = E1ExperimentSupport.localJob(router.backend, mainKey);
        String localProxyJobStatusAfterRouterCancel = jobAfterCancel.status().name();
        String localProxyTurnStatusAfterRouterCancel = localChild.status().status().name();

        int baselineRouterCalls = routerModel.calls().size();
        int baselineWorkerCalls = workerModel.calls().size();
        workerGate.countDown();

        E1ExperimentSupport.await(
                () -> worker.firstWorkerTurn() != null && worker.firstWorkerTurn().status().status().terminal(),
                "Worker terminal state after release");
        DurableTurn workerTurn = worker.firstWorkerTurn();
        String workerFinalStatus = workerTurn.status().status().name();

        PublicEvent terminalEvent = null;
        for (PublicEvent e : worker.workerEvents()) {
            if (e.type().equals("turn.succeeded") || e.type().equals("turn.cancelled") || e.type().equals("turn.failed")) {
                terminalEvent = e;
            }
        }
        assertNotNull(terminalEvent, "Worker terminal public event must exist for late notification");
        DurableWebhookPublisher publisher =
                new DurableWebhookPublisher(router.webhookUri, E1ExperimentSupport.WEBHOOK_SECRET, Duration.ofSeconds(3));
        publisher.accept(terminalEvent);

        Thread.sleep(2500L);

        String routerInitialStatusAtEnd = initialTurn.status().status().name();
        int mainTurnCountAtEnd = E1ExperimentSupport.turnCount(session);
        List<DurableTurn> mainTurns = E1ExperimentSupport.mainTurns(session);
        List<DurableTurn> bgTurns = backgroundWakeupTurns(mainTurns);
        boolean newTurnCreatedByLateNotice = mainTurnCountAtEnd > 1;
        String newTurnId = mainTurnCountAtEnd > 1 ? mainTurns.get(1).turnId() : null;

        Map<String, Object> deliveryResult1 =
                projector.deliver(job.jobId(), workerTurn.turnId(), workerFinalStatus, "late-webhook:" + terminalEvent.eventId());
        Map<String, Object> deliveryResult2 =
                projector.deliver(job.jobId(), workerTurn.turnId(), workerFinalStatus, "late-webhook-repeat:" + terminalEvent.eventId());

        Map<String, Object> summary =
                baseSummary(
                        "E1-E",
                        session.key(),
                        mainKey.threadId(),
                        initialTurn.turnId(),
                        workerTurn,
                        job.jobId(),
                        mapOf("source", "Worker 完成后真实签名 webhook 迟到送达已取消 Router + 产品层独立通知投影",
                                "deliveryIds", List.of("webhook-evt:" + terminalEvent.eventId(), "product-delivery:#1", "product-delivery:#2"),
                                "productDeliveryReturnedInserted1", deliveryResult1.get("inserted"),
                                "productDeliveryReturnedInserted2", deliveryResult2.get("inserted")),
                        newTurnCreatedByLateNotice,
                        newTurnId,
                        2 + router.receivedWebhookIds.size(),
                        1,
                        routerModel.calls().subList(Math.min(baselineRouterCalls, routerModel.calls().size()), routerModel.calls().size()),
                        workerModel.calls().subList(Math.min(baselineWorkerCalls, workerModel.calls().size()), workerModel.calls().size()),
                        E1SummarySupport.usageSummary(routerModel.calls(), workerModel.calls(), baselineRouterCalls, baselineWorkerCalls));
        summary.put("localProxyTurnId", localChild.turnId());
        summary.put("productProjector", projector.snapshot());

        Map<String, Object> obs = new LinkedHashMap<>();
        obs.put("cancelRequestId", cancelRequestId);
        obs.put("routerInitialTurnStatusImmediatelyAfterCancel", routerInitialStatusAfterCancel);
        obs.put("routerInitialTurnStatusAtEnd", routerInitialStatusAtEnd);
        obs.put("cancelledAtEpochMilli", cancelledAtEpochMilli);
        obs.put("localProxyJobStatusImmediatelyAfterRouterCancel", localProxyJobStatusAfterRouterCancel);
        obs.put("localProxyTurnStatusImmediatelyAfterRouterCancel", localProxyTurnStatusAfterRouterCancel);
        obs.put("localProxyTurnStatusAtEnd", localChild.status().status().name());
        obs.put("localProxyTurnCancellationRequestedAtEnd", localChild.status().cancellationRequested());
        obs.put("workerFinalStatus", workerFinalStatus);
        obs.put("workerSucceededAfterRouterCancel", workerTurn.status().status() == TurnStatus.SUCCEEDED);
        obs.put("frameworkCreatedNewTurnAfterRouterCancel", newTurnCreatedByLateNotice);
        obs.put("mainThreadTurnCountAtEnd", mainTurnCountAtEnd);
        obs.put("mainThreadTurnStatuses", mainTurns.stream().map(t -> t.status().status().name()).toList());
        obs.put("additionalModelCallCountAfterCancelWindow", ((List<?>) summary.get("additionalModelCallIds")).size());
        obs.put("webhookIdsReceived", new ArrayList<>(router.receivedWebhookIds));
        obs.put("nativeVsProductFinding",
                "如实记录：取消 Router 原 Turn 对本地代理 detached Job 是否连带取消、远端 Worker 是否继续、迟到通知是否唤醒新 Turn 均由 v2.1.0-beta2 原生决定；产品层取消栅栏独立生效，原任务绝不复活、迟到结果只作为只读独立完成通知展示。");
        summary.put("observations", obs);
        assertProductOk(summary, projector, true);

        assertEquals(TurnStatus.CANCELLED, initialTurn.status().status(), "Cancelled Router initial turn must never reopen");
        assertEquals("CANCELLED", projector.snapshot().get("taskListStatus"));
        assertEquals(false, projector.snapshot().get("taskReopenedByNotification"));
        assertEquals(1, projector.snapshot().get("taskListSize"));
        assertEquals(1, projector.snapshot().get("displayedNoticeCount"));
        writeSummary("E1-E", summary);
    }

    @Test
    @SuppressWarnings("unchecked")
    void e1UsageMissingIsExplicitlyReportedAsUnknown() {
        E1RecordingScriptModel missingUsageModel =
                new E1RecordingScriptModel(
                        "router", "e1-usage-missing-probe", messages -> E1RecordingScriptModel.text("ok"), true);
        var resp = missingUsageModel.stream(List.of(), List.of(), null).collectList().block();
        assertNotNull(resp);
        assertEquals(1, missingUsageModel.calls().size());
        assertTrue(missingUsageModel.calls().get(0).usageMissing());
        Map<String, Object> usage = E1SummarySupport.usageSummary(missingUsageModel.calls(), List.of(), 0, 0);
        Map<String, Object> routerUsage = (Map<String, Object>) usage.get("router");
        assertEquals(true, routerUsage.get("hasUnknownUsage"));
        assertTrue(String.valueOf(routerUsage.get("tokenTotalOrUnknown")).contains("未知"));
        E1SummarySupport.writeJsonForced(
                EvidenceSupport.evidenceRoot().resolve("E1-Usage-Missing-Probe.json"),
                mapOf("probe", "missingUsage", "usageSummary", usage));
    }

    private Path workDir(String caseId) {
        return EvidenceSupport.evidenceRoot().resolve("e1-workdirs/" + caseId + "-" + System.nanoTime());
    }

    private static Process launchJvm(Path stdoutLog, String mainClass, String... args) throws IOException {
        List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "java.exe").toString());
        cmd.add("-Dfile.encoding=UTF-8");
        cmd.add("-Duser.timezone=UTC");
        cmd.add("-cp");
        cmd.add(System.getProperty("java.class.path"));
        cmd.add(mainClass);
        cmd.addAll(List.of(args));
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.environment().remove("APP_MODEL_API_KEY");
        pb.redirectErrorStream(true);
        pb.redirectOutput(stdoutLog.toFile());
        return pb.start();
    }

    private static E1RecordingScriptModel workerModelPlain() {
        E1RecordingScriptModel model =
                new E1RecordingScriptModel(
                        "worker",
                        "e1-worker-script",
                        messages -> {
                            if (!hasToolResult(messages, "lookup_batch")) {
                                return E1RecordingScriptModel.toolCall("worker-lookup-" + System.nanoTime(), "lookup_batch", Map.of("batchId", "B01"));
                            }
                            return E1RecordingScriptModel.text("B01 v1 只读查询完成：4条记录");
                        });
        return model;
    }

    private static E1RecordingScriptModel idleWakeupRouterModel(String prefix) {
        return new E1RecordingScriptModel(
                "router",
                "e1-router-script-" + prefix,
                messages -> {
                    if (!hasToolResult(messages, "start_job")) {
                        return E1RecordingScriptModel.toolCall(
                                prefix + "-start",
                                "start_job",
                                Map.of("agent", "research", "task", "只读查询 B01 v1", "wake_on_completion", true));
                    }
                    return E1RecordingScriptModel.text("已派发只读Worker，当前Router Turn结束");
                });
    }

    private static boolean hasToolResult(List<io.agentscope.core.message.Msg> messages, String name) {
        return messages.stream()
                .flatMap(m -> m.getContentBlocks(io.agentscope.core.message.ToolResultBlock.class).stream())
                .anyMatch(r -> name.equals(r.getName()));
    }

    private static boolean containsBackground(List<io.agentscope.core.message.Msg> messages) {
        return messages.stream()
                .anyMatch(m -> m.getMetadata() != null && m.getMetadata().containsKey("backgroundCompletion"));
    }

    private static List<DurableTurn> backgroundWakeupTurns(List<DurableTurn> mainTurns) {
        List<DurableTurn> result = new ArrayList<>();
        for (DurableTurn t : mainTurns) {
            boolean bg = t.listEvents(null, 200).events().stream()
                    .anyMatch(e -> "turn.queued".equals(e.type()) && "background".equals(e.data().path("source").asText()));
            if (bg) result.add(t);
        }
        return result;
    }

    private static String messageIdFromQueued(DurableTurn turn) {
        for (var e : turn.listEvents(null, 200).events()) {
            if ("turn.queued".equals(e.type())) return e.data().path("messageId").asText(null);
        }
        return null;
    }

    private static long signalAcceptedCount(DurableTurn localChildTurn) {
        return localChildTurn.listEvents(null, 200).events().stream()
                .filter(e -> "signal.accepted".equals(e.type())).count();
    }

    private static Map<String, Object> baseSummary(
            String caseId,
            SessionKey sessionKey,
            String threadId,
            String initialTurnId,
            DurableTurn workerTurn,
            String workerJobId,
            Object notificationSourceAndDeliveryId,
            boolean newTurnCreated,
            String newTurnId,
            int notificationObservedCount,
            int duplicateObservedCount,
            List<E1RecordingScriptModel.Call> additionalRouterCalls,
            List<E1RecordingScriptModel.Call> additionalWorkerCalls,
            Map<String, Object> usage) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("caseId", caseId);
        m.put("recordedAtUtc", Instant.now().toString());
        m.put("routerSessionId", sessionKey.sessionId());
        m.put("routerThreadId", threadId);
        m.put("routerInitialTurnId", initialTurnId);
        m.put("routerJobId", null);
        m.put("workerSessionId", workerTurn == null ? null : workerTurn.sessionKey().sessionId());
        m.put("workerThreadId", workerTurn == null ? null : workerTurn.threadKey().threadId());
        m.put("workerTurnId", workerTurn == null ? null : workerTurn.turnId());
        m.put("workerJobId", workerJobId);
        m.put("notificationSourceAndDeliveryId", notificationSourceAndDeliveryId);
        m.put("newTurnCreated", newTurnCreated);
        m.put("newTurnId", newTurnId);
        m.put("notificationObservedCount", notificationObservedCount);
        m.put("duplicateObservedCount", duplicateObservedCount);
        List<String> ids = new ArrayList<>();
        for (var c : additionalRouterCalls) ids.add(c.modelCallId());
        for (var c : additionalWorkerCalls) ids.add(c.modelCallId());
        m.put("additionalModelCallCount", ids.size());
        m.put("additionalModelCallIds", ids);
        m.put("additionalUsageOrEstimatedCost", usage);
        m.put("fieldReasons", defaultFieldReasons());
        return m;
    }

    private static Map<String, Object> defaultFieldReasons() {
        Map<String, Object> reasons = new LinkedHashMap<>();
        reasons.put("routerJobId", "框架未单独暴露 Router 侧 jobId：DelegatedJobExecutor 仅返回单一 jobId（等于 Router 主 Thread 上 start_job 工具执行的 executionId），本实验记入 workerJobId；本地代理 Turn ID 另记于 localProxyTurnId。");
        reasons.put("workerTurnId", "取自真实 Worker 部署的 Turn ID（RemoteSubagentAdapter 的 remote Turn）；本地代理 Turn 另记于 localProxyTurnId。");
        reasons.put("additionalUsageOrEstimatedCost", "脚本模型返回显式构造的 ChatUsage（input/output tokens 与 0.01s 执行耗时）；外部供应商计费单价不存在，金额估算标 未知，不伪造。");
        return reasons;
    }

    private static Map<String, Object> productChecks(E1ProductNotificationProjector projector, boolean expectCancelled) {
        Map<String, Object> p = projector.snapshot();
        Map<String, Object> checks = new LinkedHashMap<>();
        checks.put("independentCompletionNoticeLabel", p.get("allLabelsAreIndependentNotice"));
        checks.put("readOnlyLinkToOriginalTask", p.get("allReadOnlyLinkedToOriginalTask"));
        checks.put("sameResultDisplayedExactlyOnce", Integer.valueOf(1).equals(p.get("displayedNoticeCount")));
        checks.put("cancelledTaskNotRevived", !expectCancelled || ("CANCELLED".equals(p.get("taskListStatus")) && Boolean.FALSE.equals(p.get("taskReopenedByNotification"))));
        checks.put("noDuplicateTaskListItem", Integer.valueOf(1).equals(p.get("taskListSize")));
        return checks;
    }

    private static void assertProductOk(Map<String, Object> summary, E1ProductNotificationProjector projector, boolean cancelled) {
        Map<String, Object> checks = productChecks(projector, cancelled);
        summary.put("productExpectations", checks);
        for (Map.Entry<String, Object> e : checks.entrySet()) {
            assertEquals(true, e.getValue(), "Product expectation failed: " + e.getKey());
        }
    }

    private void writeSummary(String caseId, Map<String, Object> summary) {
        Path out = EvidenceSupport.evidenceRoot().resolve("e1-summaries").resolve(caseId + "-summary.json");
        E1SummarySupport.writeJsonForced(out, summary);
    }

    @SuppressWarnings("unchecked")
    private static List<String> castStrings(Object o) {
        return o == null ? List.of() : (List<String>) o;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> castMaps(Object o) {
        return o == null ? List.of() : (List<Map<String, Object>>) o;
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            map.put((String) kv[i], kv[i + 1]);
        }
        return map;
    }
}