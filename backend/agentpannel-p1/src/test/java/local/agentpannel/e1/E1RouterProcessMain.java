package local.agentpannel.e1;

import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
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

/**
 * Standalone OS process entry for E1-C Router. mode=stage1 submits the Router task, waits until
 * start_job returns and the initial Router Turn finishes while the remote Worker remains blocked,
 * then parks (controller will force-kill it). mode=stage3 starts a fresh JVM on the same
 * router-store/ and observes how the restarted Router reconciles the finished Worker.
 */
public final class E1RouterProcessMain {
    public static void main(String[] args) throws Exception {
        Thread.setDefaultUncaughtExceptionHandler(
                (t, e) -> {
                    e.printStackTrace(System.err);
                    System.err.flush();
                    Runtime.getRuntime().halt(122);
                });
        String mode = args[0];
        Path caseDir = Path.of(args[1]);
        URI workerApi = URI.create(args[2]);
        Path routerStore = caseDir.resolve("router-store");
        Path markers = caseDir.resolve("markers");
        Files.createDirectories(markers);

        if ("stage1".equals(mode)) {
            runStage1(caseDir, routerStore, markers, workerApi);
        } else if ("stage3".equals(mode)) {
            runStage3(caseDir, routerStore, markers, workerApi);
        } else {
            throw new IllegalArgumentException("Unknown E1 Router mode: " + mode);
        }
    }

    private static void runStage1(
            Path caseDir, Path routerStore, Path markers, URI workerApi) throws Exception {
        E1RecordingScriptModel routerModel =
                new E1RecordingScriptModel(
                        "router",
                        "e1-router-script-r1",
                        messages -> {
                            boolean started = hasToolResult(messages, "start_job");
                            if (!started) {
                                return E1RecordingScriptModel.toolCall(
                                        "router-start-job-1",
                                        "start_job",
                                        Map.of(
                                                "agent", "research",
                                                "task", "只读查询 B01 v1 批次记录",
                                                "wake_on_completion", true));
                            }
                            return E1RecordingScriptModel.text("已派发只读Worker，当前Turn结束");
                        });
        routerModel.persistTo(caseDir.resolve("router1-model-calls.json"));
        E1ExperimentSupport.RouterHost host =
                E1ExperimentSupport.openRouter(
                        routerStore,
                        routerModel,
                        true,
                        workerApi,
                        E1ExperimentSupport.WORKER_DEFINITION,
                        Duration.ofMillis(150),
                        Duration.ofSeconds(2),
                        true);
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    try {
                                        host.close();
                                    } catch (Throwable ignored) {
                                    }
                                }));

        SessionKey sessionKey = E1ExperimentSupport.routerSessionKey("e1c");
        long startedEpoch = System.currentTimeMillis();
        DurableSession session =
                host.runtime.createSession(sessionKey, E1ExperimentSupport.ROUTER_HARNESS);
        DurableTurn initial = session.submit("e1c-router-init", "请派发只读Worker查询B01批次");
        ThreadKey mainKey = session.mainThread().key();
        E1ExperimentSupport.await(
                Duration.ofSeconds(40),
                () ->
                        E1ExperimentSupport.statusOf(initial) == TurnStatus.SUCCEEDED
                                && E1ExperimentSupport.localJob(host.backend, mainKey) != null,
                "initial router turn SUCCEEDED and local job admitted");

        var job = E1ExperimentSupport.localJob(host.backend, mainKey);
        String jobId = job.jobId();
        String localChildTurnId = job.child().turnId();
        E1SummarySupport.writeJsonForced(
                caseDir.resolve("e1c-stage1-meta.json"),
                Map.ofEntries(
                        Map.entry("router1Pid", ProcessHandle.current().pid()),
                        Map.entry("routerSessionId", sessionKey.sessionId()),
                        Map.entry("routerSessionNamespace", sessionKey.namespace()),
                        Map.entry("routerThreadId", mainKey.threadId()),
                        Map.entry("routerInitialTurnId", initial.turnId()),
                        Map.entry("routerLocalChildTurnId", localChildTurnId),
                        Map.entry("routerJobId", jobId),
                        Map.entry("routerStoreDir", routerStore.toAbsolutePath().toString()),
                        Map.entry("router1StartedAtEpochMilli", startedEpoch),
                        Map.entry("router1InitialTurnEndedAtEpochMilli", System.currentTimeMillis())));
        E1SummarySupport.writeJsonForced(
                markers.resolve("router1-ready-for-kill.json"),
                E1SummarySupport.marker(
                        "ROUTER1_JOB_DISPATCHED_AND_TURN_ENDED",
                        Map.of("jobId", jobId, "routerInitialTurnId", initial.turnId())));
        new CountDownLatch(1).await();
    }

    private static void runStage3(
            Path caseDir, Path routerStore, Path markers, URI workerApi) throws Exception {
        Map<String, Object> stage1Meta =
                E1SummarySupport.readJsonMap(caseDir.resolve("e1c-stage1-meta.json"));
        String sessionNamespace = (String) stage1Meta.get("routerSessionNamespace");
        String sessionId = (String) stage1Meta.get("routerSessionId");
        String initialTurnId = (String) stage1Meta.get("routerInitialTurnId");
        String jobId = (String) stage1Meta.get("routerJobId");
        String mainThreadId = (String) stage1Meta.get("routerThreadId");

        E1RecordingScriptModel routerModel =
                new E1RecordingScriptModel(
                        "router",
                        "e1-router-script-r2",
                        messages ->
                                E1RecordingScriptModel.text("Router2已观测到Worker独立完成结果"));
        routerModel.persistTo(caseDir.resolve("router2-model-calls.json"));
        long router2StartedAt = System.currentTimeMillis();
        E1ExperimentSupport.RouterHost host =
                E1ExperimentSupport.openRouter(
                        routerStore,
                        routerModel,
                        true,
                        workerApi,
                        E1ExperimentSupport.WORKER_DEFINITION,
                        Duration.ofMillis(150),
                        Duration.ofSeconds(2),
                        true);
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    try {
                                        host.close();
                                    } catch (Throwable ignored) {
                                    }
                                }));

        DurableSession session =
                host.runtime.getSession(new SessionKey(sessionNamespace, sessionId));
        var mainThread = session.getThread(mainThreadId);
        E1ExperimentSupport.await(
                Duration.ofSeconds(45),
                () -> {
                    var job = mainThread.getJob(jobId, null);
                    return job.status() == TurnStatus.SUCCEEDED
                            && job.remote() != null
                            && job.remote().confirmed();
                },
                "Router2 local proxy job reconciled to SUCCEEDED");

        Thread.sleep(2500L);
        List<DurableTurn> turns = E1ExperimentSupport.mainTurns(session);
        for (DurableTurn turn : turns) {
            E1ExperimentSupport.await(
                    Duration.ofSeconds(20),
                    () -> turn.status().status().terminal(),
                    "turn " + turn.turnId() + " terminal");
        }
        Thread.sleep(500L);
        turns = E1ExperimentSupport.mainTurns(session);
        List<String> turnIds = turns.stream().map(DurableTurn::turnId).toList();
        List<String> turnStatuses =
                turns.stream().map(t -> t.status().status().name()).toList();
        List<Map<String, Object>> queuedEvents = new ArrayList<>();
        for (DurableTurn t : turns) {
            for (var e : t.listEvents(null, 200).events()) {
                if ("turn.queued".equals(e.type())) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("turnId", t.turnId());
                    row.put("type", e.type());
                    row.put("source", e.data().path("source").asText(""));
                    queuedEvents.add(row);
                }
            }
        }
        var finalJob = mainThread.getJob(jobId, null);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("router2Pid", ProcessHandle.current().pid());
        out.put("router2StartedAtEpochMilli", router2StartedAt);
        out.put("router2ObservedAtEpochMilli", System.currentTimeMillis());
        out.put("router2ObservedAtUtc", Instant.now().toString());
        out.put("routerSessionId", sessionId);
        out.put("routerThreadId", mainThreadId);
        out.put("routerInitialTurnId", initialTurnId);
        out.put("routerJobId", jobId);
        out.put("mainThreadTurnIds", turnIds);
        out.put("mainThreadTurnStatuses", turnStatuses);
        out.put("mainThreadTurnCount", turns.size());
        out.put("newTurnCreated", turns.size() > 1);
        out.put("newTurnIds", turns.size() > 1 ? turnIds.subList(1, turns.size()) : List.of());
        out.put("jobStatus", finalJob.status().name());
        out.put(
                "remoteJobTurnId",
                finalJob.remote() == null ? null : finalJob.remote().turnId());
        out.put(
                "remoteJobThreadId",
                finalJob.remote() == null ? null : finalJob.remote().thread().threadId());
        out.put(
                "router2ModelCalls",
                routerModel.calls().stream().map(E1RecordingScriptModel.Call::toMap).toList());
        out.put("router2ModelCallCount", routerModel.calls().size());
        out.put("backgroundNoticeModelCallCount", routerModel.backgroundNoticeModelCalls());
        out.put("queuedEvents", queuedEvents);
        E1SummarySupport.writeJsonForced(caseDir.resolve("router2-observation.json"), out);
        E1SummarySupport.writeJsonForced(
                markers.resolve("router2-observed.json"),
                E1SummarySupport.marker("ROUTER2_OBSERVED", Map.of("turnCount", turns.size())));
        new CountDownLatch(1).await();
    }

    private static boolean hasToolResult(
            List<io.agentscope.core.message.Msg> messages, String name) {
        return messages.stream()
                .flatMap(
                        m ->
                                m.getContentBlocks(
                                                io.agentscope.core.message.ToolResultBlock.class)
                                        .stream())
                .anyMatch(r -> name.equals(r.getName()));
    }
}
