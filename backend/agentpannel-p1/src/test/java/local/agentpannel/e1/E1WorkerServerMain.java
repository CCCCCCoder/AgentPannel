package local.agentpannel.e1;

import io.agentscope.durable.DurableTypes.TurnStatus;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Standalone OS process entry for E1-C read-only Worker. Owns its own SQLite LocalBackend under
 * worker-store/. Blocks read-only lookup_batch until external release-worker.signal appears so the
 * parent controller can prove completion happens after Router JVM 1 has exited.
 */
public final class E1WorkerServerMain {
    public static void main(String[] args) throws Exception {
        Thread.setDefaultUncaughtExceptionHandler(
                (t, e) -> {
                    e.printStackTrace(System.err);
                    System.err.flush();
                    Runtime.getRuntime().halt(121);
                });
        Path caseDir = Path.of(args[0]);
        Path workerStore = caseDir.resolve("worker-store");
        Path markers = caseDir.resolve("markers");
        Files.createDirectories(markers);
        Path gateEntered = markers.resolve("worker-gate-entered.json");
        Path releaseSignal = caseDir.resolve("release-worker.signal");
        Path readyFile = caseDir.resolve("worker-ready.json");
        Path completedFile = caseDir.resolve("worker-completed.json");
        Path timelineFile = caseDir.resolve("worker-timeline.jsonl");

        AtomicLong submitCount = new AtomicLong();
        E1RecordingScriptModel workerModel =
                new E1RecordingScriptModel(
                        "worker",
                        "e1-worker-script",
                        messages -> {
                            boolean hasLookupResult =
                                    messages.stream()
                                            .flatMap(
                                                    m ->
                                                            m.getContentBlocks(
                                                                    io.agentscope.core.message
                                                                            .ToolResultBlock
                                                                            .class)
                                                                    .stream())
                                            .anyMatch(r -> "lookup_batch".equals(r.getName()));
                            if (!hasLookupResult) {
                                return E1RecordingScriptModel.toolCall(
                                        "worker-lookup-" + System.nanoTime(),
                                        "lookup_batch",
                                        Map.of("batchId", "B01"));
                            }
                            return E1RecordingScriptModel.text("Worker只读核对完成: B01 v1 共4条记录");
                        });
        workerModel.persistTo(caseDir.resolve("worker-model-calls.json"));

        E1ExperimentSupport.WorkerHost host =
                E1ExperimentSupport.startWorkerHost(
                        workerStore,
                        workerModel,
                        envelope -> {
                            if ("submit".equals(envelope.path("operation").asText())) {
                                long n = submitCount.incrementAndGet();
                                String requestId =
                                        envelope.path("payload").path("requestId").asText("");
                                appendLine(
                                        timelineFile,
                                        "{\"event\":\"http-submit\",\"ordinal\":"
                                                + n
                                                + ",\"pid\":"
                                                + ProcessHandle.current().pid()
                                                + ",\"requestId\":\""
                                                + requestId
                                                + "\",\"atEpochMilli\":"
                                                + System.currentTimeMillis()
                                                + "}");
                            }
                        },
                        new E1ExperimentSupport.FileToolGate("lookup_batch", gateEntered, releaseSignal));

        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    try {
                                        host.close();
                                    } catch (Throwable ignored) {
                                    }
                                }));

        Map<String, Object> ready = new LinkedHashMap<>();
        ready.put("pid", ProcessHandle.current().pid());
        ready.put("apiUri", host.apiUri.toString());
        ready.put("workerStoreDir", workerStore.toAbsolutePath().toString());
        ready.put("startedAtEpochMilli", System.currentTimeMillis());
        ready.put("readOnlyOnly", true);
        E1SummarySupport.writeJsonForced(readyFile, ready);

        E1ExperimentSupport.await(
                Duration.ofSeconds(90),
                () -> host.firstWorkerTurn() != null && Files.exists(gateEntered),
                "remote worker turn admitted and read-only tool gate entered");

        var workerTurn = host.firstWorkerTurn();
        E1SummarySupport.writeJsonForced(
                markers.resolve("worker-admitted.json"),
                E1SummarySupport.marker(
                        "WORKER_ADMITTED_AT_GATE",
                        Map.of(
                                "workerSessionId", workerTurn.sessionKey().sessionId(),
                                "workerThreadId", workerTurn.threadKey().threadId(),
                                "workerTurnId", workerTurn.turnId(),
                                "workerStoreDir", workerStore.toAbsolutePath().toString(),
                                "submitCountSoFar", submitCount.get())));

        E1ExperimentSupport.await(
                Duration.ofSeconds(90),
                () ->
                        Files.exists(releaseSignal)
                                && host.firstWorkerTurn() != null
                                && host.firstWorkerTurn().status().status()
                                        == TurnStatus.SUCCEEDED,
                "worker turn SUCCEEDED after release-worker.signal");

        long completedAtEpochMilli = System.currentTimeMillis();
        var finalTurn = host.firstWorkerTurn();
        Map<String, Object> completed = new LinkedHashMap<>();
        completed.put("pid", ProcessHandle.current().pid());
        completed.put("workerCompletedAtEpochMilli", completedAtEpochMilli);
        completed.put("workerCompletedAtUtc", Instant.now().toString());
        completed.put("workerSessionId", finalTurn.sessionKey().sessionId());
        completed.put("workerThreadId", finalTurn.threadKey().threadId());
        completed.put("workerTurnId", finalTurn.turnId());
        completed.put("status", finalTurn.status().status().name());
        completed.put("outputText", E1ExperimentSupport.turnText(finalTurn));
        completed.put("submitHttpRequestsTotal", submitCount.get());
        completed.put("workerStoreDir", workerStore.toAbsolutePath().toString());
        E1SummarySupport.writeJsonForced(completedFile, completed);
        appendLine(
                timelineFile,
                "{\"event\":\"worker-succeeded\",\"pid\":"
                        + ProcessHandle.current().pid()
                        + ",\"atEpochMilli\":"
                        + completedAtEpochMilli
                        + ",\"workerTurnId\":\""
                        + finalTurn.turnId()
                        + "\"}");

        new CountDownLatch(1).await();
    }

    private static void appendLine(Path file, String line) {
        try {
            Files.createDirectories(file.getParent());
            Files.writeString(
                    file,
                    line + "\n",
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
