package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.core.message.Msg;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.durable.DurableTypes.RunView;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ToolExecutionView;
import io.agentscope.durable.DurableTypes.TurnStatus;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.application.MinimalDeliveryOutcome;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.FixtureChatModel;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.CandidateThreshold;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.TaskToolSurface;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

final class BridgeConcurrencyRegressionTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void ct01ConcurrentSubmitOfSameTaskIdProducesOneMappingAndRecoveryRejectsDuplicates()
            throws Exception {
        Path root = M21TestSupport.caseRoot("ct/ct01");
        FormalTaskSpec first =
                spec("ct01-task", "ct01-session-a", TaskToolSurface.REVIEW_ONLY, 2);
        FormalTaskSpec second =
                spec("ct01-task", "ct01-session-b", TaskToolSurface.REVIEW_ONLY, 4);
        RaceResult result;
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), false),
                        RecordingModel.fixture(),
                        BatchDataset.b01V1())) {
            result = raceSubmit(bridge, first, second);
            assertEquals(1, result.successes().size());
            assertEquals(1, result.failures().size());
            assertEquals(
                    result.successes().get(0).sessionKey(),
                    bridge.turn("ct01-task").sessionKey());
        }

        IntrinsicDuplicateStore duplicateTaskStore = new IntrinsicDuplicateStore(false);
        Path duplicateRoot = M21TestSupport.caseRoot("ct/ct01-recovery");
        assertThrows(
                ConfirmationStateException.class,
                () ->
                        AgentScopeBridge.open(
                                M21TestSupport.config(
                                        duplicateRoot, Duration.ofSeconds(5), false),
                                RecordingModel.fixture(),
                                BatchDataset.b01V1(),
                                duplicateTaskStore,
                                ignored -> {}));
        EvidenceSupport.writeJson(
                "ct/ct01-single-task-mapping.json",
                Map.of(
                        "successes", result.successes(),
                        "failures",
                                result.failures().stream()
                                        .map(error -> error.getClass().getSimpleName())
                                        .toList()));
    }

    @Test
    void ct02DifferentTasksCannotConcurrentlyClaimOneSessionKey() throws Exception {
        Path root = M21TestSupport.caseRoot("ct/ct02");
        FormalTaskSpec first =
                spec("ct02-task-a", "ct02-shared-session", TaskToolSurface.REVIEW_ONLY, 2);
        FormalTaskSpec second =
                spec("ct02-task-b", "ct02-shared-session", TaskToolSurface.REVIEW_ONLY, 4);
        RaceResult result;
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), false),
                        RecordingModel.fixture(),
                        BatchDataset.b01V1())) {
            result = raceSubmit(bridge, first, second);
            assertEquals(1, result.successes().size());
            assertEquals(1, result.failures().size());
            String ownerTask = result.successes().get(0).taskId();
            assertEquals(
                    "ct02-shared-session",
                    bridge.turn(ownerTask).sessionKey().sessionId());
        }
        Path duplicateRoot = M21TestSupport.caseRoot("ct/ct02-recovery");
        assertThrows(
                ConfirmationStateException.class,
                () ->
                        AgentScopeBridge.open(
                                M21TestSupport.config(
                                        duplicateRoot, Duration.ofSeconds(5), false),
                                RecordingModel.fixture(),
                                BatchDataset.b01V1(),
                                new IntrinsicDuplicateStore(true),
                                ignored -> {}));
        EvidenceSupport.writeJson(
                "ct/ct02-single-session-owner.json",
                Map.of("successes", result.successes(), "failureCount", 1));
    }

    @Test
    void ct03TwoThresholdsInterleaveInOneBridgeWithoutEvidenceOrDeliveryLeakage()
            throws Exception {
        Path root = M21TestSupport.caseRoot("ct/ct03");
        CyclicBarrier interleave = new CyclicBarrier(2);
        AtomicInteger dataCalls = new AtomicInteger();
        local.agentpannel.review.ReviewDataSource pairedDataSource =
                (batchId, version) -> {
                    if (dataCalls.incrementAndGet() <= 2) {
                        try {
                            interleave.await(15, TimeUnit.SECONDS);
                        } catch (Exception error) {
                            throw new IllegalStateException(
                                    "threshold tasks did not interleave", error);
                        }
                    }
                    return BatchDataset.b01V1().lookup(batchId, version);
                };
        String taskTwo = "ct03-threshold-2";
        String taskFour = "ct03-threshold-4";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.fixture(),
                        pairedDataSource)) {
            bridge.submit(
                    spec(taskTwo, taskTwo + "-session", TaskToolSurface.REVIEW_ONLY, 2));
            bridge.submit(
                    spec(taskFour, taskFour + "-session", TaskToolSurface.REVIEW_ONLY, 4));
            MinimalDeliveryOutcome two =
                    bridge.deliveries()
                            .whenDelivered(taskTwo)
                            .get(30, TimeUnit.SECONDS);
            MinimalDeliveryOutcome four =
                    bridge.deliveries()
                            .whenDelivered(taskFour)
                            .get(30, TimeUnit.SECONDS);
            assertTrue(two.delivered(), two.reason());
            assertTrue(four.delivered(), four.reason());
            assertEquals(2, two.record().anomalies().size());
            assertEquals(0, four.record().anomalies().size());

            for (String taskId : List.of(taskTwo, taskFour)) {
                List<ReviewDeliveryValidator.ToolEvidence> evidence =
                        bridge.evidenceLedger().evidence(taskId);
                assertEquals(2, evidence.size());
                assertTrue(
                        evidence.stream()
                                .allMatch(
                                        item ->
                                                taskId.equals(
                                                        item.executionContext().taskId())));
            }
            int thresholdTwo = checkThreshold(bridge, taskTwo);
            int thresholdFour = checkThreshold(bridge, taskFour);
            assertEquals(2, thresholdTwo);
            assertEquals(4, thresholdFour);
            assertEquals(
                    taskTwo,
                    bridge.deliveries().recorded(taskTwo).orElseThrow().record().taskId());
            assertEquals(
                    taskFour,
                    bridge.deliveries().recorded(taskFour).orElseThrow().record().taskId());
            EvidenceSupport.writeJson(
                    "ct/ct03-interleaved-thresholds.json",
                    Map.of("thresholdTwo", two, "thresholdFour", four));
        }
    }

    @Test
    void ct04RecoveredEvidenceMatchesTheActualRunAndToolCallAcrossRuns()
            throws Exception {
        Path root = M21TestSupport.caseRoot("ct/ct04");
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"));
        store.failConfirm();
        SuspendedSecondInvocationModel firstModel =
                new SuspendedSecondInvocationModel(
                        FixtureChatModel.requiringThreshold());
        String taskId = "ct04";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        firstModel,
                        BatchDataset.b01V1(),
                        store,
                        ignored -> {})) {
            bridge.submit(
                    spec(taskId, taskId + "-session", TaskToolSurface.ASK_THRESHOLD, null));
            var turn = bridge.turn(taskId);
            M21TestSupport.awaitPendingInteraction(turn, "ct04 pending interaction");
            bridge.answer(taskId, "ct04-answer", 2);
            M21TestSupport.await(firstModel.secondEntered, "ct04 second invocation");
            assertNull(bridge.confirmation(taskId).orElseThrow().reviewInput());
        }
        M21TestSupport.await(firstModel.secondCancelled, "ct04 runtime close");
        store.resume();

        try (AgentScopeBridge recovered =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        store,
                        ignored -> {})) {
            var turn = recovered.turn(taskId);
            turn.await(Duration.ofSeconds(30)).toCompletableFuture().get(30, TimeUnit.SECONDS);
            MinimalDeliveryOutcome delivery =
                    recovered.coordinateDelivery(taskId);
            assertTrue(delivery.delivered(), delivery.reason());
            List<ReviewDeliveryValidator.ToolEvidence> evidence =
                    recovered.evidenceLedger().evidence(taskId);
            assertEquals(2, evidence.size());
            List<String> runs = new ArrayList<>();
            Map<String, Object> identities = new LinkedHashMap<>();
            for (ReviewDeliveryValidator.ToolEvidence item : evidence) {
                ToolExecutionView call =
                        turn.getToolCall(item.toolCallId());
                assertNotNull(call);
                String actualRun = call.origin().runId();
                RunView run = turn.getRun(actualRun);
                assertEquals(turn.turnId(), run.turnId());
                assertEquals(actualRun, item.executionContext().runId());
                assertEquals(item.toolCallId(), call.callId());
                runs.add(actualRun);
                identities.put(
                        item.toolCallId(),
                        Map.of("runId", actualRun, "toolName", call.name()));
            }
            assertEquals(2, runs.stream().distinct().count());
            EvidenceSupport.writeJson(
                    "ct/ct04-cross-run-attribution.json",
                    Map.of(
                            "turnId", turn.turnId(),
                            "runs", runs,
                            "identities", identities,
                            "delivery", delivery,
                            "evidence", evidence));
        }
    }

    private static FormalTaskSpec spec(
            String taskId,
            String sessionId,
            TaskToolSurface surface,
            Integer threshold) {
        return new FormalTaskSpec(
                taskId,
                new SessionKey("p1-m2-1", sessionId),
                taskId + "-submit",
                "核对 B01",
                "input-" + taskId + "-r1",
                AgentDefinition.DEFINITION_VERSION,
                "B01",
                "v1",
                surface,
                threshold);
    }

    private static RaceResult raceSubmit(
            AgentScopeBridge bridge, FormalTaskSpec first, FormalTaskSpec second)
            throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<AgentScopeBridge.TaskHandle>> futures = new ArrayList<>();
            for (FormalTaskSpec spec : List.of(first, second)) {
                futures.add(
                        executor.submit(
                                () -> {
                                    start.await(5, TimeUnit.SECONDS);
                                    return bridge.submit(spec);
                                }));
            }
            start.countDown();
            List<AgentScopeBridge.TaskHandle> successes = new ArrayList<>();
            List<Throwable> failures = new ArrayList<>();
            for (Future<AgentScopeBridge.TaskHandle> future : futures) {
                try {
                    successes.add(future.get(10, TimeUnit.SECONDS));
                } catch (java.util.concurrent.ExecutionException error) {
                    failures.add(error.getCause());
                }
            }
            return new RaceResult(successes, failures);
        } finally {
            executor.shutdownNow();
        }
    }

    private static int checkThreshold(AgentScopeBridge bridge, String taskId)
            throws Exception {
        ReviewDeliveryValidator.ToolEvidence check =
                bridge.evidenceLedger().evidence(taskId).stream()
                        .filter(item -> item.name().equals("check_batch"))
                        .findFirst()
                        .orElseThrow();
        return MAPPER.readTree(check.content()).path("threshold").asInt();
    }

    private record RaceResult(
            List<AgentScopeBridge.TaskHandle> successes, List<Throwable> failures) {}

    private static final class IntrinsicDuplicateStore implements ConfirmationSnapshotStore {
        private final boolean duplicateSession;

        private IntrinsicDuplicateStore(boolean duplicateSession) {
            this.duplicateSession = duplicateSession;
        }

        @Override
        public Optional<InteractionConfirmationSnapshot> find(String taskId) {
            return Optional.empty();
        }

        @Override
        public List<InteractionConfirmationSnapshot> list() {
            if (duplicateSession) {
                return List.of(
                        snapshot("ct02-a", "ct02-shared-session"),
                        snapshot("ct02-b", "ct02-shared-session"));
            }
            return List.of(
                    snapshot("ct01-task", "ct01-session-a"),
                    snapshot("ct01-task", "ct01-session-b"));
        }

        @Override
        public Optional<InteractionConfirmationSnapshot> saveIfVersion(
                InteractionConfirmationSnapshot snapshot, long expectedVersion) {
            return Optional.empty();
        }

        private static InteractionConfirmationSnapshot snapshot(
                String taskId, String sessionId) {
            return new InteractionConfirmationSnapshot(
                    new ConfirmationCommand(
                            taskId,
                            "p1-m2-1",
                            sessionId,
                            "main",
                            "turn-" + taskId,
                            "interaction-" + taskId,
                            "interaction-request-" + taskId,
                            "answer-" + taskId,
                            "input-" + taskId,
                            AgentDefinition.DEFINITION_VERSION,
                            "B01",
                            "v1",
                            new CandidateThreshold(2),
                            TaskToolSurface.ASK_THRESHOLD),
                    InteractionConfirmationState.SUBMITTING,
                    null,
                    null,
                    null,
                    1);
        }
    }

    private static final class SuspendedSecondInvocationModel implements Model {
        private final Model delegate;
        private final AtomicInteger invocations = new AtomicInteger();
        private final CountDownLatch secondEntered = new CountDownLatch(1);
        private final CountDownLatch secondCancelled = new CountDownLatch(1);

        private SuspendedSecondInvocationModel(Model delegate) {
            this.delegate = delegate;
        }

        @Override
        public String getModelName() {
            return delegate.getModelName();
        }

        @Override
        public boolean observesProviderAttempts() {
            return delegate.observesProviderAttempts();
        }

        @Override
        public Flux<ChatResponse> stream(
                List<Msg> messages,
                List<ToolSchema> tools,
                GenerateOptions options) {
            if (invocations.getAndIncrement() == 2) {
                return Flux.<ChatResponse>never()
                        .doOnSubscribe(ignored -> secondEntered.countDown())
                        .doOnCancel(secondCancelled::countDown);
            }
            return delegate.stream(messages, tools, options);
        }
    }
}
