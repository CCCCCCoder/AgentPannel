package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.agentscope.durable.DurableTypes.CommandReceipt;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.TurnView;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import local.agentpannel.application.MinimalDeliveryOutcome;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ThresholdSource;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.ConfirmationCredentialVerifier;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.AcceptedAnswerReceipt;
import local.agentpannel.task.CandidateThreshold;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.JsonConfirmationSnapshotStore;
import local.agentpannel.task.TaskToolSurface;
import local.agentpannel.task.VerifiedAnswer;
import org.junit.jupiter.api.Test;

final class DurableFormalRuntimeIntegrationTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String PROMPT = "核对 B01，生成异常清单";

    @Test
    void formalBridgeRunsExplicitThresholdTwoAndFourThroughDurable() throws Exception {
        runExplicit("formal-explicit-two", 2, List.of("R03:LOWER", "R04:HIGHER"));
        runExplicit("formal-explicit-four", 4, List.of());
    }

    @Test
    void formalBridgeRunsMissingThresholdQuestioningAndMinimalDelivery() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-formal/questioning");
        RecordingModel model = RecordingModel.thresholdRequired();
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        String taskId = "formal-questioning";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(config, model, BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            taskId,
                            PROMPT,
                            TaskToolSurface.ASK_THRESHOLD,
                            null));
            var turn = bridge.turn(taskId);
            M21TestSupport.awaitPendingInteraction(turn, "formal pending interaction");
            Interaction pending = turn.pendingInteractions().get(0);
            CommandReceipt receipt = bridge.answer(taskId, "formal-answer", 2);
            assertEquals("accepted", receipt.status());
            TurnView terminal =
                    turn.await(Duration.ofSeconds(30))
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS);
            MinimalDeliveryOutcome delivery = bridge.coordinateDelivery(taskId);
            assertTrue(
                    delivery.delivered(),
                    () ->
                            delivery.reason()
                                    + " ledger="
                                    + bridge.evidenceLedger().evidence(taskId));
            assertEquals(
                    TurnStatus.SUCCEEDED,
                    terminal.status());
            assertEquals(
                    InteractionConfirmationState.CONFIRMED,
                    bridge.confirmation(taskId).orElseThrow().state());
            assertEquals(2, bridge.confirmation(taskId).orElseThrow().reviewInput().threshold());

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("sessionKey", turn.sessionKey());
            evidence.put("turnId", turn.turnId());
            evidence.put("interaction", pending);
            evidence.put("confirmation", bridge.confirmation(taskId).orElseThrow());
            evidence.put("delivery", delivery);
            evidence.put("runs", turn.listRuns(null, 100).items());
            evidence.put("modelInvocations", model.invocations().size());
            EvidenceSupport.writeJson(
                    "formal-runtime/questioning-and-delivery.json", evidence);
        }
    }

    @Test
    void everyFormalInvocationKeepsTheThreeLockedToolWhitelists() throws Exception {
        Path reviewRoot =
                M21TestSupport.caseRoot("workspace-formal/whitelist-review");
        RecordingModel reviewModel = RecordingModel.fixture();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(
                                reviewRoot, Duration.ofSeconds(5), true),
                        reviewModel,
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            "whitelist-review",
                            PROMPT,
                            TaskToolSurface.REVIEW_ONLY,
                            2));
            awaitTerminal(bridge, "whitelist-review");
        }
        assertEveryInvocation(
                reviewModel, Set.of("lookup_batch", "check_batch"));

        Path askRoot = M21TestSupport.caseRoot("workspace-formal/whitelist-ask");
        RecordingModel askModel = RecordingModel.thresholdRequired();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(
                                askRoot, Duration.ofSeconds(5), true),
                        askModel,
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            "whitelist-ask",
                            PROMPT,
                            TaskToolSurface.ASK_THRESHOLD,
                            null));
            var turn = bridge.turn("whitelist-ask");
            M21TestSupport.awaitPendingInteraction(turn, "whitelist ask pending");
            bridge.answer("whitelist-ask", "whitelist-ask-answer", 2);
            awaitTerminal(bridge, "whitelist-ask");
        }
        assertEveryInvocation(
                askModel,
                Set.of("lookup_batch", "check_batch", "ask_user"));

        Path todoRoot = M21TestSupport.caseRoot("workspace-formal/whitelist-todo");
        RecordingModel todoModel =
                new RecordingModel(TestModels.todoLifecycle(true));
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(
                                todoRoot, Duration.ofSeconds(5), true),
                        todoModel,
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            "whitelist-todo",
                            PROMPT,
                            TaskToolSurface.REVIEW_WITH_TODO,
                            4));
            awaitTerminal(bridge, "whitelist-todo");
        }
        assertEveryInvocation(
                todoModel,
                Set.of(
                        "lookup_batch",
                        "check_batch",
                        "ask_user",
                        "todo_write"));

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("reviewOnly", names(reviewModel));
        evidence.put("withAskUser", names(askModel));
        evidence.put("withAskAndTodo", names(todoModel));
        EvidenceSupport.writeJson(
                "formal-runtime/locked-tool-whitelists.json", evidence);
    }

    @Test
    void lateAcceptedReceiptNeverDowngradesConfirmedState() {
        Path root = M21TestSupport.caseRoot("workspace-formal/monotonic");
        JsonConfirmationSnapshotStore store =
                new JsonConfirmationSnapshotStore(root);
        ConfirmationStateMachine machine = new ConfirmationStateMachine(store);
        SessionKey key = new SessionKey("p1-m2-1", "monotonic-session");
        String turnId = "turn-monotonic";
        ConfirmationCommand command =
                new ConfirmationCommand(
                        "task-monotonic",
                        key.namespace(),
                        key.sessionId(),
                        "main",
                        turnId,
                        "interaction-monotonic",
                        "interaction-request",
                        "answer-monotonic",
                        "input-monotonic-r1",
                        AgentDefinition.DEFINITION_VERSION,
                        "B01",
                        "v1",
                        new CandidateThreshold(2),
                        TaskToolSurface.ASK_THRESHOLD);
        machine.begin(command);
        VerifiedAnswer verified =
                new VerifiedAnswer(
                        key.namespace(),
                        key.sessionId(),
                        "main",
                        turnId,
                        "interaction-monotonic",
                        "interaction-request",
                        "answer-monotonic",
                        2,
                        "message-monotonic",
                        "resolved-monotonic");
        InteractionConfirmationSnapshot confirmed = machine.confirm("task-monotonic", verified);
        ReviewInput frozen = confirmed.reviewInput();
        assertEquals(InteractionConfirmationState.CONFIRMED, confirmed.state());

        InteractionConfirmationSnapshot withLateReceipt =
                machine.accepted(
                        "task-monotonic",
                        new AcceptedAnswerReceipt(
                                "answer-monotonic",
                                turnId,
                                "respond",
                                "accepted",
                                "cursor-late",
                                100L));
        assertEquals(InteractionConfirmationState.CONFIRMED, withLateReceipt.state());
        assertEquals(frozen, withLateReceipt.reviewInput());
        assertNotNull(withLateReceipt.acceptedReceipt());
        assertEquals("cursor-late", withLateReceipt.acceptedReceipt().cursor());

        VerifiedAnswer conflicting =
                new VerifiedAnswer(
                        key.namespace(),
                        key.sessionId(),
                        "main",
                        turnId,
                        "interaction-monotonic",
                        "interaction-request",
                        "answer-monotonic",
                        4,
                        "message-conflict",
                        "resolved-conflict");
        assertThrows(
                ConfirmationStateException.class,
                () -> machine.confirm("task-monotonic", conflicting));
        assertEquals(
                frozen,
                machine.current("task-monotonic").orElseThrow().reviewInput());

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("confirmed", confirmed);
        evidence.put("afterLateAccepted", withLateReceipt);
        evidence.put("lateAcceptedDowngraded", false);
        evidence.put("finalState", machine.current("task-monotonic").orElseThrow());
        EvidenceSupport.writeJson(
                "formal-runtime/late-accepted-monotonic.json", evidence);
    }

    @Test
    void productionCredentialVerifierPaginatesAndRejectsConflictAndMismatch()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-formal/pagination");
        AgentScopeBridgeConfig config =
                new AgentScopeBridgeConfig(
                        root.resolve("durable"),
                        root.resolve("agent-workspace"),
                        root.resolve("business-confirmation"),
                        Duration.ofSeconds(5),
                        2,
                        2,
                        true);
        String taskId = "verifier-pagination";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            taskId,
                            PROMPT,
                            TaskToolSurface.ASK_THRESHOLD,
                            null));
            var turn = bridge.turn(taskId);
            M21TestSupport.awaitPendingInteraction(turn, "verifier pending interaction");
            Interaction pending = turn.pendingInteractions().get(0);
            bridge.answer(taskId, "verifier-answer", 2);
            awaitTerminal(bridge, taskId);
            ConfirmationCredentialVerifier.VerificationOutcome verified =
                    new ConfirmationCredentialVerifier()
                            .verify(
                                    bridge.session(taskId),
                                    turn,
                                    turn.sessionKey(),
                                    turn.turnId(),
                                    pending.id(),
                                    pending.requestId(),
                                    "verifier-answer",
                                    2);
            assertEquals(
                    ConfirmationCredentialVerifier.Status.VERIFIED,
                    verified.status());
            assertEquals(2, verified.answer().threshold());
            assertTrue(turn.listEvents(null, 2).events().size() <= 2);

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("pageSize", 2);
            evidence.put("verified", verified);
            evidence.put("observedEventCount", turn.listEvents(null, 1000).events().size());
            evidence.put("observedHistoryCount", bridge.session(taskId).history(null, 1000).items().size());
            EvidenceSupport.writeJson(
                    "formal-runtime/verifier-pagination.json", evidence);
        }

        SessionKey key = new SessionKey("p1-m2-1", "synthetic");
        String turnId = "synthetic-turn";
        String interactionId = "synthetic-interaction";
        String interactionRequest = "synthetic-interaction-request";
        String answerRequest = "synthetic-answer";
        ConfirmationCredentialVerifier verifier =
                new ConfirmationCredentialVerifier();

        ConfirmationCredentialVerifier.VerificationOutcome conflict =
                verifier.verifyCollected(
                        List.of(
                                historyItem(
                                        key,
                                        turnId,
                                        interactionId,
                                        answerRequest,
                                        "message-2",
                                        "{\"threshold\":2}"),
                                historyItem(
                                        key,
                                        turnId,
                                        interactionId,
                                        answerRequest,
                                        "message-4",
                                        "{\"threshold\":4}")),
                        events(
                                key,
                                turnId,
                                interactionId,
                                interactionRequest,
                                answerRequest,
                                "message-2",
                                "{\"threshold\":2}",
                                interactionRequest,
                                "main"),
                        key,
                        turnId,
                        interactionId,
                        interactionRequest,
                        answerRequest);
        assertEquals(
                ConfirmationCredentialVerifier.Status.CONFLICT,
                conflict.status());

        ConfirmationCredentialVerifier.VerificationOutcome invalid =
                verifier.verifyCollected(
                        List.of(
                                historyItem(
                                        key,
                                        turnId,
                                        interactionId,
                                        answerRequest,
                                        "message-invalid",
                                        "{\"threshold\":2.5}")),
                        events(
                                key,
                                turnId,
                                interactionId,
                                interactionRequest,
                                answerRequest,
                                "message-invalid",
                                "{\"threshold\":2.5}",
                                interactionRequest,
                                "main"),
                        key,
                        turnId,
                        interactionId,
                        interactionRequest,
                        answerRequest);
        assertEquals(
                ConfirmationCredentialVerifier.Status.INVALID,
                invalid.status());

        ConfirmationCredentialVerifier.VerificationOutcome mismatch =
                verifier.verifyCollected(
                        List.of(
                                historyItem(
                                        key,
                                        turnId,
                                        interactionId,
                                        answerRequest,
                                        "message-mismatch",
                                        "{\"threshold\":2}")),
                        events(
                                key,
                                turnId,
                                interactionId,
                                interactionRequest,
                                answerRequest,
                                "message-mismatch",
                                "{\"threshold\":2}",
                                "other-interaction-request",
                                "main"),
                        key,
                        turnId,
                        interactionId,
                        interactionRequest,
                        answerRequest);
        assertEquals(
                ConfirmationCredentialVerifier.Status.CONFLICT,
                mismatch.status());

        Map<String, Object> negatives = new LinkedHashMap<>();
        negatives.put("conflict", conflict);
        negatives.put("invalid", invalid);
        negatives.put("mismatch", mismatch);
        EvidenceSupport.writeJson(
                "formal-runtime/verifier-negative-cases.json", negatives);
    }

    private static void runExplicit(
            String label, int threshold, List<String> expectedAnomalies)
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-formal/" + label);
        RecordingModel model = RecordingModel.fixture();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        model,
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            label,
                            PROMPT,
                            TaskToolSurface.REVIEW_ONLY,
                            threshold));
            TurnView terminal = awaitTerminal(bridge, label);
            assertEquals(TurnStatus.SUCCEEDED, terminal.status());
            ReviewDeliveryValidator.ToolEvidence check =
                    bridge.evidenceLedger().evidence(label).stream()
                            .filter(item -> "check_batch".equals(item.name()))
                            .findFirst()
                            .orElseThrow();
            JsonNode body = MAPPER.readTree(check.content());
            assertEquals(threshold, body.path("threshold").asInt());
            List<String> anomalies = new ArrayList<>();
            body.path("anomalies")
                    .forEach(
                            anomaly ->
                                    anomalies.add(
                                            anomaly.path("recordId").asText()
                                                    + ":"
                                                    + anomaly.path("direction").asText()));
            assertEquals(expectedAnomalies, anomalies);
            assertTrue(bridge.confirmation(label).isEmpty());

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("taskId", label);
            evidence.put("threshold", threshold);
            evidence.put("terminal", terminal);
            evidence.put("runs", bridge.turn(label).listRuns(null, 100).items());
            evidence.put("checkEvidence", check);
            evidence.put("modelInvocations", model.invocations().size());
            EvidenceSupport.writeJson(
                    "formal-runtime/" + label + ".json", evidence);
        }
    }

    private static TurnView awaitTerminal(AgentScopeBridge bridge, String taskId)
            throws Exception {
        return bridge.turn(taskId)
                .await(Duration.ofSeconds(30))
                .toCompletableFuture()
                .get(30, TimeUnit.SECONDS);
    }

    private static void assertEveryInvocation(
            RecordingModel model, Set<String> expected) {
        assertFalse(model.invocations().isEmpty());
        for (RecordingModel.Invocation invocation : model.invocations()) {
            assertEquals(
                    expected,
                    Set.copyOf(invocation.schemas().names()),
                    "formal tool schema drifted");
        }
    }

    private static List<List<String>> names(RecordingModel model) {
        return model.invocations().stream()
                .map(invocation -> invocation.schemas().names())
                .toList();
    }

    private static ObjectNode historyItem(
            SessionKey key,
            String turnId,
            String interactionId,
            String answerRequest,
            String messageId,
            String text) {
        ObjectNode item = MAPPER.createObjectNode();
        item.put("messageId", messageId);
        item.put("threadId", "main");
        item.put("turnId", turnId);
        item.put("inputKind", "respond");
        item.put("interactionId", interactionId);
        item.put("requestId", answerRequest);
        item.put("text", text);
        ObjectNode session = item.putObject("session");
        session.put("namespace", key.namespace());
        session.put("sessionId", key.sessionId());
        ObjectNode message = item.putObject("message");
        message.put("messageId", messageId);
        message.put("role", "user");
        ObjectNode content = message.putArray("content").addObject();
        content.put("type", "text");
        content.put("text", text);
        return item;
    }

    private static List<PublicEvent> events(
            SessionKey key,
            String turnId,
            String interactionId,
            String interactionRequest,
            String answerRequest,
            String messageId,
            String text,
            String resolvedRequest,
            String resolvedThread) {
        ObjectNode completed = MAPPER.createObjectNode();
        completed.put("messageId", messageId);
        completed.put("inputKind", "respond");
        completed.put("interactionId", interactionId);
        completed.put("requestId", answerRequest);
        completed.put("text", text);
        ObjectNode resolved = MAPPER.createObjectNode();
        resolved.put("id", interactionId);
        resolved.put("requestId", resolvedRequest);
        resolved.put("turnId", turnId);
        resolved.put("status", "resolved");
        return List.of(
                new PublicEvent(
                        "1",
                        "event-message",
                        key,
                        "main",
                        turnId,
                        null,
                        null,
                        "1",
                        "cursor-1",
                        1L,
                        "message.completed",
                        completed),
                new PublicEvent(
                        "1",
                        "event-resolved",
                        key,
                        resolvedThread,
                        turnId,
                        null,
                        null,
                        "2",
                        "cursor-2",
                        2L,
                        "interaction.resolved",
                        resolved));
    }
}
