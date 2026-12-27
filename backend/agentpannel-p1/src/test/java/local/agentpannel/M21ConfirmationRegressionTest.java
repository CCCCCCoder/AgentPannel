package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.SessionKey;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.ThresholdInteractionPolicy;
import local.agentpannel.task.AcceptedAnswerReceipt;
import local.agentpannel.task.CandidateThreshold;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationConflictException;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.JsonConfirmationSnapshotStore;
import local.agentpannel.task.TaskToolSurface;
import local.agentpannel.task.VerifiedAnswer;
import org.junit.jupiter.api.Test;

final class M21ConfirmationRegressionTest {
    private static final SessionKey SESSION = new SessionKey("p1-m2-1", "cf-session");
    private static final String TURN = "turn-cf";
    private static final String INTERACTION = "interaction-cf";
    private static final String INTERACTION_REQUEST = "interaction-request-cf";
    private static final String ANSWER_REQUEST = "answer-cf";
    private static final String TASK = "task-cf";

    @Test
    void cf01CandidateTwoRejectsFirstVerifiedCredentialFourInAllThreeStates() {
        List<InteractionConfirmationState> tested = new ArrayList<>();
        for (String stateName : List.of("SUBMITTING", "ACCEPTED", "RECONCILING")) {
            JsonConfirmationSnapshotStore store =
                    new JsonConfirmationSnapshotStore(
                            EvidenceSupport.resetDirectory("cf/cf01-" + stateName));
            ConfirmationStateMachine machine = new ConfirmationStateMachine(store);
            ConfirmationCommand command = command(2, INTERACTION, ANSWER_REQUEST);
            machine.begin(command);
            if (stateName.equals("ACCEPTED")) {
                machine.accepted(
                        TASK,
                        new AcceptedAnswerReceipt(
                                ANSWER_REQUEST,
                                TURN,
                                "RESPOND",
                                "accepted",
                                "cursor-" + stateName,
                                1L));
            } else if (stateName.equals("RECONCILING")) {
                machine.reconciling(TASK);
            }
            InteractionConfirmationState before =
                    machine.current(TASK).orElseThrow().state();
            assertThrows(
                    ConfirmationConflictException.class,
                    () ->
                            machine.confirm(
                                    TASK,
                                    verified(4, INTERACTION, INTERACTION_REQUEST, ANSWER_REQUEST)));
            InteractionConfirmationSnapshot unchanged = machine.current(TASK).orElseThrow();
            assertEquals(before, unchanged.state());
            assertNull(unchanged.verifiedAnswer());
            assertNull(unchanged.reviewInput());
            tested.add(before);

            assertThrows(
                    ConfirmationConflictException.class,
                    () ->
                            new InteractionConfirmationSnapshot(
                                    command,
                                    InteractionConfirmationState.CONFIRMED,
                                    null,
                                    verified(
                                            4,
                                            INTERACTION,
                                            INTERACTION_REQUEST,
                                            ANSWER_REQUEST),
                                    local.agentpannel.review.ReviewInput.confirmed(
                                            TASK,
                                            "input-cf-r1",
                                            AgentDefinition.DEFINITION_VERSION,
                                            "B01",
                                            "v1",
                                            2,
                                            "ref"),
                                    1));
        }
        assertEquals(
                List.of(
                        InteractionConfirmationState.SUBMITTING,
                        InteractionConfirmationState.ACCEPTED,
                        InteractionConfirmationState.RECONCILING),
                tested);
        EvidenceSupport.writeJson(
                "cf/cf01-three-state-rejection.json", Map.of("states", tested));
    }

    @Test
    void cf02MatchingCandidateConfirmsOnceAndFreezesAllThreeThresholds() {
        ConfirmationStateMachine machine =
                new ConfirmationStateMachine(
                        new JsonConfirmationSnapshotStore(
                                EvidenceSupport.resetDirectory("cf/cf02")));
        machine.begin(command(2, INTERACTION, ANSWER_REQUEST));
        machine.accepted(
                TASK,
                new AcceptedAnswerReceipt(
                        ANSWER_REQUEST, TURN, "RESPOND", "accepted", "cursor", 1L));
        VerifiedAnswer answer = verified(2, INTERACTION, INTERACTION_REQUEST, ANSWER_REQUEST);
        InteractionConfirmationSnapshot confirmed = machine.confirm(TASK, answer);
        assertEquals(InteractionConfirmationState.CONFIRMED, confirmed.state());
        assertEquals(2, confirmed.command().candidateThreshold().value());
        assertEquals(2, confirmed.verifiedAnswer().threshold());
        assertEquals(2, confirmed.reviewInput().threshold());
        assertEquals(confirmed, machine.confirm(TASK, answer));
        EvidenceSupport.writeJson("cf/cf02-confirmed.json", confirmed);
    }

    @Test
    void cf03LateRealVerifiedAnswerNeverReopensClosedState() {
        ConfirmationStateMachine machine =
                new ConfirmationStateMachine(
                        new JsonConfirmationSnapshotStore(
                                EvidenceSupport.resetDirectory("cf/cf03")));
        machine.begin(command(2, INTERACTION, ANSWER_REQUEST));
        InteractionConfirmationSnapshot closed = machine.close(TASK);
        assertEquals(InteractionConfirmationState.CLOSED, closed.state());
        InteractionConfirmationSnapshot after =
                machine.confirm(
                        TASK,
                        verified(2, INTERACTION, INTERACTION_REQUEST, ANSWER_REQUEST));
        assertEquals(InteractionConfirmationState.CLOSED, after.state());
        assertNull(after.reviewInput());
        assertNull(after.verifiedAnswer());
        assertEquals(closed, after);
        EvidenceSupport.writeJson("cf/cf03-closed-late-answer.json", after);
    }

    @Test
    void cf04ConcurrentSameCommandHasOneDispatchLeaderAndOneFrameworkResponse()
            throws Exception {
        ConfirmationStateMachine machine =
                new ConfirmationStateMachine(
                        new JsonConfirmationSnapshotStore(
                                EvidenceSupport.resetDirectory("cf/cf04-state")));
        ConfirmationCommand command = command(2, INTERACTION, ANSWER_REQUEST);
        ExecutorService pair = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Boolean>> claims = new ArrayList<>();
            for (int index = 0; index < 2; index++) {
                claims.add(
                        pair.submit(
                                () -> {
                                    start.await(5, TimeUnit.SECONDS);
                                    return machine.beginDispatch(command).dispatchLeader();
                                }));
            }
            start.countDown();
            AtomicInteger leaders = new AtomicInteger();
            for (Future<Boolean> claim : claims) {
                if (claim.get(5, TimeUnit.SECONDS)) {
                    leaders.incrementAndGet();
                }
            }
            assertEquals(1, leaders.get());
        } finally {
            pair.shutdownNow();
        }

        Path root = M21TestSupport.caseRoot("cf/cf04-bridge");
        String taskId = "cf04-bridge";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            taskId, "核对 B01", TaskToolSurface.ASK_THRESHOLD, null));
            var turn = bridge.turn(taskId);
            M21TestSupport.awaitPendingInteraction(turn, "cf04 pending interaction");
            Interaction pending = turn.pendingInteractions().get(0);
            ExecutorService callers = Executors.newFixedThreadPool(2);
            try {
                CountDownLatch start = new CountDownLatch(1);
                List<Future<io.agentscope.durable.DurableTypes.CommandReceipt>> answers =
                        new ArrayList<>();
                for (int index = 0; index < 2; index++) {
                    answers.add(
                            callers.submit(
                                    () -> {
                                        start.await(5, TimeUnit.SECONDS);
                                        return bridge.answer(taskId, "cf04-answer", 2);
                                    }));
                }
                start.countDown();
                for (Future<io.agentscope.durable.DurableTypes.CommandReceipt> answer :
                        answers) {
                    assertEquals("accepted", answer.get(10, TimeUnit.SECONDS).status());
                }
            } finally {
                callers.shutdownNow();
            }
            turn.await(Duration.ofSeconds(30)).toCompletableFuture().get(30, TimeUnit.SECONDS);
            EventPage page = turn.listEvents(null, 1000);
            long responses =
                    page.events().stream()
                            .filter(event -> event.type().equals("message.completed"))
                            .filter(
                                    event ->
                                            "respond"
                                                    .equals(
                                                            event.data()
                                                                    .path("inputKind")
                                                                    .asText()))
                            .filter(
                                    event ->
                                            "cf04-answer"
                                                    .equals(
                                                            event.data()
                                                                    .path("requestId")
                                                                    .asText()))
                            .count();
            assertEquals(1, responses);
            assertEquals(
                    pending.id(),
                    bridge.confirmation(taskId).orElseThrow().command().interactionId());
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("leaderCount", 1);
            evidence.put("respondedEvents", responses);
            evidence.put("pending", pending);
            evidence.put("confirmation", bridge.confirmation(taskId).orElseThrow());
            EvidenceSupport.writeJson("cf/cf04-unique-dispatch.json", evidence);
        }
    }

    @Test
    void cf05SameAnswerKeyWithDifferentThresholdOrTargetConflictsWithoutReplacement()
            throws Exception {
        Path root = M21TestSupport.caseRoot("cf/cf05");
        String taskId = "cf05";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            taskId, "核对 B01", TaskToolSurface.ASK_THRESHOLD, null));
            var turn = bridge.turn(taskId);
            M21TestSupport.awaitPendingInteraction(turn, "cf05 pending interaction");
            assertEquals("accepted", bridge.answer(taskId, "cf05-answer", 2).status());
            assertThrows(
                    ConfirmationConflictException.class,
                    () -> bridge.answer(taskId, "cf05-answer", 4));
            assertEquals(
                    2,
                    bridge.confirmation(taskId)
                            .orElseThrow()
                            .command()
                            .candidateThreshold()
                            .value());
            turn.await(Duration.ofSeconds(30)).toCompletableFuture().get(30, TimeUnit.SECONDS);
            EvidenceSupport.writeJson(
                    "cf/cf05-same-key-conflict.json",
                    bridge.confirmation(taskId).orElseThrow());
        }

        ConfirmationStateMachine machine =
                new ConfirmationStateMachine(
                        new JsonConfirmationSnapshotStore(
                                EvidenceSupport.resetDirectory("cf/cf05-target-state")));
        machine.begin(command(2, INTERACTION, ANSWER_REQUEST));
        ConfirmationCommand changedTarget =
                command(
                        2,
                        "other-interaction",
                        "other-interaction-request",
                        ANSWER_REQUEST);
        assertThrows(
                ConfirmationConflictException.class,
                () -> machine.beginDispatch(changedTarget));
        assertEquals(
                INTERACTION,
                machine.current(TASK).orElseThrow().command().interactionId());
    }

    @Test
    void p1AnswerRejectsNonThresholdAutomaticOrDuplicatePendingInteraction()
            throws Exception {
        com.fasterxml.jackson.databind.node.ObjectNode call =
                new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode();
        call.put("name", "ask_user");
        call.putObject("arguments").put("field", "other");
        Interaction wrongField =
                new Interaction(
                        "main",
                        "run",
                        "step",
                        "interaction",
                        "request",
                        TURN,
                        "threshold",
                        "external_execution",
                        "pending",
                        false,
                        call);
        assertThrows(
                ConfirmationStateException.class,
                () -> ThresholdInteractionPolicy.requireSingle(TURN, List.of(wrongField)));

        call.putObject("arguments").put("field", "threshold");
        Interaction valid =
                new Interaction(
                        "main",
                        "run",
                        "step",
                        "interaction",
                        "request",
                        TURN,
                        "threshold",
                        "external_execution",
                        "pending",
                        false,
                        call);
        assertThrows(
                ConfirmationStateException.class,
                () -> ThresholdInteractionPolicy.requireSingle(TURN, List.of(valid, valid)));
        Interaction automatic =
                new Interaction(
                        "main",
                        "run",
                        "step",
                        "interaction",
                        "request",
                        TURN,
                        "threshold",
                        "external_execution",
                        "pending",
                        true,
                        call);
        assertThrows(
                ConfirmationStateException.class,
                () -> ThresholdInteractionPolicy.requireSingle(TURN, List.of(automatic)));
        assertEquals(valid, ThresholdInteractionPolicy.requireSingle(TURN, List.of(valid)));
        EvidenceSupport.writeJson(
                "cf/pending-validation.json",
                Map.of(
                        "wrongFieldRejected", true,
                        "duplicateRejected", true,
                        "automaticRejected", true,
                        "validAccepted", true));
    }

    private static ConfirmationCommand command(
            int threshold, String interactionId, String answerRequestId) {
        return command(
                threshold,
                interactionId,
                INTERACTION_REQUEST,
                answerRequestId);
    }

    private static ConfirmationCommand command(
            int threshold,
            String interactionId,
            String interactionRequestId,
            String answerRequestId) {
        return new ConfirmationCommand(
                TASK,
                SESSION.namespace(),
                SESSION.sessionId(),
                "main",
                TURN,
                interactionId,
                interactionRequestId,
                answerRequestId,
                "input-cf-r1",
                AgentDefinition.DEFINITION_VERSION,
                "B01",
                "v1",
                new CandidateThreshold(threshold),
                TaskToolSurface.ASK_THRESHOLD);
    }

    private static VerifiedAnswer verified(
            int threshold,
            String interactionId,
            String interactionRequestId,
            String answerRequestId) {
        return new VerifiedAnswer(
                SESSION.namespace(),
                SESSION.sessionId(),
                "main",
                TURN,
                interactionId,
                interactionRequestId,
                answerRequestId,
                threshold,
                "message-" + threshold,
                "resolved-" + threshold);
    }

}
