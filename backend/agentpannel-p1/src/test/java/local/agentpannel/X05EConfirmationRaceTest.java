package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.core.message.Msg;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.CommandReceipt;
import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.RunView;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.Snapshot;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.TurnView;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.application.MinimalDeliveryOutcome;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewRule;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewExecutionAudit;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.ConfirmationCredentialVerifier;
import local.agentpannel.runtime.agentscope.ConfirmationLifecycleObserver;
import local.agentpannel.runtime.agentscope.FixtureChatModel;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.ConfirmationGate;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.JsonTaskCancelStore;
import local.agentpannel.task.TaskToolSurface;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.VerifiedAnswer;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

final class X05EConfirmationRaceTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Duration TURN_TIMEOUT = Duration.ofSeconds(30);
    private static final String PROMPT = "核对 B01，生成异常清单";

    @Test
    void x05E1ShortProjectionDelayRecoversAndDeliversOnOriginalTurn()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-e1");
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        RecordedWait wait = new RecordedWait("answer-e1");
        AuditRecorder audit = new AuditRecorder();
        store.blockConfirm();
        RecordingModel model = RecordingModel.thresholdRequired();
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        String taskId = "x05e1-task";

        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        model,
                        BatchDataset.b01V1(),
                        store,
                        wait.observer(),
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            try {
                AgentScopeBridge.TaskHandle handle =
                        submit(bridge, taskId, "answer-e1", TaskToolSurface.ASK_THRESHOLD, null);
                DurableTurn turn = bridge.turn(taskId);
                Interaction pending =
                        awaitPending(bridge, turn, taskId, "x05e1-await-pending");

                CommandReceipt receipt = bridge.answer(taskId, "answer-e1", 2);
                assertEquals("accepted", receipt.status());
                store.awaitConfirmEntered();
                M21TestSupport.await(wait.entered, "check_batch bounded confirmation wait");

                InteractionConfirmationSnapshot waiting =
                        bridge.confirmation(taskId).orElseThrow();
                assertTrue(
                        waiting.state() == InteractionConfirmationState.ACCEPTED
                                || waiting.state() == InteractionConfirmationState.SUBMITTING);
                assertEquals(2, waiting.candidateThreshold().value());
                assertNull(waiting.reviewInput(), "candidate must not become trusted input");
                assertNull(waiting.verifiedAnswer());
                assertTrue(
                        bridge.evidenceLedger().evidence(taskId).stream()
                                .noneMatch(
                                        item ->
                                                "check_batch".equals(item.name())
                                                        && item.state()
                                                                == ReviewDeliveryValidator.ToolState
                                                                        .SUCCESS),
                        "check_batch must not produce success evidence before confirmation");

                store.resume();
                MinimalDeliveryOutcome outcome =
                        bridge.deliveries()
                                .whenDelivered(taskId)
                                .get(30, TimeUnit.SECONDS);
                assertTrue(outcome.delivered());
                assertEquals(
                        outcome,
                        bridge.coordinateDelivery(taskId),
                        "minimal delivery must remain unique on replay");
                assertTrue(bridge.deliveries().recorded(taskId).isPresent());
                TurnView terminal =
                        turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertEquals(TurnStatus.SUCCEEDED, terminal.status());
                InteractionConfirmationSnapshot confirmed =
                        bridge.confirmation(taskId).orElseThrow();
                assertEquals(InteractionConfirmationState.CONFIRMED, confirmed.state());
                assertEquals(2, confirmed.reviewInput().threshold());

                assertEquals(
                        1,
                        bridge.session(taskId).listTurns(null, 100).items().size(),
                        "the original Turn must be the only Turn");
                assertEquals(handle.turnId(), turn.turnId());
                long checkCalls =
                        bridge.evidenceLedger().evidence(taskId).stream()
                                .filter(item -> "check_batch".equals(item.name()))
                                .count();
                assertEquals(1, checkCalls, "business check must execute exactly once");
                List<String> anomalies =
                        outcome.record().anomalies().stream()
                                .map(
                                        anomaly ->
                                                anomaly.recordId()
                                                        + ":"
                                                        + anomaly.direction())
                                .toList();
                assertEquals(List.of("R03:LOWER", "R04:HIGHER"), anomalies);
                Map<String, Object> reconciliation =
                        reconciliation(audit, bridge, taskId);
                assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
                assertCounts(reconciliation, "check_batch", 1, 1, 1, 1);

                archive(
                        "x05-e/e1-short-delay.json",
                        bridge,
                        taskId,
                        pending,
                        receipt,
                        confirmed,
                        outcome,
                        model,
                        reconciliation,
                        audit,
                        timeline.events());
            } finally {
                store.resume();
            }
        }
    }

    @Test
    void x05E2PersistentProjectionUnavailabilityFailsSafelyWithoutFakeResult()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-e2");
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        AuditRecorder audit = new AuditRecorder();
        RecordedWait wait = new RecordedWait("answer-e2");
        store.blockConfirm();
        RecordingModel model = RecordingModel.thresholdRequired();
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofMillis(500), true);
        String taskId = "x05e2-task";

        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        model,
                        BatchDataset.b01V1(),
                        store,
                        wait.observer(),
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            try {
                submit(bridge, taskId, "answer-e2", TaskToolSurface.ASK_THRESHOLD, null);
                DurableTurn turn = bridge.turn(taskId);
                Interaction pending =
                        awaitPending(bridge, turn, taskId, "x05e2-await-pending");
                CommandReceipt receipt = bridge.answer(taskId, "answer-e2", 2);
                assertEquals("accepted", receipt.status());
                store.awaitConfirmEntered();
                M21TestSupport.await(wait.entered, "bounded check_batch wait");

                TurnView terminal =
                        turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertEquals(TurnStatus.SUCCEEDED, terminal.status());
                InteractionConfirmationSnapshot beforeRelease =
                        bridge.confirmation(taskId).orElseThrow();
                assertFalse(
                        beforeRelease.state()
                                == InteractionConfirmationState.CONFIRMED);
                List<ReviewDeliveryValidator.ToolEvidence> checkEvidence =
                        bridge.evidenceLedger().evidence(taskId).stream()
                                .filter(item -> "check_batch".equals(item.name()))
                                .toList();
                assertEquals(1, checkEvidence.size());
                assertEquals(
                        ReviewDeliveryValidator.ToolState.ERROR,
                        checkEvidence.get(0).state());
                JsonNode body = MAPPER.readTree(checkEvidence.get(0).content());
                assertEquals("THRESHOLD_NOT_COMMITTED", body.path("code").asText());
                assertFalse(body.path("effectCommitted").asBoolean());
                assertEquals(100, body.path("retryAfterMs").asInt());

                MinimalDeliveryOutcome blocked =
                        bridge.coordinateDelivery(taskId);
                assertFalse(blocked.delivered());
                assertTrue(bridge.deliveries().recorded(taskId).isEmpty());

                store.resume();
                bridge.reconcileNow(taskId);
                assertEquals(
                        InteractionConfirmationState.CONFIRMED,
                        bridge.confirmation(taskId).orElseThrow().state());
                MinimalDeliveryOutcome stillRejected =
                        bridge.coordinateDelivery(taskId);
                assertFalse(
                        stillRejected.delivered(),
                        "a timed-out check cannot become deliverable after late confirmation");
                assertTrue(bridge.deliveries().recorded(taskId).isEmpty());
                Map<String, Object> reconciliation =
                        reconciliation(audit, bridge, taskId);
                assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
                assertCounts(reconciliation, "check_batch", 1, 0, 0, 1);

                archive(
                        "x05-e/e2-persistent-unavailability.json",
                        bridge,
                        taskId,
                        pending,
                        receipt,
                        bridge.confirmation(taskId).orElseThrow(),
                        stillRejected,
                        model,
                        reconciliation,
                        audit,
                        timeline.events());
            } finally {
                store.resume();
            }
        }
    }

    @Test
    void x05E3RestartAfterProjectionRecoversContinuesOriginalTaskAndTurn()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-e3");
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        AuditRecorder audit = new AuditRecorder();
        store.failConfirm();
        SuspendedSecondInvocationModel firstModel =
                new SuspendedSecondInvocationModel(FixtureChatModel.requiringThreshold());
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        String taskId = "x05e3-task";
        String turnId;
        String interactionId;
        String interactionRequestId;
        InteractionConfirmationSnapshot beforeClose;
        Map<String, Object> beforeStop;

        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        firstModel,
                        BatchDataset.b01V1(),
                        store,
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            submit(bridge, taskId, "answer-e3", TaskToolSurface.ASK_THRESHOLD, null);
            DurableTurn turn = bridge.turn(taskId);
            Interaction pending =
                    awaitPending(bridge, turn, taskId, "x05e3-await-pending");
            turnId = turn.turnId();
            interactionId = pending.id();
            interactionRequestId = pending.requestId();
            CommandReceipt receipt = bridge.answer(taskId, "answer-e3", 2);
            assertEquals("accepted", receipt.status());
            store.awaitConfirmAttempted();
            M21TestSupport.await(firstModel.secondEntered, "second model invocation");
            beforeClose = bridge.confirmation(taskId).orElseThrow();
            assertFalse(
                    beforeClose.state() == InteractionConfirmationState.CONFIRMED);
            assertNull(beforeClose.reviewInput());
            long lookupSuccessBeforeStop =
                    bridge.evidenceLedger().evidence(taskId).stream()
                            .filter(
                                    item ->
                                            item.name().equals("lookup_batch")
                                                    && item.state()
                                                            == ReviewDeliveryValidator.ToolState
                                                                    .SUCCESS)
                            .count();
            assertEquals(1, lookupSuccessBeforeStop);
            assertEquals(0, audit.count("check_batch", ReviewExecutionAudit.Phase.TOOL_ENTERED));
            assertTrue(store.confirmFailures() >= 1);
            beforeStop = new LinkedHashMap<>();
            beforeStop.put("confirmation", beforeClose);
            beforeStop.put("lookupSuccess", lookupSuccessBeforeStop);
            beforeStop.put(
                    "checkBatchEntered",
                    audit.count("check_batch", ReviewExecutionAudit.Phase.TOOL_ENTERED));
            beforeStop.put("projectionFailureCount", store.confirmFailures());
            beforeStop.put("ledgerEvidence", bridge.evidenceLedger().evidence(taskId));
            beforeStop.put("audit", audit.serializable());
            beforeStop.put("timeline", timeline.events());
            EvidenceSupport.writeJson("x05-e/e3-before-stop.json", beforeStop);
        }
        M21TestSupport.await(firstModel.secondCancelled, "runtime close cancels model stream");
        store.resume();

        RecordingModel recoveredModel = RecordingModel.thresholdRequired();
        try (AgentScopeBridge recovered =
                AgentScopeBridge.open(
                        config,
                        recoveredModel,
                        BatchDataset.b01V1(),
                        store,
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            DurableTurn original = recovered.turn(taskId);
            assertEquals(turnId, original.turnId());
            InteractionConfirmationSnapshot confirmed =
                    recovered.confirmation(taskId).orElseThrow();
            assertEquals(InteractionConfirmationState.CONFIRMED, confirmed.state());
            assertEquals(2, confirmed.reviewInput().threshold());
            assertEquals(turnId, confirmed.command().turnId());

            TurnView terminal =
                    original.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
            MinimalDeliveryOutcome outcome = recovered.coordinateDelivery(taskId);
            assertTrue(
                    outcome.delivered(),
                    () ->
                            outcome.reason()
                                    + " ledger="
                                    + recovered.evidenceLedger().evidence(taskId)
                                    + " diagnostics="
                                    + recovered.projectionDiagnostics(taskId));
            assertEquals(TurnStatus.SUCCEEDED, terminal.status());
            assertEquals(
                    1,
                    recovered.session(taskId).listTurns(null, 100).items().size(),
                    "restart must not create a replacement Turn");
            long checkCalls =
                    recovered.evidenceLedger().evidence(taskId).stream()
                            .filter(item -> "check_batch".equals(item.name()))
                            .count();
            assertEquals(1, checkCalls);
            Map<String, Object> reconciliation =
                    reconciliation(audit, recovered, taskId);
            assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
            assertCounts(reconciliation, "check_batch", 1, 1, 1, 1);
            ReviewExecutionAudit.Event lookupEntered =
                    audit.first("lookup_batch", ReviewExecutionAudit.Phase.TOOL_ENTERED);
            ReviewExecutionAudit.Event checkEntered =
                    audit.first("check_batch", ReviewExecutionAudit.Phase.TOOL_ENTERED);
            assertNotNull(lookupEntered);
            assertNotNull(checkEntered);
            assertNotEquals(lookupEntered.runId(), checkEntered.runId());

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("taskId", taskId);
            evidence.put("sessionKey", original.sessionKey());
            evidence.put("turnId", turnId);
            evidence.put("interactionId", interactionId);
            evidence.put("interactionRequestId", interactionRequestId);
            evidence.put("beforeStop", beforeStop);
            evidence.put("beforeRestart", beforeClose);
            evidence.put("afterRecovery", confirmed);
            evidence.put("terminal", terminal);
            evidence.put("runs", original.listRuns(null, 100).items());
            evidence.put("delivery", outcome);
            evidence.put("checkCalls", checkCalls);
            evidence.put("turns", recovered.session(taskId).listTurns(null, 100).items());
            evidence.put("reconciliation", reconciliation);
            evidence.put("audit", audit.serializable());
            evidence.put("timeline", timeline.events());
            EvidenceSupport.writeJson(
                    "x05-e/e3-restart-recovery.json", evidence);
        }
    }

    @Test
    void p1ProjectionConflictIsQueryableAndWakesBoundedGateImmediately()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-projection-conflict");
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"));
        RecordedWait wait = new RecordedWait("answer-conflict");
        AuditRecorder audit = new AuditRecorder();
        String taskId = "projection-conflict";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        store,
                        wait.observer(),
                        new WrongThresholdVerifier(),
                        audit)) {
            submit(bridge, taskId, "answer-conflict", TaskToolSurface.ASK_THRESHOLD, null);
            DurableTurn turn = bridge.turn(taskId);
            Interaction pending =
                    awaitPending(bridge, turn, taskId, "projection conflict pending");
            bridge.answer(taskId, "answer-conflict", 2);
            M21TestSupport.await(wait.entered, "check waiting for conflicting projection");
            TurnView terminal =
                    turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
            M21TestSupport.awaitCondition(
                    () ->
                            bridge.confirmation(taskId)
                                            .map(InteractionConfirmationSnapshot::state)
                                            .orElse(null)
                                    == InteractionConfirmationState.CONFLICT,
                    "queryable conflict state");
            assertNull(bridge.confirmation(taskId).orElseThrow().reviewInput());
            assertTrue(
                    bridge.projectionDiagnostics(taskId).stream()
                            .anyMatch(
                                    diagnostic ->
                                            diagnostic.status().equals("VERIFIED")
                                                    && diagnostic.reason()
                                                            .contains(
                                                                    "threshold conflicts")));
            MinimalDeliveryOutcome delivery = bridge.coordinateDelivery(taskId);
            assertFalse(delivery.delivered());
            Map<String, Object> reconciliation =
                    reconciliation(audit, bridge, taskId);
            assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
            assertCounts(reconciliation, "check_batch", 1, 0, 0, 1);
            EvidenceSupport.writeJson(
                    "x05-e/p1-projection-conflict.json",
                    Map.of(
                            "pending", pending,
                            "terminal", terminal,
                            "confirmation", bridge.confirmation(taskId).orElseThrow(),
                            "diagnostics", bridge.projectionDiagnostics(taskId),
                            "delivery", delivery,
                            "reconciliation", reconciliation));
        }
    }

    @Test
    void cf06CancelAfterVerifiedBeforeConfirmPersistenceWinsAndNeverFreezesInput()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf06");
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        RecordedWait wait = new RecordedWait("answer-cf06");
        BarrierVerifier verifier = new BarrierVerifier();
        AuditRecorder audit = new AuditRecorder();
        String taskId = "cf06";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        store,
                        wait.observer(),
                        verifier,
                        audit)) {
            try {
                submit(bridge, taskId, "answer-cf06", TaskToolSurface.ASK_THRESHOLD, null);
                DurableTurn turn = bridge.turn(taskId);
                Interaction pending =
                        awaitPending(bridge, turn, taskId, "cf06 pending interaction");
                CommandReceipt answer = bridge.answer(taskId, "answer-cf06", 2);
                assertEquals("accepted", answer.status());
                M21TestSupport.await(verifier.verified, "six-element verification");
                M21TestSupport.await(wait.entered, "check_batch entered bounded wait");
                assertNull(bridge.confirmation(taskId).orElseThrow().reviewInput());

                CommandReceipt cancellation =
                        bridge.cancel(taskId, "cancel-cf06");
                assertEquals("accepted", cancellation.status());
                TurnView terminal =
                        turn.await(TURN_TIMEOUT)
                                .toCompletableFuture()
                                .get(30, TimeUnit.SECONDS);
                assertEquals(TurnStatus.CANCELLED, terminal.status());
                M21TestSupport.awaitCondition(
                        () ->
                                bridge.confirmation(taskId)
                                                .map(
                                                        InteractionConfirmationSnapshot
                                                                ::state)
                                                .orElse(null)
                                        == InteractionConfirmationState.CLOSED,
                        "CLOSED before verified projection commit");

                verifier.release();
                boolean projectionReleased =
                        verifier.released.await(10, TimeUnit.SECONDS);
                assertTrue(
                        projectionReleased,
                        () ->
                                "verified="
                                        + verifier.verified.getCount()
                                        + " release="
                                        + verifier.releaseRequested.get()
                                        + " released="
                                        + verifier.released.getCount()
                                        + " stage="
                                        + verifier.stage
                                        + " stack="
                                        + verifier.waitingStack());
                bridge.reconcileNow(taskId);

                InteractionConfirmationSnapshot closed =
                        bridge.confirmation(taskId).orElseThrow();
                assertEquals(InteractionConfirmationState.CLOSED, closed.state());
                assertNull(closed.reviewInput());
                assertNull(closed.verifiedAnswer());
                MinimalDeliveryOutcome delivery =
                        bridge.coordinateDelivery(taskId);
                assertFalse(delivery.delivered());
                assertTrue(bridge.deliveries().recorded(taskId).isEmpty());
                Map<String, Object> reconciliation =
                        reconciliation(audit, bridge, taskId);
                assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
                assertCounts(reconciliation, "check_batch", 1, 0, 0, 1);

                Map<String, Object> evidence = new LinkedHashMap<>();
                evidence.put("taskId", taskId);
                evidence.put("pending", pending);
                evidence.put("answerReceipt", answer);
                evidence.put("cancellationReceipt", cancellation);
                evidence.put("terminal", terminal);
                evidence.put("confirmation", closed);
                evidence.put("delivery", delivery);
                evidence.put("reconciliation", reconciliation);
                evidence.put("audit", audit.serializable());
                evidence.put("timeline", timeline.events());
                EvidenceSupport.writeJson(
                        "x05-e/cf06-cancel-before-confirm.json", evidence);
            } finally {
                verifier.release();
                store.resume();
            }
        }
    }

    @Test
    void x05E4LateConfirmationAfterCancellationNeverResurrectsTerminalTask()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-e4");
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        RecordedWait wait = new RecordedWait("answer-e4");
        AuditRecorder audit = new AuditRecorder();
        store.failConfirm();
        RecordingModel model = RecordingModel.thresholdRequired();
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        String taskId = "x05e4-task";

        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        model,
                        BatchDataset.b01V1(),
                        store,
                        wait.observer(),
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            submit(bridge, taskId, "answer-e4", TaskToolSurface.ASK_THRESHOLD, null);
            DurableTurn turn = bridge.turn(taskId);
            Interaction pending =
                    awaitPending(bridge, turn, taskId, "x05e4-await-pending");
            CommandReceipt answer = bridge.answer(taskId, "answer-e4", 2);
            assertEquals("accepted", answer.status());
            M21TestSupport.await(wait.entered, "check_batch waiting before cancellation");

            CommandReceipt cancellation =
                    bridge.cancel(taskId, "cancel-e4");
            assertEquals("accepted", cancellation.status());
            TurnView terminal =
                    turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(TurnStatus.CANCELLED, terminal.status());
            bridge.reconcileNow(taskId);
            assertEquals(
                    InteractionConfirmationState.CLOSED,
                    bridge.confirmation(taskId).orElseThrow().state());

            store.resume();
            bridge.reconcileNow(taskId);
            InteractionConfirmationSnapshot closed =
                    bridge.confirmation(taskId).orElseThrow();
            assertEquals(InteractionConfirmationState.CLOSED, closed.state());
            assertNull(closed.reviewInput());
            MinimalDeliveryOutcome delivery =
                    bridge.coordinateDelivery(taskId);
            assertFalse(delivery.delivered());
            assertTrue(bridge.deliveries().recorded(taskId).isEmpty());
            Map<String, Object> reconciliation =
                    reconciliation(audit, bridge, taskId);
            assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
            assertCounts(reconciliation, "check_batch", 1, 0, 0, 1);

            archive(
                    "x05-e/e4-cancel-terminal.json",
                    bridge,
                    taskId,
                    pending,
                    answer,
                    closed,
                    delivery,
                    model,
                    reconciliation,
                    audit,
                    timeline.events());
        }
    }

    @Test
    void cf07ACancelBeforeConfirmCommitAfterLastStatusCheckBlocksExecutionPermission()
            throws Exception {
        runCf07(
                "CF07-A",
                "workspace-cf07-a",
                "cf07-a-task",
                ConfirmationLifecycleObserver.CommitPoint.BEFORE_CONFIRM_COMMIT,
                "x05-e/cf07-a-cancel-before-confirm-commit.json");
    }

    @Test
    void cf07BCancelAfterConfirmCommitBeforeGateReleaseKeepsFactButBlocksPermission()
            throws Exception {
        runCf07(
                "CF07-B",
                "workspace-cf07-b",
                "cf07-b-task",
                ConfirmationLifecycleObserver.CommitPoint.AFTER_CONFIRM_COMMIT,
                "x05-e/cf07-b-cancel-after-confirm-commit.json");
    }

    @Test
    void cf07CCancelDuringRuleEvaluationBlocksDeliveryAndTurnStaysCancelled()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-c");
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        RecordedWait wait = new RecordedWait("answer-cf07-c");
        AuditRecorder audit = new AuditRecorder();
        String taskId = "cf07-c-task";
        CountDownLatch ruleEntered = new CountDownLatch(1);
        CountDownLatch ruleRelease = new CountDownLatch(1);
        AtomicReference<String> evaluationStack = new AtomicReference<>();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        store,
                        wait.observer(),
                        new ConfirmationCredentialVerifier(),
                        event -> {
                            audit.record(event);
                            if (event.phase()
                                            == ReviewExecutionAudit.Phase.RULE_EVALUATION_STARTED
                                    && "check_batch".equals(event.toolName())) {
                                evaluationStack.set(
                                        java.util.Arrays.stream(Thread.currentThread().getStackTrace())
                                                .limit(12)
                                                .map(StackTraceElement::toString)
                                                .reduce((left, right) -> left + " <- " + right)
                                                .orElse(""));
                                timeline.record("cf07c.rule-evaluation-started.enter");
                                ruleEntered.countDown();
                                M21TestSupport.await(ruleRelease, "CF07-C rule evaluation release");
                                timeline.record("cf07c.rule-evaluation-started.release-observed");
                            }
                        })) {
            try {
                submit(bridge, taskId, "answer-cf07-c", TaskToolSurface.ASK_THRESHOLD, null);
                DurableTurn turn = bridge.turn(taskId);
                Interaction pending =
                        awaitPending(bridge, turn, taskId, "cf07-c pending interaction");
                CommandReceipt answer = bridge.answer(taskId, "answer-cf07-c", 2);
                assertEquals("accepted", answer.status());
                M21TestSupport.await(
                        ruleEntered, "CF07-C check_batch rule evaluation started");

                CommandReceipt cancellation = bridge.cancel(taskId, "cancel-cf07-c");
                assertEquals("accepted", cancellation.status());
                assertFalse(bridge.hasExecutionPermission(taskId));
                M21TestSupport.awaitCondition(
                        () ->
                                bridge.deliveries()
                                        .coordinate(taskId, turn.turnId(), true, true)
                                        .delivered()
                                        == false,
                        "cancel fence observed during in-flight rule evaluation");
                MinimalDeliveryOutcome duringCancelDelivery =
                        bridge.coordinateDelivery(taskId);
                assertFalse(duringCancelDelivery.delivered());

                timeline.record("cf07c.barrier.release");
                ruleRelease.countDown();
                TurnView terminal =
                        turn.await(TURN_TIMEOUT)
                                .toCompletableFuture()
                                .get(30, TimeUnit.SECONDS);
                assertEquals(TurnStatus.CANCELLED, terminal.status());

                InteractionConfirmationSnapshot confirmation =
                        bridge.confirmation(taskId).orElseThrow();
                assertEquals(
                        InteractionConfirmationState.CONFIRMED, confirmation.state());
                MinimalDeliveryOutcome delivery = bridge.coordinateDelivery(taskId);
                assertFalse(delivery.delivered());
                assertTrue(delivery.reason().contains("取消栅栏"));
                MinimalDeliveryOutcome directCoordinatorCheck =
                        bridge.deliveries().coordinate(taskId, turn.turnId(), true, false);
                assertFalse(directCoordinatorCheck.delivered());
                assertTrue(bridge.deliveries().recorded(taskId).isEmpty());
                Map<String, Object> reconciliation = reconciliation(audit, bridge, taskId);
                assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
                assertCounts(reconciliation, "check_batch", 1, 1, 1, 1);

                Map<String, Object> evidence = new LinkedHashMap<>();
                evidence.put("window", "CF07-C");
                evidence.put("injectionPoint", "ReviewRule.evaluate started callback (first record)");
                evidence.put("taskId", taskId);
                evidence.put("evaluationThreadStackAtCancel", evaluationStack.get());
                evidence.put("pending", pending);
                evidence.put("answerReceipt", answer);
                evidence.put("cancellationReceipt", cancellation);
                evidence.put("terminal", terminal);
                evidence.put("confirmation", confirmation);
                evidence.put("duringCancelDelivery", duringCancelDelivery);
                evidence.put("deliveryAfterRuleCompletion", delivery);
                evidence.put("directCoordinatorCheckAfterCancel", directCoordinatorCheck);
                evidence.put("reconciliation", reconciliation);
                evidence.put("audit", audit.serializable());
                evidence.put("timeline", timeline.events());
                EvidenceSupport.writeJson(
                        "x05-e/cf07-c-cancel-during-rule-evaluation.json", evidence);
            } finally {
                ruleRelease.countDown();
            }
        }
    }

    @Test
    void cf07D1InteractiveThresholdCancelDuringLookupBlocksRuleClaim() throws Exception {
        runCancelDuringLookup("CF07-D1", "workspace-cf07-d1", false);
    }

    @Test
    void cf07D2ExplicitThresholdCancelDuringLookupBlocksRuleClaim() throws Exception {
        runCancelDuringLookup("CF07-D2", "workspace-cf07-d2", true);
    }

    private void runCancelDuringLookup(String label, String workspace, boolean explicit)
            throws Exception {
        Path root = M21TestSupport.caseRoot(workspace);
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        AuditRecorder audit = new AuditRecorder();
        String taskId = label.toLowerCase().replace('-', '-') + "-task";
        CountDownLatch checkLookupEntered = new CountDownLatch(1);
        CountDownLatch lookupRelease = new CountDownLatch(1);
        AtomicInteger lookups = new AtomicInteger();
        ReviewDataSource controlledLookup =
                (batchId, version) -> {
                    if (lookups.getAndIncrement() == 1) {
                        timeline.record(label + ".lookup.blocked");
                        checkLookupEntered.countDown();
                        boolean interrupted = false;
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                        while (lookupRelease.getCount() > 0 && System.nanoTime() < deadline) {
                            try {
                                lookupRelease.await(5, TimeUnit.MILLISECONDS);
                            } catch (InterruptedException ignored) {
                                interrupted = true;
                            }
                        }
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        timeline.record(label + ".lookup.released");
                    }
                    return BatchDataset.b01V1().lookup(batchId, version);
                };
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        explicit ? RecordingModel.fixture() : RecordingModel.thresholdRequired(),
                        controlledLookup,
                        new local.agentpannel.task.JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            try {
                if (explicit) {
                    submit(bridge, taskId, "answer-" + taskId, TaskToolSurface.REVIEW_ONLY, 2);
                } else {
                    submit(bridge, taskId, "answer-" + taskId, TaskToolSurface.ASK_THRESHOLD, null);
                    DurableTurn turn0 = bridge.turn(taskId);
                    awaitPending(bridge, turn0, taskId, label + " pending");
                    assertEquals("accepted", bridge.answer(taskId, "answer-" + taskId, 2).status());
                }
                M21TestSupport.await(checkLookupEntered, label + " check_batch lookup entered");
                assertEquals(
                        0L,
                        audit.count("check_batch", ReviewExecutionAudit.Phase.RULE_EVALUATED));
                CommandReceipt cancellation = bridge.cancel(taskId, "cancel-" + taskId);
                assertEquals("accepted", cancellation.status());
                assertFalse(bridge.hasExecutionPermission(taskId));
                lookupRelease.countDown();

                DurableTurn turn = bridge.turn(taskId);
                TurnView terminal =
                        turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
                assertEquals(TurnStatus.CANCELLED, terminal.status());
                assertEquals(
                        0L,
                        audit.count(
                                "check_batch",
                                ReviewExecutionAudit.Phase.RULE_EXECUTION_CLAIMED));
                assertEquals(
                        0L,
                        audit.count(
                                "check_batch",
                                ReviewExecutionAudit.Phase.RULE_EVALUATION_STARTED));
                assertEquals(
                        0L,
                        audit.count("check_batch", ReviewExecutionAudit.Phase.RULE_EVALUATED));
                assertEquals(
                        0L,
                        audit.count("check_batch", ReviewExecutionAudit.Phase.SUCCESS_COMMITTED));
                Map<String, Object> reconciliation = reconciliation(audit, bridge, taskId);
                assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
                assertCounts(reconciliation, "check_batch", 1, 0, 0, 1);
                MinimalDeliveryOutcome delivery = bridge.coordinateDelivery(taskId);
                assertFalse(delivery.delivered());
                assertFalse(
                        bridge.deliveries()
                                .coordinate(taskId, turn.turnId(), true, false)
                                .delivered());
                assertTrue(bridge.deliveries().recorded(taskId).isEmpty());

                Map<String, Object> evidence = new LinkedHashMap<>();
                evidence.put("window", label);
                evidence.put("explicitThreshold", explicit);
                evidence.put("taskId", taskId);
                evidence.put("cancellationReceipt", cancellation);
                evidence.put("cancelState", bridge.cancellation(taskId).orElse(null));
                evidence.put("executionPermission", bridge.hasExecutionPermission(taskId));
                evidence.put("terminal", terminal);
                evidence.put("delivery", delivery);
                evidence.put("reconciliation", reconciliation);
                evidence.put("ledger", bridge.evidenceLedger().evidence(taskId));
                evidence.put("audit", audit.serializable());
                evidence.put("timeline", timeline.events());
                EvidenceSupport.writeJson(
                        "x05-e/"
                                + (explicit ? "cf07-d2-explicit-cancel-during-lookup.json"
                                        : "cf07-d1-interactive-cancel-during-lookup.json"),
                        evidence);
            } finally {
                lookupRelease.countDown();
            }
        }
    }

    @Test
    void cf07EReopenWithPersistedCancelIntentOrCancellingBlocksBeforeRuntimeStart()
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-e");
        String taskId = "cf07-e-task";
        AuditRecorder audit = new AuditRecorder();
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        InteractionConfirmationSnapshot confirmedBeforeClose;
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new local.agentpannel.task.JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            submit(bridge, taskId, "answer-cf07-e", TaskToolSurface.ASK_THRESHOLD, null);
            DurableTurn turn = bridge.turn(taskId);
            awaitPending(bridge, turn, taskId, "CF07-E pending");
            bridge.answer(taskId, "answer-cf07-e", 2);
            M21TestSupport.awaitCondition(
                    () ->
                            bridge.confirmation(taskId)
                                    .map(s -> s.state() == InteractionConfirmationState.CONFIRMED)
                                    .orElse(false),
                    "CF07-E initial confirmed projection");
            confirmedBeforeClose = bridge.confirmation(taskId).orElseThrow();
            assertEquals(InteractionConfirmationState.CONFIRMED, confirmedBeforeClose.state());
            MinimalDeliveryOutcome delivered =
                    bridge.deliveries().whenDelivered(taskId).get(30, TimeUnit.SECONDS);
            assertTrue(delivered.delivered());
        }

        JsonTaskCancelStore directCancelStore =
                new JsonTaskCancelStore(config.confirmationStoreDirectory());
        directCancelStore.save(
                taskId, TaskCancelStatus.CANCEL_RECONCILING, "cancel-lost-receipt-e");
        AgentScopeBridgeConfig manualStart =
                new AgentScopeBridgeConfig(
                        config.localBackendDirectory(),
                        config.agentWorkspace(),
                        config.confirmationStoreDirectory(),
                        Duration.ofSeconds(5),
                        2,
                        2,
                        false);
        try (AgentScopeBridge reopened =
                AgentScopeBridge.open(
                        manualStart,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1())) {
            assertFalse(reopened.hasExecutionPermission(taskId));
            InteractionConfirmationSnapshot historical =
                    reopened.confirmation(taskId).orElseThrow();
            assertEquals(InteractionConfirmationState.CONFIRMED, historical.state());
            assertNotNull(historical.reviewInput());
            MinimalDeliveryOutcome rejected = reopened.coordinateDelivery(taskId);
            assertFalse(rejected.delivered());
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("injection", "CANCEL_RECONCILING persisted before reopen with autoStart=false");
            evidence.put("archivedAt", Instant.now().toString());
            evidence.put("thread", Thread.currentThread().getName());
            evidence.put("executionPermissionBeforeRuntimeStart", reopened.hasExecutionPermission(taskId));
            evidence.put("historicalConfirmation", historical);
            evidence.put("cancelState", reopened.cancellation(taskId).orElse(null));
            evidence.put("delivery", rejected);
            evidence.put("ledger", reopened.evidenceLedger().evidence(taskId));
            evidence.put("audit", audit.serializable());
            EvidenceSupport.writeJson("x05-e/cf07-e-reopen-reconciling-fence.json", evidence);
        }

        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new local.agentpannel.task.JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP)) {
            assertFalse(bridge.hasExecutionPermission(taskId));
        }

        Path secondRoot = M21TestSupport.caseRoot("workspace-cf07-e-cancelling");
        String secondTask = "cf07-e-cancelling-task";
        WindowBarrier afterConfirmBarrier =
                new WindowBarrier(ConfirmationLifecycleObserver.CommitPoint.AFTER_CONFIRM_COMMIT);
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(secondRoot, Duration.ofSeconds(5), false),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new local.agentpannel.task.JsonConfirmationSnapshotStore(
                                secondRoot.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP,
                        afterConfirmBarrier)) {
            // Start explicitly so submit can reach pending interaction, then cancel at framework level.
            bridge.start();
            bridge.submit(
                    M21TestSupport.spec(
                            secondTask,
                            PROMPT,
                            TaskToolSurface.ASK_THRESHOLD,
                            null));
            DurableTurn turn = bridge.turn(secondTask);
            awaitPending(bridge, turn, secondTask, "CF07-E cancelling pending");
            bridge.answer(secondTask, "answer-" + secondTask, 2);
            M21TestSupport.awaitCondition(
                    () ->
                            bridge.confirmation(secondTask)
                                    .map(s -> s.state() == InteractionConfirmationState.CONFIRMED)
                                    .orElse(false),
                    "CF07-E cancelling task confirmed");
            M21TestSupport.await(
                    afterConfirmBarrier.entered,
                    "CF07-E AFTER_CONFIRM_COMMIT barrier before gate release");
            try {
                CommandReceipt directCancelReceipt =
                        bridge.turn(secondTask).cancel("framework-direct-cancel-e");
                assertEquals("accepted", directCancelReceipt.status());
            } finally {
                afterConfirmBarrier.release();
            }
            M21TestSupport.awaitCondition(
                    () ->
                            bridge.turn(secondTask).status().cancellationRequested()
                                    || bridge.turn(secondTask).status().status()
                                            == TurnStatus.CANCELLED,
                    "CF07-E framework persisted cancellation intent");
            assertTrue(
                    bridge.turn(secondTask).status().cancellationRequested()
                            || bridge.turn(secondTask).status().status() == TurnStatus.CANCELLED,
                    "framework must have accepted cancellation on non-terminal Turn");
        } finally {
            afterConfirmBarrier.release();
        }
        AgentScopeBridgeConfig secondManual =
                M21TestSupport.config(secondRoot, Duration.ofSeconds(5), false);
        AuditRecorder secondAudit = new AuditRecorder();
        try (AgentScopeBridge reopened =
                AgentScopeBridge.open(
                        secondManual,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new local.agentpannel.task.JsonConfirmationSnapshotStore(
                                secondRoot.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        secondAudit)) {
            assertFalse(reopened.hasExecutionPermission(secondTask));
            reopened.reconcileNow(secondTask);
            assertFalse(
                    reopened.deliveries()
                            .coordinate(
                                    secondTask,
                                    reopened.turn(secondTask).turnId(),
                                    true,
                                    false)
                            .delivered());
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("archivedAt", Instant.now().toString());
            evidence.put("thread", Thread.currentThread().getName());
            evidence.put("frameworkStatusAfterReconcile", reopened.turn(secondTask).status());
            evidence.put("executionPermission", reopened.hasExecutionPermission(secondTask));
            evidence.put("historicalConfirmation", reopened.confirmation(secondTask).orElse(null));
            evidence.put("cancelState", reopened.cancellation(secondTask).orElse(null));
            evidence.put("ledger", reopened.evidenceLedger().evidence(secondTask));
            evidence.put("audit", secondAudit.serializable());
            EvidenceSupport.writeJson(
                    "x05-e/cf07-e-reopen-framework-cancelling.json", evidence);
        }
    }

    @Test
    void cf07FInvalidOrRejectedCancelDoesNotFreezeHealthyTask() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-f");
        String taskId = "cf07-f-task";
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        List<Map<String, Object>> invalidAttempts = new ArrayList<>();
        AuditRecorder audit = new AuditRecorder();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new local.agentpannel.task.JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            FormalTaskSpec spec =
                    M21TestSupport.spec(
                            taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null);
            bridge.submit(spec);
            for (String badRequestId : new String[] {null, "", "   "}) {
                boolean thrown = false;
                try {
                    bridge.cancel(taskId, badRequestId);
                } catch (IllegalArgumentException | local.agentpannel.task.ConfirmationStateException expected) {
                    thrown = true;
                }
                assertTrue(thrown, "blank requestId must be rejected");
                assertTrue(bridge.hasExecutionPermission(taskId));
                invalidAttempts.add(Map.of("requestId", String.valueOf(badRequestId), "rejected", true, "executionPermitted", true));
            }
            boolean unknownTaskThrew = false;
            try {
                bridge.cancel("missing-task-id", "cancel-missing");
            } catch (local.agentpannel.task.ConfirmationStateException expected) {
                unknownTaskThrew = true;
            }
            assertTrue(unknownTaskThrew);
            assertTrue(bridge.cancellation(taskId).isEmpty());

            boolean conflictRejected = false;
            try {
                bridge.cancel(taskId, spec.initialRequestId());
            } catch (RuntimeException expected) {
                conflictRejected = true;
            }
            assertTrue(conflictRejected, "reused submit requestId must be rejected by framework");
            assertTrue(bridge.hasExecutionPermission(taskId));
            assertEquals(TaskCancelStatus.NONE, bridge.cancellation(taskId).orElseThrow().status());
            assertFalse(bridge.turn(taskId).status().cancellationRequested());
            assertTrue(bridge.turn(taskId).status().status() != TurnStatus.CANCELLED);

            awaitPending(bridge, bridge.turn(taskId), taskId, "CF07-F pending");
            bridge.answer(taskId, "answer-" + taskId, 2);
            MinimalDeliveryOutcome delivered =
                    bridge.deliveries().whenDelivered(taskId).get(30, TimeUnit.SECONDS);
            assertTrue(delivered.delivered(), delivered.reason());
            assertEquals(2, delivered.record().anomalies().size());
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("archivedAt", Instant.now().toString());
            evidence.put("thread", Thread.currentThread().getName());
            evidence.put("invalidAttempts", invalidAttempts);
            evidence.put("unknownTaskRejected", unknownTaskThrew);
            evidence.put("frameworkConflictRejected", conflictRejected);
            evidence.put("executionPermissionAfterRejections", bridge.hasExecutionPermission(taskId));
            evidence.put("cancelStateAfterRejection", bridge.cancellation(taskId).orElse(null));
            evidence.put("delivery", delivered);
            evidence.put("ledger", bridge.evidenceLedger().evidence(taskId));
            evidence.put("audit", audit.serializable());
            EvidenceSupport.writeJson("x05-e/cf07-f-rejected-cancel-keeps-permission.json", evidence);
        }
    }

    @Test
    void cf07GConcurrentCancelIsolationBetweenTwoTasks() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-g");
        String taskA = "cf07-g-task-a";
        String taskB = "cf07-g-task-b";
        BatchLookup b01 = BatchDataset.b01V1().lookup("B01", "v1");
        BatchLookup b02 =
                new BatchLookup(
                        "B02",
                        "v1",
                        b01.totalCount(),
                        b01.records(),
                        true,
                        List.of());
        ReviewDataSource baseData = new BatchDataset(List.of(b01, b02));
        CountDownLatch aInLookup = new CountDownLatch(1);
        CountDownLatch bInLookup = new CountDownLatch(1);
        CountDownLatch releaseBoth = new CountDownLatch(1);
        Map<String, AtomicInteger> lookups = new ConcurrentHashMap<>();
        ReviewDataSource perTaskLookup =
                new ReviewDataSource() {
                    @Override
                    public BatchLookup lookup(String batchId, String dataVersion) {
                        String currentBatch = batchId;
                        AtomicInteger count =
                                lookups.computeIfAbsent(currentBatch, k -> new AtomicInteger());
                        if (count.getAndIncrement() == 1) {
                            if ("B01".equals(currentBatch)) {
                                aInLookup.countDown();
                            } else {
                                bInLookup.countDown();
                            }
                            boolean interrupted = false;
                            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                            while (releaseBoth.getCount() > 0 && System.nanoTime() < deadline) {
                                try {
                                    releaseBoth.await(5, TimeUnit.MILLISECONDS);
                                } catch (InterruptedException ignored) {
                                    interrupted = true;
                                }
                            }
                            if (interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return baseData.lookup(batchId, dataVersion);
                    }
                };
        AuditRecorder audit = new AuditRecorder();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.fixture(),
                        perTaskLookup,
                        new local.agentpannel.task.JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            bridge.submit(
                    M21TestSupport.spec(
                            taskA, PROMPT + " B01", TaskToolSurface.REVIEW_ONLY, 2));
            bridge.submit(
                    new local.agentpannel.runtime.agentscope.FormalTaskSpec(
                            taskB,
                            new SessionKey("p1-m2-1", taskB + "-session"),
                            taskB + "-submit",
                            "核对 B02，生成异常清单",
                            "input-" + taskB + "-r1",
                            local.agentpannel.runtime.agentscope.AgentDefinition.DEFINITION_VERSION,
                            "B02",
                            "v1",
                            TaskToolSurface.REVIEW_ONLY,
                            2));
            M21TestSupport.await(aInLookup, "CF07-G task A check lookup");
            M21TestSupport.await(bInLookup, "CF07-G task B check lookup");

            assertEquals("accepted", bridge.cancel(taskA, "cancel-cf07-g-a").status());
            assertFalse(bridge.hasExecutionPermission(taskA));
            assertTrue(bridge.hasExecutionPermission(taskB));
            releaseBoth.countDown();

            MinimalDeliveryOutcome outcomeB =
                    bridge.deliveries().whenDelivered(taskB).get(30, TimeUnit.SECONDS);
            assertTrue(outcomeB.delivered(), outcomeB.reason());
            TurnView terminalA =
                    bridge.turn(taskA)
                            .await(TURN_TIMEOUT)
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS);
            assertEquals(TurnStatus.CANCELLED, terminalA.status());
            assertFalse(bridge.hasExecutionPermission(taskA));
            assertFalse(bridge.coordinateDelivery(taskA).delivered());
            assertTrue(bridge.deliveries().recorded(taskA).isEmpty());
            assertEquals(
                    0L,
                    bridge.evidenceLedger().evidence(taskA).stream()
                            .filter(
                                    item ->
                                            "check_batch".equals(item.name())
                                                    && item.state()
                                                            == ReviewDeliveryValidator.ToolState.SUCCESS)
                            .count());
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("archivedAt", Instant.now().toString());
            evidence.put("thread", Thread.currentThread().getName());
            evidence.put("taskA", taskA);
            evidence.put("taskB", taskB);
            evidence.put("taskAExecutionPermitted", bridge.hasExecutionPermission(taskA));
            evidence.put("taskBExecutionPermitted", bridge.hasExecutionPermission(taskB));
            evidence.put("taskATerminal", terminalA);
            evidence.put("taskBTerminal", bridge.turn(taskB).status());
            evidence.put("taskBDelivery", outcomeB);
            evidence.put("taskADelivery", bridge.coordinateDelivery(taskA));
            evidence.put("taskALedger", bridge.evidenceLedger().evidence(taskA));
            evidence.put("taskBLedger", bridge.evidenceLedger().evidence(taskB));
            evidence.put("audit", audit.serializable());
            EvidenceSupport.writeJson("x05-e/cf07-g-two-task-cancel-isolation.json", evidence);
        } finally {
            releaseBoth.countDown();
        }
    }

    private static void runCf07(
            String label,
            String workspace,
            String taskId,
            ConfirmationLifecycleObserver.CommitPoint point,
            String evidencePath)
            throws Exception {
        Path root = M21TestSupport.caseRoot(workspace);
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        RecordedWait wait = new RecordedWait("answer-" + taskId);
        WindowBarrier barrier = new WindowBarrier(point);
        AuditRecorder audit = new AuditRecorder();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), true),
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        store,
                        wait.observer(),
                        new ConfirmationCredentialVerifier(),
                        audit,
                        barrier)) {
            try {
                submit(bridge, taskId, "answer-" + taskId, TaskToolSurface.ASK_THRESHOLD, null);
                DurableTurn turn = bridge.turn(taskId);
                Interaction pending =
                        awaitPending(bridge, turn, taskId, label + " pending interaction");
                CommandReceipt answer = bridge.answer(taskId, "answer-" + taskId, 2);
                assertEquals("accepted", answer.status());
                M21TestSupport.await(barrier.entered, label + " lifecycle point entered");
                M21TestSupport.await(wait.entered, label + " check_batch waiting on gate");

                InteractionConfirmationSnapshot beforeCancel =
                        bridge.confirmation(taskId).orElseThrow();
                if (point == ConfirmationLifecycleObserver.CommitPoint.BEFORE_CONFIRM_COMMIT) {
                    assertEquals(
                            InteractionConfirmationState.ACCEPTED, beforeCancel.state());
                    assertNull(beforeCancel.reviewInput());
                } else {
                    assertEquals(
                            InteractionConfirmationState.CONFIRMED, beforeCancel.state());
                    assertNotNull(beforeCancel.reviewInput());
                }

                CommandReceipt cancellation = bridge.cancel(taskId, "cancel-" + taskId);
                assertEquals("accepted", cancellation.status());
                assertFalse(
                        isGateExecutionPermitted(bridge, taskId),
                        label + ": cancel fence must block execution permission immediately");
                assertEquals(
                        0,
                        audit.count("check_batch", ReviewExecutionAudit.Phase.RULE_EVALUATED),
                        label + ": no rule evaluation while barrier holds commit");

                MinimalDeliveryOutcome duringHold = bridge.coordinateDelivery(taskId);
                assertFalse(duringHold.delivered());
                barrier.release();
                M21TestSupport.await(barrier.released, label + " lifecycle point released");
                Thread.sleep(200);

                TurnView terminal =
                        turn.await(TURN_TIMEOUT)
                                .toCompletableFuture()
                                .get(30, TimeUnit.SECONDS);
                assertEquals(TurnStatus.CANCELLED, terminal.status());
                M21TestSupport.awaitCondition(
                        () -> !isGateExecutionPermitted(bridge, taskId),
                        label + ": cancel fence remains set");

                InteractionConfirmationSnapshot after =
                        bridge.confirmation(taskId).orElseThrow();
                MinimalDeliveryOutcome delivery = bridge.coordinateDelivery(taskId);
                assertFalse(delivery.delivered());
                assertTrue(bridge.deliveries().recorded(taskId).isEmpty());
                assertEquals(
                        0,
                        audit.count("check_batch", ReviewExecutionAudit.Phase.RULE_EVALUATED),
                        label + ": cancel fence must prevent rule evaluation after release");
                assertFalse(
                        bridge.evidenceLedger().evidence(taskId).stream()
                                .anyMatch(
                                        item ->
                                                "check_batch".equals(item.name())
                                                        && item.state()
                                                                == ReviewDeliveryValidator.ToolState
                                                                        .SUCCESS));
                assertEquals(
                        0L,
                        bridge.evidenceLedger().evidence(taskId).stream()
                                .filter(
                                        item ->
                                                "check_batch".equals(item.name())
                                                        && item.state()
                                                                == ReviewDeliveryValidator.ToolState
                                                                        .SUCCESS)
                                .count(),
                        label + ": no successful check_batch evidence permitted after cancel");

                Map<String, Object> reconciliation = reconciliation(audit, bridge, taskId);
                assertCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
                assertEquals(
                        0L,
                        ((Number)
                                        ((Map<?, ?>)
                                                        reconciliation.get("check_batch"))
                                                .get("ledgerSuccess"))
                                .longValue());
                if (point == ConfirmationLifecycleObserver.CommitPoint.BEFORE_CONFIRM_COMMIT) {
                    assertEquals(
                            InteractionConfirmationState.CLOSED, after.state());
                    assertNull(after.reviewInput());
                    assertNull(after.verifiedAnswer());
                    assertFalse(after.state() == InteractionConfirmationState.CONFIRMED);
                } else {
                    assertTrue(
                            after.state() == InteractionConfirmationState.CONFIRMED,
                            label + ": historical confirmed fact must remain auditable");
                    assertNotNull(after.reviewInput());
                    assertNotNull(after.verifiedAnswer());
                }

                Map<String, Object> evidence = new LinkedHashMap<>();
                evidence.put("window", label);
                evidence.put("commitPoint", point.name());
                evidence.put("taskId", taskId);
                evidence.put("pending", pending);
                evidence.put("answerReceipt", answer);
                evidence.put("confirmationBeforeCancel", beforeCancel);
                evidence.put("cancellationReceipt", cancellation);
                evidence.put("executionPermissionDuringHold", false);
                evidence.put("deliveryDuringHold", duringHold);
                evidence.put("barrierReleased", true);
                evidence.put("terminal", terminal);
                evidence.put("confirmationAfterRelease", after);
                evidence.put("executionPermissionAfterRelease", false);
                evidence.put("deliveryAfterRelease", delivery);
                evidence.put("reconciliation", reconciliation);
                evidence.put("audit", audit.serializable());
                evidence.put("timeline", timeline.events());
                EvidenceSupport.writeJson(evidencePath, evidence);
            } finally {
                barrier.release();
            }
        }
    }

    private static boolean isGateExecutionPermitted(AgentScopeBridge bridge, String taskId) {
        return bridge.hasExecutionPermission(taskId);
    }

    private static final class WindowBarrier implements ConfirmationLifecycleObserver {
        private final CommitPoint point;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final java.util.concurrent.atomic.AtomicBoolean armed =
                new java.util.concurrent.atomic.AtomicBoolean(true);
        private final CountDownLatch releaseLatch = new CountDownLatch(1);

        private WindowBarrier(CommitPoint point) {
            this.point = point;
        }

        @Override
        public void at(CommitPoint current, String taskId) {
            if (current != point || !armed.compareAndSet(true, false)) {
                return;
            }
            entered.countDown();
            M21TestSupport.await(releaseLatch, "lifecycle window release");
            released.countDown();
        }

        private void release() {
            releaseLatch.countDown();
        }
    }
    private static AgentScopeBridge.TaskHandle submit(
            AgentScopeBridge bridge,
            String taskId,
            String answerRequestId,
            TaskToolSurface surface,
            Integer explicitThreshold) {
        FormalTaskSpec spec =
                M21TestSupport.spec(taskId, PROMPT, surface, explicitThreshold);
        return bridge.submit(spec);
    }

    private static Interaction awaitPending(
            AgentScopeBridge bridge,
            DurableTurn turn,
            String taskId,
            String description) {
        M21TestSupport.awaitPendingInteraction(turn, description);
        List<Interaction> pending = turn.pendingInteractions();
        assertEquals(1, pending.size(), "expected one original pending interaction");
        Interaction interaction = pending.get(0);
        assertEquals("main", interaction.threadId());
        assertEquals(turn.turnId(), interaction.turnId());
        assertEquals(turn.turnId(), bridge.turn(taskId).turnId());
        return interaction;
    }

    private static void archive(
            String path,
            AgentScopeBridge bridge,
            String taskId,
            Interaction pending,
            CommandReceipt receipt,
            InteractionConfirmationSnapshot snapshot,
            MinimalDeliveryOutcome outcome,
            RecordingModel model,
            Map<String, Object> reconciliation,
            AuditRecorder audit,
            List<M21TestSupport.Timeline.Event> timeline)
            throws Exception {
        DurableTurn turn = bridge.turn(taskId);
        turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
        EventPage events = turn.listEvents(null, 1000);
        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("taskId", taskId);
        evidence.put("sessionKey", turn.sessionKey());
        evidence.put("turnId", turn.turnId());
        evidence.put("interaction", pending);
        evidence.put("commandReceipt", receipt);
        evidence.put("turnStatus", turn.status());
        evidence.put("runs", turn.listRuns(null, 100).items());
        evidence.put("events", events.events());
        evidence.put("history", bridge.session(taskId).history(null, 1000).items());
        evidence.put("confirmation", snapshot);
        evidence.put("delivery", outcome);
        evidence.put(
                "ledgerEvidence",
                new ArrayList<>(bridge.evidenceLedger().evidence(taskId)));
        evidence.put("projectionDiagnostics", bridge.projectionDiagnostics(taskId));
        evidence.put("reconciliation", reconciliation);
        evidence.put("audit", audit.serializable());
        evidence.put("timeline", timeline);
        evidence.put("modelInvocations", model.invocations().size());
        EvidenceSupport.writeJson(path, evidence);
    }

    private static Map<String, Object> reconciliation(
            AuditRecorder audit, AgentScopeBridge bridge, String taskId) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (String toolName : List.of("lookup_batch", "check_batch")) {
            long entered = audit.count(toolName, ReviewExecutionAudit.Phase.TOOL_ENTERED);
            long ruleEvaluated =
                    audit.count(toolName, ReviewExecutionAudit.Phase.RULE_EVALUATED);
            long successCommitted =
                    audit.count(toolName, ReviewExecutionAudit.Phase.SUCCESS_COMMITTED);
            List<ReviewDeliveryValidator.ToolEvidence> ledger =
                    bridge.evidenceLedger().evidence(taskId).stream()
                            .filter(item -> item.name().equals(toolName))
                            .toList();
            long ledgerSuccess =
                    ledger.stream()
                            .filter(
                                    item ->
                                            item.state()
                                                    == ReviewDeliveryValidator.ToolState
                                                            .SUCCESS)
                            .count();
            long ledgerError =
                    ledger.stream()
                            .filter(
                                    item ->
                                            item.state()
                                                    == ReviewDeliveryValidator.ToolState
                                                            .ERROR)
                            .count();
            if (successCommitted != ledgerSuccess
                    || ledger.size() != ledgerSuccess + ledgerError) {
                throw new AssertionError(
                        "sidecar and ledger diverged for "
                                + toolName
                                + ": entered="
                                + entered
                                + " successCommitted="
                                + successCommitted
                                + " ledger="
                                + ledger);
            }
            Map<String, Object> metrics = new LinkedHashMap<>();
            metrics.put("entered", entered);
            metrics.put("ruleEvaluated", ruleEvaluated);
            metrics.put("successCommitted", successCommitted);
            metrics.put("ledgerTotal", (long) ledger.size());
            metrics.put("ledgerSuccess", ledgerSuccess);
            metrics.put("ledgerError", ledgerError);
            result.put(toolName, metrics);
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static void assertCounts(
            Map<String, Object> reconciliation,
            String toolName,
            long entered,
            long ruleEvaluated,
            long successCommitted,
            long ledgerTotal) {
        Map<String, Object> metrics =
                (Map<String, Object>) reconciliation.get(toolName);
        assertEquals(entered, ((Number) metrics.get("entered")).longValue());
        assertEquals(ruleEvaluated, ((Number) metrics.get("ruleEvaluated")).longValue());
        assertEquals(
                successCommitted, ((Number) metrics.get("successCommitted")).longValue());
        assertEquals(ledgerTotal, ((Number) metrics.get("ledgerTotal")).longValue());
    }

    private static final class RecordedWait {
        private final String expectedAnswerRequestId;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final AtomicReference<ConfirmationGate.WaitEvent> event =
                new AtomicReference<>();

        private RecordedWait(String expectedAnswerRequestId) {
            this.expectedAnswerRequestId = expectedAnswerRequestId;
        }

        private java.util.function.Consumer<ConfirmationGate.WaitEvent> observer() {
            return value -> {
                if (expectedAnswerRequestId.equals(value.key().answerRequestId())) {
                    event.set(value);
                    entered.countDown();
                }
            };
        }
    }

    private static final class AuditRecorder implements ReviewExecutionAudit {
        private final CopyOnWriteArrayList<Event> events = new CopyOnWriteArrayList<>();

        @Override
        public void record(Event event) {
            events.add(event);
        }

        private long count(String toolName, Phase phase) {
            return events.stream()
                    .filter(
                            event ->
                                    toolName.equals(event.toolName())
                                            && phase == event.phase())
                    .count();
        }

        private Event first(String toolName, Phase phase) {
            return events.stream()
                    .filter(
                            event ->
                                    toolName.equals(event.toolName())
                                            && phase == event.phase())
                    .findFirst()
                    .orElse(null);
        }

        private List<Map<String, Object>> serializable() {
            return events.stream()
                    .map(
                            event -> {
                                Map<String, Object> value = new LinkedHashMap<>();
                                value.put("phase", event.phase().name());
                                value.put("occurredAt", event.occurredAt().toString());
                                value.put("thread", event.threadName());
                                value.put("taskId", event.taskId());
                                value.put("turnId", event.turnId());
                                value.put("runId", event.runId());
                                value.put("toolName", event.toolName());
                                value.put("toolCallId", event.toolCallId());
                                return value;
                            })
                    .toList();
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
            int invocation = invocations.getAndIncrement();
            if (invocation == 2) {
                return Flux.<ChatResponse>never()
                        .doOnSubscribe(ignored -> secondEntered.countDown())
                        .doOnCancel(secondCancelled::countDown);
            }
            return delegate.stream(messages, tools, options);
        }
    }

    private static final class BarrierVerifier
            extends ConfirmationCredentialVerifier {
        private final CountDownLatch verified = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final java.util.concurrent.atomic.AtomicBoolean releaseRequested =
                new java.util.concurrent.atomic.AtomicBoolean();
        private final AtomicReference<Thread> waitingThread = new AtomicReference<>();
        private final AtomicReference<String> stage =
                new AtomicReference<>("created");

        @Override
        public VerificationOutcome verify(
                DurableSession session,
                DurableTurn turn,
                SessionKey expectedSession,
                String expectedTurnId,
                String expectedInteractionId,
                String expectedInteractionRequestId,
                String expectedAnswerRequestId,
                int pageSize) {
            VerificationOutcome outcome =
                    super.verify(
                            session,
                            turn,
                            expectedSession,
                            expectedTurnId,
                            expectedInteractionId,
                            expectedInteractionRequestId,
                            expectedAnswerRequestId,
                            pageSize);
            if (outcome.status() == Status.VERIFIED) {
                stage.set("verified-counting");
                verified.countDown();
                stage.set("awaiting-release");
                boolean interrupted = false;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                waitingThread.set(Thread.currentThread());
                while (!releaseRequested.get()) {
                    if (Thread.interrupted()) {
                        interrupted = true;
                    }
                    if (System.nanoTime() >= deadline) {
                        throw new AssertionError("timed out waiting for verified answer release");
                    }
                    java.util.concurrent.locks.LockSupport.parkNanos(
                            TimeUnit.MILLISECONDS.toNanos(1));
                }
                waitingThread.set(null);
                stage.set("release-observed");
                stage.set("released-counting");
                released.countDown();
                stage.set("released-counted");
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return outcome;
        }

        private void release() {
            releaseRequested.set(true);
            Thread waiting = waitingThread.get();
            if (waiting != null) {
                java.util.concurrent.locks.LockSupport.unpark(waiting);
            }
        }

        private String waitingStack() {
            Thread waiting = waitingThread.get();
            if (waiting == null) {
                return "no-waiting-thread";
            }
            return java.util.Arrays.stream(waiting.getStackTrace())
                    .limit(8)
                    .map(StackTraceElement::toString)
                    .reduce((left, right) -> left + " <- " + right)
                    .orElse("");
        }
    }

    private static final class WrongThresholdVerifier
            extends ConfirmationCredentialVerifier {
        @Override
        public VerificationOutcome verify(
                DurableSession session,
                DurableTurn turn,
                SessionKey expectedSession,
                String expectedTurnId,
                String expectedInteractionId,
                String expectedInteractionRequestId,
                String expectedAnswerRequestId,
                int pageSize) {
            VerificationOutcome outcome =
                    super.verify(
                            session,
                            turn,
                            expectedSession,
                            expectedTurnId,
                            expectedInteractionId,
                            expectedInteractionRequestId,
                            expectedAnswerRequestId,
                            pageSize);
            if (outcome.status() != Status.VERIFIED) {
                return outcome;
            }
            VerifiedAnswer answer = outcome.answer();
            return VerificationOutcome.verified(
                    new VerifiedAnswer(
                            answer.sessionNamespace(),
                            answer.sessionId(),
                            answer.threadId(),
                            answer.turnId(),
                            answer.interactionId(),
                            answer.interactionRequestId(),
                            answer.answerRequestId(),
                            4,
                            answer.messageId(),
                            answer.resolvedEventId()));
        }
    }
}
