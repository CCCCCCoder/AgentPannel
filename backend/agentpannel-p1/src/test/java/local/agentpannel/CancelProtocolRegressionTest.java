package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.CommandReceipt;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.Snapshot;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.TurnView;
import io.agentscope.durable.SessionStreamEvent;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.application.MinimalDeliveryOutcome;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewExecutionAudit;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.ConfirmationCredentialVerifier;
import local.agentpannel.runtime.agentscope.ConfirmationLifecycleObserver;
import local.agentpannel.runtime.agentscope.ConfirmationProjector;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.ConfirmationConflictException;
import local.agentpannel.task.ConfirmationGateOutcome;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.JsonConfirmationSnapshotStore;
import local.agentpannel.task.JsonTaskCancelStore;
import local.agentpannel.task.TaskCancelRecord;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskToolSurface;
import org.junit.jupiter.api.Test;

final class CancelProtocolRegressionTest {
    private static final Duration TURN_TIMEOUT = Duration.ofSeconds(30);
    private static final String PROMPT = "核对 B01，生成异常清单";

    @Test
    void cf07H1RejectedCancelWhileGateWaitingResumesOriginalTurn() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-h1");
        String taskId = "cf07-h1-task";
        String answerRequestId = "answer-cf07-h1";
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        AuditRecorder audit = new AuditRecorder();
        List<Map<String, Object>> cancelTransitions = new java.util.concurrent.CopyOnWriteArrayList<>();
        AtomicReference<local.agentpannel.task.ConfirmationGate.WaitEvent> gateEvent =
                new AtomicReference<>();
        CountDownLatch gateEntered = new CountDownLatch(1);
        CountDownLatch projectionDelayRelease = new CountDownLatch(1);
        AtomicBoolean delayProjection = new AtomicBoolean(true);
        java.util.concurrent.atomic.AtomicInteger verifyCalls =
                new java.util.concurrent.atomic.AtomicInteger();
        ConfirmationCredentialVerifier delayedVerifier =
                new ConfirmationCredentialVerifier() {
                    @Override
                    public VerificationOutcome verify(
                            io.agentscope.durable.DurableSession session,
                            DurableTurn turn,
                            io.agentscope.durable.DurableTypes.SessionKey expectedSession,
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
                        int callIndex = verifyCalls.getAndIncrement();
                        if (callIndex > 0 && delayProjection.get()) {
                            awaitLatch(projectionDelayRelease);
                        }
                        return outcome;
                    }
                };
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(10), true);

        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        store,
                        event -> {
                            if (answerRequestId.equals(event.key().answerRequestId())) {
                                gateEvent.set(event);
                                gateEntered.countDown();
                            }
                        },
                        delayedVerifier,
                        audit)) {
            FormalTaskSpec spec =
                    M21TestSupport.spec(taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null);
            AgentScopeBridge.TaskHandle handle = bridge.submit(spec);
            DurableTurn turn = bridge.turn(taskId);
            Interaction pending = awaitPending(bridge, turn, taskId);
            CommandReceipt answer = bridge.answer(taskId, answerRequestId, 2);
            assertEquals("accepted", answer.status());
            M21TestSupport.await(gateEntered, "CF07-H1 check_batch gate waiter");
            M21TestSupport.awaitCondition(
                    () -> bridge.gate().waitingCount() == 1,
                    "CF07-H1 waiter registered in ConfirmationGate");
            assertNotNull(gateEvent.get());

            String rejectedMessage;
            try {
                bridge.cancel(taskId, spec.initialRequestId());
                throw new AssertionError("initialRequestId cancel must be rejected by framework");
            } catch (ConfirmationStateException expected) {
                rejectedMessage = expected.getMessage();
            }
            cancelTransitions.add(snapshotCancelState(bridge, taskId, "after-rejected-cancel"));

            assertTrue(bridge.hasExecutionPermission(taskId));
            assertEquals(
                    TaskCancelStatus.NONE,
                    bridge.cancellation(taskId).orElseThrow().status());
            assertFalse(bridge.stateMachine().isIrreversiblyCancelled(taskId));
            assertFalse(bridge.stateMachine().hasTemporaryCancelPending(taskId));
            assertEquals(1, bridge.gate().waitingCount(), "original gate waiter must survive");
            InteractionConfirmationSnapshot duringHold =
                    bridge.confirmation(taskId).orElseThrow();
            assertNotEquals(InteractionConfirmationState.CLOSED, duringHold.state());

            delayProjection.set(false);
            projectionDelayRelease.countDown();
            MinimalDeliveryOutcome outcome =
                    bridge.deliveries().whenDelivered(taskId).get(30, TimeUnit.SECONDS);
            assertTrue(outcome.delivered(), outcome.reason());
            assertEquals(outcome, bridge.coordinateDelivery(taskId));
            TurnView terminal =
                    turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(TurnStatus.SUCCEEDED, terminal.status());
            assertEquals(
                    InteractionConfirmationState.CONFIRMED,
                    bridge.confirmation(taskId).orElseThrow().state());
            assertEquals(1, bridge.session(taskId).listTurns(null, 100).items().size());
            assertEquals(handle.turnId(), turn.turnId());
            assertEquals(0, bridge.gate().waitingCount());
            assertEquals(
                    List.of("R03:LOWER", "R04:HIGHER"),
                    outcome.record().anomalies().stream()
                            .map(a -> a.recordId() + ":" + a.direction())
                            .toList());
            Map<String, Object> reconciliation = reconciliation(audit, bridge, taskId);
            assertToolCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
            assertToolCounts(reconciliation, "check_batch", 1, 1, 1, 1);

            Map<String, Object> evidence = baseEvidence(taskId, turn, bridge);
            evidence.put("scenario", "CF07-H1 rejected cancel while check_batch inside gate");
            evidence.put("pending", pending);
            evidence.put("answerReceipt", answer);
            evidence.put("rejectedCancelMessage", rejectedMessage);
            evidence.put("cancelTransitions", cancelTransitions);
            evidence.put("gateWaitingCountAfterRejection", 1);
            evidence.put("confirmationDuringHold", duringHold);
            evidence.put("terminal", terminal);
            evidence.put("confirmationAfterResume", bridge.confirmation(taskId).orElseThrow());
            evidence.put("delivery", outcome);
            evidence.put("reconciliation", reconciliation);
            evidence.put("audit", audit.serializable());
            evidence.put("timeline", timeline.events());
            EvidenceSupport.writeJson(
                    "x05-e/cf07-h1-rejected-cancel-while-gate-waiting.json", evidence);
        } finally {
            projectionDelayRelease.countDown();
        }
    }

    @Test
    void cf07H2RejectedCancelBeforeConfirmCommitKeepsInteractionAlive() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-h2");
        String taskId = "cf07-h2-task";
        String answerRequestId = "answer-cf07-h2";
        M21TestSupport.Timeline timeline = new M21TestSupport.Timeline();
        M21TestSupport.ControllableStore store =
                new M21TestSupport.ControllableStore(
                        root.resolve("business-confirmation"), timeline);
        AuditRecorder audit = new AuditRecorder();
        WindowBarrier barrier = new WindowBarrier();
        CountDownLatch gateEntered = new CountDownLatch(1);
        AtomicReference<AgentScopeBridge> bridgeRef = new AtomicReference<>();
        Map<String, Object> dispatchObservations = new LinkedHashMap<>();
        List<Map<String, Object>> cancelTransitions = new java.util.concurrent.CopyOnWriteArrayList<>();

        AgentScopeBridge.CancelDispatch dispatch =
                (turn, requestId) -> {
                    AgentScopeBridge bridge = bridgeRef.get();
                    boolean temporary = bridge.stateMachine().hasTemporaryCancelPending(taskId);
                    boolean irreversible = bridge.stateMachine().isIrreversiblyCancelled(taskId);
                    TaskCancelRecord beforeRecord = bridge.cancellation(taskId).orElseThrow();
                    barrier.release();
                    bridge.projector(taskId).reconcileNow(taskId);
                    InteractionConfirmationState stateAfterAdvance =
                            bridge.confirmation(taskId).orElseThrow().state();
                    assertEquals(InteractionConfirmationState.ACCEPTED, stateAfterAdvance);
                    assertTrue(
                            bridge.projectionDiagnostics(taskId).stream()
                                    .anyMatch(d -> "CANCEL_PENDING_DEFERRED".equals(d.status())));
                    dispatchObservations.put("temporaryCancelPendingObserved", temporary);
                    dispatchObservations.put("irreversibleFenceDuringPending", irreversible);
                    dispatchObservations.put("cancelRecordBeforeRejection", beforeRecord);
                    dispatchObservations.put("stateAfterProjectionAdvance", stateAfterAdvance.name());
                    throw new DurableException(
                            DurableException.Code.CONFLICT,
                            "injected definite conflict rejection at BEFORE_CONFIRM_COMMIT");
                };

        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(10), true);
        try (AgentScopeBridge bridge =
                AgentScopeBridge.openWithCancelDelegates(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        store,
                        event -> {
                            if (answerRequestId.equals(event.key().answerRequestId())) {
                                gateEntered.countDown();
                            }
                        },
                        new ConfirmationCredentialVerifier(),
                        audit,
                        barrier,
                        dispatch,
                        null)) {
            bridgeRef.set(bridge);
            FormalTaskSpec spec =
                    M21TestSupport.spec(taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null);
            AgentScopeBridge.TaskHandle handle = bridge.submit(spec);
            DurableTurn turn = bridge.turn(taskId);
            Interaction pending = awaitPending(bridge, turn, taskId);
            CommandReceipt answer = bridge.answer(taskId, answerRequestId, 2);
            assertEquals("accepted", answer.status());
            M21TestSupport.await(barrier.entered, "CF07-H2 BEFORE_CONFIRM_COMMIT");
            M21TestSupport.await(gateEntered, "CF07-H2 check_batch gate wait");
            assertEquals(
                    InteractionConfirmationState.ACCEPTED,
                    bridge.confirmation(taskId).orElseThrow().state());

            RuntimeException cancelFailure =
                    assertThrows(
                            RuntimeException.class, () -> bridge.cancel(taskId, "cancel-cf07-h2"));
            cancelTransitions.add(snapshotCancelState(bridge, taskId, "after-rejection-cleanup"));

            assertEquals(Boolean.TRUE, dispatchObservations.get("temporaryCancelPendingObserved"));
            assertEquals(Boolean.FALSE, dispatchObservations.get("irreversibleFenceDuringPending"));
            assertTrue(bridge.hasExecutionPermission(taskId));
            assertFalse(bridge.stateMachine().hasTemporaryCancelPending(taskId));
            assertFalse(bridge.stateMachine().isIrreversiblyCancelled(taskId));
            assertEquals(
                    TaskCancelStatus.NONE,
                    bridge.cancellation(taskId).orElseThrow().status());
            assertNotEquals(
                    InteractionConfirmationState.CLOSED,
                    bridge.confirmation(taskId).orElseThrow().state());

            MinimalDeliveryOutcome outcome =
                    bridge.deliveries().whenDelivered(taskId).get(30, TimeUnit.SECONDS);
            assertTrue(outcome.delivered(), outcome.reason());
            assertEquals(
                    InteractionConfirmationState.CONFIRMED,
                    bridge.confirmation(taskId).orElseThrow().state());
            assertEquals(
                    TurnStatus.SUCCEEDED,
                    turn.await(TURN_TIMEOUT)
                            .toCompletableFuture()
                            .get(30, TimeUnit.SECONDS)
                            .status());
            assertEquals(1, bridge.session(taskId).listTurns(null, 100).items().size());
            assertEquals(handle.turnId(), turn.turnId());
            Map<String, Object> reconciliation = reconciliation(audit, bridge, taskId);
            assertToolCounts(reconciliation, "lookup_batch", 1, 0, 1, 1);
            assertToolCounts(reconciliation, "check_batch", 1, 1, 1, 1);

            Map<String, Object> evidence = baseEvidence(taskId, turn, bridge);
            evidence.put("scenario", "CF07-H2 rejected cancel before confirm commit");
            evidence.put("pending", pending);
            evidence.put("answerReceipt", answer);
            evidence.put("dispatchObservations", dispatchObservations);
            evidence.put("cancelFailure", cancelFailure.getMessage());
            evidence.put("cancelTransitions", cancelTransitions);
            evidence.put("confirmationFinal", bridge.confirmation(taskId).orElseThrow());
            evidence.put("delivery", outcome);
            evidence.put("reconciliation", reconciliation);
            evidence.put("audit", audit.serializable());
            evidence.put("timeline", timeline.events());
            EvidenceSupport.writeJson(
                    "x05-e/cf07-h2-rejected-cancel-before-confirm-commit.json", evidence);
        } finally {
            barrier.release();
            store.resume();
        }
    }

    @Test
    void cf07I1CancelDispatchAndStatusUnknownPersistReconciling() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-i1");
        String taskId = "cf07-i1-task";
        AuditRecorder audit = new AuditRecorder();
        AtomicBoolean failStatusQuery = new AtomicBoolean(true);
        AgentScopeBridge.CancelDispatch failingDispatch =
                (turn, requestId) -> {
                    throw new IllegalStateException(
                            "simulated network drop after sending cancel without receipt");
                };
        AgentScopeBridge.TurnStatusProbe flakyProbe =
                turn -> {
                    if (failStatusQuery.get()) {
                        throw new IllegalStateException("simulated status backend unavailable");
                    }
                    return turn.status();
                };

        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        Map<String, Object> evidence = new LinkedHashMap<>();
        TaskCancelRecord persistedOnDisk;
        AtomicReference<CountDownLatch> releaseHolder = new AtomicReference<>();
        CountDownLatch checkLookupEntered = new CountDownLatch(1);
        CountDownLatch releaseCheckLookup = new CountDownLatch(1);
        releaseHolder.set(releaseCheckLookup);
        AtomicReference<AgentScopeBridgeHolder> holderRef = new AtomicReference<>();
        AtomicBoolean blockCheckLookup = new AtomicBoolean(true);
        BatchLookup b01Lookup = BatchDataset.b01V1().lookup("B01", "v1");
        ReviewDataSource slowCheckLookup =
                (batchId, dataVersion) -> {
                    AgentScopeBridgeHolder holder = holderRef.get();
                    boolean afterConfirm =
                            holder != null
                                    && holder.bridge.confirmation(taskId)
                                            .map(
                                                    s ->
                                                            s.state()
                                                                    == InteractionConfirmationState
                                                                            .CONFIRMED)
                                            .orElse(false);
                    if (afterConfirm && blockCheckLookup.get()) {
                        checkLookupEntered.countDown();
                        awaitLatch(releaseCheckLookup);
                    }
                    return b01Lookup;
                };
        try (AgentScopeBridge bridge =
                AgentScopeBridge.openWithCancelDelegates(
                        config,
                        RecordingModel.thresholdRequired(),
                        slowCheckLookup,
                        new JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> checkLookupEntered.countDown(),
                        new ConfirmationCredentialVerifier(),
                        audit,
                        ConfirmationLifecycleObserver.NOOP,
                        failingDispatch,
                        flakyProbe)) {
            holderRef.set(new AgentScopeBridgeHolder(bridge));
            bridge.submit(M21TestSupport.spec(taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null));
            DurableTurn turn = bridge.turn(taskId);
            awaitPending(bridge, turn, taskId);
            bridge.answer(taskId, "answer-cf07-i1", 2);
            M21TestSupport.awaitCondition(
                    () ->
                            bridge.confirmation(taskId)
                                    .map(s -> s.state() == InteractionConfirmationState.CONFIRMED)
                                    .orElse(false),
                    "CF07-I1 CONFIRMED snapshot persisted before unknown cancel");

            RuntimeException thrown =
                    assertThrows(
                            RuntimeException.class,
                            () -> bridge.cancel(taskId, "cancel-cf07-i1"));
            persistedOnDisk =
                    new JsonTaskCancelStore(config.confirmationStoreDirectory())
                            .find(taskId)
                            .orElseThrow();
            assertEquals(TaskCancelStatus.CANCEL_RECONCILING, persistedOnDisk.status());
            assertEquals(
                    InteractionConfirmationState.CONFIRMED,
                    bridge.confirmation(taskId).orElseThrow().state());
            assertFalse(bridge.hasExecutionPermission(taskId));
            assertFalse(bridge.stateMachine().isExecutionPermitted(taskId));
            assertFalse(
                    bridge.stateMachine()
                            .tryAcquireRuleExecution(taskId, turn.turnId(), "run-x", "call-x"));
            assertTrue(bridge.stateMachine().isIrreversiblyCancelled(taskId));
            assertFalse(
                    bridge.deliveries()
                            .coordinate(taskId, turn.turnId(), true, false)
                            .delivered(),
                    "fresh delivery after cancel must be rejected");

            evidence.put("dispatchAndStatusFailureMessage", thrown.getMessage());
            evidence.put("persistedOnDiskBeforeClose", persistedOnDisk);
            evidence.put("executionPermittedBeforeClose", bridge.hasExecutionPermission(taskId));
            evidence.put("ledgerBeforeClose", bridge.evidenceLedger().evidence(taskId));
        } finally {
            releaseHolder.get().countDown();
            blockCheckLookup.set(false);
        }

        releaseCheckLookup.countDown();
        failStatusQuery.set(false);
        try (AgentScopeBridge reopened =
                AgentScopeBridge.open(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit)) {
            DurableTurn originalTurn = reopened.turn(taskId);
            assertFalse(reopened.hasExecutionPermission(taskId));
            assertFalse(reopened.stateMachine().isExecutionPermitted(taskId));
            assertFalse(
                    reopened.stateMachine()
                            .tryAcquireRuleExecution(
                                    taskId, originalTurn.turnId(), "run-y", "call-y"));
            MinimalDeliveryOutcome deliveryRejected =
                    reopened.deliveries().coordinate(taskId, originalTurn.turnId(), true, false);
            assertFalse(deliveryRejected.delivered());
            assertFalse(
                    reopened.deliveries()
                            .coordinate(taskId, originalTurn.turnId(), true, false)
                            .delivered());
            assertTrue(reopened.deliveryOutcome(taskId).isEmpty(), "no new delivery registered after reopen");
            assertEquals(
                    TaskCancelStatus.CANCEL_RECONCILING,
                    reopened.cancellation(taskId).orElseThrow().status());
            assertEquals(
                    0L,
                    audit.count(
                            "check_batch",
                            ReviewExecutionAudit.Phase.RULE_EVALUATION_STARTED));

            evidence.put("reopenAutoStart", true);
            evidence.put("reopenTurnPermissionBeforeAnyReconcile", false);
            evidence.put("reopenFrameworkStatus", originalTurn.status());
            evidence.put("reopenCancelRecord", reopened.cancellation(taskId).orElseThrow());
            evidence.put("reopenExecutionPermitted", reopened.hasExecutionPermission(taskId));
            evidence.put("reopenTryAcquireRuleExecution", false);
            evidence.put("reopenDeliveryRejected", deliveryRejected);
            evidence.put("deliveryOutcomeAfterReopen", reopened.deliveryOutcome(taskId).orElse(null));
            evidence.put("ledgerAfterReopen", reopened.evidenceLedger().evidence(taskId));
            evidence.put("reconciliation", reconciliation(audit, reopened, taskId));
            evidence.put("audit", audit.serializable());
            evidence.put("archivedAt", Instant.now().toString());
            evidence.put("thread", Thread.currentThread().getName());
            EvidenceSupport.writeJson(
                    "x05-e/cf07-i1-cancel-dispatch-and-status-unknown.json", evidence);
        }
    }

    @Test
    void cf07I2NullOrIndeterminateCancelReceiptNeverRestoresPermission() {
        Map<String, Object> cases = new LinkedHashMap<>();
        cases.put("nullReceipt", runIndeterminateReceiptCase("i2-null", (turn, requestId) -> null));
        cases.put(
                "indeterminateReceipt",
                runIndeterminateReceiptCase(
                        "i2-indeterminate",
                        (turn, requestId) ->
                                new CommandReceipt(
                                        requestId,
                                        turn.turnId(),
                                        "CANCEL",
                                        "indeterminate_unknown_state",
                                        null)));
        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("archivedAt", Instant.now().toString());
        evidence.put("thread", Thread.currentThread().getName());
        evidence.put("cases", cases);
        EvidenceSupport.writeJson(
                "x05-e/cf07-i2-null-or-indeterminate-cancel-receipt.json", evidence);
    }

    private Map<String, Object> runIndeterminateReceiptCase(
            String caseId, AgentScopeBridge.CancelDispatch dispatch) {
        Path root = M21TestSupport.caseRoot("workspace-cf07-" + caseId);
        String taskId = "cf07-" + caseId + "-task";
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        Map<String, Object> result = new LinkedHashMap<>();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.openWithCancelDelegates(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP,
                        ConfirmationLifecycleObserver.NOOP,
                        dispatch,
                        null)) {
            bridge.submit(M21TestSupport.spec(taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null));
            DurableTurn turn = bridge.turn(taskId);
            awaitPending(bridge, turn, taskId);
            assertThrows(RuntimeException.class, () -> bridge.cancel(taskId, "cancel-" + caseId));
            TaskCancelRecord disk =
                    new JsonTaskCancelStore(config.confirmationStoreDirectory())
                            .find(taskId)
                            .orElseThrow();
            assertEquals(TaskCancelStatus.CANCEL_RECONCILING, disk.status());
            assertFalse(bridge.hasExecutionPermission(taskId));
            assertFalse(bridge.stateMachine().isExecutionPermitted(taskId));
            assertFalse(
                    bridge.stateMachine()
                            .tryAcquireRuleExecution(
                                    taskId, turn.turnId(), "run-ind", "call-ind"));
            assertFalse(bridge.coordinateDelivery(taskId).delivered());
            assertTrue(bridge.deliveryOutcome(taskId).isEmpty());
            result.put("cancelRecordOnDisk", disk);
            result.put("frameworkTurnNotCancelled", !turn.status().cancellationRequested());
            result.put("executionPermitted", bridge.hasExecutionPermission(taskId));
            result.put("irreversibleCancelled", bridge.stateMachine().isIrreversiblyCancelled(taskId));
            result.put("tryAcquireRuleExecution", false);
            result.put("delivery", bridge.coordinateDelivery(taskId));
            result.put("ledger", bridge.evidenceLedger().evidence(taskId));
        }
        return result;
    }

    @Test
    void cf07J1ConcurrentCancelRequestIsolation() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-j1");
        JsonTaskCancelStore cancelStore =
                new JsonTaskCancelStore(root.resolve("business-confirmation"));
        ConfirmationStateMachine machine =
                new ConfirmationStateMachine(
                        new JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        cancelStore);
        List<Map<String, Object>> steps = new ArrayList<>();

        ConfirmationStateMachine.CancelClaim claimA = machine.claimCancel("task-j1-a", "req-A");
        assertTrue(claimA.dispatchLeader());
        assertEquals(TaskCancelStatus.CANCEL_REQUESTED, claimA.record().status());
        assertTrue(machine.hasTemporaryCancelPending("task-j1-a"));
        assertFalse(machine.isIrreversiblyCancelled("task-j1-a"));
        assertFalse(machine.isExecutionPermitted("task-j1-a"));
        steps.add(Map.of("step", "claim-A", "version", claimA.record().version(), "status", claimA.record().status().name()));

        assertThrows(
                ConfirmationConflictException.class,
                () -> machine.claimCancel("task-j1-a", "req-B"));
        assertEquals("req-A", machine.cancelRecord("task-j1-a").orElseThrow().requestId());
        assertEquals(claimA.record().version(), machine.cancelRecord("task-j1-a").orElseThrow().version());
        steps.add(Map.of("step", "concurrent-req-B-rejected-with-conflict", "stillRequestId", "req-A"));

        ConfirmationStateMachine.CancelClaim duplicateA = machine.claimCancel("task-j1-a", "req-A");
        assertFalse(duplicateA.dispatchLeader());
        assertEquals(claimA.record().version(), duplicateA.record().version());
        steps.add(Map.of("step", "duplicate-req-A-not-leader", "version", duplicateA.record().version()));

        long versionA = claimA.record().version();
        machine.clearTemporaryCancelRequest("task-j1-a", "req-B", versionA);
        assertEquals(TaskCancelStatus.CANCEL_REQUESTED, machine.cancelRecord("task-j1-a").orElseThrow().status());
        machine.clearTemporaryCancelRequest("task-j1-a", "req-A", versionA - 1);
        assertEquals(TaskCancelStatus.CANCEL_REQUESTED, machine.cancelRecord("task-j1-a").orElseThrow().status());
        machine.clearTemporaryCancelRequest("task-j1-a", "req-A", versionA + 5);
        assertEquals(TaskCancelStatus.CANCEL_REQUESTED, machine.cancelRecord("task-j1-a").orElseThrow().status());
        assertFalse(machine.isExecutionPermitted("task-j1-a"));
        steps.add(Map.of("step", "mismatched-requestId-or-version-clear-ignored", "status", machine.cancelRecord("task-j1-a").orElseThrow().status().name()));

        machine.clearTemporaryCancelRequest("task-j1-a", "req-A", versionA);
        TaskCancelRecord cleared = machine.cancelRecord("task-j1-a").orElseThrow();
        assertEquals(TaskCancelStatus.NONE, cleared.status());
        assertEquals(versionA + 1, cleared.version());
        assertNull(cleared.requestId());
        assertTrue(machine.isExecutionPermitted("task-j1-a"));
        assertFalse(machine.hasTemporaryCancelPending("task-j1-a"));
        steps.add(Map.of("step", "exact-owner-version-cleared", "version", cleared.version(), "status", cleared.status().name()));

        CountDownLatch startLine = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        CompletableFuture<ConfirmationStateMachine.CancelClaim> cFuture =
                CompletableFuture.supplyAsync(
                        () -> { awaitLatch(startLine); return machine.claimCancel("task-j1-race", "req-C"); }, pool);
        CompletableFuture<ConfirmationStateMachine.CancelClaim> dFuture =
                CompletableFuture.supplyAsync(
                        () -> { awaitLatch(startLine); return machine.claimCancel("task-j1-race", "req-D"); }, pool);
        startLine.countDown();
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        int winners = 0;
        int conflicts = 0;
        String winningRequestId = null;
        for (var future : List.of(cFuture, dFuture)) {
            try {
                ConfirmationStateMachine.CancelClaim claim = future.get(5, TimeUnit.SECONDS);
                if (claim.dispatchLeader()) {
                    winners++;
                    winningRequestId = claim.record().requestId();
                }
            } catch (java.util.concurrent.ExecutionException error) {
                if (error.getCause() instanceof ConfirmationConflictException) {
                    conflicts++;
                } else {
                    throw error;
                }
            }
        }
        assertEquals(1, winners);
        assertEquals(1, conflicts);
        assertEquals(winningRequestId, machine.cancelRecord("task-j1-race").orElseThrow().requestId());

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("archivedAt", Instant.now().toString());
        evidence.put("thread", Thread.currentThread().getName());
        evidence.put("steps", steps);
        evidence.put("raceWinnerCount", winners);
        evidence.put("raceConflictCount", conflicts);
        evidence.put("raceWinningRequestId", winningRequestId);
        evidence.put("finalRaceRecord", machine.cancelRecord("task-j1-race").orElseThrow());
        EvidenceSupport.writeJson(
                "x05-e/cf07-j1-concurrent-cancel-request-isolation.json", evidence);
    }

    @Test
    void cf07J2AcceptedCancelNeverDowngrades() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-j2");
        String taskId = "cf07-j2-task";
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        List<Map<String, Object>> history = new ArrayList<>();
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        config,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new JsonConfirmationSnapshotStore(
                                root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP)) {
            bridge.submit(M21TestSupport.spec(taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null));
            DurableTurn turn = bridge.turn(taskId);
            awaitPending(bridge, turn, taskId);
            CommandReceipt accepted = bridge.cancel(taskId, "cancel-j2-first");
            assertEquals("accepted", accepted.status());
            assertFalse(bridge.stateMachine().isExecutionPermitted(taskId));
            TaskCancelRecord afterAccepted = bridge.cancellation(taskId).orElseThrow();
            history.add(recordStep("after-accepted-cancel", afterAccepted, bridge.stateMachine().isIrreversiblyCancelled(taskId)));

            CommandReceipt otherRequest = bridge.cancel(taskId, "another-later-request");
            assertEquals("already_cancelled", otherRequest.status());
            history.add(recordStep("after-other-requestId", bridge.cancellation(taskId).orElseThrow(), bridge.stateMachine().isIrreversiblyCancelled(taskId)));

            ConfirmationStateMachine sm = bridge.stateMachine();
            sm.markCancelReconciling(taskId, "another-later-request");
            history.add(recordStep("after-markReconciling-attempt", bridge.cancellation(taskId).orElseThrow(), sm.isIrreversiblyCancelled(taskId)));
            sm.markCancelRequested(taskId, "another-later-request");
            history.add(recordStep("after-markRequested-attempt", bridge.cancellation(taskId).orElseThrow(), sm.isIrreversiblyCancelled(taskId)));
            sm.clearTemporaryCancelRequest(taskId, "cancel-j2-first", afterAccepted.version());
            history.add(recordStep("after-clearTemporary-attempt", bridge.cancellation(taskId).orElseThrow(), sm.isIrreversiblyCancelled(taskId)));

            assertFalse(bridge.hasExecutionPermission(taskId));
            assertTrue(sm.isIrreversiblyCancelled(taskId));
            assertFalse(sm.tryAcquireRuleExecution(taskId, turn.turnId(), "run", "call"));
            assertFalse(bridge.coordinateDelivery(taskId).delivered());

            TurnView terminal = turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS);
            assertEquals(TurnStatus.CANCELLED, terminal.status());
            bridge.reconcileNow(taskId);
            assertEquals(TaskCancelStatus.CANCELLED, bridge.cancellation(taskId).orElseThrow().status());
            history.add(recordStep("after-turn-CANCELLED", bridge.cancellation(taskId).orElseThrow(), sm.isIrreversiblyCancelled(taskId)));

            sm.markCancelAccepted(taskId, "late-other");
            sm.markCancelReconciling(taskId, "late-other");
            sm.markCancelRequested(taskId, "late-other");
            TaskCancelRecord terminalRecord = bridge.cancellation(taskId).orElseThrow();
            assertEquals(TaskCancelStatus.CANCELLED, terminalRecord.status());
            assertTrue(sm.isIrreversiblyCancelled(taskId));
            assertFalse(bridge.hasExecutionPermission(taskId));
            history.add(recordStep("after-terminal-downgrade-attempts", terminalRecord, sm.isIrreversiblyCancelled(taskId)));

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("archivedAt", Instant.now().toString());
            evidence.put("thread", Thread.currentThread().getName());
            evidence.put("initialCancelReceipt", accepted);
            evidence.put("laterRequestReceipt", otherRequest);
            evidence.put("stateHistory", history);
            evidence.put("terminalTurnStatus", terminal);
            evidence.put("finalCancelRecord", terminalRecord);
            evidence.put("executionPermitted", bridge.hasExecutionPermission(taskId));
            EvidenceSupport.writeJson(
                    "x05-e/cf07-j2-accepted-cancel-no-downgrade.json", evidence);
        }
    }

    @Test
    void cf07KSnapshotResetCancelFence() throws Exception {
        Map<String, Object> cases = new LinkedHashMap<>();
        cases.put("unconfirmedStatusCancelled", runSnapshotResetCase("k-unconfirmed-c", false, true, false));
        cases.put("unconfirmedCancellationRequested", runSnapshotResetCase("k-unconfirmed-r", false, false, true));
        cases.put("confirmedStatusCancelled", runSnapshotResetCase("k-confirmed-c", true, true, false));
        cases.put("confirmedCancellationRequested", runSnapshotResetCase("k-confirmed-r", true, false, true));

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("archivedAt", Instant.now().toString());
        evidence.put("thread", Thread.currentThread().getName());
        evidence.put("cases", cases);
        EvidenceSupport.writeJson("x05-e/cf07-k-snapshot-reset-cancel-fence.json", evidence);
    }

    private Map<String, Object> runSnapshotResetCase(
            String suffix, boolean preConfirmed, boolean statusCancelled, boolean cancellationRequested)
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-" + suffix);
        String taskId = "cf07-" + suffix;
        String answerRequestId = "answer-" + suffix;
        CountDownLatch lookupBlocked = new CountDownLatch(1);
        CountDownLatch releaseLookup = new CountDownLatch(1);
        AtomicBoolean blockCheckLookup = new AtomicBoolean(true);
        AtomicBoolean lookupBlockedFired = new AtomicBoolean(false);
        AtomicReference<AgentScopeBridge> bridgeRef = new AtomicReference<>();
        BatchLookup b01 = BatchDataset.b01V1().lookup("B01", "v1");
        ReviewDataSource controlledData =
                (batchId, dataVersion) -> {
                    AgentScopeBridge currentBridge = bridgeRef.get();
                    boolean checkStage =
                            currentBridge != null
                                    && currentBridge.confirmation(taskId)
                                            .map(
                                                    s ->
                                                            s.state()
                                                                    == InteractionConfirmationState
                                                                            .CONFIRMED)
                                            .orElse(false);
                    if (checkStage && blockCheckLookup.get()) {
                        if (lookupBlockedFired.compareAndSet(false, true)) {
                            lookupBlocked.countDown();
                        }
                        if (releaseLookup.getCount() > 0) {
                            awaitLatch(releaseLookup);
                        }
                    }
                    return b01;
                };
        CountDownLatch gateEntered = new CountDownLatch(1);
        WindowBarrier beforeCommitBarrier = new WindowBarrier();

        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(15), true),
                        RecordingModel.thresholdRequired(),
                        controlledData,
                        new JsonConfirmationSnapshotStore(root.resolve("business-confirmation")),
                        ignored -> gateEntered.countDown(),
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP,
                        preConfirmed ? ConfirmationLifecycleObserver.NOOP : beforeCommitBarrier)) {
            bridgeRef.set(bridge);
            bridge.submit(M21TestSupport.spec(taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null));
            DurableTurn turn = bridge.turn(taskId);
            awaitPending(bridge, turn, taskId);
            bridge.answer(taskId, answerRequestId, 2);

            if (!preConfirmed) {
                M21TestSupport.await(beforeCommitBarrier.entered, "CF07-K BEFORE_CONFIRM_COMMIT");
                M21TestSupport.await(gateEntered, "CF07-K gate waiter entered");
                M21TestSupport.awaitCondition(
                        () -> bridge.gate().waitingCount() == 1,
                        "CF07-K unconfirmed gate waiter registered");
            } else {
                M21TestSupport.awaitCondition(
                        () -> bridge.confirmation(taskId)
                                        .map(s -> s.state() == InteractionConfirmationState.CONFIRMED)
                                        .orElse(false)
                                && lookupBlocked.getCount() == 0,
                        "CF07-K confirmed snapshot with check_batch still blocked in lookup");
            }

            CompletableFuture<ConfirmationGateOutcome> gateProbe = new CompletableFuture<>();
            var disposable =
                    bridge.gate().awaitCurrent(taskId, Duration.ofSeconds(10))
                            .subscribe(gateProbe::complete, gateProbe::completeExceptionally);
            if (preConfirmed) {
                ConfirmationGateOutcome preOutcome = gateProbe.get(5, TimeUnit.SECONDS);
                assertEquals(ConfirmationGateOutcome.Status.CONFIRMED, preOutcome.status(),
                        "already-confirmed probe must complete before SnapshotReset");
            } else {
                M21TestSupport.awaitCondition(
                        () -> bridge.gate().waitingCount() >= 2,
                        "CF07-K probe gate waiter registered before SnapshotReset");
            }

            TurnView realView = turn.status();
            TurnView snapshotView =
                    new TurnView(
                            realView.thread(), realView.turnId(),
                            statusCancelled ? TurnStatus.CANCELLED : TurnStatus.CANCELLING,
                            realView.revision(), realView.inputRevision(), realView.inputMessageId(),
                            cancellationRequested, realView.output(), realView.error(),
                            realView.waiting(), realView.recovery(), realView.parent());
            Snapshot snapshotPayload =
                    new Snapshot(
                            turn.sessionKey(), List.of(snapshotView), null,
                            "cf07-k-seq-" + suffix, "cf07-k-cursor-" + suffix);
            ConfirmationProjector projector = bridge.projector(taskId);
            assertNotNull(projector);
            projector.acceptStreamEvent(new SessionStreamEvent.SnapshotReset(snapshotPayload));

            assertTrue(bridge.stateMachine().isIrreversiblyCancelled(taskId));
            assertTrue(bridge.stateMachine().isCancelFenced(taskId));
            assertFalse(bridge.hasExecutionPermission(taskId));
            assertFalse(bridge.stateMachine().tryAcquireRuleExecution(taskId, turn.turnId(), "run-k", "call-k"));
            ConfirmationGateOutcome afterFenceGate =
                    bridge.gate().awaitCurrent(taskId, Duration.ofSeconds(5)).block(Duration.ofSeconds(5));
            assertNotNull(afterFenceGate);
            assertEquals(ConfirmationGateOutcome.Status.CLOSED, afterFenceGate.status());
            ConfirmationGateOutcome probeOutcome = gateProbe.get(5, TimeUnit.SECONDS);
            assertEquals(
                    preConfirmed
                            ? ConfirmationGateOutcome.Status.CONFIRMED
                            : ConfirmationGateOutcome.Status.CLOSED,
                    probeOutcome.status(),
                    preConfirmed
                            ? "already-confirmed probe may complete immediately"
                            : "unconfirmed waiter must be woken with cancellation close");
            disposable.dispose();

            MinimalDeliveryOutcome directDelivery =
                    bridge.deliveries().coordinate(taskId, turn.turnId(), true, false);
            assertFalse(directDelivery.delivered());
            assertTrue(bridge.deliveryOutcome(taskId).isEmpty());

            TaskCancelRecord cancelRecord = bridge.cancellation(taskId).orElseThrow();
            assertEquals(
                    statusCancelled ? TaskCancelStatus.CANCELLED : TaskCancelStatus.CANCEL_ACCEPTED,
                    cancelRecord.status());
            InteractionConfirmationState confirmationState =
                    bridge.confirmation(taskId).orElseThrow().state();
            assertEquals(
                    preConfirmed ? InteractionConfirmationState.CONFIRMED : InteractionConfirmationState.CLOSED,
                    confirmationState);

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("preConfirmed", preConfirmed);
            result.put("snapshotStatus", snapshotView.status().name());
            result.put("snapshotCancellationRequested", snapshotView.cancellationRequested());
            result.put("isIrreversiblyCancelled", true);
            result.put("tryAcquireRuleExecution", false);
            result.put("probeGateOutcome", probeOutcome);
            result.put("afterFenceGateOutcome", afterFenceGate);
            result.put("directDelivery", directDelivery);
            result.put("cancelRecord", cancelRecord);
            result.put("confirmationState", confirmationState.name());
            result.put("ledgerBeforeRelease", bridge.evidenceLedger().evidence(taskId));
            beforeCommitBarrier.release();
            blockCheckLookup.set(false);
            releaseLookup.countDown();
            return result;
        } finally {
            beforeCommitBarrier.release();
            releaseLookup.countDown();
        }
    }

    private static Map<String, Object> recordStep(String label, TaskCancelRecord record, boolean irreversible) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("step", label);
        map.put("status", record.status().name());
        map.put("version", record.version());
        map.put("requestId", record.requestId());
        map.put("irreversiblyCancelled", irreversible);
        map.put("thread", Thread.currentThread().getName());
        map.put("at", Instant.now().toString());
        return map;
    }

    private static Map<String, Object> snapshotCancelState(AgentScopeBridge bridge, String taskId, String stage) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("stage", stage);
        map.put("at", Instant.now().toString());
        map.put("thread", Thread.currentThread().getName());
        map.put("cancelRecord", bridge.cancellation(taskId).orElse(null));
        map.put("hasExecutionPermission", bridge.hasExecutionPermission(taskId));
        map.put("hasTemporaryCancelPending", bridge.stateMachine().hasTemporaryCancelPending(taskId));
        map.put("isIrreversiblyCancelled", bridge.stateMachine().isIrreversiblyCancelled(taskId));
        return map;
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(20, TimeUnit.SECONDS)) {
                throw new IllegalStateException("timed out awaiting latch");
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted awaiting latch", error);
        }
    }

    private static Interaction awaitPending(AgentScopeBridge bridge, DurableTurn turn, String taskId) {
        M21TestSupport.awaitPendingInteraction(turn, "pending for " + taskId);
        List<Interaction> pending = turn.pendingInteractions();
        assertEquals(1, pending.size());
        assertEquals("main", pending.get(0).threadId());
        assertEquals(bridge.turn(taskId).turnId(), turn.turnId());
        return pending.get(0);
    }

    private static Map<String, Object> baseEvidence(String taskId, DurableTurn turn, AgentScopeBridge bridge) {
        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("archivedAt", Instant.now().toString());
        evidence.put("thread", Thread.currentThread().getName());
        evidence.put("taskId", taskId);
        evidence.put("turnId", turn.turnId());
        evidence.put("sessionKey", turn.sessionKey());
        evidence.put("runs", turn.listRuns(null, 100).items());
        evidence.put("history", bridge.session(taskId).history(null, 1000).items());
        evidence.put("ledgerEvidence", new ArrayList<>(bridge.evidenceLedger().evidence(taskId)));
        evidence.put("projectionDiagnostics", bridge.projectionDiagnostics(taskId));
        return evidence;
    }

    private static Map<String, Object> reconciliation(AuditRecorder audit, AgentScopeBridge bridge, String taskId) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (String toolName : List.of("lookup_batch", "check_batch")) {
            long entered = audit.count(toolName, ReviewExecutionAudit.Phase.TOOL_ENTERED);
            long claimed = audit.count(toolName, ReviewExecutionAudit.Phase.RULE_EXECUTION_CLAIMED);
            long started = audit.count(toolName, ReviewExecutionAudit.Phase.RULE_EVALUATION_STARTED);
            long evaluated = audit.count(toolName, ReviewExecutionAudit.Phase.RULE_EVALUATED);
            long committed = audit.count(toolName, ReviewExecutionAudit.Phase.SUCCESS_COMMITTED);
            List<ReviewDeliveryValidator.ToolEvidence> ledger =
                    bridge.evidenceLedger().evidence(taskId).stream()
                            .filter(item -> toolName.equals(item.name())).toList();
            long ledgerSuccess = ledger.stream().filter(item -> item.state() == ReviewDeliveryValidator.ToolState.SUCCESS).count();
            long ledgerError = ledger.stream().filter(item -> item.state() == ReviewDeliveryValidator.ToolState.ERROR).count();
            assertEquals(committed, ledgerSuccess, "sidecar and ledger must agree");
            assertEquals(ledger.size(), ledgerSuccess + ledgerError);
            Map<String, Object> metrics = new LinkedHashMap<>();
            metrics.put("entered", entered);
            metrics.put("claimed", claimed);
            metrics.put("ruleStarted", started);
            metrics.put("ruleEvaluated", evaluated);
            metrics.put("successCommitted", committed);
            metrics.put("ledgerTotal", ledger.size());
            metrics.put("ledgerSuccess", ledgerSuccess);
            metrics.put("ledgerError", ledgerError);
            result.put(toolName, metrics);
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static void assertToolCounts(
            Map<String, Object> reconciliation, String tool, long entered, long started, long committed, long ledgerTotal) {
        Map<String, Object> values = (Map<String, Object>) reconciliation.get(tool);
        assertEquals(entered, ((Number) values.get("entered")).longValue());
        assertEquals(started, ((Number) values.get("ruleStarted")).longValue());
        assertEquals(committed, ((Number) values.get("successCommitted")).longValue());
        assertEquals(ledgerTotal, ((Number) values.get("ledgerTotal")).longValue());
    }

    private static final class WindowBarrier implements ConfirmationLifecycleObserver {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch releaseLatch = new CountDownLatch(1);
        private final AtomicBoolean armed = new AtomicBoolean(true);

        @Override
        public void at(CommitPoint point, String taskId) {
            if (point != CommitPoint.BEFORE_CONFIRM_COMMIT || !armed.compareAndSet(true, false)) {
                return;
            }
            entered.countDown();
            awaitLatch(releaseLatch);
        }

        private void release() {
            releaseLatch.countDown();
        }
    }

    private static final class AuditRecorder implements ReviewExecutionAudit {
        private final java.util.concurrent.CopyOnWriteArrayList<Event> events =
                new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        public void record(Event event) {
            events.add(event);
        }

        private long count(String toolName, Phase phase) {
            return events.stream()
                    .filter(e -> toolName.equals(e.toolName()) && e.phase() == phase).count();
        }

        private List<Map<String, Object>> serializable() {
            return events.stream()
                    .map(
                            e -> {
                                Map<String, Object> map = new LinkedHashMap<>();
                                map.put("phase", e.phase().name());
                                map.put("occurredAt", e.occurredAt().toString());
                                map.put("thread", e.threadName());
                                map.put("taskId", e.taskId());
                                map.put("turnId", e.turnId());
                                map.put("runId", e.runId());
                                map.put("toolName", e.toolName());
                                map.put("toolCallId", e.toolCallId());
                                return map;
                            })
                    .toList();
        }
    }

    private record AgentScopeBridgeHolder(AgentScopeBridge bridge) {}
}

