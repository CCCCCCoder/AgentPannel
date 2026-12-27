package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.CommandReceipt;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.TurnStatus;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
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
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.TaskExecutionPermission.RuleExecutionDecision;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.JsonConfirmationSnapshotStore;
import local.agentpannel.task.JsonTaskCancelStore;
import local.agentpannel.task.TaskCancelRecord;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskToolSurface;
import org.junit.jupiter.api.Test;

final class CancelStateMachineRework05Test {
    private static final Duration TURN_TIMEOUT = Duration.ofSeconds(30);
    private static final String PROMPT = "核对 B01，生成异常清单";

    @Test
    void cf07L1TryAcquireDuringTemporaryCancelDoesNotRaiseFence() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-l1");
        ConfirmationStateMachine machine =
                new ConfirmationStateMachine(
                        new JsonConfirmationSnapshotStore(root.resolve("business-confirmation")),
                        new JsonTaskCancelStore(root.resolve("business-confirmation")));
        String taskId = "cf07-l1-task";
        ConfirmationStateMachine.CancelClaim claim = machine.claimCancel(taskId, "req-l1");
        assertTrue(claim.dispatchLeader());
        long version = claim.record().version();
        assertTrue(machine.hasTemporaryCancelPending(taskId));
        assertFalse(machine.isIrreversiblyCancelled(taskId));

        RuleExecutionDecision decision =
                machine.decideRuleExecution(taskId, "turn-l1", "run-l1", "call-l1");
        boolean acquired =
                machine.tryAcquireRuleExecution(taskId, "turn-l1", "run-l1", "call-l1");
        assertEquals(RuleExecutionDecision.CANCEL_PENDING, decision);
        assertFalse(acquired);
        assertFalse(machine.isIrreversiblyCancelled(taskId));
        assertTrue(machine.hasTemporaryCancelPending(taskId));
        assertFalse(machine.isCancelFenced(taskId));

        ConfirmationStateMachine.CancelClearResult clearResult =
                machine.clearTemporaryCancelRequest(taskId, "req-l1", version);
        assertEquals(ConfirmationStateMachine.CancelClearResult.CLEARED, clearResult);
        assertEquals(TaskCancelStatus.NONE, machine.cancelRecord(taskId).orElseThrow().status());
        assertTrue(machine.isExecutionPermitted(taskId));
        assertEquals(
                RuleExecutionDecision.GRANTED,
                machine.decideRuleExecution(taskId, "turn-l1", "run-l1", "call-l2"));
        assertTrue(machine.tryAcquireRuleExecution(taskId, "turn-l1", "run-l1", "call-l2"));

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("scenario", "CF07-L1");
        evidence.put("claimVersion", version);
        evidence.put("decisionDuringTempCancel", decision.name());
        evidence.put("tryAcquireDuringTempCancel", acquired);
        evidence.put("irreversiblyCancelledAfterTryAcquire", false);
        evidence.put("cancelFencedAfterTryAcquire", false);
        evidence.put("clearResult", clearResult.name());
        evidence.put("finalCancelRecord", machine.cancelRecord(taskId).orElseThrow());
        evidence.put("finalExecutionPermitted", machine.isExecutionPermitted(taskId));
        EvidenceSupport.writeJson("x05-e/cf07-l1-try-acquire-during-temp-cancel.json", evidence);
    }

    @Test
    void cf07L2InteractiveLookupTempCancelRejectedResumesAndDelivers() throws Exception {
        runLookupInterleaving(true);
    }

    @Test
    void cf07L3ExplicitLookupTempCancelRejectedResumesAndDelivers() throws Exception {
        runLookupInterleaving(false);
    }

    private void runLookupInterleaving(boolean interactive) throws Exception {
        String tag = interactive ? "cf07-l2" : "cf07-l3";
        Path root = M21TestSupport.caseRoot("workspace-" + tag);
        String taskId = tag + "-task";
        String answerRequestId = "answer-" + tag;
        String cancelRequestId = "cancel-" + tag;
        AuditRecorder audit = new AuditRecorder();
        CountDownLatch checkLookupEntered = new CountDownLatch(1);
        CountDownLatch releaseCheckLookup = new CountDownLatch(1);
        CountDownLatch dispatchClaimed = new CountDownLatch(1);
        CountDownLatch releaseDispatch = new CountDownLatch(1);
        AtomicBoolean armLookupBlock = new AtomicBoolean(false);
        AtomicBoolean lookupBlockedOnce = new AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicInteger lookupCalls = new java.util.concurrent.atomic.AtomicInteger();
        BatchLookup b01Lookup = BatchDataset.b01V1().lookup("B01", "v1");
        ReviewDataSource controlledDataSource =
                (batchId, dataVersion) -> {
                    int call = lookupCalls.incrementAndGet();
                    if (armLookupBlock.get()
                            && call == 2
                            && lookupBlockedOnce.compareAndSet(false, true)) {
                        checkLookupEntered.countDown();
                        awaitLatch(releaseCheckLookup, tag + " lookup release");
                    }
                    return b01Lookup;
                };
        AgentScopeBridge.CancelDispatch rejectingDispatch =
                (turn, requestId) -> {
                    dispatchClaimed.countDown();
                    awaitLatch(releaseDispatch, tag + " dispatch release");
                    throw new DurableException(
                            DurableException.Code.CONFLICT, "simulated definite cancel rejection");
                };
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        TaskToolSurface surface =
                interactive ? TaskToolSurface.ASK_THRESHOLD : TaskToolSurface.REVIEW_ONLY;
        Integer explicit = interactive ? null : 2;
        Map<String, Object> evidence = new LinkedHashMap<>();
        ExecutorService pool = Executors.newSingleThreadExecutor();

        try (AgentScopeBridge bridge =
                AgentScopeBridge.openWithCancelDelegates(
                        config,
                        interactive ? RecordingModel.thresholdRequired() : RecordingModel.fixture(),
                        controlledDataSource,
                        new JsonConfirmationSnapshotStore(root.resolve("business-confirmation")),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        audit,
                        ConfirmationLifecycleObserver.NOOP,
                        rejectingDispatch,
                        null)) {
            bridge.submit(M21TestSupport.spec(taskId, PROMPT, surface, explicit));
            DurableTurn turn = bridge.turn(taskId);
            armLookupBlock.set(true);
            if (interactive) {
                awaitPending(bridge, turn, taskId);
                bridge.answer(taskId, answerRequestId, 2);
            }
            M21TestSupport.await(checkLookupEntered, tag + " check_batch inside lookup");
            assertTrue(lookupBlockedOnce.get());

            CompletableFuture<RuntimeException> cancelFuture =
                    CompletableFuture.supplyAsync(
                            () ->
                                    assertThrows(
                                            RuntimeException.class,
                                            () -> bridge.cancel(taskId, cancelRequestId)),
                            pool);
            M21TestSupport.await(dispatchClaimed, tag + " cancel dispatch claimed");
            M21TestSupport.awaitCondition(
                    () -> bridge.stateMachine().hasTemporaryCancelPending(taskId),
                    tag + " CANCEL_REQUESTED persisted");
            assertFalse(bridge.stateMachine().isIrreversiblyCancelled(taskId));

            releaseCheckLookup.countDown();
            M21TestSupport.awaitCondition(
                    () -> bridge.stateMachine().temporaryCancelWaiterCount(taskId) == 1,
                    tag + " evaluateClaimed awaiting temporary cancel resolution");
            assertTrue(bridge.stateMachine().hasTemporaryCancelPending(taskId));
            assertFalse(bridge.stateMachine().isIrreversiblyCancelled(taskId));
            assertFalse(bridge.stateMachine().isCancelFenced(taskId));
            assertEquals(
                    0L, audit.count("check_batch", ReviewExecutionAudit.Phase.RULE_EVALUATION_STARTED));
            assertEquals(0, ledgerCount(bridge, taskId, "check_batch", ReviewDeliveryValidator.ToolState.ERROR));

            releaseDispatch.countDown();
            RuntimeException thrown = cancelFuture.get(10, TimeUnit.SECONDS);
            DurableException cause =
                    thrown instanceof DurableException durable
                            ? durable
                            : (DurableException) thrown.getCause();
            assertEquals("CONFLICT", cause.code().name());

            assertEquals(
                    TaskCancelStatus.NONE,
                    bridge.cancellation(taskId).orElseThrow().status());
            assertFalse(bridge.stateMachine().hasTemporaryCancelPending(taskId));
            assertFalse(bridge.stateMachine().isIrreversiblyCancelled(taskId));
            assertTrue(bridge.stateMachine().isExecutionPermitted(taskId));
            assertEquals(
                    RuleExecutionDecision.GRANTED,
                    bridge.stateMachine()
                            .decideRuleExecution(taskId, turn.turnId(), "run-after", "call-after"));

            MinimalDeliveryOutcome outcome =
                    bridge.deliveries().whenDelivered(taskId).get(30, TimeUnit.SECONDS);
            assertTrue(outcome.delivered(), () -> "delivery reason=" + outcome.reason());
            assertEquals(outcome, bridge.coordinateDelivery(taskId));
            assertEquals(
                    TurnStatus.SUCCEEDED,
                    turn.await(TURN_TIMEOUT).toCompletableFuture().get(30, TimeUnit.SECONDS).status());
            assertEquals(1, bridge.session(taskId).listTurns(null, 100).items().size());
            assertEquals(1, ledgerCount(bridge, taskId, "check_batch", ReviewDeliveryValidator.ToolState.SUCCESS));
            assertEquals(0, ledgerCount(bridge, taskId, "check_batch", ReviewDeliveryValidator.ToolState.ERROR));
            assertEquals(1L, audit.count("check_batch", ReviewExecutionAudit.Phase.RULE_EVALUATION_STARTED));
            assertEquals(1L, audit.count("check_batch", ReviewExecutionAudit.Phase.RULE_EVALUATED));

            evidence.put("scenario", interactive ? "CF07-L2" : "CF07-L3");
            evidence.put("interactive", interactive);
            evidence.put("observedTemporaryCancelPending", true);
            evidence.put("waiterCountBeforeRelease", 1);
            evidence.put("noCancelFenceBeforeRejection", true);
            evidence.put("cancelDispatchException", cause.getClass().getName());
            evidence.put("cancelDispatchCode", cause.code().name());
            evidence.put("finalCancelRecord", bridge.cancellation(taskId).orElseThrow());
            evidence.put("terminalStatus", TurnStatus.SUCCEEDED.name());
            evidence.put("turnId", turn.turnId());
            evidence.put("turnCount", bridge.session(taskId).listTurns(null, 100).items().size());
            evidence.put("ruleEvaluationStarted", 1);
            evidence.put("delivery", outcome);
            evidence.put("ledgerEvidence", bridge.evidenceLedger().evidence(taskId));
            evidence.put("audit", audit.serializable());
            EvidenceSupport.writeJson(
                    interactive
                            ? "x05-e/cf07-l2-interactive-lookup-temp-cancel-rejected.json"
                            : "x05-e/cf07-l3-explicit-lookup-temp-cancel-rejected.json",
                    evidence);
        } finally {
            releaseCheckLookup.countDown();
            releaseDispatch.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void cf07MCrossVersionStaleCancelCallbacksNeverOverwriteNewerRequest() throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-m");
        String taskId = "cf07-m-task";
        JsonTaskCancelStore cancelStore =
                new JsonTaskCancelStore(root.resolve("business-confirmation"));
        ConfirmationStateMachine machine =
                new ConfirmationStateMachine(
                        new JsonConfirmationSnapshotStore(root.resolve("business-confirmation")),
                        cancelStore);
        Map<String, Object> evidence = new LinkedHashMap<>();
        List<Map<String, Object>> callbacks = new ArrayList<>();

        ConfirmationStateMachine.CancelClaim claimA = machine.claimCancel(taskId, "req-A");
        long versionA = claimA.record().version();
        assertEquals(
                ConfirmationStateMachine.CancelClearResult.CLEARED,
                machine.clearTemporaryCancelRequest(taskId, "req-A", versionA));
        TaskCancelRecord afterClearA = machine.cancelRecord(taskId).orElseThrow();
        assertEquals(TaskCancelStatus.NONE, afterClearA.status());
        assertEquals(versionA + 1, afterClearA.version());

        ConfirmationStateMachine.CancelClaim claimB = machine.claimCancel(taskId, "req-B");
        long versionB = claimB.record().version();
        assertTrue(claimB.dispatchLeader());
        assertEquals(versionA + 2, versionB);
        assertEquals(TaskCancelStatus.CANCEL_REQUESTED, claimB.record().status());

        assertEquals(
                ConfirmationStateMachine.CancelClearResult.STALE_REQUEST,
                machine.clearTemporaryCancelRequest(taskId, "req-A", versionA));
        assertFalse(
                machine.markCancelReconcilingForCommand(taskId, "req-A", versionA));
        assertFalse(
                machine.markCancelAcceptedForCommand(taskId, "req-A", versionA));
        assertEquals(versionB, machine.cancelRecord(taskId).orElseThrow().version());
        assertEquals("req-B", machine.cancelRecord(taskId).orElseThrow().requestId());
        assertEquals(TaskCancelStatus.CANCEL_REQUESTED, machine.cancelRecord(taskId).orElseThrow().status());
        callbacks.add(Map.of("source", "direct-state-machine-stale-A", "preservedVersion", versionB));

        String bridgeTaskId = "cf07-m-bridge-task";
        CountDownLatch dispatchAEntered = new CountDownLatch(1);
        CountDownLatch releaseDispatchA = new CountDownLatch(1);
        AtomicBoolean blockDispatch = new AtomicBoolean(true);
        AgentScopeBridge.CancelDispatch controlledDispatch =
                (turn, requestId) -> {
                    if ("req-A".equals(requestId) && blockDispatch.compareAndSet(true, false)) {
                        dispatchAEntered.countDown();
                        awaitLatch(releaseDispatchA, "request A dispatch barrier");
                        throw new DurableException(
                                DurableException.Code.CONFLICT, "late rejection for A");
                    }
                    return new CommandReceipt(
                            requestId, turn.turnId(), "CANCEL", "accepted", null, null, null, null, System.currentTimeMillis());
                };
        AgentScopeBridgeConfig config =
                M21TestSupport.config(root.resolve("bridge"), Duration.ofSeconds(5), true);
        try (AgentScopeBridge bridge =
                AgentScopeBridge.openWithCancelDelegates(
                        config,
                        RecordingModel.fixture(),
                        BatchDataset.b01V1(),
                        new JsonConfirmationSnapshotStore(config.confirmationStoreDirectory()),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP,
                        ConfirmationLifecycleObserver.NOOP,
                        controlledDispatch,
                        null)) {
            bridge.submit(M21TestSupport.spec(bridgeTaskId, PROMPT, TaskToolSurface.REVIEW_ONLY, 2));
            ExecutorService pool = Executors.newSingleThreadExecutor();
            try {
                CompletableFuture<RuntimeException> futureA =
                        CompletableFuture.supplyAsync(
                                () -> assertThrows(
                                        RuntimeException.class,
                                        () -> bridge.cancel(bridgeTaskId, "req-A")),
                                pool);
                M21TestSupport.await(dispatchAEntered, "request A inside CancelDispatch");
                ConfirmationStateMachine sm = bridge.stateMachine();
                TaskCancelRecord recordA = bridge.cancellation(bridgeTaskId).orElseThrow();
                assertEquals(
                        ConfirmationStateMachine.CancelClearResult.CLEARED,
                        sm.clearTemporaryCancelRequest(
                                bridgeTaskId, recordA.requestId(), recordA.version()));
                ConfirmationStateMachine.CancelClaim claimedB =
                        sm.claimCancel(bridgeTaskId, "req-B");
                assertTrue(claimedB.dispatchLeader());
                long expectedVersionB = claimedB.record().version();

                releaseDispatchA.countDown();
                RuntimeException errorA = futureA.get(10, TimeUnit.SECONDS);
                TaskCancelRecord afterLateA = bridge.cancellation(bridgeTaskId).orElseThrow();
                assertEquals("req-B", afterLateA.requestId());
                assertEquals(expectedVersionB, afterLateA.version());
                assertEquals(TaskCancelStatus.CANCEL_REQUESTED, afterLateA.status());
                assertFalse(sm.isIrreversiblyCancelled(bridgeTaskId));
                assertFalse(sm.isCancelFenced(bridgeTaskId));

                assertFalse(sm.markCancelAcceptedForCommand(bridgeTaskId, "req-A", recordA.version()));
                assertFalse(sm.markCancelReconcilingForCommand(bridgeTaskId, "req-A", recordA.version()));
                assertEquals("req-B", bridge.cancellation(bridgeTaskId).orElseThrow().requestId());
                assertEquals(expectedVersionB, bridge.cancellation(bridgeTaskId).orElseThrow().version());

                assertEquals(
                        ConfirmationStateMachine.CancelClearResult.CLEARED,
                        sm.clearTemporaryCancelRequest(
                                bridgeTaskId, "req-B", expectedVersionB));
                assertEquals(TaskCancelStatus.NONE, bridge.cancellation(bridgeTaskId).orElseThrow().status());
                assertTrue(bridge.hasExecutionPermission(bridgeTaskId));

                evidence.put("bridgeLateError", errorA.getClass().getName());
                evidence.put("bridgeAfterLateARecord", afterLateA);
                callbacks.add(Map.of("source", "real-bridge-concurrent-A-after-B-claimed", "preservedVersion", expectedVersionB));
            } finally {
                releaseDispatchA.countDown();
                pool.shutdownNow();
            }
        }
        evidence.put("scenario", "CF07-M");
        evidence.put("afterClearA", afterClearA);
        evidence.put("claimBRecord", claimB.record());
        evidence.put("callbacks", callbacks);
        evidence.put("finalDirectRecord", machine.cancelRecord(taskId).orElseThrow());
        EvidenceSupport.writeJson("x05-e/cf07-m-cross-version-stale-cancel-callback.json", evidence);
    }

    @Test
    void cf07NReopenOrphanTemporaryCancelEscalatesToReconciling() throws Exception {
        Map<String, Object> cases = new LinkedHashMap<>();
        cases.put("autoStartFalse", runOrphanReopenCase("n-auto-false", false));
        cases.put("autoStartTrue", runOrphanReopenCase("n-auto-true", true));
        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("scenario", "CF07-N");
        evidence.put("cases", cases);
        EvidenceSupport.writeJson("x05-e/cf07-n-reopen-orphan-cancel-requested.json", evidence);
    }

    private Map<String, Object> runOrphanReopenCase(String suffix, boolean autoStart)
            throws Exception {
        Path root = M21TestSupport.caseRoot("workspace-cf07-" + suffix);
        String taskId = "cf07-" + suffix + "-task";
        AgentScopeBridgeConfig firstConfig =
                M21TestSupport.config(root, Duration.ofSeconds(5), true);
        InteractionConfirmationSnapshot confirmed;
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        firstConfig,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new JsonConfirmationSnapshotStore(
                                firstConfig.confirmationStoreDirectory()),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP)) {
            bridge.submit(
                    M21TestSupport.spec(taskId, PROMPT, TaskToolSurface.ASK_THRESHOLD, null));
            DurableTurn turn = bridge.turn(taskId);
            awaitPending(bridge, turn, taskId);
            bridge.answer(taskId, "answer-" + suffix, 2);
            M21TestSupport.awaitCondition(
                    () -> bridge.confirmation(taskId)
                            .map(snapshot -> snapshot.state() == InteractionConfirmationState.CONFIRMED)
                            .orElse(false),
                    suffix + " CONFIRMED before close");
            confirmed = bridge.confirmation(taskId).orElseThrow();
        }

        JsonTaskCancelStore store =
                new JsonTaskCancelStore(firstConfig.confirmationStoreDirectory());
        TaskCancelRecord orphan =
                store.save(taskId, TaskCancelStatus.CANCEL_REQUESTED, "req-orphan", 7L);
        AgentScopeBridgeConfig reopenConfig =
                M21TestSupport.config(root, Duration.ofSeconds(5), autoStart);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("orphanOnDiskBeforeOpen", orphan);
        try (AgentScopeBridge reopened =
                AgentScopeBridge.open(
                        reopenConfig,
                        RecordingModel.thresholdRequired(),
                        BatchDataset.b01V1(),
                        new JsonConfirmationSnapshotStore(
                                reopenConfig.confirmationStoreDirectory()),
                        ignored -> {},
                        new ConfirmationCredentialVerifier(),
                        ReviewExecutionAudit.NOOP)) {
            TaskCancelRecord restored = reopened.cancellation(taskId).orElseThrow();
            TaskCancelRecord onDisk = new JsonTaskCancelStore(
                            reopenConfig.confirmationStoreDirectory())
                    .find(taskId)
                    .orElseThrow();
            DurableTurn turn = reopened.turn(taskId);
            assertEquals(TaskCancelStatus.CANCEL_RECONCILING, restored.status());
            assertEquals("req-orphan", restored.requestId());
            assertEquals(TaskCancelStatus.CANCEL_RECONCILING, onDisk.status());
            assertTrue(reopened.stateMachine().isIrreversiblyCancelled(taskId));
            assertTrue(reopened.stateMachine().isCancelFenced(taskId));
            assertFalse(reopened.hasExecutionPermission(taskId));
            assertFalse(
                    reopened.stateMachine()
                            .tryAcquireRuleExecution(
                                    taskId, turn.turnId(), "run-orphan", "call-orphan"));
            assertEquals(
                    RuleExecutionDecision.CANCELLED,
                    reopened.stateMachine()
                            .decideRuleExecution(
                                    taskId, turn.turnId(), "run-orphan", "call-orphan"));
            assertFalse(reopened.coordinateDelivery(taskId).delivered());
            assertTrue(reopened.deliveryOutcome(taskId).isEmpty());
            InteractionConfirmationSnapshot after = reopened.confirmation(taskId).orElseThrow();
            assertEquals(InteractionConfirmationState.CONFIRMED, after.state());
            assertEquals(confirmed.reviewInput(), after.reviewInput());
            assertEquals(confirmed.verifiedAnswer(), after.verifiedAnswer());

            result.put("autoStart", autoStart);
            result.put("restoredRecord", restored);
            result.put("persistedOnDiskAfterOpen", onDisk);
            result.put("irreversiblyCancelled", true);
            result.put("tryAcquireRuleExecution", false);
            result.put("deliveryRejected", true);
            result.put("historicalConfirmedPreserved", after);
        }
        return result;
    }

    private static int ledgerCount(
            AgentScopeBridge bridge,
            String taskId,
            String toolName,
            ReviewDeliveryValidator.ToolState state) {
        return (int) bridge.evidenceLedger().evidence(taskId).stream()
                .filter(item -> toolName.equals(item.name()) && item.state() == state)
                .count();
    }

    private static void awaitPending(AgentScopeBridge bridge, DurableTurn turn, String taskId) {
        M21TestSupport.awaitPendingInteraction(turn, "pending interaction for " + taskId);
        List<Interaction> pending = turn.pendingInteractions();
        assertEquals(1, pending.size());
        assertEquals(turn.turnId(), bridge.turn(taskId).turnId());
    }

    private static void awaitLatch(CountDownLatch latch, String description) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting for " + description);
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for " + description, error);
        }
    }

    private static final class AuditRecorder implements ReviewExecutionAudit {
        private final List<Event> events = new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        public void record(Event event) {
            events.add(event);
        }

        private long count(String toolName, Phase phase) {
            return events.stream()
                    .filter(event -> toolName.equals(event.toolName()) && event.phase() == phase)
                    .count();
        }

        private List<Map<String, Object>> serializable() {
            return events.stream()
                    .map(
                            event -> {
                                Map<String, Object> value = new LinkedHashMap<String, Object>();
                                value.put("phase", event.phase().name());
                                value.put("occurredAt", event.occurredAt().toString());
                                value.put("toolName", event.toolName());
                                value.put("toolCallId", event.toolCallId());
                                return value;
                            })
                    .toList();
        }
    }
}
