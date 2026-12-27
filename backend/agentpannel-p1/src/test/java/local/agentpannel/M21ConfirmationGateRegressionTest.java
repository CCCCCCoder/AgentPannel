package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.agentscope.durable.DurableTypes.SessionKey;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.task.AcceptedAnswerReceipt;
import local.agentpannel.task.CandidateThreshold;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationGate;
import local.agentpannel.task.ConfirmationGateOutcome;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.TaskToolSurface;
import local.agentpannel.task.VerifiedAnswer;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;

final class M21ConfirmationGateRegressionTest {
    @Test
    void gw01OneSubscriberTimeoutDoesNotCancelOrConsumeAnotherWaiter() throws Exception {
        Fixture fixture = fixture("gw01");
        CompletableFuture<ConfirmationGateOutcome> first = new CompletableFuture<>();
        CompletableFuture<ConfirmationGateOutcome> second = new CompletableFuture<>();
        fixture.gate
                .await("gw01", "interaction-gw01", "answer-gw01", Duration.ofMillis(50))
                .subscribe(first::complete, first::completeExceptionally);
        fixture.gate
                .await("gw01", "interaction-gw01", "answer-gw01", Duration.ofSeconds(5))
                .subscribe(second::complete, second::completeExceptionally);
        assertEquals(
                ConfirmationGateOutcome.Status.TIMEOUT,
                first.get(5, TimeUnit.SECONDS).status());
        assertEquals(1, fixture.gate.waitingCount());

        fixture.confirm();
        ConfirmationGateOutcome completed = second.get(5, TimeUnit.SECONDS);
        assertEquals(ConfirmationGateOutcome.Status.CONFIRMED, completed.status());
        assertEquals(2, completed.reviewInput().threshold());
        assertEquals(0, fixture.gate.waitingCount());
        EvidenceSupport.writeJson(
                "gw/gw01-independent-waiters.json",
                Map.of("first", "TIMEOUT", "second", completed, "waitingCount", 0));
    }

    @Test
    void gw02CompletionTimeoutAndCancellationAllRemoveTheirWaiters() throws Exception {
        Fixture timeoutFixture = fixture("gw02-timeout");
        CompletableFuture<ConfirmationGateOutcome> timedOut = new CompletableFuture<>();
        timeoutFixture.gate
                .await(
                        "gw02-timeout",
                        "interaction-gw02-timeout",
                        "answer-gw02-timeout",
                        Duration.ofMillis(30))
                .subscribe(timedOut::complete, timedOut::completeExceptionally);
        assertEquals(
                ConfirmationGateOutcome.Status.TIMEOUT,
                timedOut.get(5, TimeUnit.SECONDS).status());
        assertEquals(0, timeoutFixture.gate.waitingCount());

        Fixture cancelledFixture = fixture("gw02-cancel");
        CompletableFuture<ConfirmationGateOutcome> cancelled = new CompletableFuture<>();
        Disposable subscription =
                cancelledFixture.gate
                        .await(
                                "gw02-cancel",
                                "interaction-gw02-cancel",
                                "answer-gw02-cancel",
                                Duration.ofSeconds(30))
                        .subscribe(cancelled::complete, cancelled::completeExceptionally);
        assertEquals(1, cancelledFixture.gate.waitingCount());
        subscription.dispose();
        assertTrue(!cancelled.isDone(), "disposed waiter must not complete another caller");
        assertEquals(0, cancelledFixture.gate.waitingCount());

        Fixture completedFixture = fixture("gw02-complete");
        CompletableFuture<ConfirmationGateOutcome> completed = new CompletableFuture<>();
        completedFixture.gate
                .await(
                        "gw02-complete",
                        "interaction-gw02-complete",
                        "answer-gw02-complete",
                        Duration.ofSeconds(30))
                .subscribe(completed::complete, completed::completeExceptionally);
        completedFixture.confirm();
        assertEquals(
                ConfirmationGateOutcome.Status.CONFIRMED,
                completed.get(5, TimeUnit.SECONDS).status());
        assertEquals(0, completedFixture.gate.waitingCount());

        EvidenceSupport.writeJson(
                "gw/gw02-cleanup.json",
                Map.of(
                        "timeoutWaitingCount", timeoutFixture.gate.waitingCount(),
                        "cancelWaitingCount", cancelledFixture.gate.waitingCount(),
                        "completeWaitingCount", completedFixture.gate.waitingCount()));
    }

    @Test
    void gateBudgetExhaustedBySlowSnapshotNeverReturnsLateSuccess() throws Exception {
        MemoryStore delegate = new MemoryStore();
        Fixture base = fixture("gw03-budget");
        delegate.saveIfVersion(base.machine().current(base.taskId()).orElseThrow(), -1L);
        long[] reads = new long[1];
        ConfirmationSnapshotStore slowStore =
                new ConfirmationSnapshotStore() {
                    @Override
                    public Optional<InteractionConfirmationSnapshot> find(String taskId) {
                        reads[0]++;
                        if (reads[0] >= 2) {
                            try {
                                Thread.sleep(120);
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                            }
                            InteractionConfirmationSnapshot current =
                                    base.machine().current(taskId).orElseThrow();
                            return Optional.of(
                                    base.machine().confirm(
                                            taskId,
                                            verifiedFor(current)));
                        }
                        return delegate.find(taskId);
                    }

                    @Override
                    public List<InteractionConfirmationSnapshot> list() {
                        return delegate.list();
                    }

                    @Override
                    public Optional<InteractionConfirmationSnapshot> saveIfVersion(
                            InteractionConfirmationSnapshot snapshot, long expectedVersion) {
                        return delegate.saveIfVersion(snapshot, expectedVersion);
                    }
                };
        ConfirmationStateMachine machine = new ConfirmationStateMachine(slowStore);
        ConfirmationGate gate = new ConfirmationGate(machine);
        ConfirmationGateOutcome outcome =
                gate.await(
                                base.taskId(),
                                "interaction-" + base.taskId(),
                                "answer-" + base.taskId(),
                                Duration.ofMillis(50))
                        .block(Duration.ofSeconds(5));
        assertEquals(ConfirmationGateOutcome.Status.TIMEOUT, outcome.status());
        assertEquals(0, gate.waitingCount());
        EvidenceSupport.writeJson(
                "gw/gw03-deadline-and-observer-cleanup.json",
                Map.of(
                        "budgetExhaustedStatus",
                        outcome.status().name(),
                        "waitingCountAfterBudget",
                        gate.waitingCount()));
    }

    @Test
    void gateObserverFailureRemovesRegisteredWaiter() {
        Fixture base = fixture("gw04-observer");
        ConfirmationGate gate =
                new ConfirmationGate(
                        base.machine(),
                        event -> {
                            throw new IllegalStateException("injected observer failure");
                        });
        assertThrows(
                IllegalStateException.class,
                () ->
                        gate.await(
                                        "gw04-observer",
                                        "interaction-gw04-observer",
                                        "answer-gw04-observer",
                                        Duration.ofSeconds(5))
                                .block(Duration.ofSeconds(5)));
        assertEquals(0, gate.waitingCount());
    }

    @Test
    void gw05SlowEmptySnapshotTimeoutAndHugeDurationDoNotOverflowOrLeakWaiters() {
        Fixture base = fixture("gw05");
        MemoryStore delegate = new MemoryStore();
        AtomicInteger reads = new AtomicInteger();
        ConfirmationSnapshotStore slowEmptyStore =
                new ConfirmationSnapshotStore() {
                    @Override
                    public Optional<InteractionConfirmationSnapshot> find(String taskId) {
                        if (reads.getAndIncrement() == 0) {
                            try {
                                Thread.sleep(140);
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                            }
                            return Optional.empty();
                        }
                        return delegate.find(taskId);
                    }

                    @Override
                    public List<InteractionConfirmationSnapshot> list() {
                        return delegate.list();
                    }

                    @Override
                    public Optional<InteractionConfirmationSnapshot> saveIfVersion(
                            InteractionConfirmationSnapshot snapshot, long expectedVersion) {
                        return delegate.saveIfVersion(snapshot, expectedVersion);
                    }
                };
        ConfirmationStateMachine slowMachine =
                new ConfirmationStateMachine(slowEmptyStore);
        ConfirmationGate slowGate = new ConfirmationGate(slowMachine);
        long started = System.nanoTime();
        ConfirmationGateOutcome slowOutcome =
                slowGate.await(
                                "gw05",
                                "interaction-gw05",
                                "answer-gw05",
                                Duration.ofMillis(40))
                        .block(Duration.ofSeconds(5));
        long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
        assertEquals(ConfirmationGateOutcome.Status.TIMEOUT, slowOutcome.status());
        assertEquals(0, slowGate.waitingCount());

        base.confirm();
        ConfirmationGateOutcome hugeBudgetOutcome =
                base.gate()
                        .await(
                                base.taskId(),
                                "interaction-" + base.taskId(),
                                "answer-" + base.taskId(),
                                Duration.ofSeconds(Long.MAX_VALUE))
                        .block(Duration.ofSeconds(5));
        assertEquals(
                ConfirmationGateOutcome.Status.CONFIRMED,
                hugeBudgetOutcome.status());
        assertEquals(0, base.gate().waitingCount());

        Map<String, Object> evidence = new HashMap<>();
        evidence.put("archivedAt", java.time.Instant.now().toString());
        evidence.put("thread", Thread.currentThread().getName());
        evidence.put("slowEmptyElapsedMs", elapsedMs);
        evidence.put("slowEmptyStatus", slowOutcome.status().name());
        evidence.put("slowEmptyConfirmationState", slowOutcome.confirmationState().name());
        evidence.put("slowEmptyWaitingCount", slowGate.waitingCount());
        evidence.put("hugeDurationBudgetStatus", hugeBudgetOutcome.status().name());
        evidence.put("hugeDurationWaitingCount", base.gate().waitingCount());
        evidence.put("noNullPointerException", true);
        evidence.put("noArithmeticException", true);
        EvidenceSupport.writeJson("gw/gw05-slow-empty-snapshot-timeout.json", evidence);
    }

    private static VerifiedAnswer verifiedFor(InteractionConfirmationSnapshot current) {
        ConfirmationCommand command = current.command();
        return new VerifiedAnswer(
                command.sessionNamespace(),
                command.sessionId(),
                "main",
                command.turnId(),
                command.interactionId(),
                command.interactionRequestId(),
                command.answerRequestId(),
                2,
                "message-" + command.taskId(),
                "resolved-" + command.taskId());
    }

    private static Fixture fixture(String taskId) {
        MemoryStore store = new MemoryStore();
        ConfirmationStateMachine machine = new ConfirmationStateMachine(store);
        SessionKey session = new SessionKey("p1-m2-1", taskId + "-session");
        ConfirmationCommand command =
                new ConfirmationCommand(
                        taskId,
                        session.namespace(),
                        session.sessionId(),
                        "main",
                        "turn-" + taskId,
                        "interaction-" + taskId,
                        "interaction-request-" + taskId,
                        "answer-" + taskId,
                        "input-" + taskId + "-r1",
                        AgentDefinition.DEFINITION_VERSION,
                        "B01",
                        "v1",
                        new CandidateThreshold(2),
                        TaskToolSurface.ASK_THRESHOLD);
        machine.begin(command);
        machine.accepted(
                taskId,
                new AcceptedAnswerReceipt(
                        command.answerRequestId(),
                        command.turnId(),
                        "RESPOND",
                        "accepted",
                        "cursor-" + taskId,
                        1L));
        return new Fixture(taskId, machine, new ConfirmationGate(machine));
    }

    private record Fixture(
            String taskId, ConfirmationStateMachine machine, ConfirmationGate gate) {
        private void confirm() {
            InteractionConfirmationSnapshot current = machine.current(taskId).orElseThrow();
            ConfirmationCommand command = current.command();
            InteractionConfirmationSnapshot confirmed =
                    machine.confirm(
                            taskId,
                            new VerifiedAnswer(
                                    command.sessionNamespace(),
                                    command.sessionId(),
                                    "main",
                                    command.turnId(),
                                    command.interactionId(),
                                    command.interactionRequestId(),
                                    command.answerRequestId(),
                                    2,
                                    "message-" + taskId,
                                    "resolved-" + taskId));
            gate.signal(confirmed);
        }
    }

    private static final class MemoryStore implements ConfirmationSnapshotStore {
        private final Map<String, InteractionConfirmationSnapshot> values = new HashMap<>();

        @Override
        public synchronized Optional<InteractionConfirmationSnapshot> find(String taskId) {
            return Optional.ofNullable(values.get(taskId));
        }

        @Override
        public synchronized List<InteractionConfirmationSnapshot> list() {
            return List.copyOf(values.values());
        }

        @Override
        public synchronized Optional<InteractionConfirmationSnapshot> saveIfVersion(
                InteractionConfirmationSnapshot snapshot, long expectedVersion) {
            long actual = find(snapshot.taskId()).map(InteractionConfirmationSnapshot::version).orElse(-1L);
            if (actual != expectedVersion) {
                return Optional.empty();
            }
            values.put(snapshot.taskId(), snapshot);
            return Optional.of(snapshot);
        }
    }
}
