package local.agentpannel.task;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

public final class ConfirmationGate {
    private static final long MAX_BUDGET_NANOS = Long.MAX_VALUE / 4;

    public record WaitKey(
            String taskId, String interactionId, String answerRequestId) {}

    public record WaitEvent(
            WaitKey key, InteractionConfirmationState state) {}

    private final ConfirmationStateMachine stateMachine;
    private final Object monitor = new Object();
    private final Map<WaitKey, Set<CompletableFuture<ConfirmationGateOutcome>>> waiters =
            new ConcurrentHashMap<>();
    private final Consumer<WaitEvent> waitObserver;

    public ConfirmationGate(ConfirmationStateMachine stateMachine) {
        this(stateMachine, ignored -> {});
    }

    public ConfirmationGate(
            ConfirmationStateMachine stateMachine, Consumer<WaitEvent> waitObserver) {
        this.stateMachine = Objects.requireNonNull(stateMachine);
        this.waitObserver = Objects.requireNonNull(waitObserver);
    }

    public Mono<ConfirmationGateOutcome> await(
            String taskId,
            String interactionId,
            String answerRequestId,
            Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("confirmation wait timeout must be positive");
        }
        long budgetNanos = budgetNanos(timeout);
        long startedNanos = System.nanoTime();
        return awaitBudget(
                taskId,
                interactionId,
                answerRequestId,
                startedNanos,
                budgetNanos);
    }

    private Mono<ConfirmationGateOutcome> awaitBudget(
            String taskId,
            String interactionId,
            String answerRequestId,
            long startedNanos,
            long budgetNanos) {
        WaitKey key = new WaitKey(taskId, interactionId, answerRequestId);
        InteractionConfirmationSnapshot initial =
                stateMachine.current(taskId).orElse(null);
        InteractionConfirmationState observedState =
                initial != null ? initial.state() : InteractionConfirmationState.PENDING;
        if (budgetExceeded(startedNanos, budgetNanos)) {
            return Mono.just(ConfirmationGateOutcome.timeout(observedState));
        }
        ConfirmationGateOutcome immediate = immediateOutcome(initial, interactionId, answerRequestId);
        if (immediate != null) {
            return Mono.just(immediate);
        }
        CompletableFuture<ConfirmationGateOutcome> waiter = new CompletableFuture<>();
        synchronized (monitor) {
            if (budgetExceeded(startedNanos, budgetNanos)) {
                return Mono.just(ConfirmationGateOutcome.timeout(observedState));
            }
            waiters.computeIfAbsent(key, ignored -> new LinkedHashSet<>()).add(waiter);
        }

        try {
            InteractionConfirmationSnapshot afterRegistration =
                    stateMachine.current(taskId).orElse(null);
            if (afterRegistration != null) {
                observedState = afterRegistration.state();
            }
            if (budgetExceeded(startedNanos, budgetNanos)) {
                removeWaiter(key, waiter);
                return Mono.just(ConfirmationGateOutcome.timeout(observedState));
            }
            immediate = immediateOutcome(afterRegistration, interactionId, answerRequestId);
            if (immediate != null) {
                removeWaiter(key, waiter);
                waiter.complete(immediate);
                return Mono.just(immediate);
            }
            waitObserver.accept(new WaitEvent(key, observedState));
        } catch (RuntimeException error) {
            removeWaiter(key, waiter);
            return Mono.error(error);
        }
        long remainingNanos = remainingNanos(startedNanos, budgetNanos);
        if (remainingNanos <= 0L) {
            removeWaiter(key, waiter);
            return Mono.just(ConfirmationGateOutcome.timeout(latestState(taskId)));
        }
        return Mono.fromFuture(waiter)
                .timeout(Duration.ofNanos(remainingNanos))
                .onErrorResume(
                        TimeoutException.class,
                        error ->
                                Mono.just(
                                        ConfirmationGateOutcome.timeout(
                                                latestState(taskId))))
                .onErrorResume(
                        error ->
                                Mono.just(
                                        ConfirmationGateOutcome.notYetAvailable(
                                                latestState(taskId))))
                .doOnSuccess(ignored -> removeWaiter(key, waiter))
                .doOnError(ignored -> removeWaiter(key, waiter))
                .doOnCancel(() -> removeWaiter(key, waiter))
                .doFinally(ignored -> removeWaiter(key, waiter));
    }

    public Mono<ConfirmationGateOutcome> awaitCurrent(
            String taskId, Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("confirmation wait timeout must be positive");
        }
        long budgetNanos = budgetNanos(timeout);
        return Mono.defer(
                        () -> {
                            long startedNanos = System.nanoTime();
                            if (stateMachine.isIrreversiblyCancelled(taskId)) {
                                return Mono.just(cancelledOutcome());
                            }
                            WaitKey key = currentKey(taskId).orElse(null);
                            if (key == null) {
                                if (budgetExceeded(startedNanos, budgetNanos)) {
                                    return Mono.just(
                                            ConfirmationGateOutcome.timeout(
                                                    latestState(taskId)));
                                }
                                return Mono.just(
                                        ConfirmationGateOutcome.notYetAvailable(
                                                InteractionConfirmationState.PENDING));
                            }
                            long remainingNanos = remainingNanos(startedNanos, budgetNanos);
                            if (remainingNanos <= 0L) {
                                return Mono.just(
                                        ConfirmationGateOutcome.timeout(
                                                latestState(taskId)));
                            }
                            return awaitBudget(
                                    key.taskId(),
                                    key.interactionId(),
                                    key.answerRequestId(),
                                    startedNanos,
                                    budgetNanos);
                        })
                .subscribeOn(Schedulers.boundedElastic());
    }

    public boolean isExecutionPermitted(String taskId) {
        return stateMachine.isExecutionPermitted(taskId);
    }

    public void cancel(String taskId) {
        List<CompletableFuture<ConfirmationGateOutcome>> completed = new ArrayList<>();
        synchronized (monitor) {
            for (Map.Entry<WaitKey, Set<CompletableFuture<ConfirmationGateOutcome>>> entry :
                    new ArrayList<>(waiters.entrySet())) {
                if (entry.getKey().taskId().equals(taskId)) {
                    completed.addAll(entry.getValue());
                    waiters.remove(entry.getKey());
                }
            }
        }
        ConfirmationGateOutcome outcome = cancelledOutcome();
        completed.forEach(waiter -> waiter.complete(outcome));
    }

    public java.util.Optional<WaitKey> currentKey(String taskId) {
        return stateMachine
                .current(taskId)
                .map(
                        snapshot ->
                                new WaitKey(
                                        snapshot.taskId(),
                                        snapshot.command().interactionId(),
                                        snapshot.command().answerRequestId()));
    }

    public void signal(InteractionConfirmationSnapshot snapshot) {
        if (snapshot == null) {
            return;
        }
        List<CompletableFuture<ConfirmationGateOutcome>> completed = new ArrayList<>();
        ConfirmationGateOutcome outcome;
        synchronized (monitor) {
            boolean cancelled = stateMachine.isIrreversiblyCancelled(snapshot.taskId());
            if (cancelled) {
                outcome = cancelledOutcome();
            } else if (stateMachine.hasTemporaryCancelPending(snapshot.taskId())
                    && snapshot.state() == InteractionConfirmationState.CONFIRMED) {
                outcome = null;
            } else {
                outcome = terminalOutcome(snapshot);
            }
            if (outcome != null) {
                ConfirmationGateOutcome toComplete = outcome;
                for (Map.Entry<WaitKey, Set<CompletableFuture<ConfirmationGateOutcome>>> entry :
                        new ArrayList<>(waiters.entrySet())) {
                    WaitKey key = entry.getKey();
                    boolean sameTask = snapshot.taskId().equals(key.taskId());
                    boolean sameInteraction =
                            cancelled
                                    || (snapshot.command()
                                                    .interactionId()
                                                    .equals(key.interactionId())
                                            && snapshot.command()
                                                    .answerRequestId()
                                                    .equals(key.answerRequestId()));
                    if (sameTask && sameInteraction) {
                        completed.addAll(entry.getValue());
                        waiters.remove(key);
                    }
                }
            }
        }
        completed.forEach(waiter -> waiter.complete(outcome));
    }

    public void resumeAfterCancelRejection(String taskId) {
        if (taskId == null || stateMachine.isIrreversiblyCancelled(taskId)) {
            return;
        }
        stateMachine.current(taskId).ifPresent(this::signal);
    }

    private static ConfirmationGateOutcome cancelledOutcome() {
        return ConfirmationGateOutcome.closed(
                InteractionConfirmationState.CLOSED,
                "task cancellation fence is raised; tool execution is not permitted");
    }

    private static long budgetNanos(Duration timeout) {
        try {
            return Math.min(timeout.toNanos(), MAX_BUDGET_NANOS);
        } catch (ArithmeticException overflow) {
            return MAX_BUDGET_NANOS;
        }
    }

    private static long remainingNanos(long startedNanos, long budgetNanos) {
        return budgetNanos - (System.nanoTime() - startedNanos);
    }

    private static boolean budgetExceeded(long startedNanos, long budgetNanos) {
        return remainingNanos(startedNanos, budgetNanos) <= 0L;
    }

    public int waitingCount() {
        synchronized (monitor) {
            return waiters.values().stream().mapToInt(Set::size).sum();
        }
    }

    private ConfirmationGateOutcome terminalOutcome(
            InteractionConfirmationSnapshot snapshot) {
        if (snapshot.state() == InteractionConfirmationState.CONFIRMED) {
            return ConfirmationGateOutcome.confirmed(snapshot.reviewInput());
        }
        if (snapshot.state() == InteractionConfirmationState.CLOSED) {
            return ConfirmationGateOutcome.closed(
                    snapshot.state(), "interaction confirmation is closed");
        }
        if (snapshot.state() == InteractionConfirmationState.CONFLICT) {
            return ConfirmationGateOutcome.conflict(
                    snapshot.state(), "interaction confirmation has a projection conflict");
        }
        return null;
    }

    private ConfirmationGateOutcome immediateOutcome(
            InteractionConfirmationSnapshot snapshot,
            String interactionId,
            String answerRequestId) {
        String taskId = snapshot != null ? snapshot.taskId() : null;
        if (taskId != null && stateMachine.isIrreversiblyCancelled(taskId)) {
            return cancelledOutcome();
        }
        if (taskId != null && stateMachine.hasTemporaryCancelPending(taskId)) {
            if (snapshot == null
                    || (snapshot.state() != InteractionConfirmationState.CLOSED
                            && snapshot.state() != InteractionConfirmationState.CONFLICT)) {
                if (snapshot != null
                        && (!snapshot.command().interactionId().equals(interactionId)
                                || !snapshot.command().answerRequestId().equals(answerRequestId))) {
                    return ConfirmationGateOutcome.notYetAvailable(
                            InteractionConfirmationState.PENDING);
                }
                return null;
            }
        }
        if (snapshot == null
                || !snapshot.command().interactionId().equals(interactionId)
                || !snapshot.command().answerRequestId().equals(answerRequestId)) {
            return ConfirmationGateOutcome.notYetAvailable(
                    InteractionConfirmationState.PENDING);
        }
        ConfirmationGateOutcome terminal = terminalOutcome(snapshot);
        if (terminal != null) {
            return terminal;
        }
        if (snapshot.state() == InteractionConfirmationState.SUBMITTING
                || snapshot.state() == InteractionConfirmationState.ACCEPTED
                || snapshot.state() == InteractionConfirmationState.RECONCILING) {
            return null;
        }
        return ConfirmationGateOutcome.notYetAvailable(snapshot.state());
    }

    private void removeWaiter(
            WaitKey key, CompletableFuture<ConfirmationGateOutcome> waiter) {
        synchronized (monitor) {
            Set<CompletableFuture<ConfirmationGateOutcome>> values = waiters.get(key);
            if (values == null) {
                return;
            }
            values.remove(waiter);
            if (values.isEmpty()) {
                waiters.remove(key);
            }
        }
    }

    private InteractionConfirmationState latestState(String taskId) {
        return stateMachine.current(taskId)
                .map(InteractionConfirmationSnapshot::state)
                .orElse(InteractionConfirmationState.PENDING);
    }
}
