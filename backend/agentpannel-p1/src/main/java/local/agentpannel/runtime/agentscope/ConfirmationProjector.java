package local.agentpannel.runtime.agentscope;

import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.EventFilter;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.EventStreamOptions;
import io.agentscope.durable.SessionEventSubscription;
import io.agentscope.durable.SessionStreamEvent;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import local.agentpannel.task.ConfirmationGate;
import local.agentpannel.task.ConfirmationConflictException;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.InteractionConfirmationSnapshot;

public final class ConfirmationProjector implements AutoCloseable {
    private static final AtomicInteger THREAD_SEQUENCE = new AtomicInteger();

    public record Diagnostic(String taskId, String eventType, String status, String reason) {}

    private final DurableSession session;
    private final DurableTurn turn;
    private final ConfirmationStateMachine stateMachine;
    private final ConfirmationGate gate;
    private final ConfirmationCredentialVerifier verifier;
    private final int pageSize;
    private final BiConsumer<String, TurnStatus> terminalObserver;
    private final ConfirmationLifecycleObserver lifecycleObserver;
    private final List<Diagnostic> diagnostics = new CopyOnWriteArrayList<>();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean rerunRequested = new AtomicBoolean();
    private final AtomicBoolean terminalRerunRequested = new AtomicBoolean();
    private final Object lifecycleMonitor = new Object();
    private final ExecutorService reconciler;
    private boolean reconciling;
    private CountDownLatch activeCompletion = new CountDownLatch(0);
    private volatile SessionEventSubscription subscription;
    private volatile String taskId;
    private volatile boolean closed;

    public ConfirmationProjector(
            DurableSession session,
            DurableTurn turn,
            ConfirmationStateMachine stateMachine,
            ConfirmationGate gate,
            ConfirmationCredentialVerifier verifier,
            int pageSize,
            BiConsumer<String, TurnStatus> terminalObserver) {
        this(
                session,
                turn,
                stateMachine,
                gate,
                verifier,
                pageSize,
                terminalObserver,
                ConfirmationLifecycleObserver.NOOP);
    }

    public ConfirmationProjector(
            DurableSession session,
            DurableTurn turn,
            ConfirmationStateMachine stateMachine,
            ConfirmationGate gate,
            ConfirmationCredentialVerifier verifier,
            int pageSize,
            BiConsumer<String, TurnStatus> terminalObserver,
            ConfirmationLifecycleObserver lifecycleObserver) {
        this.session = Objects.requireNonNull(session);
        this.turn = Objects.requireNonNull(turn);
        this.stateMachine = Objects.requireNonNull(stateMachine);
        this.gate = Objects.requireNonNull(gate);
        this.verifier =
                verifier == null ? new ConfirmationCredentialVerifier() : verifier;
        if (pageSize <= 0) {
            throw new IllegalArgumentException("projection page size must be positive");
        }
        this.pageSize = pageSize;
        this.terminalObserver =
                terminalObserver == null ? (ignoredTask, ignoredStatus) -> {} : terminalObserver;
        this.lifecycleObserver =
                lifecycleObserver == null
                        ? ConfirmationLifecycleObserver.NOOP
                        : lifecycleObserver;
        this.reconciler =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "confirmation-reconciler-"
                                                    + THREAD_SEQUENCE.incrementAndGet());
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    public void start(String taskId) {
        synchronized (lifecycleMonitor) {
            if (started.get()) {
                if (!closed) {
                    submitReconcile(taskId, "restart", false);
                }
                return;
            }
            this.taskId = Objects.requireNonNull(taskId);
            started.set(true);
        }
        recover(taskId);
        if (closed) {
            return;
        }
        EventFilter filter = new EventFilter("main", turn.turnId(), null);
        subscription =
                session.subscribeEvents(
                        filter,
                        EventStreamOptions.defaults(),
                        this::onStreamEvent);
    }

    public void recover(String taskId) {
        this.taskId = Objects.requireNonNull(taskId);
        reconcile(taskId, "recovery", false);
    }

    public void reconcileNow(String taskId) {
        if (closed) {
            return;
        }
        Future<?> completion =
                reconciler.submit(() -> reconcile(taskId, "manual", false));
        try {
            completion.get();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new ConfirmationStateException(
                    "interrupted while waiting for manual confirmation reconciliation", error);
        } catch (java.util.concurrent.ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new ConfirmationStateException(
                    "manual confirmation reconciliation failed", cause);
        }
    }

    void triggerNonBlockingReconcile(String taskId) {
        submitReconcile(taskId, "cancel-rejected-resume", true);
    }

    public void acceptStreamEvent(SessionStreamEvent event) {
        onStreamEvent(event);
    }

    public void triggerReconcile(String taskId) {
        submitReconcile(taskId, "external-reconcile", true);
    }

    public List<Diagnostic> diagnostics() {
        return List.copyOf(diagnostics);
    }

    @Override
    public void close() {
        closed = true;
        SessionEventSubscription current = subscription;
        if (current != null) {
            current.close();
        }
        reconciler.shutdownNow();
        try {
            reconciler.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    void onStreamEvent(SessionStreamEvent event) {
        if (closed || taskId == null) {
            return;
        }
        if (event instanceof SessionStreamEvent.SnapshotReset reset) {
            var targetTurn =
                    reset.snapshot().turns().stream()
                            .filter(view -> turn.turnId().equals(view.turnId()))
                            .findFirst();
            if (targetTurn.isPresent()) {
                var view = targetTurn.get();
                if (view.status() == TurnStatus.CANCELLED || view.cancellationRequested()) {
                    if (stateMachine.hasCancelStore()) {
                        if (view.status() == TurnStatus.CANCELLED) {
                            stateMachine.markCancelled(taskId);
                        } else {
                            stateMachine.observeFrameworkCancelling(taskId);
                        }
                    }
                    cancelInteraction(taskId, "snapshot-reset");
                    return;
                }
            }
            submitReconcile(taskId, "snapshot-reset", false);
            return;
        }
        if (!(event instanceof SessionStreamEvent.Committed committed)) {
            return;
        }
        if (!turn.turnId().equals(committed.event().turnId())) {
            return;
        }
        String type = committed.event().type();
        switch (type) {
            case "turn.cancel_requested", "turn.cancelled" ->
                    cancelInteraction(taskId, type);
            case "turn.failed", "turn.converted" ->
                    closeInteraction(taskId, type);
            case "interaction.resolved", "message.completed" ->
                    submitReconcile(taskId, type, false);
            case "turn.succeeded", "turn.waiting" ->
                    submitReconcile(taskId, type, "turn.succeeded".equals(type));
            default -> {
                // Other committed events do not advance confirmation projection.
            }
        }
    }

    private void submitReconcile(String taskId, String trigger, boolean notifyTerminal) {
        if (closed) {
            return;
        }
        try {
            reconciler.execute(
                    () -> {
                        try {
                            reconcile(taskId, trigger, notifyTerminal);
                        } catch (RuntimeException error) {
                            if (!closed) {
                                diagnostics.add(
                                        new Diagnostic(
                                                taskId,
                                                trigger,
                                                "RECONCILE_FAILED",
                                                error.getMessage()));
                            }
                        }
                    });
        } catch (java.util.concurrent.RejectedExecutionException ignored) {
            if (!closed) {
                diagnostics.add(
                        new Diagnostic(
                                taskId,
                                trigger,
                                "REJECTED",
                                "confirmation reconciler is not accepting work"));
            }
        }
    }

    private void reconcile(String taskId, String trigger, boolean notifyTerminal) {
        if (closed) {
            return;
        }
        if (notifyTerminal) {
            terminalRerunRequested.set(true);
        }
        CountDownLatch completion;
        synchronized (lifecycleMonitor) {
            if (closed) {
                return;
            }
            if (reconciling) {
                rerunRequested.set(true);
                return;
            }
            reconciling = true;
            completion = new CountDownLatch(1);
            activeCompletion = completion;
        }
        try {
            boolean pendingTerminal = notifyTerminal;
            do {
                rerunRequested.set(false);
                boolean notify =
                        pendingTerminal || terminalRerunRequested.getAndSet(false);
                reconcileOnce(taskId, trigger, notify);
                pendingTerminal = false;
            } while (rerunRequested.getAndSet(false) && !closed);
        } finally {
            boolean rerun;
            synchronized (lifecycleMonitor) {
                rerun = rerunRequested.getAndSet(false);
                reconciling = false;
                completion.countDown();
            }
            if (rerun && !closed) {
                reconcile(taskId, trigger, terminalRerunRequested.getAndSet(false));
            }
        }
    }

    private void reconcileOnce(String taskId, String trigger, boolean notifyTerminal) {
        InteractionConfirmationSnapshot snapshot = stateMachine.current(taskId).orElse(null);
        var turnView = turn.status();
        TurnStatus turnStatus = turnView.status();
        if (turnStatus == TurnStatus.CANCELLED) {
            if (stateMachine.hasCancelStore()) {
                stateMachine.markCancelled(taskId);
            }
            cancelInteraction(taskId, trigger + ":cancelled");
            return;
        }
        if (turnView.cancellationRequested()) {
            if (stateMachine.hasCancelStore()) {
                stateMachine.observeFrameworkCancelling(taskId);
            }
            cancelInteraction(taskId, trigger + ":cancelling");
            return;
        }
        if (stateMachine.isIrreversiblyCancelled(taskId)) {
            cancelInteraction(taskId, trigger + ":cancel-fenced");
            return;
        }
        if (stateMachine.hasTemporaryCancelPending(taskId)) {
            diagnostics.add(
                    new Diagnostic(
                            taskId,
                            trigger,
                            "CANCEL_PENDING_DEFERRED",
                            "temporary cancellation is pending framework decision"));
            return;
        }
        if (snapshot != null
                && snapshot.state() != InteractionConfirmationState.CONFIRMED
                && snapshot.state() != InteractionConfirmationState.CONFLICT
                && snapshot.state() != InteractionConfirmationState.CLOSED) {
            ConfirmationCredentialVerifier.VerificationOutcome outcome =
                    verifier.verify(
                            session,
                            turn,
                            session.key(),
                            turn.turnId(),
                            snapshot.command().interactionId(),
                            snapshot.command().interactionRequestId(),
                            snapshot.command().answerRequestId(),
                            pageSize);
            if (outcome.status() == ConfirmationCredentialVerifier.Status.VERIFIED) {
                if (turn.status().status() == TurnStatus.CANCELLED
                        || stateMachine.isIrreversiblyCancelled(taskId)) {
                    cancelInteraction(taskId, trigger + ":cancelled-before-commit");
                    snapshot = stateMachine.current(taskId).orElse(snapshot);
                } else if (stateMachine.hasTemporaryCancelPending(taskId)) {
                    diagnostics.add(
                            new Diagnostic(
                                    taskId,
                                    trigger,
                                    "CANCEL_PENDING_DEFERRED",
                                    "temporary cancellation started before confirm commit"));
                    return;
                } else {
                    lifecycleObserver.at(
                            ConfirmationLifecycleObserver.CommitPoint.BEFORE_CONFIRM_COMMIT,
                            taskId);
                    if (stateMachine.hasTemporaryCancelPending(taskId)) {
                        diagnostics.add(
                                new Diagnostic(
                                        taskId,
                                        trigger,
                                        "CANCEL_PENDING_DEFERRED",
                                        "temporary cancellation became pending before confirm"));
                        return;
                    }
                    try {
                        snapshot = stateMachine.confirm(taskId, outcome.answer());
                        lifecycleObserver.at(
                                ConfirmationLifecycleObserver.CommitPoint.AFTER_CONFIRM_COMMIT,
                                taskId);
                    } catch (ConfirmationConflictException error) {
                        diagnostics.add(
                                new Diagnostic(
                                        taskId,
                                        trigger,
                                        outcome.status().name(),
                                        error.getMessage()));
                        snapshot = stateMachine.conflict(taskId);
                    } catch (ConfirmationStateException error) {
                        diagnostics.add(
                                new Diagnostic(
                                        taskId,
                                        trigger,
                                        outcome.status().name(),
                                        error.getMessage()));
                    }
                }
            } else if (outcome.status()
                            == ConfirmationCredentialVerifier.Status.CONFLICT
                    || outcome.status() == ConfirmationCredentialVerifier.Status.INVALID) {
                diagnostics.add(
                        new Diagnostic(
                                taskId,
                                trigger,
                                outcome.status().name(),
                                outcome.reason()));
                snapshot = stateMachine.conflict(taskId);
            }
        }
        if (snapshot != null) {
            gate.signal(snapshot);
        }
        TurnStatus latest = turn.status().status();
        if (latest == TurnStatus.CANCELLED) {
            if (stateMachine.hasCancelStore()) {
                stateMachine.markCancelled(taskId);
            }
            cancelInteraction(taskId, trigger + ":cancelled-after-projection");
        } else if ((notifyTerminal
                        || trigger.equals("recovery")
                        || trigger.equals("turn.succeeded"))
                && latest == TurnStatus.SUCCEEDED) {
            terminalObserver.accept(taskId, latest);
        }
    }

    private void cancelInteraction(String taskId, String trigger) {
        stateMachine.raiseCancelFence(taskId);
        gate.cancel(taskId);
        closeInteraction(taskId, trigger);
    }

    private void closeInteraction(String taskId, String trigger) {
        try {
            InteractionConfirmationSnapshot closed = stateMachine.close(taskId);
            gate.signal(closed);
        } catch (ConfirmationStateException error) {
            diagnostics.add(
                    new Diagnostic(
                            taskId,
                            trigger,
                            "CLOSE_FAILED",
                            error.getMessage()));
        }
    }

}
