package local.agentpannel.task;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import local.agentpannel.review.ReviewInput;

public final class ConfirmationStateMachine implements TaskExecutionPermission {
    public enum CancelClearResult {
        CLEARED,
        STALE_REQUEST,
        ALREADY_IRREVERSIBLE
    }

    public record DispatchClaim(
            InteractionConfirmationSnapshot snapshot, boolean dispatchLeader) {}

    public record CancelClaim(
            TaskCancelRecord record,
            boolean dispatchLeader,
            boolean alreadyCancelled,
            boolean reconciling) {}

    private final ConfirmationSnapshotStore store;
    private final TaskCancelStore cancelStore;
    private final ConcurrentMap<String, Object> taskLocks = new ConcurrentHashMap<>();
    private final Set<String> cancelFences = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<String, TaskCancelStatus> cancelStatuses =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Set<CompletableFuture<Boolean>>>
            temporaryCancelWaiters = new ConcurrentHashMap<>();

    public ConfirmationStateMachine(ConfirmationSnapshotStore store) {
        this(store, null);
    }

    public ConfirmationStateMachine(
            ConfirmationSnapshotStore store, JsonTaskCancelStore cancelStore) {
        this(store, (TaskCancelStore) cancelStore);
    }

    public ConfirmationStateMachine(
            ConfirmationSnapshotStore store, TaskCancelStore cancelStore) {
        this.store = java.util.Objects.requireNonNull(store);
        this.cancelStore = cancelStore;
    }

    public Optional<InteractionConfirmationSnapshot> current(String taskId) {
        return store.find(taskId);
    }

    public InteractionConfirmationSnapshot begin(ConfirmationCommand command) {
        return beginDispatch(command).snapshot();
    }

    public DispatchClaim beginDispatch(ConfirmationCommand command) {
        if (command == null) {
            throw new ConfirmationStateException("confirmation command is required");
        }
        synchronized (lock(command.taskId())) {
            if (cancelFences.contains(command.taskId())
                    || cancelStatuses.getOrDefault(command.taskId(), TaskCancelStatus.NONE)
                            .blocksExecution()) {
                throw new ConfirmationStateException(
                        "task cancellation fence is raised; answer dispatch is forbidden");
            }
            Optional<InteractionConfirmationSnapshot> existing = store.find(command.taskId());
            if (existing.isPresent()) {
                InteractionConfirmationSnapshot snapshot = existing.get();
                if (!sameCommand(snapshot.command(), command)) {
                    throw new ConfirmationConflictException(
                            "confirmation slot is already occupied by a different answer request");
                }
                if (snapshot.state() == InteractionConfirmationState.CLOSED) {
                    throw new ConfirmationConflictException(
                            "closed interaction cannot accept a new answer request");
                }
                if (snapshot.state() == InteractionConfirmationState.CONFLICT) {
                    throw new ConfirmationConflictException(
                            "conflicting interaction cannot accept a new answer request");
                }
                if (snapshot.state() == InteractionConfirmationState.PENDING) {
                    return new DispatchClaim(
                            save(
                                    new InteractionConfirmationSnapshot(
                                            snapshot.command(),
                                            InteractionConfirmationState.SUBMITTING,
                                            snapshot.acceptedReceipt(),
                                            snapshot.verifiedAnswer(),
                                            snapshot.reviewInput(),
                                            snapshot.version() + 1)),
                            true);
                }
                return new DispatchClaim(snapshot, false);
            }

            InteractionConfirmationSnapshot pending =
                    new InteractionConfirmationSnapshot(
                            command,
                            InteractionConfirmationState.PENDING,
                            null,
                            null,
                            null,
                            0);
            save(pending);
            return new DispatchClaim(
                    save(
                            new InteractionConfirmationSnapshot(
                                    command,
                                    InteractionConfirmationState.SUBMITTING,
                                    null,
                                    null,
                                    null,
                                    1)),
                    true);
        }
    }

    public InteractionConfirmationSnapshot accepted(
            String taskId, AcceptedAnswerReceipt receipt) {
        if (receipt == null) {
            throw new ConfirmationStateException("accepted receipt is required");
        }
        if (!"accepted".equalsIgnoreCase(receipt.status())) {
            throw new ConfirmationStateException(
                    "framework receipt is not an accepted receipt");
        }
        synchronized (lock(taskId)) {
            InteractionConfirmationSnapshot current = require(taskId);
            if (!current.command().answerRequestId().equals(receipt.requestId())
                    || !current.command().turnId().equals(receipt.turnId())) {
                throw new ConfirmationStateException(
                        "accepted receipt does not match the occupied answer slot");
            }
            if (current.state() == InteractionConfirmationState.CLOSED
                    || current.state() == InteractionConfirmationState.CONFLICT
                    || receipt.equals(current.acceptedReceipt())) {
                return current;
            }
            if (current.state() == InteractionConfirmationState.CONFIRMED) {
                return save(
                        new InteractionConfirmationSnapshot(
                                current.command(),
                                current.state(),
                                receipt,
                                current.verifiedAnswer(),
                                current.reviewInput(),
                                current.version() + 1));
            }
            if (current.state() == InteractionConfirmationState.PENDING) {
                throw new ConfirmationStateException(
                        "accepted receipt arrived before the submission slot was claimed");
            }
            InteractionConfirmationState nextState =
                    current.state() == InteractionConfirmationState.SUBMITTING
                            ? InteractionConfirmationState.ACCEPTED
                            : current.state();
            return save(
                    new InteractionConfirmationSnapshot(
                            current.command(),
                            nextState,
                            receipt,
                            current.verifiedAnswer(),
                            current.reviewInput(),
                            current.version() + 1));
        }
    }

    public InteractionConfirmationSnapshot reconciling(String taskId) {
        synchronized (lock(taskId)) {
            InteractionConfirmationSnapshot current = require(taskId);
            if (current.state() == InteractionConfirmationState.CLOSED
                    || current.state() == InteractionConfirmationState.CONFIRMED
                    || current.state() == InteractionConfirmationState.CONFLICT
                    || current.state() == InteractionConfirmationState.RECONCILING) {
                return current;
            }
            if (current.state() != InteractionConfirmationState.SUBMITTING) {
                throw new ConfirmationStateException(
                        "only an in-flight submission can enter RECONCILING");
            }
            return save(
                    new InteractionConfirmationSnapshot(
                            current.command(),
                            InteractionConfirmationState.RECONCILING,
                            current.acceptedReceipt(),
                            current.verifiedAnswer(),
                            current.reviewInput(),
                            current.version() + 1));
        }
    }

    public InteractionConfirmationSnapshot confirm(
            String taskId, VerifiedAnswer verifiedAnswer) {
        if (verifiedAnswer == null) {
            throw new ConfirmationStateException("verified answer is required");
        }
        synchronized (lock(taskId)) {
            InteractionConfirmationSnapshot current = require(taskId);
            requireVerifiedIdentity(current.command(), verifiedAnswer);
            if (cancelStatuses.get(taskId) == TaskCancelStatus.CANCEL_REQUESTED) {
                throw new ConfirmationStateException(
                        "task cancellation request is pending");
            }
            if (cancelFences.contains(taskId)) {
                return closeUnderLock(current);
            }
            if (current.state() == InteractionConfirmationState.CLOSED) {
                return current;
            }
            if (current.state() == InteractionConfirmationState.CONFLICT) {
                throw new ConfirmationConflictException(
                        "conflicting interaction cannot be confirmed");
            }
            if (current.state() == InteractionConfirmationState.CONFIRMED) {
                if (current.verifiedAnswer().threshold() != verifiedAnswer.threshold()) {
                    throw new ConfirmationConflictException(
                            "a second conflicting verified answer cannot replace confirmation");
                }
                return current;
            }
            if (current.state() == InteractionConfirmationState.PENDING) {
                throw new ConfirmationConflictException(
                        "verified answer cannot bypass the submission slot");
            }
            if (current.command().candidateThreshold().value()
                    != verifiedAnswer.threshold()) {
                throw new ConfirmationConflictException(
                        "verified answer threshold conflicts with the submitted candidate threshold");
            }

            ReviewInput frozen =
                    ReviewInput.confirmed(
                            current.command().taskId(),
                            current.command().inputRevision(),
                            current.command().definitionVersion(),
                            current.command().batchId(),
                            current.command().dataVersion(),
                            verifiedAnswer.threshold(),
                            verifiedAnswer.confirmationRef());
            return save(
                    new InteractionConfirmationSnapshot(
                            current.command(),
                            InteractionConfirmationState.CONFIRMED,
                            current.acceptedReceipt(),
                            verifiedAnswer,
                            frozen,
                            current.version() + 1));
        }
    }

    public InteractionConfirmationSnapshot conflict(String taskId) {
        synchronized (lock(taskId)) {
            InteractionConfirmationSnapshot current = require(taskId);
            if (current.state() == InteractionConfirmationState.CONFIRMED
                    || current.state() == InteractionConfirmationState.CLOSED
                    || current.state() == InteractionConfirmationState.CONFLICT) {
                return current;
            }
            return save(
                    new InteractionConfirmationSnapshot(
                            current.command(),
                            InteractionConfirmationState.CONFLICT,
                            current.acceptedReceipt(),
                            current.verifiedAnswer(),
                            current.reviewInput(),
                            current.version() + 1));
        }
    }

    public InteractionConfirmationSnapshot close(String taskId) {
        synchronized (lock(taskId)) {
            InteractionConfirmationSnapshot current = require(taskId);
            return closeUnderLock(current);
        }
    }

    public void raiseCancelFence(String taskId) {
        synchronized (lock(taskId)) {
            cancelFences.add(taskId);
            completeTemporaryCancelWaitersUnderLock(taskId, false);
            store.find(taskId).ifPresent(this::closeUnderLock);
        }
    }

    public CancelClaim claimCancel(String taskId, String requestId) {
        if (taskId == null || taskId.isBlank() || requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("cancel taskId and requestId must not be blank");
        }
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            TaskCancelStatus status = current.status();
            long nextVersion = current.version() + 1;
            switch (status) {
                case CANCELLED -> {
                    return new CancelClaim(current, false, true, false);
                }
                case CANCEL_ACCEPTED -> {
                    return new CancelClaim(current, false, true, false);
                }
                case CANCEL_RECONCILING -> {
                    if (!requestId.equals(current.requestId())) {
                        throw new ConfirmationConflictException(
                                "task cancellation slot is occupied by an unreconciled request");
                    }
                    persistCancelUnderLock(
                            taskId, TaskCancelStatus.CANCEL_RECONCILING, requestId, nextVersion);
                    cancelFences.add(taskId);
                    return new CancelClaim(
                            currentCancelRecordUnderLock(taskId), false, false, true);
                }
                case CANCEL_REQUESTED -> {
                    if (!requestId.equals(current.requestId())) {
                        throw new ConfirmationConflictException(
                                "task cancellation slot is already occupied by another requestId");
                    }
                    return new CancelClaim(current, false, false, false);
                }
                default -> {
                    TaskCancelRecord saved =
                            persistCancelUnderLock(
                                    taskId,
                                    TaskCancelStatus.CANCEL_REQUESTED,
                                    requestId,
                                    nextVersion);
                    return new CancelClaim(saved, true, false, false);
                }
            }
        }
    }

    public void markCancelRequested(String taskId, String requestId) {
        claimCancel(taskId, requestId);
    }

    public void markCancelAccepted(String taskId, String requestId) {
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            if (current.status() == TaskCancelStatus.CANCELLED) {
                cancelFences.add(taskId);
                return;
            }
            String effectiveRequestId = requestId != null ? requestId : current.requestId();
            persistCancelUnderLock(
                    taskId,
                    TaskCancelStatus.CANCEL_ACCEPTED,
                    effectiveRequestId,
                    current.version() + 1);
            cancelFences.add(taskId);
            completeTemporaryCancelWaitersUnderLock(taskId, false);
        }
    }

    public boolean markCancelAcceptedForCommand(
            String taskId, String requestId, long expectedVersion) {
        boolean accepted;
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            if (current.status() == TaskCancelStatus.CANCELLED) {
                cancelFences.add(taskId);
                completeTemporaryCancelWaitersUnderLock(taskId, false);
                return false;
            }
            if (current.status() == TaskCancelStatus.CANCEL_ACCEPTED
                    && java.util.Objects.equals(requestId, current.requestId())) {
                cancelFences.add(taskId);
                return true;
            }
            boolean matchesRequested =
                    current.status() == TaskCancelStatus.CANCEL_REQUESTED
                            && requestId != null
                            && requestId.equals(current.requestId())
                            && current.version() == expectedVersion;
            boolean matchesReconciling =
                    current.status() == TaskCancelStatus.CANCEL_RECONCILING
                            && requestId != null
                            && requestId.equals(current.requestId())
                            && current.version() >= expectedVersion;
            if (!matchesRequested && !matchesReconciling) {
                return false;
            }
            persistCancelUnderLock(
                    taskId,
                    TaskCancelStatus.CANCEL_ACCEPTED,
                    requestId,
                    current.version() + 1);
            cancelFences.add(taskId);
            accepted = true;
        }
        if (accepted) {
            completeTemporaryCancelWaiters(taskId, false);
        }
        return accepted;
    }

    public void markCancelReconciling(String taskId, String requestId) {
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            if (current.status() == TaskCancelStatus.CANCELLED
                    || current.status() == TaskCancelStatus.CANCEL_ACCEPTED) {
                cancelFences.add(taskId);
                return;
            }
            String effectiveRequestId = requestId != null ? requestId : current.requestId();
            persistCancelUnderLock(
                    taskId,
                    TaskCancelStatus.CANCEL_RECONCILING,
                    effectiveRequestId,
                    current.version() + 1);
            cancelFences.add(taskId);
            completeTemporaryCancelWaitersUnderLock(taskId, false);
        }
    }

    public boolean markCancelReconcilingForCommand(
            String taskId, String requestId, long expectedVersion) {
        boolean reconciling;
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            if (current.status() == TaskCancelStatus.CANCELLED
                    || current.status() == TaskCancelStatus.CANCEL_ACCEPTED) {
                cancelFences.add(taskId);
                completeTemporaryCancelWaitersUnderLock(taskId, false);
                return false;
            }
            if (current.status() == TaskCancelStatus.CANCEL_RECONCILING
                    && requestId != null
                    && requestId.equals(current.requestId())
                    && current.version() >= expectedVersion) {
                cancelFences.add(taskId);
                return true;
            }
            if (current.status() != TaskCancelStatus.CANCEL_REQUESTED
                    || requestId == null
                    || !requestId.equals(current.requestId())
                    || current.version() != expectedVersion) {
                return false;
            }
            persistCancelUnderLock(
                    taskId,
                    TaskCancelStatus.CANCEL_RECONCILING,
                    requestId,
                    current.version() + 1);
            cancelFences.add(taskId);
            reconciling = true;
        }
        if (reconciling) {
            completeTemporaryCancelWaiters(taskId, false);
        }
        return reconciling;
    }

    public void markCancelled(String taskId) {
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            if (current.status() != TaskCancelStatus.CANCELLED) {
                persistCancelUnderLock(
                        taskId,
                        TaskCancelStatus.CANCELLED,
                        current.requestId(),
                        current.version() + 1);
            }
            cancelFences.add(taskId);
            completeTemporaryCancelWaitersUnderLock(taskId, false);
        }
    }

    public void observeFrameworkCancelling(String taskId) {
        boolean changed = false;
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            if (current.status() == TaskCancelStatus.CANCELLED
                    || current.status() == TaskCancelStatus.CANCEL_ACCEPTED) {
                cancelFences.add(taskId);
                completeTemporaryCancelWaitersUnderLock(taskId, false);
                return;
            }
            String requestId =
                    current.requestId() != null
                            ? current.requestId()
                            : taskId + "-cancel-observed";
            persistCancelUnderLock(
                    taskId,
                    TaskCancelStatus.CANCEL_ACCEPTED,
                    requestId,
                    current.version() + 1);
            cancelFences.add(taskId);
            changed = true;
        }
        if (changed) {
            completeTemporaryCancelWaiters(taskId, false);
        }
    }

    public void restoreCancelFence(String taskId, TaskCancelStatus persisted) {
        synchronized (lock(taskId)) {
            if (persisted != null && persisted.blocksExecution()) {
                TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
                if (statusRank(persisted) > statusRank(current.status())) {
                    persistCancelUnderLock(
                            taskId, persisted, current.requestId(), current.version() + 1);
                } else {
                    cancelStatuses.put(taskId, current.status());
                }
                TaskCancelStatus effective = cancelStatuses.get(taskId);
                if (effective == TaskCancelStatus.CANCEL_REQUESTED) {
                    cancelFences.remove(taskId);
                } else {
                    cancelFences.add(taskId);
                    completeTemporaryCancelWaitersUnderLock(taskId, false);
                    store.find(taskId).ifPresent(this::closeUnderLock);
                }
            }
        }
    }

    public CancelClearResult clearTemporaryCancelRequest(String taskId) {
        synchronized (lock(taskId)) {
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            return clearTemporaryCancelRequest(
                    taskId, current.requestId(), current.version());
        }
    }

    public CancelClearResult clearTemporaryCancelRequest(
            String taskId, String requestId, long expectedVersion) {
        synchronized (lock(taskId)) {
            TaskCancelStatus memoryStatus = cancelStatuses.get(taskId);
            if (cancelFences.contains(taskId)
                    || memoryStatus == TaskCancelStatus.CANCEL_RECONCILING
                    || memoryStatus == TaskCancelStatus.CANCEL_ACCEPTED
                    || memoryStatus == TaskCancelStatus.CANCELLED) {
                return CancelClearResult.ALREADY_IRREVERSIBLE;
            }
            TaskCancelRecord current = currentCancelRecordUnderLock(taskId);
            if (current.status() == TaskCancelStatus.CANCEL_RECONCILING
                    || current.status() == TaskCancelStatus.CANCEL_ACCEPTED
                    || current.status() == TaskCancelStatus.CANCELLED) {
                cancelFences.add(taskId);
                completeTemporaryCancelWaitersUnderLock(taskId, false);
                return CancelClearResult.ALREADY_IRREVERSIBLE;
            }
            if (current.status() != TaskCancelStatus.CANCEL_REQUESTED
                    || requestId == null
                    || !requestId.equals(current.requestId())
                    || current.version() != expectedVersion) {
                return CancelClearResult.STALE_REQUEST;
            }
            persistCancelUnderLock(
                    taskId, TaskCancelStatus.NONE, null, expectedVersion + 1);
        }
        completeTemporaryCancelWaiters(taskId, true);
        return CancelClearResult.CLEARED;
    }

    private TaskCancelRecord currentCancelRecordUnderLock(String taskId) {
        TaskCancelStatus memoryStatus = cancelStatuses.get(taskId);
        if (cancelStore == null) {
            return new TaskCancelRecord(
                    taskId,
                    memoryStatus == null ? TaskCancelStatus.NONE : memoryStatus,
                    null,
                    0L,
                    System.currentTimeMillis());
        }
        TaskCancelRecord persisted = cancelStore.find(taskId).orElse(null);
        if (persisted == null) {
            return TaskCancelRecord.none(taskId);
        }
        TaskCancelStatus merged = persisted.status();
        if (memoryStatus != null && statusRank(memoryStatus) > statusRank(merged)) {
            merged = memoryStatus;
        }
        return new TaskCancelRecord(
                taskId, merged, persisted.requestId(), persisted.version(), persisted.updatedAtEpochMs());
    }

    private TaskCancelRecord persistCancelUnderLock(
            String taskId, TaskCancelStatus status, String requestId, long version) {
        TaskCancelRecord saved =
                cancelStore != null
                        ? requireCancelStore().save(taskId, status, requestId, version)
                        : new TaskCancelRecord(
                                taskId, status, requestId, version, System.currentTimeMillis());
        cancelStatuses.put(taskId, saved.status());
        if (saved.status().blocksExecution()) {
            if (saved.status() != TaskCancelStatus.CANCEL_REQUESTED) {
                cancelFences.add(taskId);
            }
        } else {
            cancelFences.remove(taskId);
        }
        return saved;
    }

    private static int statusRank(TaskCancelStatus status) {
        return switch (status) {
            case NONE -> 0;
            case CANCEL_REQUESTED -> 1;
            case CANCEL_RECONCILING -> 2;
            case CANCEL_ACCEPTED -> 3;
            case CANCELLED -> 4;
        };
    }

    public Optional<TaskCancelRecord> cancelRecord(String taskId) {
        if (cancelStore == null) {
            return Optional.ofNullable(
                    cancelStatuses.containsKey(taskId)
                            ? new TaskCancelRecord(
                                    taskId,
                                    cancelStatuses.get(taskId),
                                    null,
                                    0L,
                                    System.currentTimeMillis())
                            : null);
        }
        return cancelStore.find(taskId).map(
                record -> {
                    TaskCancelStatus memory = cancelStatuses.get(taskId);
                    if (memory != null && statusRank(memory) > statusRank(record.status())) {
                        return new TaskCancelRecord(
                                taskId, memory, record.requestId(), record.version(), record.updatedAtEpochMs());
                    }
                    return record;
                });
    }

    public boolean hasCancelStore() {
        return cancelStore != null;
    }

    @Override
    public boolean tryAcquireRuleExecution(
            String taskId, String turnId, String runId, String toolCallId) {
        return decideRuleExecution(taskId, turnId, runId, toolCallId)
                == RuleExecutionDecision.GRANTED;
    }

    @Override
    public RuleExecutionDecision decideRuleExecution(
            String taskId, String turnId, String runId, String toolCallId) {
        if (taskId == null) {
            return RuleExecutionDecision.CANCELLED;
        }
        synchronized (lock(taskId)) {
            TaskCancelStatus status = cancelStatuses.get(taskId);
            if (cancelFences.contains(taskId)
                    || status == TaskCancelStatus.CANCEL_RECONCILING
                    || status == TaskCancelStatus.CANCEL_ACCEPTED
                    || status == TaskCancelStatus.CANCELLED) {
                return RuleExecutionDecision.CANCELLED;
            }
            if (status == TaskCancelStatus.CANCEL_REQUESTED) {
                return RuleExecutionDecision.CANCEL_PENDING;
            }
            return RuleExecutionDecision.GRANTED;
        }
    }

    @Override
    public CompletableFuture<Boolean> awaitTemporaryCancelResolution(String taskId) {
        if (taskId == null) {
            return CompletableFuture.completedFuture(false);
        }
        synchronized (lock(taskId)) {
            TaskCancelStatus status = cancelStatuses.get(taskId);
            if (cancelFences.contains(taskId)
                    || status == TaskCancelStatus.CANCEL_RECONCILING
                    || status == TaskCancelStatus.CANCEL_ACCEPTED
                    || status == TaskCancelStatus.CANCELLED) {
                return CompletableFuture.completedFuture(false);
            }
            if (status != TaskCancelStatus.CANCEL_REQUESTED) {
                return CompletableFuture.completedFuture(true);
            }
            CompletableFuture<Boolean> waiter = new CompletableFuture<>();
            Set<CompletableFuture<Boolean>> waiters =
                    temporaryCancelWaiters.computeIfAbsent(
                            taskId, ignored -> ConcurrentHashMap.newKeySet());
            waiters.removeIf(CompletableFuture::isDone);
            waiters.add(waiter);
            return waiter;
        }
    }

    public int temporaryCancelWaiterCount(String taskId) {
        Set<CompletableFuture<Boolean>> waiters = temporaryCancelWaiters.get(taskId);
        return waiters == null ? 0 : waiters.size();
    }

    private void completeTemporaryCancelWaiters(String taskId, boolean granted) {
        Set<CompletableFuture<Boolean>> waiters;
        synchronized (lock(taskId)) {
            waiters = temporaryCancelWaiters.remove(taskId);
        }
        if (waiters != null) {
            List.copyOf(waiters).forEach(waiter -> waiter.complete(granted));
        }
    }

    private void completeTemporaryCancelWaitersUnderLock(
            String taskId, boolean granted) {
        Set<CompletableFuture<Boolean>> waiters =
                temporaryCancelWaiters.remove(taskId);
        if (waiters != null) {
            List.copyOf(waiters).forEach(waiter -> waiter.complete(granted));
        }
    }

    @Override
    public boolean isExecutionPermitted(String taskId) {
        if (taskId == null) {
            return false;
        }
        synchronized (lock(taskId)) {
            return !cancelFences.contains(taskId)
                    && !cancelStatuses.getOrDefault(taskId, TaskCancelStatus.NONE)
                            .blocksExecution();
        }
    }

    public boolean isCancelFenced(String taskId) {
        return taskId != null && cancelFences.contains(taskId);
    }

    public boolean isIrreversiblyCancelled(String taskId) {
        if (taskId == null) {
            return false;
        }
        synchronized (lock(taskId)) {
            if (cancelFences.contains(taskId)) {
                return true;
            }
            TaskCancelStatus status = cancelStatuses.get(taskId);
            return status == TaskCancelStatus.CANCEL_RECONCILING
                    || status == TaskCancelStatus.CANCEL_ACCEPTED
                    || status == TaskCancelStatus.CANCELLED;
        }
    }

    public boolean hasTemporaryCancelPending(String taskId) {
        if (taskId == null) {
            return false;
        }
        synchronized (lock(taskId)) {
            return !cancelFences.contains(taskId)
                    && cancelStatuses.get(taskId) == TaskCancelStatus.CANCEL_REQUESTED;
        }
    }

    private TaskCancelStore requireCancelStore() {
        if (cancelStore == null) {
            throw new ConfirmationStateException("cancel state store is not configured");
        }
        return cancelStore;
    }

    private InteractionConfirmationSnapshot closeUnderLock(
            InteractionConfirmationSnapshot current) {
        if (current.state() == InteractionConfirmationState.CLOSED
                || current.state() == InteractionConfirmationState.CONFIRMED
                || current.state() == InteractionConfirmationState.CONFLICT) {
            return current;
        }
        return save(
                new InteractionConfirmationSnapshot(
                        current.command(),
                        InteractionConfirmationState.CLOSED,
                        current.acceptedReceipt(),
                        current.verifiedAnswer(),
                        current.reviewInput(),
                        current.version() + 1));
    }

    private InteractionConfirmationSnapshot save(InteractionConfirmationSnapshot snapshot) {
        return store.saveIfVersion(snapshot, snapshot.version() - 1)
                .orElseThrow(
                        () ->
                                new ConfirmationStateException(
                                        "confirmation snapshot version conflict"));
    }

    private InteractionConfirmationSnapshot require(String taskId) {
        return store.find(taskId)
                .orElseThrow(
                        () ->
                                new ConfirmationStateException(
                                        "confirmation snapshot is missing for task " + taskId));
    }

    private Object lock(String taskId) {
        return taskLocks.computeIfAbsent(
                java.util.Objects.requireNonNull(taskId, "taskId"), ignored -> new Object());
    }

    private static boolean sameCommand(
            ConfirmationCommand left, ConfirmationCommand right) {
        return left.equals(right);
    }

    private static void requireVerifiedIdentity(
            ConfirmationCommand command, VerifiedAnswer verifiedAnswer) {
        if (!command.sessionNamespace().equals(verifiedAnswer.sessionNamespace())
                || !command.sessionId().equals(verifiedAnswer.sessionId())
                || !command.turnId().equals(verifiedAnswer.turnId())
                || !command.interactionId().equals(verifiedAnswer.interactionId())
                || !command.interactionRequestId()
                        .equals(verifiedAnswer.interactionRequestId())
                || !command.answerRequestId().equals(verifiedAnswer.answerRequestId())) {
            throw new ConfirmationConflictException(
                    "verified answer does not match the confirmation identity");
        }
    }
}
