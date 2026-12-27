package local.agentpannel.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.TurnView;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.domain.ExecutionState;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.domain.TaskDisplayStatusResolver;
import local.agentpannel.domain.TaskSnapshotView;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.CommandRecord;
import local.agentpannel.persistence.SqliteConfirmationSnapshotStore;
import local.agentpannel.persistence.SqliteTaskCancelStore;
import local.agentpannel.persistence.SqliteErrorClassifier;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.TransactionGuard;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.InvalidCommandException;
import local.agentpannel.task.RevisionConflictException;
import local.agentpannel.task.SemanticValidationException;
import local.agentpannel.task.TaskCancelRecord;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskCancelStore;
import local.agentpannel.task.TaskNotFoundException;
import local.agentpannel.task.TaskToolSurface;

/**
 * M2.3 task write commands (answer, pause, resume, cancel, appendInput) backed by business SQLite and
 * strict docs/03 section 7.4 validation order. Framework calls never run inside a DB transaction.
 */
public final class TaskControlService implements AutoCloseable {
    public record TaskDisplayInfo(
            String taskId,
            String turnId,
            ExecutionState executionState,
            BlockReason blockReason,
            DeliveryState deliveryState,
            TaskDisplayStatus displayStatus,
            String displayLabel,
            List<String> allowedActions,
            long revision,
            String inputRevision,
            String definitionVersion,
            String frameworkControlVersion,
            int runCount) {}

    public record ControlCommandResult(
            String ownerId,
            String requestId,
            String taskId,
            String kind,
            String commandState,
            String resultRef,
            TaskDisplayInfo snapshot) {}

    public static final String PLAN_WARNING_UNSYNCED = "任务已完成，计划状态未同步";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final BusinessDatabase database;
    private final AgentScopeBridge bridge;
    private final CommandDispatcher dispatcher;
    private final TaskCommandRepository repository = new TaskCommandRepository();
    private final SqliteConfirmationSnapshotStore snapshotStore;
    private final SqliteTaskCancelStore cancelStore;
    private volatile local.agentpannel.observation.DualCursorProjectionService platformProjection;

    public local.agentpannel.observation.DualCursorProjectionService platformProjection() {
        if (platformProjection == null) {
            synchronized (this) {
                if (platformProjection == null) {
                    platformProjection = new local.agentpannel.observation.DualCursorProjectionService(database, bridge);
                }
            }
        }
        return platformProjection;
    }

    public void attachPlatformProjection(local.agentpannel.observation.DualCursorProjectionService projection) {
        this.platformProjection = java.util.Objects.requireNonNull(projection);
    }

    @Override
    public void close() {
        dispatcher.close();
    }

    public TaskControlService(BusinessDatabase database, AgentScopeBridge bridge, CommandDispatcher dispatcher) {
        this.database = database;
        this.bridge = bridge;
        this.dispatcher = dispatcher;
        this.snapshotStore = new SqliteConfirmationSnapshotStore(database);
        this.cancelStore = new SqliteTaskCancelStore(database);
    }

    public TaskDisplayInfo getDisplayInfo(String taskId) {
        TaskRecord task = getTaskOrThrow404(taskId, null);
        int runCount = task.turnId() != null ? runCountOf(taskId) : 0;
        return displayFromRow(task, hasPendingForm(taskId, task.turnId()), runCount);
    }

    private int countFormRows(Connection c, String taskId) throws java.sql.SQLException {
        try (var ps = c.prepareStatement("SELECT count(*) FROM interaction WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (var rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        }
    }

    private int runCountOf(String taskId) {
        try {
            TransactionGuard.checkFrameworkEntry();
            return bridge.turn(taskId).listRuns(null, 100).items().size();
        } catch (RuntimeException e) {
            return 0;
        }
    }

    private TaskRecord getTaskOrThrow404(String taskId, String ownerId) {
        TaskRecord task = database.readExecutor().query(c -> repository.findTask(c, taskId)).orElse(null);
        if (task == null || (ownerId != null && !task.ownerId().equals(ownerId))) {
            throw TaskNotFoundException.generic();
        }
        return task;
    }

    private CommandRecord getCommand(String ownerId, String requestId) {
        return database.readExecutor().query(c -> repository.findCommand(c, ownerId, requestId)).orElse(null);
    }

    private boolean hasPendingForm(String taskId, String turnId) {
        if (turnId == null) return false;
        return database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement(
                    "SELECT count(*) FROM interaction WHERE task_id=? AND turn_id=? "
                            + "AND state IN ('PENDING','SUBMITTING','ACCEPTED','RECONCILING') ")) {
                ps.setString(1, taskId);
                ps.setString(2, turnId);
                try (var rs = ps.executeQuery()) {
                    return rs.next() && rs.getInt(1) > 0;
                }
            }
        });
    }

    private TaskDisplayInfo displayFromRow(TaskRecord task, boolean hasForm, int runCount) {
        ExecutionState exec = ExecutionState.valueOf(task.executionState() == null ? "PENDING" : task.executionState());
        BlockReason block = BlockReason.valueOf(task.blockReason() == null ? "NONE" : task.blockReason());
        DeliveryState deliv = DeliveryState.valueOf(task.deliveryState() == null ? "NOT_READY" : task.deliveryState());
        var cancel = cancelStore.find(task.taskId()).orElse(null);
        boolean fence = cancel != null && (cancel.status() == TaskCancelStatus.CANCELLED
                || cancel.status() == TaskCancelStatus.CANCEL_ACCEPTED || cancel.status() == TaskCancelStatus.CANCEL_RECONCILING);
        boolean reconciling = cancel != null && (cancel.status() == TaskCancelStatus.CANCEL_RECONCILING
                || cancel.status() == TaskCancelStatus.CANCEL_REQUESTED);
        if (cancel != null && cancel.status() == TaskCancelStatus.CANCELLED) exec = ExecutionState.CANCELED;
        var r = TaskDisplayStatusResolver.resolve(
                new TaskSnapshotView(task.taskId(), exec, block, deliv, hasForm, fence, reconciling, task.definitionVersion()));
        return new TaskDisplayInfo(
                task.taskId(), task.turnId(), exec, block, deliv, r.status(), r.label(), r.allowedActions(),
                task.revision(), task.inputRevision(), task.definitionVersion(), task.frameworkControlVersion(), runCount);
    }

    /** Live sync from framework public facts into business SQLite; returns up-to-date display info. */
    public TaskDisplayInfo syncAndGetDisplay(String taskId) {
        TransactionGuard.checkFrameworkEntry();
        TaskRecord task = getTaskOrThrow404(taskId, null);
        if (task.turnId() != null && blockAllowsFrameworkSync(task)) {
            registerBridgeBindingIfNeeded(task);
            DurableTurn turn = bridge.turn(taskId);
            TurnView view = turn.status();
            var pending = turn.pendingInteractions();
            BlockReason derivedBlock = blockReasonFromTurn(turn, view, pending);
            final var cancelBefore = cancelStore.find(taskId).orElse(null);
            database.writer().submitInternal("task-state-sync", taskId, c -> {
                TaskRecord fresh = repository.findTask(c, taskId).orElseThrow();
                final BlockReason effectiveBlock = effectiveStickyBlockReason(fresh.blockReason(), derivedBlock);
                int beforeCount = countFormRows(c, taskId);
                TaskControlSupport.upsertForms(c, fresh, view, pending);
                int afterCount = countFormRows(c, taskId);
                ExecutionState exec = TaskControlSupport.mapExecutionState(view.status());
                DeliveryState deliv = DeliveryState.valueOf(fresh.deliveryState());
                var cancel = cancelBefore;
                String cancelStatus = fresh.cancelStatus();
                if (cancel != null && cancel.status() == TaskCancelStatus.CANCELLED) {
                    exec = ExecutionState.CANCELED;
                    cancelStatus = "CANCELED";
                }
                if (exec == ExecutionState.SUCCEEDED && deliv == DeliveryState.NOT_READY
                        && effectiveBlock != BlockReason.UNKNOWN
                        && effectiveBlock != BlockReason.NATIVE_TOOL_RECONCILIATION) deliv = DeliveryState.PREPARING;
                boolean changed = repository.updateDomainStateIfChanged(c, taskId, exec.name(), effectiveBlock.name(), deliv.name(),
                        String.valueOf(view.revision()), cancelStatus);
                if (!changed && beforeCount != afterCount) {
                    // New form appeared; bump revision only for genuine new form fact.
                    try (var ps = c.prepareStatement("UPDATE task SET revision=revision+1, updated_at=? WHERE task_id=?")) {
                        ps.setLong(1, System.currentTimeMillis());
                        ps.setString(2, taskId);
                        ps.executeUpdate();
                    }
                }
                if (changed || beforeCount != afterCount) {
                    TaskRecord after = repository.findTask(c, taskId).orElse(fresh);
                    String eventType = beforeCount != afterCount && afterCount > 0 ? "interaction.pending" : "task.state_changed";
                    Map<String, Object> payload = new LinkedHashMap<>();
                    payload.put("executionState", after.executionState());
                    payload.put("blockReason", after.blockReason());
                    payload.put("deliveryState", after.deliveryState());
                    platformProjection().appendPlatformEventInTx(c, after.ownerId(), taskId, eventType, null, null, payload);
                }
                return null;
            });
            return getDisplayInfo(taskId);
        }
        return getDisplayInfo(taskId);
    }

    private static BlockReason effectiveStickyBlockReason(String storedName, BlockReason derived) {
        BlockReason stored = storedName == null ? BlockReason.NONE : BlockReason.valueOf(storedName);
        if (stored == BlockReason.DELIVERY_CONFLICT) return BlockReason.DELIVERY_CONFLICT;
        // Unclosed unknown external effect / native reconciliation cannot be erased by an ordinary
        // framework sync (NONE / AUTO_TOOL / USER_INPUT). Only a matching live reconciliation or
        // explicit authorized reconciliation path may clear it.
        if ((stored == BlockReason.UNKNOWN || stored == BlockReason.NATIVE_TOOL_RECONCILIATION)
                && derived != BlockReason.UNKNOWN && derived != BlockReason.NATIVE_TOOL_RECONCILIATION) {
            return stored;
        }
        return derived;
    }

    private static boolean unknownBlock(String name) {
        return BlockReason.UNKNOWN.name().equals(name) || BlockReason.NATIVE_TOOL_RECONCILIATION.name().equals(name);
    }

    private boolean blockAllowsFrameworkSync(TaskRecord task) {
        BlockReason b = BlockReason.valueOf(task.blockReason() == null ? "NONE" : task.blockReason());
        return b != BlockReason.DEFINITION_MISSING;
    }

    static BlockReason blockReasonFromTurn(DurableTurn turn, TurnView view, List<io.agentscope.durable.DurableTypes.Interaction> pending) {
        if (view.waiting() != null && io.agentscope.durable.DurableTypes.WaitCondition.NATIVE_TOOL_RECONCILIATION.equals(view.waiting().key())) {
            return BlockReason.NATIVE_TOOL_RECONCILIATION;
        }
        try {
            for (var blocker : turn.progress().blockers()) {
                if (blocker.kind() == io.agentscope.durable.DurableTypes.BlockerKind.TOOL_OUTCOME_UNCONFIRMED) return BlockReason.UNKNOWN;
                if (blocker.kind() == io.agentscope.durable.DurableTypes.BlockerKind.NATIVE_TOOL_RECONCILIATION) return BlockReason.NATIVE_TOOL_RECONCILIATION;
            }
        } catch (RuntimeException ignored) {
        }
        if (pending != null) {
            for (var item : pending) {
                if (item.call() != null && "ask_user".equals(item.call().path("name").asText())) {
                    return BlockReason.USER_INPUT;
                }
            }
        }
        if (view.status() == TurnStatus.WAITING) return BlockReason.AUTO_TOOL;
        return BlockReason.NONE;
    }

    private static String sha256(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    private String hashOf(String kind, Object payload, String targetId) {
        try {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("kind", kind);
            map.put("payload", payload);
            map.put("targetId", targetId);
            return sha256(MAPPER.writeValueAsBytes(map));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private String savePayloadFile(String ownerId, String requestId, Object payload) {
        try {
            Path dir = database.workspace().resolve("inputs");
            Files.createDirectories(dir);
            String suffix = sha256((ownerId + "\n" + requestId).getBytes(StandardCharsets.UTF_8));
            Path file = dir.resolve("ctrl-" + suffix + ".json");
            byte[] bytes = MAPPER.writeValueAsBytes(payload);
            if (!Files.exists(file)) Files.write(file, bytes);
            return "inputs/ctrl-" + suffix + ".json";
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Strict 7.4 order: 404 ownership -> idempotency replay/conflict -> observedRevision -> returned task. */
    private TaskRecord preCheck(
            String ownerId, String requestId, String taskId, String kind,
            Object canonicalPayload, Long observedRevision, boolean observedRequired) {
        TaskRecord task = getTaskOrThrow404(taskId, ownerId);
        CommandRecord prior = getCommand(ownerId, requestId);
        if (prior != null) {
            String hash = hashOf(kind, canonicalPayload, prior.targetId());
            // Compare canonical stored payload hash for strict equivalence:
            String expectedTargetHash = hashOf(kind, canonicalPayload, null);
            if (!prior.payloadHash().equals(expectedTargetHash)
                    && !hash.equals(prior.payloadHash())) {
                throw new CommandConflictException("requestId was already used with a different command payload");
            }
            if (!prior.taskId().equals(taskId)) {
                throw new CommandConflictException("requestId belongs to another task");
            }
            return task;
        }
        if (observedRequired) {
            if (observedRevision == null) {
                throw new InvalidCommandException("observedRevision is required for existing-task commands");
            }
            if (observedRevision.longValue() != task.revision()) {
                throw new RevisionConflictException(
                        "stale observedRevision " + observedRevision + "; currentRevision=" + task.revision(), task.revision());
            }
        }
        return task;
    }

    private void insertCommand(Connection c, String ownerId, String requestId, String taskId, String kind,
            String targetId, String hash, String payloadRef, String state) throws Exception {
        long now = System.currentTimeMillis();
        try (var ps = c.prepareStatement(
                "INSERT INTO command(owner_id, request_id, task_id, kind, target_id, payload_hash, payload_ref, state, created_at, updated_at) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, ownerId);
            ps.setString(2, requestId);
            ps.setString(3, taskId);
            ps.setString(4, kind);
            ps.setString(5, targetId);
            ps.setString(6, hash);
            ps.setString(7, payloadRef);
            ps.setString(8, state);
            ps.setLong(9, now);
            ps.setLong(10, now);
            ps.executeUpdate();
        }
        try (var ps = c.prepareStatement("UPDATE task SET revision=revision+1, updated_at=? WHERE task_id=?")) {
            ps.setLong(1, now);
            ps.setString(2, taskId);
            ps.executeUpdate();
        }
        platformProjection().appendPlatformEventInTx(
                c, ownerId, taskId, "command.updated", null, null,
                Map.of("requestId", requestId, "kind", kind, "commandState", state));
    }

    private void setCommandState(String ownerId, String requestId, String state, String resultRef) {
        database.writer().submitInternal("cmd-state-update", requestId, c -> {
            try (var ps = c.prepareStatement("UPDATE command SET state=?, result_ref=?, updated_at=? WHERE owner_id=? AND request_id=?")) {
                ps.setString(1, state);
                ps.setString(2, resultRef);
                ps.setLong(3, System.currentTimeMillis());
                ps.setString(4, ownerId);
                ps.setString(5, requestId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    private ControlCommandResult toResult(String ownerId, String requestId) {
        CommandRecord c = getCommand(ownerId, requestId);
        return new ControlCommandResult(c.ownerId(), c.requestId(), c.taskId(), c.kind(), c.state(), c.resultRef(), getDisplayInfo(c.taskId()));
    }

    private void registerBridgeBindingIfNeeded(TaskRecord task) {
        if (task.turnId() == null) return;
        bridge.registerTaskTurnBindingForControl(toFormalSpec(task), task.turnId());
        bridge.setTaskCurrentInputRevision(task.taskId(), task.inputRevision());
        bridge.start();
    }

    private void registerBridgeBinding(TaskRecord task) {
        if (task.turnId() == null) throw new InvalidCommandException("task has no bound turnId");
        bridge.registerTaskTurnBindingForControl(toFormalSpec(task), task.turnId());
        bridge.setTaskCurrentInputRevision(task.taskId(), task.inputRevision());
        bridge.start();
    }

    private local.agentpannel.runtime.agentscope.FormalTaskSpec toFormalSpec(TaskRecord task) {
        String initialReq = database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT request_id FROM command WHERE task_id=? AND kind='CREATE_TASK' LIMIT 1")) {
                ps.setString(1, task.taskId());
                try (var rs = ps.executeQuery()) {
                    return rs.next() ? rs.getString(1) : task.taskId();
                }
            }
        });
        return new local.agentpannel.runtime.agentscope.FormalTaskSpec(
                task.taskId(),
                new SessionKey(task.sessionNamespace(), task.sessionId()),
                initialReq,
                task.goal(),
                task.inputRevision(),
                task.definitionVersion(),
                task.batchId(),
                task.dataVersion(),
                TaskToolSurface.valueOf(task.toolSurface()),
                task.explicitThreshold());
    }

    // ================= 1. answerInteraction =================

    public ControlCommandResult answerInteraction(String ownerId, String taskId, String requestId, Long observedRevision, Object payload) {
        getTaskOrThrow404(taskId, ownerId);
        int threshold = TaskControlSupport.validateThresholdPayload(payload);
        TaskRecord task = preCheck(ownerId, requestId, taskId, "ANSWER_INTERACTION", Map.of("threshold", threshold), observedRevision, true);

        CommandRecord prior = getCommand(ownerId, requestId);
        if (prior != null) {
            // Same-key replay even after observedRevision has advanced (7.4 rule 4 before rule 6).
            return resumeOrReturnExistingAnswer(task, prior);
        }
        if (bridge.confirmationStateMachine().isIrreversiblyCancelled(taskId)
                || TaskCancelStatus.CANCELLED.name().equals(task.cancelStatus())) {
            throw new CommandConflictException("cannot answer a cancelled task");
        }

        registerBridgeBinding(task);
        DurableTurn turn = bridge.turn(taskId);
        var pendings = turn.pendingInteractions();
        if (pendings.isEmpty()) {
            // Interaction may already be confirmed from an earlier response; check state.
            var snap = bridge.confirmationStateMachine().current(taskId).orElse(null);
            if (snap != null && snap.state() == InteractionConfirmationState.CONFIRMED) {
                throw new CommandConflictException("interaction is already CONFIRMED; use the original requestId to replay");
            }
            throw new CommandConflictException("no pending interaction exists on original Turn");
        }
        var pending = pendings.get(0);
        if (!task.turnId().equals(pending.turnId())) {
            throw new CommandConflictException("interaction target is not the original Turn");
        }
        String targetId = pending.id();

        // Phase A: single BEGIN IMMEDIATE transaction.
        boolean leader = Boolean.TRUE.equals(database.writer().submitInternal("answer-claim-phase-a", requestId, c -> {
            CommandRecord concurrent = repository.findCommand(c, ownerId, requestId).orElse(null);
            if (concurrent != null) {
                String h = hashOf("ANSWER_INTERACTION", Map.of("threshold", threshold), targetId);
                if (!concurrent.payloadHash().equals(h) || !concurrent.targetId().equals(targetId)) {
                    throw new CommandConflictException("requestId collision with different answer target/value");
                }
                return false;
            }
            // Cancel fence check inside transaction:
            var cancel = cancelStore.findOn(c, taskId).orElse(null);
            if (cancel != null && cancel.status().blocksExecution()) {
                throw new CommandConflictException("cancellation already claimed");
            }
            // Remove only non-business placeholder form cache rows ('{}' snapshot_json) for this slot so
            // the authoritative SUBMITTING snapshot row uses interactionId without colliding with cache PK.
            try (var ps = c.prepareStatement(
                    "DELETE FROM interaction WHERE task_id=? AND interaction_id=? AND snapshot_json='{}'")) {
                ps.setString(1, taskId);
                ps.setString(2, targetId);
                ps.executeUpdate();
            }
            // Reject if a real confirmation snapshot occupies the active slot.
            boolean slotConflict = false;
            try (var ps = c.prepareStatement(
                    "SELECT count(*) FROM interaction WHERE task_id=? AND state IN ('PENDING','SUBMITTING','ACCEPTED','RECONCILING') AND snapshot_json<>'{}'")) {
                ps.setString(1, taskId);
                try (var rs = ps.executeQuery()) {
                    if (rs.next() && rs.getInt(1) > 0) slotConflict = true;
                }
            }
            if (slotConflict) {
                throw new CommandConflictException("confirmation slot is already occupied by a different answer request");
            }
            // Insert authoritative SUBMITTING snapshot via JSON writer below.
            boolean insertPlaceholderOnly = false;
            String payloadHash = hashOf("ANSWER_INTERACTION", Map.of("threshold", threshold), targetId);
            String ref = savePayloadFile(ownerId, requestId, Map.of("threshold", threshold));
            insertCommand(c, ownerId, requestId, taskId, "ANSWER_INTERACTION", targetId, payloadHash, ref, "DISPATCHING");
            ConfirmationCommand cc = new ConfirmationCommand(
                    taskId, task.sessionNamespace(), task.sessionId(), "main", task.turnId(),
                    targetId, pending.requestId(), requestId, task.inputRevision(), task.definitionVersion(),
                    task.batchId(), task.dataVersion(), new local.agentpannel.task.CandidateThreshold(threshold), TaskToolSurface.valueOf(task.toolSurface()));
            InteractionConfirmationSnapshot submitting = new InteractionConfirmationSnapshot(
                    cc, InteractionConfirmationState.SUBMITTING, null, null, null, 1);
            try {
                String json = MAPPER.writeValueAsString(submitting);
                try (var ps = c.prepareStatement(
                        "INSERT INTO interaction(task_id, interaction_id, turn_id, slot_key, state, request_id, version, snapshot_json, updated_at) "
                                + "VALUES (?,?,?,?, 'SUBMITTING', ?, 1, ?, ?)")) {
                    ps.setString(1, taskId);
                    ps.setString(2, targetId);
                    ps.setString(3, task.turnId());
                    ps.setString(4, "threshold");
                    ps.setString(5, requestId);
                    ps.setString(6, json);
                    ps.setLong(7, System.currentTimeMillis());
                    ps.executeUpdate();
                }
            } catch (java.sql.SQLIntegrityConstraintViolationException | org.sqlite.SQLiteException sqlEx) {
                throw new CommandConflictException("active interaction slot constraint conflict: " + sqlEx.getMessage());
            } catch (Exception ex) {
                if (ex instanceof CommandConflictException cfe) throw cfe;
                throw new IllegalStateException("failed to persist SUBMITTING snapshot", ex);
            }
            try (var ps = c.prepareStatement("UPDATE task SET block_reason='USER_INPUT' WHERE task_id=?")) {
                ps.setString(1, taskId);
                ps.executeUpdate();
            }

            return true;
        }));

        if (!leader) {
            return toResult(ownerId, requestId);
        }

        // Phase B: dispatch respond outside DB transaction via per-task dispatcher.
        dispatcher.dispatch(taskId, () -> {
            TransactionGuard.checkFrameworkEntry();
            DurableTurn t = bridge.turn(taskId);
            String interactionRequestId = t.pendingInteractions().isEmpty()
                    ? pending.requestId()
                    : t.pendingInteractions().get(0).requestId();
            ConfirmationCommand cc = new ConfirmationCommand(
                    taskId, task.sessionNamespace(), task.sessionId(), "main", task.turnId(),
                    targetId, interactionRequestId, requestId, task.inputRevision(), task.definitionVersion(),
                    task.batchId(), task.dataVersion(), new local.agentpannel.task.CandidateThreshold(threshold),
                    TaskToolSurface.valueOf(task.toolSurface()));
            try {
                var receipt = t.respond(requestId, targetId, io.agentscope.durable.DurableJson.value(Map.of("threshold", threshold)));
                if (receipt != null && "accepted".equalsIgnoreCase(receipt.status())) {
                    var receiptSnap = new local.agentpannel.task.AcceptedAnswerReceipt(
                            receipt.requestId(), receipt.turnId(), receipt.operation(), receipt.status(), receipt.cursor(), receipt.acceptedAt());
                    saveSnapshotIdempotent(cc, InteractionConfirmationState.ACCEPTED, receiptSnap, requestId, "ACCEPTED");
                    setCommandState(ownerId, requestId, "ACCEPTED", targetId);
                } else {
                    saveSnapshotIdempotent(cc, InteractionConfirmationState.RECONCILING, null, requestId, "RECONCILING");
                    setCommandState(ownerId, requestId, "RECONCILING", "receipt-status-" + (receipt != null ? receipt.status() : "null"));
                }
            } catch (RuntimeException error) {
                saveSnapshotIdempotent(cc, InteractionConfirmationState.RECONCILING, null, requestId, "RECONCILING");
                setCommandState(ownerId, requestId, "RECONCILING", error.getClass().getSimpleName());
            }
            return null;
        });

        // Phase C: ConfirmationProjector verifies six elements and commits CONFIRMED + review_input.
        bridge.ensureConfirmationProjector(taskId);
        // Trigger synchronous reconcile to observe confirmation immediately when already committed.
        bridge.reconcileNow(taskId);
        refreshAfterConfirmation(taskId);
        return toResult(ownerId, requestId);
    }

    private ControlCommandResult resumeOrReturnExistingAnswer(TaskRecord task, CommandRecord cmd) {
        // Only replay dispatcher if command is still DISPATCHING (in-flight); otherwise idempotent return.
        if ("DISPATCHING".equals(cmd.state()) || "RECEIVED".equals(cmd.state()) || "RECONCILING".equals(cmd.state())) {
            try {
                bridge.reconcileNow(task.taskId());
                refreshAfterConfirmation(task.taskId());
            } catch (RuntimeException ignored) {
            }
        }
        return toResult(cmd.ownerId(), cmd.requestId());
    }

    private void saveSnapshotIdempotent(ConfirmationCommand cc, InteractionConfirmationState state,
            local.agentpannel.task.AcceptedAnswerReceipt receipt, String answerRequestId, String cmdState) {
        String taskId = cc.taskId();
        // Use ConfirmationStateMachine where possible so gate.signal is notified after SQLite commit.
        var current = bridge.confirmationStateMachine().current(taskId).orElse(null);
        if (current == null) {
            bridge.confirmationStateMachine().begin(cc);
            current = bridge.confirmationStateMachine().current(taskId).orElseThrow();
        }
        // If current is still a form placeholder without snapshot, stateMachine.current() is empty -> handled above.
        var sm = bridge.confirmationStateMachine();
        if (state == InteractionConfirmationState.ACCEPTED) {
            try {
                var after = sm.accepted(taskId, receipt);
                updateCommandToAppliedOnConfirm(after, answerRequestId);
            } catch (RuntimeException ex) {
                throw new IllegalStateException("answer accepted persistence failed", ex);
            }
        } else if (state == InteractionConfirmationState.RECONCILING) {
            if (current.state() == InteractionConfirmationState.SUBMITTING) {
                sm.reconciling(taskId);
            } else if (current.state() != InteractionConfirmationState.CONFIRMED
                    && current.state() != InteractionConfirmationState.RECONCILING
                    && current.state() != InteractionConfirmationState.CLOSED
                    && current.state() != InteractionConfirmationState.CONFLICT) {
                var bumped = new InteractionConfirmationSnapshot(current.command(), InteractionConfirmationState.RECONCILING,
                        current.acceptedReceipt(), null, null, current.version() + 1);
                snapshotStore.saveIfVersion(bumped, current.version());
            }
        }
    }

    private void updateCommandToAppliedOnConfirm(InteractionConfirmationSnapshot snap, String answerRequestId) {
        if (snap.state() == InteractionConfirmationState.CONFIRMED) {
            setCommandStateByRequestId(snap.taskId(), answerRequestId, "APPLIED", snap.reviewInput() != null ? snap.reviewInput().confirmationRef() : "CONFIRMED");
        } else {
            setCommandStateByRequestId(snap.taskId(), answerRequestId, "ACCEPTED", snap.state().name());
        }
    }

    private void setCommandStateByRequestId(String taskId, String requestId, String state, String resultRef) {
        database.writer().submitInternal("cmd-by-req-update", requestId, c -> {
            try (var ps = c.prepareStatement("UPDATE command SET state=?, result_ref=?, updated_at=? WHERE request_id=? AND task_id=?")) {
                ps.setString(1, state);
                ps.setString(2, resultRef);
                ps.setLong(3, System.currentTimeMillis());
                ps.setString(4, requestId);
                ps.setString(5, taskId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    private void refreshAfterConfirmation(String taskId) {
        var snap = bridge.confirmationStateMachine().current(taskId).orElse(null);
        if (snap != null && snap.state() == InteractionConfirmationState.CONFIRMED) {
            bridge.setTaskCurrentInputRevision(taskId, snap.reviewInput().inputRevision());
            setCommandStateByRequestId(taskId, snap.command().answerRequestId(), "APPLIED", snap.reviewInput().confirmationRef());
            // Sync frameworkControlVersion / blockReason without forcing turn FAILED transitions prematurely.
            try {
                syncAndGetDisplay(taskId);
            } catch (RuntimeException ignored) {
            }
        } else {
            try {
                syncAndGetDisplay(taskId);
            } catch (RuntimeException ignored) {
            }
        }
    }

    // ================= 2. pauseTask =================

    public ControlCommandResult pauseTask(String ownerId, String taskId, String requestId, Long observedRevision) {
        TaskRecord task = preCheck(ownerId, requestId, taskId, "PAUSE", Map.of(), observedRevision, true);
        if (getCommand(ownerId, requestId) != null) return toResult(ownerId, requestId);
        registerBridgeBinding(task);
        TaskDisplayInfo current = syncAndGetDisplay(taskId);
        if (!List.of("RUNNING", "QUEUED", "ACCEPTED", "PAUSED", "WAITING_INPUT").contains(current.displayStatus().name())) {
            throw new CommandConflictException("task in display state " + current.displayStatus() + " cannot be paused");
        }
        boolean inserted = Boolean.TRUE.equals(database.writer().submitInternal("pause-tx", requestId, c -> {
            if (repository.findCommand(c, ownerId, requestId).isPresent()) return false;
            insertCommand(c, ownerId, requestId, taskId, "PAUSE", taskId, hashOf("PAUSE", Map.of(), taskId), savePayloadFile(ownerId, requestId, Map.of()), "DISPATCHING");
            return true;
        }));
        if (inserted) {
            try {
                dispatcher.dispatch(taskId, () -> {
                    TransactionGuard.checkFrameworkEntry();
                    bridge.turn(taskId).pause(requestId);
                    return null;
                });
            } catch (RuntimeException pauseError) {
                // If turn reached terminal concurrently, surface deterministic conflict rather than blind retry.
                var view = bridge.turn(taskId).status();
                if (view.status() != TurnStatus.PAUSED && view.status() != TurnStatus.PAUSING) {
                    setCommandState(ownerId, requestId, "REJECTED", "turn-already-terminal");
                    throw new CommandConflictException("task turn is already terminal and cannot be paused");
                }
            }
        }
        // Wait until PAUSED (up to 20s for in-flight model/tool step to yield).
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            TaskDisplayInfo info = syncAndGetDisplay(taskId);
            if (info.displayStatus() == TaskDisplayStatus.PAUSED) {
                setCommandState(ownerId, requestId, "APPLIED", "PAUSED");
                return toResult(ownerId, requestId);
            }
            sleep(50);
        }
        setCommandState(ownerId, requestId, "ACCEPTED", "PAUSING");
        return toResult(ownerId, requestId);
    }

    // ================= 3. resumeTask =================

    public ControlCommandResult resumeTask(String ownerId, String taskId, String requestId, Long observedRevision) {
        TaskRecord task = preCheck(ownerId, requestId, taskId, "RESUME", Map.of(), observedRevision, true);
        if (getCommand(ownerId, requestId) != null) return toResult(ownerId, requestId);
        TaskDisplayInfo current = syncAndGetDisplay(taskId);
        if (current.displayStatus() == TaskDisplayStatus.WAITING_INPUT || current.blockReason() == BlockReason.USER_INPUT) {
            throw new CommandConflictException("resume is forbidden while the task is WAITING_INPUT; answer the question instead");
        }
        if (current.executionState() != ExecutionState.PAUSED) {
            throw new CommandConflictException("resume requires executionState=PAUSED, actual=" + current.executionState());
        }
        if (current.blockReason() == BlockReason.UNKNOWN || current.blockReason() == BlockReason.NATIVE_TOOL_RECONCILIATION) {
            throw new CommandConflictException("resume forbidden on UNKNOWN / reconciliation task");
        }
        long expectedFrameworkRevision = Long.parseLong(current.frameworkControlVersion());
        boolean inserted = Boolean.TRUE.equals(database.writer().submitInternal("resume-tx", requestId, c -> {
            if (repository.findCommand(c, ownerId, requestId).isPresent()) return false;
            insertCommand(c, ownerId, requestId, taskId, "RESUME", taskId, hashOf("RESUME", Map.of(), taskId), savePayloadFile(ownerId, requestId, Map.of()), "DISPATCHING");
            return true;
        }));
        if (inserted) {
            registerBridgeBinding(task);
            dispatcher.dispatch(taskId, () -> {
                TransactionGuard.checkFrameworkEntry();
                bridge.turn(taskId).resume(requestId, expectedFrameworkRevision);
                return null;
            });
            updateCommandStateRowApplied(ownerId, requestId, "RESUMED");
        }
        return toResult(ownerId, requestId);
    }

    private void updateCommandStateRowApplied(String ownerId, String requestId, String resultRef) {
        setCommandState(ownerId, requestId, "APPLIED", resultRef);
    }

    // ================= 4. cancelTask =================

    public ControlCommandResult cancelTask(String ownerId, String taskId, String requestId, Long observedRevision) {
        TaskRecord task = preCheck(ownerId, requestId, taskId, "CANCEL", Map.of(), observedRevision, true);
        if (getCommand(ownerId, requestId) == null) {
            registerBridgeBinding(task);
            database.writer().submitInternal("cancel-cmd-tx", requestId, c -> {
                if (repository.findCommand(c, ownerId, requestId).isPresent()) return null;
                insertCommand(c, ownerId, requestId, taskId, "CANCEL", taskId, hashOf("CANCEL", Map.of(), taskId), savePayloadFile(ownerId, requestId, Map.of()), "DISPATCHING");
                return null;
            });
            try {
                dispatcher.dispatch(taskId, () -> {
                    TransactionGuard.checkFrameworkEntry();
                    bridge.cancel(taskId, requestId);
                    return null;
                });
                setCommandState(ownerId, requestId, "ACCEPTED", "cancel-accepted");
            } catch (RuntimeException error) {
                setCommandState(ownerId, requestId, "RECONCILING", error.getClass().getSimpleName());
            }
        }
        refreshCancelTerminal(taskId);
        setCommandState(ownerId, requestId, "APPLIED", "cancel-projected");
        return toResult(ownerId, requestId);
    }

    private void refreshCancelTerminal(String taskId) {
        TaskRecord task = getTaskOrThrow404(taskId, null);
        if (task.turnId() != null) {
            try { bridge.reconcileNow(taskId); } catch (RuntimeException ignored) {}
        }
        var cancel = cancelStore.find(taskId).orElse(null);
        try {
            var view = bridge.turn(taskId).status();
            boolean frameworkCancelled = view.status() == TurnStatus.CANCELLED || view.cancellationRequested();
            boolean localFence = bridge.confirmationStateMachine().isIrreversiblyCancelled(taskId);
            boolean terminal = frameworkCancelled || (cancel != null && cancel.status() == TaskCancelStatus.CANCELLED);
            if (terminal) {
                BlockReason preservedBlock = unknownBlock(task.blockReason()) ? BlockReason.valueOf(task.blockReason()) : BlockReason.NONE;
                database.writer().submitInternal("cancel-terminal-persist", taskId, c -> {
                    TaskRecord latest = getTaskOrThrow404(taskId, null);
                    BlockReason keep = unknownBlock(latest.blockReason()) ? BlockReason.valueOf(latest.blockReason()) : preservedBlock;
                    repository.updateDomainState(c, taskId, ExecutionState.CANCELED.name(), keep.name(),
                            DeliveryState.NOT_READY.name(), keep.name(), String.valueOf(view.revision()), null, null, null, null);
                    try (var ps = c.prepareStatement("UPDATE task SET cancel_status='CANCELED' WHERE task_id=?")) {
                        ps.setString(1, taskId);
                        ps.executeUpdate();
                    }
                    return null;
                });
                // Close any non-confirmed pending interaction so late answers cannot revive.
                var currentSnap = snapshotStore.find(taskId).orElse(null);
                if (currentSnap != null && currentSnap.state() != InteractionConfirmationState.CLOSED
                        && currentSnap.state() != InteractionConfirmationState.CONFIRMED) {
                    try { snapshotStore.saveIfVersion(new InteractionConfirmationSnapshot(
                            currentSnap.command(), InteractionConfirmationState.CLOSED, currentSnap.acceptedReceipt(), null, null, currentSnap.version() + 1),
                            currentSnap.version()); } catch (RuntimeException ignored) {}
                }
            } else if (localFence || (cancel != null && cancel.status().blocksExecution())) {
                syncAndGetDisplay(taskId);
            }
        } catch (RuntimeException ignored) {
        }
    }

    // ================= 5. appendInput =================

    public ControlCommandResult appendInput(String ownerId, String taskId, String requestId, Long observedRevision, String text) {
        getTaskOrThrow404(taskId, ownerId);
        if (text == null || text.isBlank()) throw new InvalidCommandException("supplement text must not be blank");
        if (isForbiddenSupplementIntent(text)) {
            throw new SemanticValidationException("supplement cannot modify batchId or confirmed threshold");
        }
        TaskRecord task = preCheck(ownerId, requestId, taskId, "APPEND_INPUT", Map.of("text", text), observedRevision, true);
        if (task.turnId() == null) throw new InvalidCommandException("task turn is not bound");
        if (getCommand(ownerId, requestId) != null) return toResult(ownerId, requestId);
        registerBridgeBinding(task);

        database.writer().submitInternal("supplement-t1-tx", requestId, c -> {
            insertCommand(c, ownerId, requestId, taskId, "APPEND_INPUT", taskId, hashOf("APPEND_INPUT", Map.of("text", text), taskId),
                    savePayloadFile(ownerId, requestId, Map.of("text", text)), "DISPATCHING");
            try (var ps = c.prepareStatement(
                    "INSERT INTO supplement_input(task_id, request_id, turn_id, text, state, created_at, updated_at) VALUES (?,?,?,?,'SUBMITTED',?,?)")) {
                ps.setString(1, taskId);
                ps.setString(2, requestId);
                ps.setString(3, task.turnId());
                ps.setString(4, text);
                ps.setLong(5, System.currentTimeMillis());
                ps.setLong(6, System.currentTimeMillis());
                ps.executeUpdate();
            }
            return null;
        });

        dispatcher.dispatch(taskId, () -> {
            TransactionGuard.checkFrameworkEntry();
            DurableTurn turn = bridge.turn(taskId);
            if (turn.status().status().terminal()) {
                markSupplement(taskId, requestId, "NOT_APPLIED", "turn-already-terminal");
                setCommandState(ownerId, requestId, "REJECTED", "NOT_APPLIED");
                return null;
            }
            try {
                var receipt = turn.steer(requestId, text);
                String signalId = findSteerSignalId(turn, requestId);
                boolean applied = awaitSteerApplied(turn, signalId, requestId, 4000);
                if (applied) {
                    markSupplement(taskId, requestId, "APPLIED", null);
                    setCommandState(ownerId, requestId, "APPLIED", "APPLIED");
                } else if (turn.status().status().terminal()) {
                    markSupplement(taskId, requestId, "NOT_APPLIED", "turn-finished-before-signal-applied");
                    setCommandState(ownerId, requestId, "REJECTED", "NOT_APPLIED");
                } else {
                    markSupplement(taskId, requestId, "SUBMITTED", "awaiting-signal-applied");
                    setCommandState(ownerId, requestId, "ACCEPTED", "SUBMITTED");
                }
            } catch (RuntimeException error) {
                markSupplement(taskId, requestId, "NOT_APPLIED", error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage());
                setCommandState(ownerId, requestId, "REJECTED", "NOT_APPLIED");
            }
            return null;
        });
        return toResult(ownerId, requestId);
    }

    public String supplementState(String taskId, String requestId) {
        return database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT state FROM supplement_input WHERE task_id=? AND request_id=?")) {
                ps.setString(1, taskId);
                ps.setString(2, requestId);
                try (var rs = ps.executeQuery()) {
                    return rs.next() ? rs.getString(1) : null;
                }
            }
        });
    }

    private void markSupplement(String taskId, String requestId, String state, String reason) {
        database.writer().submitInternal("supplement-update", requestId, c -> {
            try (var ps = c.prepareStatement("UPDATE supplement_input SET state=?, reason=?, updated_at=? WHERE task_id=? AND request_id=?")) {
                ps.setString(1, state);
                ps.setString(2, reason);
                ps.setLong(3, System.currentTimeMillis());
                ps.setString(4, taskId);
                ps.setString(5, requestId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    private boolean isForbiddenSupplementIntent(String text) {
        String lower = text.toLowerCase(java.util.Locale.ROOT);
        return lower.contains("batchid") || lower.contains("换批次") || lower.contains("修改批次") || lower.contains("改批次")
                || lower.matches(".*批次.*(改|换|替换|变为|设为).*")
                || lower.matches(".*(阈值改|把阈值|修改阈值|threshold\\s*[:=]|threshold\\s*(to|为)\\s*\\d+).*");
    }

    private String findSteerSignalId(DurableTurn turn, String requestId) {
        String cursor = null;
        for (int i = 0; i < 5; i++) {
            var page = turn.listEvents(cursor, 200);
            for (var ev : page.events()) {
                if ("signal.accepted".equals(ev.type()) && ev.data() != null
                        && (ev.data().path("requestId").asText("").equals(requestId) || ev.data().toString().contains(requestId))) {
                    String id = ev.data().path("signalId").asText("");
                    if (!id.isEmpty()) return id;
                    return ev.data().path("id").asText(requestId);
                }
            }
            cursor = page.cursor();
            if (cursor == null) break;
        }
        return requestId;
    }

    private boolean awaitSteerApplied(DurableTurn turn, String signalId, String requestId, long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (hasSteerApplied(turn, signalId, requestId)) return true;
            sleep(60);
        }
        return hasSteerApplied(turn, signalId, requestId);
    }

    private boolean hasSteerApplied(DurableTurn turn, String signalId, String requestId) {
        String cursor = null;
        for (int i = 0; i < 10; i++) {
            var page = turn.listEvents(cursor, 200);
            for (var ev : page.events()) {
                if ("signal.applied".equals(ev.type()) && ev.data() != null) {
                    String sid = ev.data().path("signalId").asText("");
                    String id = ev.data().path("id").asText("");
                    if (sid.equals(signalId) || id.equals(signalId)) return true;
                }
            }
            cursor = page.cursor();
            if (cursor == null) break;
        }
        return false;
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

}
