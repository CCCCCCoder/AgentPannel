package local.agentpannel.application;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.durable.DurableTypes.BlockerKind;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.TurnView;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.domain.ExecutionState;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.domain.TaskDisplayStatusResolver;
import local.agentpannel.domain.TaskSnapshotView;
import local.agentpannel.domain.ToolFailureClassifier;
import local.agentpannel.domain.ToolFailureCategory;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.SemanticValidationException;
import local.agentpannel.task.TaskCancelRecord;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskCancelStore;
import local.agentpannel.task.TaskToolSurface;

/** Shared persistence helpers for task interaction projection, state resolution and thresholds. */
public final class TaskControlSupport {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    public static final String PLAN_WARNING_UNSYNCED = "任务已完成，计划状态未同步";

    private TaskControlSupport() {}

    /** Strict ThresholdAnswerSchema: {threshold: integer 0..10000}, additionalProperties=false. */
    public static int validateThresholdPayload(Object payload) {
        Map<?, ?> map;
        if (payload instanceof JsonNode node) {
            if (!node.isObject()) {
                throw new SemanticValidationException("threshold answer must be a JSON object");
            }
            map = MAPPER.convertValue(node, Map.class);
        } else if (payload instanceof Map<?, ?> m) {
            map = m;
        } else {
            throw new SemanticValidationException("threshold answer must be a JSON object");
        }
        if (!map.keySet().equals(java.util.Set.of("threshold"))) {
            throw new SemanticValidationException("threshold answer only accepts the 'threshold' field");
        }
        Object raw = map.get("threshold");
        if (!(raw instanceof Integer || raw instanceof Long || raw instanceof Short || raw instanceof Byte)) {
            throw new SemanticValidationException("threshold must be an integer");
        }
        long value = ((Number) raw).longValue();
        if (value < 0 || value > 10_000) {
            throw new SemanticValidationException("threshold must be between 0 and 10000");
        }
        return (int) value;
    }

    /** Sync pending Durable interaction into business interaction table as a PENDING form row if none exists. */
    public static void upsertPendingFormIfAbsent(
            Connection c,
            TaskRecord task,
            Interaction pending,
            ConfirmationSnapshotStore snapshotStore,
            TaskCommandRepository repo) throws Exception {
        // Do not overwrite an active or confirmed slot.
        if (snapshotStore != null) {
            InteractionConfirmationSnapshot existing = snapshotStore.find(task.taskId()).orElse(null);
            if (existing != null && existing.state() != local.agentpannel.task.InteractionConfirmationState.CLOSED
                    && existing.state() != local.agentpannel.task.InteractionConfirmationState.CONFLICT) {
                return;
            }
        }
        String placeholderRequestId = "form-slot:" + pending.id();
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO interaction(task_id, interaction_id, turn_id, slot_key, state, request_id, version, snapshot_json, updated_at) "
                        + "VALUES (?,?,?,?, 'PENDING', ?, 0, '{}', ?) "
                        + "ON CONFLICT(task_id, interaction_id) DO UPDATE SET state=CASE WHEN interaction.state IN ('CLOSED','CONFLICT') THEN 'PENDING' ELSE interaction.state END, "
                        + "request_id=CASE WHEN interaction.state IN ('CLOSED','CONFLICT') THEN excluded.request_id ELSE interaction.request_id END, updated_at=excluded.updated_at")) {
            ps.setString(1, task.taskId());
            ps.setString(2, pending.id());
            ps.setString(3, pending.turnId());
            ps.setString(4, "threshold");
            ps.setString(5, placeholderRequestId);
            ps.setLong(6, System.currentTimeMillis());
            ps.executeUpdate();
        }
    }

    public static boolean hasAnswerablePendingForm(Connection c, String taskId, String turnId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT count(*) FROM interaction WHERE task_id=? AND turn_id=? "
                        + "AND state IN ('PENDING','SUBMITTING','ACCEPTED','RECONCILING')")) {
            ps.setString(1, taskId);
            ps.setString(2, turnId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }

    public static Map<String, Object> projectTurnState(
            Connection c,
            TaskRecord task,
            TurnView view,
            BlockReason block,
            boolean hasPendingForm,
            TaskCancelRecord cancelRecord,
            boolean irreversibleFence) throws SQLException {
        ExecutionState exec = mapExecutionState(view.status());
        DeliveryState delivery = DeliveryState.valueOf(task.deliveryState() == null ? "NOT_READY" : task.deliveryState());
        BlockReason effectiveBlock = block;
        if (task.blockReason() != null
                && (BlockReason.UNKNOWN.name().equals(task.blockReason())
                        || BlockReason.NATIVE_TOOL_RECONCILIATION.name().equals(task.blockReason()))
                && block != BlockReason.UNKNOWN && block != BlockReason.NATIVE_TOOL_RECONCILIATION) {
            effectiveBlock = BlockReason.valueOf(task.blockReason());
        }
        if (view.status() == TurnStatus.SUCCEEDED && delivery == DeliveryState.NOT_READY
                && effectiveBlock != BlockReason.UNKNOWN && effectiveBlock != BlockReason.NATIVE_TOOL_RECONCILIATION) {
            delivery = DeliveryState.PREPARING;
        }
        if (exec == ExecutionState.CANCELING && (cancelRecord != null && cancelRecord.status() == TaskCancelStatus.CANCELLED)) {
            exec = ExecutionState.CANCELED;
        }
        if (cancelRecord != null && cancelRecord.status() == TaskCancelStatus.CANCELLED) {
            exec = ExecutionState.CANCELED;
        }
        String cancelStatus = cancelRecord != null ? cancelRecord.status().name() : "NONE";
        boolean cancelReconciling = cancelRecord != null
                && (cancelRecord.status() == TaskCancelStatus.CANCEL_RECONCILING
                || cancelRecord.status() == TaskCancelStatus.CANCEL_REQUESTED);
        boolean fence = irreversibleFence || cancelReconciling || exec == ExecutionState.CANCELED;

        var display = TaskDisplayStatusResolver.resolve(
                new TaskSnapshotView(task.taskId(), exec, effectiveBlock, delivery, hasPendingForm, fence, cancelReconciling, task.definitionVersion()));

        String threadId = view.thread() != null ? view.thread().threadId() : "main";
        String controlVersion = String.valueOf(view.revision());
        TaskCommandRepository repo = new TaskCommandRepository();
        repo.updateDomainState(
                c,
                task.taskId(),
                exec.name(),
                effectiveBlock.name(),
                delivery.name(),
                effectiveBlock.name(),
                controlVersion,
                null,
                null,
                null,
                null);
        // Sync cancel columns on task row for direct inspection.
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE task SET cancel_status=?, cancel_request_id=?, cancel_version=? WHERE task_id=?")) {
            ps.setString(1, cancelStatus);
            ps.setString(2, cancelRecord != null ? cancelRecord.requestId() : null);
            ps.setLong(3, cancelRecord != null ? cancelRecord.version() : 0L);
            ps.setString(4, task.taskId());
            ps.executeUpdate();
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("taskId", task.taskId());
        result.put("executionState", exec.name());
        result.put("blockReason", block.name());
        result.put("deliveryState", delivery.name());
        result.put("displayStatus", display.status().name());
        result.put("displayLabel", display.label());
        result.put("allowedActions", display.allowedActions());
        result.put("frameworkControlVersion", controlVersion);
        result.put("turnId", task.turnId());
        return result;
    }

    public static ExecutionState mapExecutionState(TurnStatus status) {
        if (status == null) return ExecutionState.PENDING;
        return switch (status) {
            case QUEUED -> ExecutionState.QUEUED;
            case RUNNING -> ExecutionState.RUNNING;
            case WAITING, PAUSING -> ExecutionState.WAITING;
            case PAUSED -> ExecutionState.PAUSED;
            case CANCELLING -> ExecutionState.CANCELING;
            case CANCELLED -> ExecutionState.CANCELED;
            case SUCCEEDED, CONVERTED -> ExecutionState.SUCCEEDED;
            case FAILED -> ExecutionState.FAILED;
        };
    }

    public static BlockReason mapBlockReason(TurnView view, List<Interaction> pending) {
        if (view.status() == TurnStatus.CANCELLED || view.cancellationRequested()) {
            return BlockReason.NONE;
        }
        if (view.waiting() != null) {
            String key = view.waiting().key();
            if (key != null && key.equals(io.agentscope.durable.DurableTypes.WaitCondition.NATIVE_TOOL_RECONCILIATION)) {
                return BlockReason.NATIVE_TOOL_RECONCILIATION;
            }
        }
        if (pending != null && !pending.isEmpty()) {
            for (Interaction item : pending) {
                if (item.call() != null && "ask_user".equals(item.call().path("name").asText())) {
                    return BlockReason.USER_INPUT;
                }
            }
        }
        if (view.status() == TurnStatus.WAITING) {
            // Bare framework WAITING without a validated ask_user interaction is never USER_INPUT.
            return BlockReason.AUTO_TOOL;
        }
        return BlockReason.NONE;
    }

    public static BlockReason blockReasonFromProgress(io.agentscope.durable.DurableTurn turn, TurnView view, List<Interaction> pending) {
        if (view.waiting() != null && io.agentscope.durable.DurableTypes.WaitCondition.NATIVE_TOOL_RECONCILIATION.equals(view.waiting().key())) {
            return BlockReason.NATIVE_TOOL_RECONCILIATION;
        }
        try {
            for (var blocker : turn.progress().blockers()) {
                if (blocker.kind() == BlockerKind.TOOL_OUTCOME_UNCONFIRMED) {
                    return BlockReason.UNKNOWN;
                }
                if (blocker.kind() == BlockerKind.NATIVE_TOOL_RECONCILIATION) {
                    return BlockReason.NATIVE_TOOL_RECONCILIATION;
                }
                if (blocker.kind() == BlockerKind.RETRY_BACKOFF) {
                    return BlockReason.RECOVERY_BACKOFF;
                }
            }
        } catch (RuntimeException ignored) {
            // progress may be unavailable on terminal turns; fall back to view fields.
        }
        return mapBlockReason(view, pending);
    }

    public static void upsertForms(Connection c, local.agentpannel.persistence.TaskRecord task,
            io.agentscope.durable.DurableTypes.TurnView view,
            java.util.List<io.agentscope.durable.DurableTypes.Interaction> pending) throws Exception {
        if (pending == null || pending.isEmpty()) return;
        for (var item : pending) {
            upsertPendingFormIfAbsent(c, task, item, null, null);
        }
    }

    public static boolean hasAnswerableForm(Connection c, String taskId, String turnId) throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT count(*) FROM interaction WHERE task_id=? AND turn_id=? "
                        + "AND state IN ('PENDING','SUBMITTING','ACCEPTED','RECONCILING')")) {
            ps.setString(1, taskId);
            ps.setString(2, turnId == null ? "" : turnId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }
}
