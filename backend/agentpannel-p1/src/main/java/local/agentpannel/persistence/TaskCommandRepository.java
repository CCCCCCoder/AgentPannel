package local.agentpannel.persistence;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** SQLite repository for task, command and review_input. Never opens a transaction itself. */
public final class TaskCommandRepository {
    public Optional<CommandRecord> findCommand(Connection c, String ownerId, String requestId)
            throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement("SELECT * FROM command WHERE owner_id=? AND request_id=?")) {
            ps.setString(1, ownerId);
            ps.setString(2, requestId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapCommand(rs)) : Optional.empty();
            }
        }
    }

    public List<CommandRecord> findUnfinishedCreateCommands(Connection c) throws SQLException {
        List<CommandRecord> result = new ArrayList<>();
        try (PreparedStatement ps =
                c.prepareStatement(
                        "SELECT c.* FROM command c JOIN task t ON t.task_id = c.task_id "
                                + "WHERE c.kind='CREATE_TASK' AND (t.turn_id IS NULL OR c.state IN ('RECEIVED','DISPATCHING','RECONCILING')) "
                                + "ORDER BY c.created_at")) {
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(mapCommand(rs));
                }
            }
        }
        return result;
    }

    public Optional<TaskRecord> findTask(Connection c, String taskId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT * FROM task WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapTask(rs)) : Optional.empty();
            }
        }
    }

    public List<TaskRecord> listTasksByOwner(Connection c, String ownerId) throws SQLException {
        List<TaskRecord> result = new ArrayList<>();
        try (PreparedStatement ps =
                c.prepareStatement("SELECT * FROM task WHERE owner_id=? ORDER BY created_at, task_id")) {
            ps.setString(1, ownerId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(mapTask(rs));
                }
            }
        }
        return result;
    }

    public void insertTaskAndCommand(
            Connection c,
            TaskRecord task,
            String requestId,
            String kind,
            String targetId,
            String payloadHash,
            String payloadRef,
            Integer explicitThreshold,
            long now)
            throws SQLException {
        String sql =
                "INSERT INTO task(task_id, owner_id, batch_id, data_version, definition_version, input_revision, "
                        + "revision, session_key, session_namespace, session_id, thread_id, turn_id, execution_state, "
                        + "block_reason, delivery_state, framework_cursor, client_cursor, goal, explicit_threshold, tool_surface, "
                        + "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, task.taskId());
            ps.setString(2, task.ownerId());
            ps.setString(3, task.batchId());
            ps.setString(4, task.dataVersion());
            ps.setString(5, task.definitionVersion());
            ps.setString(6, task.inputRevision());
            ps.setLong(7, task.revision());
            ps.setString(8, task.sessionKey());
            ps.setString(9, task.sessionNamespace());
            ps.setString(10, task.sessionId());
            ps.setString(11, task.threadId());
            ps.setString(12, task.turnId());
            ps.setString(13, task.executionState());
            ps.setString(14, task.blockReason());
            ps.setString(15, task.deliveryState());
            ps.setString(16, task.frameworkCursor());
            ps.setString(17, task.clientCursor());
            ps.setString(18, task.goal());
            if (explicitThreshold != null) {
                ps.setInt(19, explicitThreshold);
            } else {
                ps.setNull(19, Types.INTEGER);
            }
            ps.setString(20, task.toolSurface());
            ps.setLong(21, now);
            ps.setLong(22, now);
            ps.executeUpdate();
        }
        try (PreparedStatement ps =
                c.prepareStatement(
                        "INSERT INTO command(owner_id, request_id, task_id, kind, target_id, payload_hash, "
                                + "payload_ref, state, created_at, updated_at) VALUES (?,?,?,?,?,?,?,'RECEIVED',?,?)")) {
            ps.setString(1, task.ownerId());
            ps.setString(2, requestId);
            ps.setString(3, task.taskId());
            ps.setString(4, kind);
            ps.setString(5, targetId);
            ps.setString(6, payloadHash);
            ps.setString(7, payloadRef);
            ps.setLong(8, now);
            ps.setLong(9, now);
            ps.executeUpdate();
        }
        if (explicitThreshold != null) {
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "INSERT INTO review_input(task_id, input_revision, batch_id, data_version, "
                                    + "definition_version, threshold, threshold_source, created_at) "
                                    + "VALUES (?,?,?,?,?,?,'EXPLICIT_INPUT',?)")) {
                ps.setString(1, task.taskId());
                ps.setString(2, task.inputRevision());
                ps.setString(3, task.batchId());
                ps.setString(4, task.dataVersion());
                ps.setString(5, task.definitionVersion());
                ps.setInt(6, explicitThreshold);
                ps.setLong(7, now);
                ps.executeUpdate();
            }
        }
    }

    public boolean transitionCommandForDispatch(Connection c, String ownerId, String requestId)
            throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "UPDATE command SET state='DISPATCHING', updated_at=? "
                                + "WHERE owner_id=? AND request_id=? AND state IN ('RECEIVED','DISPATCHING','RECONCILING')")) {
            ps.setLong(1, System.currentTimeMillis());
            ps.setString(2, ownerId);
            ps.setString(3, requestId);
            return ps.executeUpdate() == 1;
        }
    }

    public void markCommandReconciling(Connection c, String ownerId, String requestId, String reason)
            throws SQLException {
        long now = System.currentTimeMillis();
        try (PreparedStatement ps =
                c.prepareStatement(
                        "UPDATE command SET state='RECONCILING', result_ref=?, updated_at=? "
                                + "WHERE owner_id=? AND request_id=?")) {
            ps.setString(1, reason);
            ps.setLong(2, now);
            ps.setString(3, ownerId);
            ps.setString(4, requestId);
            ps.executeUpdate();
        }
        try (PreparedStatement ps =
                c.prepareStatement(
                        "UPDATE task SET block_reason='UNKNOWN', error_code=?, updated_at=?, revision=revision+1 "
                                + "WHERE task_id=(SELECT task_id FROM command WHERE owner_id=? AND request_id=?)")) {
            ps.setString(1, reason);
            ps.setLong(2, now);
            ps.setString(3, ownerId);
            ps.setString(4, requestId);
            ps.executeUpdate();
        }
    }

    public void bindAcceptedTurn(
            Connection c,
            String ownerId,
            String requestId,
            String turnId,
            String threadId,
            String frameworkControlVersion,
            String executionState)
            throws SQLException {
        long now = System.currentTimeMillis();
        try (PreparedStatement ps =
                c.prepareStatement(
                        "UPDATE task SET thread_id=?, turn_id=?, framework_control_version=?, "
                                + "execution_state=?, block_reason='NONE', error_code=NULL, revision=revision+1, updated_at=? "
                                + "WHERE task_id=(SELECT task_id FROM command WHERE owner_id=? AND request_id=?)")) {
            ps.setString(1, threadId);
            ps.setString(2, turnId);
            ps.setString(3, frameworkControlVersion);
            ps.setString(4, executionState);
            ps.setLong(5, now);
            ps.setString(6, ownerId);
            ps.setString(7, requestId);
            if (ps.executeUpdate() != 1) {
                throw new SQLException("failed to bind accepted turn for " + requestId);
            }
        }
        try (PreparedStatement ps =
                c.prepareStatement(
                        "UPDATE command SET state='ACCEPTED', result_ref=?, updated_at=? "
                                + "WHERE owner_id=? AND request_id=?")) {
            ps.setString(1, turnId);
            ps.setLong(2, now);
            ps.setString(3, ownerId);
            ps.setString(4, requestId);
            ps.executeUpdate();
        }
    }

    public void updateTaskState(
            Connection c, String taskId, String executionState, String deliveryState, String blockReason)
            throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "UPDATE task SET execution_state=COALESCE(?, execution_state), "
                                + "delivery_state=COALESCE(?, delivery_state), "
                                + "block_reason=COALESCE(?, block_reason), revision=revision+1, updated_at=? WHERE task_id=?")) {
            ps.setString(1, executionState);
            ps.setString(2, deliveryState);
            ps.setString(3, blockReason);
            ps.setLong(4, System.currentTimeMillis());
            ps.setString(5, taskId);
            ps.executeUpdate();
        }
    }

    private static CommandRecord mapCommand(ResultSet rs) throws SQLException {
        return new CommandRecord(
                rs.getString("owner_id"),
                rs.getString("request_id"),
                rs.getString("task_id"),
                rs.getString("kind"),
                rs.getString("target_id"),
                rs.getString("payload_hash"),
                rs.getString("payload_ref"),
                rs.getString("state"),
                rs.getString("result_ref"),
                rs.getLong("created_at"),
                rs.getLong("updated_at"));
    }

    private static TaskRecord mapTask(ResultSet rs) throws SQLException {
        return new TaskRecord(
                rs.getString("task_id"),
                rs.getString("owner_id"),
                rs.getString("batch_id"),
                rs.getString("data_version"),
                rs.getString("definition_version"),
                rs.getString("input_revision"),
                rs.getLong("revision"),
                rs.getString("session_key"),
                rs.getString("session_namespace"),
                rs.getString("session_id"),
                rs.getString("thread_id"),
                rs.getString("turn_id"),
                rs.getString("execution_state"),
                rs.getString("block_reason"),
                rs.getString("delivery_state"),
                rs.getString("framework_cursor"),
                rs.getString("client_cursor"),
                rs.getString("framework_control_version"),
                rs.getString("error_code"),
                rs.getString("goal"),
                readNullableInt(rs, "explicit_threshold"),
                rs.getString("tool_surface"),
                rs.getString("cancel_status"),
                rs.getString("cancel_request_id"),
                rs.getLong("cancel_version"),
                rs.getLong("created_at"),
                rs.getLong("updated_at"));
    }

    public void updateDomainState(
            Connection c,
            String taskId,
            String executionState,
            String blockReason,
            String deliveryState,
            String blockReasonNullable,
            String frameworkControlVersion,
            Long frameworkCursor,
            String inputRevision,
            Boolean planSynchronized,
            String planSyncWarning) throws SQLException {
        StringBuilder sql = new StringBuilder(
                "UPDATE task SET execution_state=?, block_reason=?, delivery_state=?, revision=revision+1, updated_at=?");
        List<Object> params = new ArrayList<>();
        params.add(executionState);
        params.add(blockReason);
        params.add(deliveryState);
        params.add(System.currentTimeMillis());
        if (frameworkControlVersion != null) {
            sql.append(", framework_control_version=?");
            params.add(frameworkControlVersion);
        }
        if (frameworkCursor != null) {
            sql.append(", framework_cursor=?");
            params.add(String.valueOf(frameworkCursor));
        }
        if (inputRevision != null) {
            sql.append(", input_revision=?");
            params.add(inputRevision);
        }
        if (planSynchronized != null) {
            sql.append(", plan_synchronized=?");
            params.add(planSynchronized ? 1 : 0);
        }
        if (planSyncWarning != null) {
            sql.append(", plan_sync_warning=?");
            params.add(planSyncWarning);
        } else if (Boolean.TRUE.equals(planSynchronized)) {
            sql.append(", plan_sync_warning=NULL");
        }
        sql.append(" WHERE task_id=?");
        params.add(taskId);
        try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
            for (int i = 0; i < params.size(); i++) {
                ps.setObject(i + 1, params.get(i));
            }
            if (ps.executeUpdate() != 1) {
                throw new SQLException("task not found for domain state update: " + taskId);
            }
        }
    }

    public void markDefinitionMissing(Connection c, String taskId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE task SET block_reason='DEFINITION_MISSING', error_code='DEFINITION_MISSING', revision=revision+1, updated_at=? WHERE task_id=?")) {
            ps.setLong(1, System.currentTimeMillis());
            ps.setString(2, taskId);
            ps.executeUpdate();
        }
    }
    private static Integer readNullableInt(ResultSet rs, String column) throws SQLException {
        int value = rs.getInt(column);
        return rs.wasNull() ? null : value;
    }

    public boolean updateDomainStateIfChanged(
            Connection c,
            String taskId,
            String executionState,
            String blockReason,
            String deliveryState,
            String frameworkControlVersion,
            String cancelStatus) throws SQLException {
        Optional<TaskRecord> current = findTask(c, taskId);
        if (current.isEmpty()) return false;
        TaskRecord t = current.get();
        boolean changed = !java.util.Objects.equals(t.executionState(), executionState)
                || !java.util.Objects.equals(t.blockReason(), blockReason)
                || !java.util.Objects.equals(t.deliveryState(), deliveryState)
                || (frameworkControlVersion != null && !java.util.Objects.equals(t.frameworkControlVersion(), frameworkControlVersion))
                || (cancelStatus != null && !java.util.Objects.equals(t.cancelStatus(), cancelStatus));
        if (!changed) {
            return false;
        }
        updateDomainState(c, taskId, executionState, blockReason, deliveryState, blockReason, frameworkControlVersion, null, null, null, null);
        if (cancelStatus != null) {
            try (PreparedStatement ps = c.prepareStatement("UPDATE task SET cancel_status=? WHERE task_id=?")) {
                ps.setString(1, cancelStatus);
                ps.setString(2, taskId);
                ps.executeUpdate();
            }
        }
        return true;
    }

}
