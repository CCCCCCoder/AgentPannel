package local.agentpannel.persistence;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import local.agentpannel.task.TaskCancelRecord;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskCancelStore;

/** SQLite-backed cancel store with compare-and-set by version. */
public final class SqliteTaskCancelStore implements TaskCancelStore {
    private final BusinessDatabase database;

    public SqliteTaskCancelStore(BusinessDatabase database) {
        this.database = java.util.Objects.requireNonNull(database);
    }

    @Override
    public Optional<TaskCancelRecord> find(String taskId) {
        return database.readExecutor()
                .query(
                        c -> {
                            try (PreparedStatement ps =
                                    c.prepareStatement(
                                            "SELECT * FROM task_cancel_state WHERE task_id=?")) {
                                ps.setString(1, taskId);
                                try (ResultSet rs = ps.executeQuery()) {
                                    return rs.next() ? Optional.of(map(rs)) : Optional.empty();
                                }
                            } catch (SQLException error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    @Override
    public List<TaskCancelRecord> list() {
        return database.readExecutor()
                .query(
                        c -> {
                            List<TaskCancelRecord> list = new ArrayList<>();
                            try (PreparedStatement ps =
                                            c.prepareStatement(
                                                    "SELECT * FROM task_cancel_state ORDER BY task_id");
                                    ResultSet rs = ps.executeQuery()) {
                                while (rs.next()) {
                                    list.add(map(rs));
                                }
                            } catch (SQLException error) {
                                throw new IllegalStateException(error);
                            }
                            return list;
                        });
    }

    @Override
    public TaskCancelRecord save(String taskId, TaskCancelStatus status, String requestId, long version) {
        TaskCancelRecord record =
                new TaskCancelRecord(taskId, status, requestId, version, System.currentTimeMillis());
        return database.writer()
                .submitInternal(
                        "task-cancel-save",
                        taskId + ":" + version,
                        c -> {
                            try (PreparedStatement ps =
                                    c.prepareStatement(
                                            "INSERT INTO task_cancel_state(task_id, status, request_id, version, updated_at) "
                                                    + "VALUES (?,?,?,?,?) "
                                                    + "ON CONFLICT(task_id) DO UPDATE SET status=excluded.status, "
                                                    + "request_id=excluded.request_id, version=excluded.version, updated_at=excluded.updated_at "
                                                    + "WHERE excluded.version >= task_cancel_state.version")) {
                                ps.setString(1, record.taskId());
                                ps.setString(2, record.status().name());
                                ps.setString(3, record.requestId());
                                ps.setLong(4, record.version());
                                ps.setLong(5, record.updatedAtEpochMs());
                                int updated = ps.executeUpdate();
                                if (updated == 0) {
                                    return findOnConnection(c, taskId).orElse(record);
                                }
                            }
                            try (PreparedStatement ps =
                                    c.prepareStatement(
                                            "UPDATE task SET cancel_status=?, cancel_request_id=?, cancel_version=? WHERE task_id=?")) {
                                ps.setString(1, record.status().name());
                                ps.setString(2, record.requestId());
                                ps.setLong(3, record.version());
                                ps.setString(4, record.taskId());
                                ps.executeUpdate();
                            }
                            return record;
                        });
    }

    public Optional<TaskCancelRecord> findOn(java.sql.Connection c, String taskId) throws java.sql.SQLException {
        return findOnConnection(c, taskId);
    }

    private static Optional<TaskCancelRecord> findOnConnection(Connection c, String taskId)
            throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement("SELECT * FROM task_cancel_state WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(map(rs)) : Optional.empty();
            }
        }
    }

    private static TaskCancelRecord map(ResultSet rs) throws SQLException {
        return new TaskCancelRecord(
                rs.getString("task_id"),
                TaskCancelStatus.valueOf(rs.getString("status")),
                rs.getString("request_id"),
                rs.getLong("version"),
                rs.getLong("updated_at"));
    }
}