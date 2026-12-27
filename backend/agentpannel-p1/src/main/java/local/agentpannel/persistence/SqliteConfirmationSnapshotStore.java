package local.agentpannel.persistence;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.InteractionConfirmationSnapshot;

/**
 * SQLite-backed ConfirmationSnapshotStore. Writes go through BusinessWriter reserved internal quota
 * and are committed in SQLite before returning. Historical states stay in rows.
 */
public final class SqliteConfirmationSnapshotStore implements ConfirmationSnapshotStore {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private final BusinessDatabase database;

    public SqliteConfirmationSnapshotStore(BusinessDatabase database) {
        this.database = java.util.Objects.requireNonNull(database);
    }

    @Override
    public Optional<InteractionConfirmationSnapshot> find(String taskId) {
        return database.readExecutor()
                .query(
                        c -> {
                            try {
                                return latestForTask(c, taskId);
                            } catch (SQLException error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    public Optional<InteractionConfirmationSnapshot> findByInteraction(
            String taskId, String interactionId) {
        return database.readExecutor()
                .query(
                        c -> {
                            try (PreparedStatement ps =
                                    c.prepareStatement(
                                            "SELECT snapshot_json FROM interaction WHERE task_id=? AND interaction_id=? AND snapshot_json<>'{}'")) {
                                ps.setString(1, taskId);
                                ps.setString(2, interactionId);
                                try (ResultSet rs = ps.executeQuery()) {
                                    return rs.next()
                                            ? Optional.of(readJson(rs.getString(1)))
                                            : Optional.empty();
                                }
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    public List<InteractionConfirmationSnapshot> historyForTask(String taskId) {
        return database.readExecutor()
                .query(
                        c -> {
                            List<InteractionConfirmationSnapshot> list = new ArrayList<>();
                            try (PreparedStatement ps =
                                            c.prepareStatement(
                                                    "SELECT snapshot_json FROM interaction WHERE task_id=? AND snapshot_json<>'{}' ORDER BY rowid")) {
                                ps.setString(1, taskId);
                                try (ResultSet rs = ps.executeQuery()) {
                                    while (rs.next()) {
                                        list.add(readJson(rs.getString(1)));
                                    }
                                }
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                            return list;
                        });
    }

    @Override
    public List<InteractionConfirmationSnapshot> list() {
        return database.readExecutor()
                .query(
                        c -> {
                            List<InteractionConfirmationSnapshot> list = new ArrayList<>();
                            try (PreparedStatement ps =
                                            c.prepareStatement(
                                                    "SELECT snapshot_json FROM interaction WHERE snapshot_json<>'{}' ORDER BY task_id, rowid");
                                    ResultSet rs = ps.executeQuery()) {
                                while (rs.next()) {
                                    list.add(readJson(rs.getString(1)));
                                }
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                            return list;
                        });
    }

    @Override
    public Optional<InteractionConfirmationSnapshot> saveIfVersion(
            InteractionConfirmationSnapshot snapshot, long expectedVersion) {
        if (snapshot == null) {
            throw new ConfirmationStateException("confirmation snapshot is required");
        }
        return database.writer()
                .submitInternal(
                        "confirmation-snapshot-save",
                        snapshot.command().answerRequestId(),
                        c -> saveOnWriter(c, snapshot, expectedVersion));
    }

    private Optional<InteractionConfirmationSnapshot> saveOnWriter(
            Connection c, InteractionConfirmationSnapshot snapshot, long expectedVersion)
            throws Exception {
        Optional<InteractionConfirmationSnapshot> byAnswer =
                findByAnswerRequest(c, snapshot.taskId(), snapshot.command().answerRequestId());
        InteractionConfirmationSnapshot currentSlot = activeSlot(c, snapshot.taskId());
        if (expectedVersion < 0) {
            if (byAnswer.isPresent()) {
                return Optional.empty();
            }
        } else {
            if (byAnswer.isEmpty()) {
                return Optional.empty();
            }
            InteractionConfirmationSnapshot persisted = byAnswer.get();
            if (persisted.version() != expectedVersion
                    || snapshot.version() != expectedVersion + 1) {
                return Optional.empty();
            }
            if (currentSlot != null
                    && !currentSlot.command()
                            .answerRequestId()
                            .equals(snapshot.command().answerRequestId())) {
                return Optional.empty();
            }
        }
        ConfirmationCommand command = snapshot.command();
        String json = MAPPER.writeValueAsString(snapshot);
        long now = System.currentTimeMillis();
        if (byAnswer.isPresent()) {
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "UPDATE interaction SET turn_id=?, state=?, confirmation_ref=?, version=?, "
                                    + "snapshot_json=?, updated_at=? WHERE task_id=? AND request_id=?")) {
                ps.setString(1, command.turnId());
                ps.setString(2, snapshot.state().name());
                ps.setString(
                        3,
                        snapshot.reviewInput() != null
                                ? snapshot.reviewInput().confirmationRef()
                                : null);
                ps.setLong(4, snapshot.version());
                ps.setString(5, json);
                ps.setLong(6, now);
                ps.setString(7, command.taskId());
                ps.setString(8, command.answerRequestId());
                ps.executeUpdate();
            }
        } else {
            String rowInteractionId = command.interactionId();
            if (rowExists(c, command.taskId(), rowInteractionId)) {
                rowInteractionId = command.interactionId() + "-" + command.answerRequestId();
            }
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "INSERT INTO interaction(task_id, interaction_id, turn_id, slot_key, state, "
                                    + "request_id, confirmation_ref, version, snapshot_json, updated_at) "
                                    + "VALUES (?,?,?,?,?,?,?,?,?,?)")) {
                ps.setString(1, command.taskId());
                ps.setString(2, rowInteractionId);
                ps.setString(3, command.turnId());
                ps.setString(4, "threshold");
                ps.setString(5, snapshot.state().name());
                ps.setString(6, command.answerRequestId());
                ps.setString(
                        7,
                        snapshot.reviewInput() != null
                                ? snapshot.reviewInput().confirmationRef()
                                : null);
                ps.setLong(8, snapshot.version());
                ps.setString(9, json);
                ps.setLong(10, now);
                ps.executeUpdate();
            }
        }
        if (snapshot.reviewInput() != null) {
            var input = snapshot.reviewInput();
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "INSERT INTO review_input(task_id, input_revision, batch_id, data_version, "
                                    + "definition_version, threshold, threshold_source, confirmation_ref, created_at) "
                                    + "VALUES (?,?,?,?,?,?,'CONFIRMED_INTERACTION',?,?) "
                                    + "ON CONFLICT(task_id, input_revision) DO UPDATE SET threshold=excluded.threshold, "
                                    + "threshold_source=excluded.threshold_source, confirmation_ref=excluded.confirmation_ref")) {
                ps.setString(1, input.taskId());
                ps.setString(2, input.inputRevision());
                ps.setString(3, input.batchId());
                ps.setString(4, input.dataVersion());
                ps.setString(5, input.definitionVersion());
                ps.setInt(6, input.threshold());
                ps.setString(7, input.confirmationRef());
                ps.setLong(8, now);
                ps.executeUpdate();
            }
        }
        if (snapshot.state() == local.agentpannel.task.InteractionConfirmationState.CONFIRMED
                && snapshot.reviewInput() != null) {
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "UPDATE task SET input_revision=?, block_reason=CASE WHEN block_reason='USER_INPUT' THEN 'NONE' ELSE block_reason END, "
                                    + "revision=revision+1, updated_at=? WHERE task_id=?")) {
                ps.setString(1, snapshot.reviewInput().inputRevision());
                ps.setLong(2, System.currentTimeMillis());
                ps.setString(3, command.taskId());
                ps.executeUpdate();
            }
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "UPDATE command SET state='APPLIED', result_ref=?, updated_at=? WHERE request_id=? AND task_id=? AND kind='ANSWER_INTERACTION'")) {
                ps.setString(1, snapshot.reviewInput().confirmationRef());
                ps.setLong(2, System.currentTimeMillis());
                ps.setString(3, command.answerRequestId());
                ps.setString(4, command.taskId());
                ps.executeUpdate();
            }
        }
        return Optional.of(snapshot);
    }

    private static boolean rowExists(Connection c, String taskId, String interactionId)
            throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "SELECT 1 FROM interaction WHERE task_id=? AND interaction_id=? AND snapshot_json<>'{}'")) {
            ps.setString(1, taskId);
            ps.setString(2, interactionId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static Optional<InteractionConfirmationSnapshot> findByAnswerRequest(
            Connection c, String taskId, String answerRequestId) throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "SELECT snapshot_json FROM interaction WHERE task_id=? AND request_id=? AND snapshot_json<>'{}'")) {
            ps.setString(1, taskId);
            ps.setString(2, answerRequestId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readJson(rs.getString(1))) : Optional.empty();
            }
        }
    }

    private static InteractionConfirmationSnapshot activeSlot(Connection c, String taskId)
            throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "SELECT snapshot_json FROM interaction WHERE task_id=? AND snapshot_json<>'{}' "
                                + "AND state IN ('PENDING','SUBMITTING','ACCEPTED','RECONCILING') LIMIT 1")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? readJson(rs.getString(1)) : null;
            }
        }
    }

    private static Optional<InteractionConfirmationSnapshot> latestForTask(Connection c, String taskId)
            throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "SELECT snapshot_json FROM interaction WHERE task_id=? AND snapshot_json<>'{}' ORDER BY rowid DESC LIMIT 1")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readJson(rs.getString(1))) : Optional.empty();
            }
        }
    }

    private static InteractionConfirmationSnapshot readJson(String json) {
        try {
            return MAPPER.readValue(json, InteractionConfirmationSnapshot.class);
        } catch (Exception error) {
            throw new IllegalStateException("corrupt interaction snapshot_json", error);
        }
    }
}
