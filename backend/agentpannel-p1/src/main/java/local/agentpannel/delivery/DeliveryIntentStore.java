package local.agentpannel.delivery;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import local.agentpannel.persistence.BusinessDatabase;

/** Short-transaction CRUD for delivery_intent and artifact_audit. */
public final class DeliveryIntentStore {
    public record Intent(
            String intentId,
            String taskId,
            String kind,
            String inputRevision,
            int attempt,
            String targetPhysicalName,
            String tempPhysicalName,
            String expectedDigest,
            Long expectedSize,
            String publishMode,
            String state,
            String reason,
            long createdAt,
            long updatedAt) {}

    private final BusinessDatabase database;

    public DeliveryIntentStore(BusinessDatabase database) {
        this.database = Objects.requireNonNull(database);
    }

    public Intent insertIntent(String taskId, String kind, String inputRevision, int attempt,
                               String targetName, String tempName, String mode) {
        String id = "dint-" + UUID.randomUUID();
        long now = System.currentTimeMillis();
        int assignedAttempt = database.writer().submitInternal("delivery-intent-insert", id, c -> {
            int next = attempt;
            if (attempt <= 0) {
                try (PreparedStatement q = c.prepareStatement(
                        "SELECT COALESCE(MAX(attempt),0)+1 FROM delivery_intent WHERE task_id=? AND kind=? AND input_revision=?")) {
                    q.setString(1, taskId);
                    q.setString(2, kind);
                    q.setString(3, inputRevision);
                    try (ResultSet rs = q.executeQuery()) {
                        next = rs.next() ? rs.getInt(1) : 1;
                    }
                }
            }
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO delivery_intent(intent_id, task_id, kind, input_revision, attempt, "
                            + "target_physical_name, temp_physical_name, publish_mode, state, created_at, updated_at) "
                            + "VALUES (?,?,?,?,?,?,?,?, 'INTENDED', ?, ?)")) {
                ps.setString(1, id);
                ps.setString(2, taskId);
                ps.setString(3, kind);
                ps.setString(4, inputRevision);
                ps.setInt(5, next);
                ps.setString(6, targetName);
                ps.setString(7, tempName);
                ps.setString(8, mode);
                ps.setLong(9, now);
                ps.setLong(10, now);
                ps.executeUpdate();
            }
            return next;
        });
        return findById(id).orElseThrow();
    }

    public void updateState(String intentId, String state, String digest, Long size, String reason) {
        database.writer().submitInternal("delivery-intent-state", intentId + "-" + state, c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE delivery_intent SET state=?, expected_digest=COALESCE(?, expected_digest), "
                            + "expected_size=COALESCE(?, expected_size), reason=?, updated_at=? WHERE intent_id=?")) {
                ps.setString(1, state);
                ps.setString(2, digest);
                if (size != null) ps.setLong(3, size); else ps.setNull(3, Types.BIGINT);
                ps.setString(4, reason);
                ps.setLong(5, System.currentTimeMillis());
                ps.setString(6, intentId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    public void switchPublishModeAndTarget(String intentId, String mode, String targetName, String tempName) {
        database.writer().submitInternal("delivery-intent-mode", intentId, c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE delivery_intent SET publish_mode=?, target_physical_name=?, temp_physical_name=?, "
                            + "state='INTENDED', expected_digest=NULL, expected_size=NULL, updated_at=? WHERE intent_id=?")) {
                ps.setString(1, mode);
                ps.setString(2, targetName);
                ps.setString(3, tempName);
                ps.setLong(4, System.currentTimeMillis());
                ps.setString(5, intentId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    public java.util.Optional<Intent> findById(String intentId) {
        return database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT * FROM delivery_intent WHERE intent_id=?")) {
                ps.setString(1, intentId);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? java.util.Optional.of(map(rs)) : java.util.Optional.empty();
                }
            }
        });
    }

    public List<Intent> findAll(String taskId, String kind, String inputRevision) {
        return database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT * FROM delivery_intent WHERE task_id=? AND kind=? AND input_revision=? ORDER BY attempt ASC, rowid ASC")) {
                ps.setString(1, taskId);
                ps.setString(2, kind);
                ps.setString(3, inputRevision);
                try (ResultSet rs = ps.executeQuery()) {
                    List<Intent> list = new ArrayList<>();
                    while (rs.next()) list.add(map(rs));
                    return list;
                }
            }
        });
    }

    public List<Intent> findPendingOrActive() {
        return database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT * FROM delivery_intent WHERE state IN ('INTENDED','TEMP_WRITTEN','PUBLISHED') "
                            + "ORDER BY updated_at ASC, attempt ASC")) {
                try (ResultSet rs = ps.executeQuery()) {
                    List<Intent> list = new ArrayList<>();
                    while (rs.next()) list.add(map(rs));
                    return list;
                }
            }
        });
    }

    public int maxAttempt(String taskId, String kind, String inputRevision) {
        Integer max = database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT COALESCE(MAX(attempt), 0) FROM delivery_intent WHERE task_id=? AND kind=? AND input_revision=?")) {
                ps.setString(1, taskId);
                ps.setString(2, kind);
                ps.setString(3, inputRevision);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? rs.getInt(1) : 0;
                }
            }
        });
        return max == null ? 0 : max;
    }

    public void insertAudit(String taskId, String artifactId, String inputRevision, String physicalName,
                            String expectedDigest, String observedDigest, String eventType, String detail) {
        String id = "aaud-" + UUID.randomUUID();
        database.writer().submitInternal("artifact-audit-insert", id, c -> {
            insertAuditInTx(c, id, taskId, artifactId, inputRevision, physicalName, expectedDigest, observedDigest, eventType, detail);
            return null;
        });
    }

    public void insertAuditInTx(Connection c, String id, String taskId, String artifactId, String inputRevision,
                                String physicalName, String expectedDigest, String observedDigest,
                                String eventType, String detail) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO artifact_audit(audit_id, task_id, artifact_id, input_revision, physical_name, "
                        + "expected_digest, observed_digest, event_type, detail, occurred_at) VALUES (?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, id);
            ps.setString(2, taskId);
            ps.setString(3, artifactId);
            ps.setString(4, inputRevision);
            ps.setString(5, physicalName);
            ps.setString(6, expectedDigest);
            ps.setString(7, observedDigest);
            ps.setString(8, eventType);
            ps.setString(9, detail);
            ps.setLong(10, System.currentTimeMillis());
            ps.executeUpdate();
        }
    }

    private static Intent map(ResultSet rs) throws SQLException {
        long size = rs.getLong("expected_size");
        Long sizeObj = rs.wasNull() ? null : size;
        return new Intent(
                rs.getString("intent_id"),
                rs.getString("task_id"),
                rs.getString("kind"),
                rs.getString("input_revision"),
                rs.getInt("attempt"),
                rs.getString("target_physical_name"),
                rs.getString("temp_physical_name"),
                rs.getString("expected_digest"),
                sizeObj,
                rs.getString("publish_mode"),
                rs.getString("state"),
                rs.getString("reason"),
                rs.getLong("created_at"),
                rs.getLong("updated_at"));
    }
}
