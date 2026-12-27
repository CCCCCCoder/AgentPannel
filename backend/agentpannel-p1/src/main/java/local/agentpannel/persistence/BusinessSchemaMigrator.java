package local.agentpannel.persistence;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/** Versioned schema migrations for business.db. Never touches framework durable.db. */
public final class BusinessSchemaMigrator {
    public static final int CURRENT_VERSION = 4;

    public void migrate(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate(
                    "CREATE TABLE IF NOT EXISTS schema_version ("
                            + "version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)");
        }
        int current = currentVersion(connection);
        for (Migration migration : migrations()) {
            if (migration.version() <= current) {
                continue;
            }
            if (TransactionGuard.inTransaction()) {
                applyMigration(connection, migration);
            } else {
                BusinessDatabase.runImmediate(
                        connection,
                        "schema-migrate-v" + migration.version(),
                        100L,
                        null,
                        conn -> {
                            applyMigration(conn, migration);
                            return null;
                        });
            }
        }
    }

    private static void applyMigration(Connection connection, Migration migration)
            throws SQLException {
        for (String sql : migration.statements()) {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate(sql);
            }
        }
        try (var ps =
                connection.prepareStatement(
                        "INSERT INTO schema_version(version, applied_at) VALUES (?, ?)")) {
            ps.setInt(1, migration.version());
            ps.setLong(2, System.currentTimeMillis());
            ps.executeUpdate();
        }
    }

    public int currentVersion(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT COALESCE(MAX(version), 0) FROM schema_version")) {
            return rs.next() ? rs.getInt(1) : 0;
        }
    }

    private record Migration(int version, List<String> statements) {}

    private static List<Migration> migrations() {
        List<Migration> list = new ArrayList<>();
        list.add(new Migration(1, v1Statements()));
        list.add(new Migration(2, v2Statements()));
        list.add(new Migration(3, v3Statements()));
        list.add(new Migration(4, v4Statements()));
        return List.copyOf(list);
    }

    static List<String> v4Statements() {
        List<String> sql = new ArrayList<>();
        sql.add(
                "CREATE TABLE delivery_intent ("
                        + "intent_id TEXT PRIMARY KEY,"
                        + "task_id TEXT NOT NULL,"
                        + "kind TEXT NOT NULL,"
                        + "input_revision TEXT NOT NULL,"
                        + "attempt INTEGER NOT NULL,"
                        + "target_physical_name TEXT NOT NULL,"
                        + "temp_physical_name TEXT NOT NULL,"
                        + "expected_digest TEXT,"
                        + "expected_size INTEGER,"
                        + "publish_mode TEXT NOT NULL CHECK (publish_mode IN ('NTFS_HARDLINK','FALLBACK_UNIQUE_NAME')),"
                        + "state TEXT NOT NULL CHECK (state IN ('INTENDED','TEMP_WRITTEN','PUBLISHED','REGISTERED','CONFLICT','FAILED')),"
                        + "reason TEXT,"
                        + "created_at INTEGER NOT NULL,"
                        + "updated_at INTEGER NOT NULL,"
                        + "UNIQUE(task_id, kind, input_revision, attempt))");
        sql.add(
                "CREATE INDEX idx_delivery_intent_task ON delivery_intent(task_id, input_revision)");
        sql.add(
                "CREATE TABLE artifact_audit ("
                        + "audit_id TEXT PRIMARY KEY,"
                        + "task_id TEXT NOT NULL,"
                        + "artifact_id TEXT,"
                        + "input_revision TEXT NOT NULL,"
                        + "physical_name TEXT NOT NULL,"
                        + "expected_digest TEXT,"
                        + "observed_digest TEXT,"
                        + "event_type TEXT NOT NULL CHECK (event_type IN ('CONFLICT_EXISTING_DIFFERENT','REGISTERED_MISSING','REGISTERED_CORRUPTED','RETRY_SUPERSEDED')),"
                        + "detail TEXT,"
                        + "occurred_at INTEGER NOT NULL)");
        sql.add("CREATE INDEX idx_artifact_audit_task ON artifact_audit(task_id, occurred_at)");
        return List.copyOf(sql);
    }

    static List<String> v1Statements() {
        List<String> sql = new ArrayList<>();
        sql.add(
                "CREATE TABLE task ("
                        + "task_id TEXT PRIMARY KEY,"
                        + "owner_id TEXT NOT NULL,"
                        + "batch_id TEXT NOT NULL,"
                        + "data_version TEXT NOT NULL,"
                        + "definition_version TEXT NOT NULL,"
                        + "input_revision TEXT NOT NULL,"
                        + "revision INTEGER NOT NULL DEFAULT 1,"
                        + "session_key TEXT NOT NULL,"
                        + "session_namespace TEXT NOT NULL DEFAULT 'p1-m2-2',"
                        + "session_id TEXT NOT NULL DEFAULT '',"
                        + "session_state TEXT NOT NULL DEFAULT 'PENDING',"
                        + "session_framework_id TEXT,"
                        + "thread_id TEXT,"
                        + "turn_id TEXT,"
                        + "execution_state TEXT NOT NULL,"
                        + "block_reason TEXT NOT NULL DEFAULT 'NONE',"
                        + "delivery_state TEXT NOT NULL DEFAULT 'NOT_READY',"
                        + "framework_cursor TEXT NOT NULL DEFAULT '0',"
                        + "client_cursor TEXT NOT NULL DEFAULT '0',"
                        + "framework_control_version TEXT,"
                        + "error_code TEXT,"
                        + "goal TEXT NOT NULL,"
                        + "explicit_threshold INTEGER CHECK (explicit_threshold IS NULL OR (explicit_threshold BETWEEN 0 AND 10000)),"
                        + "tool_surface TEXT NOT NULL,"
                        + "cancel_status TEXT NOT NULL DEFAULT 'NONE',"
                        + "cancel_request_id TEXT,"
                        + "cancel_version INTEGER NOT NULL DEFAULT 0,"
                        + "created_at INTEGER NOT NULL,"
                        + "updated_at INTEGER NOT NULL,"
                        + "UNIQUE(owner_id, session_key)"
                        + ")");
        sql.add("CREATE INDEX idx_task_recovery ON task(turn_id, execution_state)");
        sql.add(
                "CREATE TABLE command ("
                        + "owner_id TEXT NOT NULL,"
                        + "request_id TEXT NOT NULL,"
                        + "task_id TEXT NOT NULL REFERENCES task(task_id),"
                        + "kind TEXT NOT NULL,"
                        + "target_id TEXT,"
                        + "payload_hash TEXT NOT NULL,"
                        + "payload_ref TEXT NOT NULL,"
                        + "state TEXT NOT NULL CHECK (state IN ('RECEIVED','DISPATCHING','ACCEPTED','APPLIED','REJECTED','RECONCILING')),"
                        + "result_ref TEXT,"
                        + "created_at INTEGER NOT NULL,"
                        + "updated_at INTEGER NOT NULL,"
                        + "PRIMARY KEY(owner_id, request_id)"
                        + ")");
        sql.add("CREATE INDEX idx_command_task ON command(task_id)");
        sql.add(
                "CREATE TABLE interaction ("
                        + "task_id TEXT NOT NULL,"
                        + "interaction_id TEXT NOT NULL,"
                        + "turn_id TEXT NOT NULL,"
                        + "slot_key TEXT NOT NULL,"
                        + "schema_version INTEGER NOT NULL DEFAULT 1,"
                        + "state TEXT NOT NULL CHECK (state IN ('PENDING','SUBMITTING','ACCEPTED','CONFIRMED','RECONCILING','CONFLICT','CLOSED')),"
                        + "request_id TEXT NOT NULL,"
                        + "answer_ref TEXT,"
                        + "confirmation_ref TEXT,"
                        + "version INTEGER NOT NULL DEFAULT 0,"
                        + "snapshot_json TEXT NOT NULL,"
                        + "updated_at INTEGER NOT NULL,"
                        + "PRIMARY KEY(task_id, interaction_id)"
                        + ")");
        sql.add(
                "CREATE UNIQUE INDEX ux_interaction_active_slot ON interaction(task_id, turn_id, slot_key) "
                        + "WHERE state IN ('PENDING', 'SUBMITTING', 'ACCEPTED', 'RECONCILING')");
        sql.add(
                "CREATE INDEX ux_interaction_active_task ON interaction(task_id) "
                        + "WHERE state IN ('PENDING', 'SUBMITTING', 'ACCEPTED', 'RECONCILING')");
        sql.add(
                "CREATE TABLE review_input ("
                        + "task_id TEXT NOT NULL,"
                        + "input_revision TEXT NOT NULL,"
                        + "batch_id TEXT NOT NULL,"
                        + "data_version TEXT NOT NULL,"
                        + "definition_version TEXT NOT NULL,"
                        + "threshold INTEGER NOT NULL CHECK (threshold BETWEEN 0 AND 10000),"
                        + "threshold_source TEXT NOT NULL CHECK (threshold_source IN ('EXPLICIT_INPUT','CONFIRMED_INTERACTION')),"
                        + "confirmation_ref TEXT,"
                        + "created_at INTEGER NOT NULL,"
                        + "PRIMARY KEY(task_id, input_revision),"
                        + "CHECK (threshold_source <> 'CONFIRMED_INTERACTION' OR (confirmation_ref IS NOT NULL AND confirmation_ref <> ''))"
                        + ")");
        sql.add(
                "CREATE TABLE review_evidence ("
                        + "task_id TEXT NOT NULL,"
                        + "input_revision TEXT NOT NULL,"
                        + "tool_call_id TEXT NOT NULL,"
                        + "execution_id TEXT NOT NULL,"
                        + "batch_version TEXT NOT NULL,"
                        + "threshold INTEGER NOT NULL,"
                        + "anomaly_ids TEXT NOT NULL,"
                        + "counts TEXT NOT NULL,"
                        + "evidence_ref TEXT NOT NULL,"
                        + "evidence_json TEXT NOT NULL,"
                        + "created_at INTEGER NOT NULL,"
                        + "UNIQUE(task_id, input_revision, tool_call_id)"
                        + ")");
        sql.add(
                "CREATE TABLE execution_record ("
                        + "task_id TEXT NOT NULL,"
                        + "source_event_id TEXT NOT NULL,"
                        + "run_id TEXT,"
                        + "step_id TEXT,"
                        + "type TEXT NOT NULL,"
                        + "occurred_at INTEGER NOT NULL,"
                        + "duration_ms INTEGER,"
                        + "usage TEXT,"
                        + "summary TEXT,"
                        + "framework_cursor INTEGER NOT NULL DEFAULT 0,"
                        + "created_at INTEGER NOT NULL,"
                        + "UNIQUE(task_id, source_event_id)"
                        + ")");
        sql.add(
                "CREATE TABLE artifact ("
                        + "artifact_id TEXT PRIMARY KEY,"
                        + "task_id TEXT NOT NULL,"
                        + "kind TEXT NOT NULL,"
                        + "input_revision TEXT NOT NULL,"
                        + "physical_name TEXT NOT NULL,"
                        + "digest TEXT NOT NULL,"
                        + "size INTEGER NOT NULL,"
                        + "state TEXT NOT NULL,"
                        + "created_at INTEGER NOT NULL,"
                        + "UNIQUE(task_id, kind, input_revision),"
                        + "UNIQUE(physical_name)"
                        + ")");
        sql.add(
                "CREATE TABLE confirmation_gate_state ("
                        + "task_id TEXT PRIMARY KEY,"
                        + "state TEXT NOT NULL,"
                        + "input_revision TEXT,"
                        + "threshold INTEGER,"
                        + "confirmation_ref TEXT,"
                        + "version INTEGER NOT NULL DEFAULT 0,"
                        + "updated_at INTEGER NOT NULL"
                        + ")");
        sql.add(
                "CREATE TABLE task_cancel_state ("
                        + "task_id TEXT PRIMARY KEY,"
                        + "status TEXT NOT NULL,"
                        + "request_id TEXT,"
                        + "version INTEGER NOT NULL DEFAULT 0,"
                        + "updated_at INTEGER NOT NULL"
                        + ")");
        sql.add(
                "CREATE TABLE projection_checkpoint ("
                        + "projection_name TEXT PRIMARY KEY,"
                        + "framework_cursor INTEGER NOT NULL DEFAULT 0,"
                        + "updated_at INTEGER NOT NULL"
                        + ")");
        return List.copyOf(sql);
    }

    static List<String> v2Statements() {
        List<String> sql = new ArrayList<>();
        sql.add("ALTER TABLE task ADD COLUMN plan_synchronized INTEGER NOT NULL DEFAULT 1");
        sql.add("ALTER TABLE task ADD COLUMN plan_sync_warning TEXT");
        sql.add(
                "CREATE TABLE supplement_input ("
                        + "task_id TEXT NOT NULL,"
                        + "request_id TEXT NOT NULL,"
                        + "turn_id TEXT NOT NULL,"
                        + "text TEXT NOT NULL,"
                        + "state TEXT NOT NULL CHECK (state IN ('SUBMITTED','APPLIED','NOT_APPLIED')),"
                        + "reason TEXT,"
                        + "created_at INTEGER NOT NULL,"
                        + "updated_at INTEGER NOT NULL,"
                        + "PRIMARY KEY(task_id, request_id)"
                        + ")");
        return List.copyOf(sql);
    }

    static List<String> v3Statements() {
        List<String> sql = new ArrayList<>();
        sql.add(
                "CREATE TABLE client_event ("
                        + "seq INTEGER PRIMARY KEY AUTOINCREMENT,"
                        + "event_id TEXT NOT NULL UNIQUE,"
                        + "task_id TEXT NOT NULL,"
                        + "owner_id TEXT NOT NULL,"
                        + "source_event_id TEXT,"
                        + "event_type TEXT NOT NULL,"
                        + "logical_message_id TEXT,"
                        + "message_version INTEGER,"
                        + "payload_json TEXT NOT NULL,"
                        + "occurred_at INTEGER NOT NULL)");
        sql.add("CREATE INDEX idx_client_event_task_seq ON client_event(task_id, seq)");
        sql.add(
                "CREATE INDEX idx_client_event_owner_task_seq ON client_event(owner_id, task_id, seq)");
        sql.add(
                "CREATE UNIQUE INDEX ux_client_event_task_source ON client_event(task_id, source_event_id) "
                        + "WHERE source_event_id IS NOT NULL");
        sql.add(
                "CREATE TABLE client_cursor_retention ("
                        + "task_id TEXT PRIMARY KEY,"
                        + "min_retained_seq INTEGER NOT NULL DEFAULT 0,"
                        + "updated_at INTEGER NOT NULL)");
        sql.add(
                "CREATE TABLE model_usage_record ("
                        + "task_id TEXT NOT NULL,"
                        + "model_call_id TEXT NOT NULL,"
                        + "run_id TEXT,"
                        + "model_name TEXT,"
                        + "input_tokens INTEGER,"
                        + "output_tokens INTEGER,"
                        + "usage_known INTEGER NOT NULL DEFAULT 0,"
                        + "details_json TEXT,"
                        + "occurred_at INTEGER NOT NULL,"
                        + "PRIMARY KEY(task_id, model_call_id))");
        return List.copyOf(sql);
    }
}
