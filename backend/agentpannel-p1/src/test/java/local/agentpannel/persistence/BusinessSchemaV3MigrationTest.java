package local.agentpannel.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;
import org.sqlite.SQLiteException;

class BusinessSchemaV3MigrationTest {
    @Test
    void v1ToV2ToV3OrderedUpgradeConstraintsAndIdempotency() throws Exception {
        Path ws = EvidenceSupport.resetDirectory("m2-4a/v3-migration-" + System.nanoTime());
        List<Integer> observedVersions = new ArrayList<>();
        try (BusinessDatabase db = BusinessDatabase.open(ws)) {
            try (Connection raw = db.openWriteConnection(); Statement st = raw.createStatement()) {
                st.executeUpdate("CREATE TABLE schema_version (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)");
                for (String sql : invokeSqlList("v1Statements")) {
                    st.executeUpdate(sql);
                }
                st.executeUpdate("INSERT INTO schema_version(version, applied_at) VALUES (1, 1)");
            }
            observedVersions.add(db.schemaVersion());

            List<String> v2 = invokeSqlList("v2Statements");
            try (Connection c = db.openWriteConnection()) {
                BusinessDatabase.runImmediate(c, "test-v2-only", 1000L, null, conn -> {
                    for (String sql : v2) {
                        try (Statement st = conn.createStatement()) {
                            st.executeUpdate(sql);
                        }
                    }
                    try (var ps = conn.prepareStatement("INSERT INTO schema_version(version, applied_at) VALUES (2, ?)")) {
                        ps.setLong(1, System.currentTimeMillis());
                        ps.executeUpdate();
                    }
                    return null;
                });
            }
            observedVersions.add(db.schemaVersion());
            assertTrue(db.tableNames().contains("supplement_input"));
            assertFalse(db.tableNames().contains("client_event"));

            List<String> v3 = invokeSqlList("v3Statements");
            try (Connection c = db.openWriteConnection()) {
                BusinessDatabase.runImmediate(c, "test-v3-only", 1000L, null, conn -> {
                    for (String sql : v3) {
                        try (Statement st = conn.createStatement()) {
                            st.executeUpdate(sql);
                        }
                    }
                    try (var ps = conn.prepareStatement("INSERT INTO schema_version(version, applied_at) VALUES (3, ?)")) {
                        ps.setLong(1, System.currentTimeMillis());
                        ps.executeUpdate();
                    }
                    return null;
                });
            }
            observedVersions.add(db.schemaVersion());
            assertEquals(3, db.schemaVersion());
            assertTrue(db.tableNames().contains("client_event"));
            assertFalse(db.tableNames().contains("delivery_intent"));

            db.migrate();
            observedVersions.add(db.schemaVersion());
            assertEquals(4, BusinessSchemaMigrator.CURRENT_VERSION);
            assertEquals(List.of(1, 2, 3, 4), observedVersions);

            List<String> tables = db.tableNames();
            assertTrue(tables.containsAll(List.of("client_event", "client_cursor_retention", "model_usage_record")));
            Set<String> indexes = new HashSet<>();
            try (Connection c = db.openWriteConnection(); Statement st = c.createStatement();
                    var rs = st.executeQuery("SELECT name FROM sqlite_master WHERE type='index'")) {
                while (rs.next()) {
                    indexes.add(rs.getString(1));
                }
            }
            assertTrue(indexes.containsAll(List.of(
                    "idx_client_event_task_seq", "idx_client_event_owner_task_seq", "ux_client_event_task_source")));

            // Unique event_id and partial unique (task_id, source_event_id) constraints.
            try (Connection c = db.openWriteConnection()) {
                execute(c, "INSERT INTO client_event(event_id, task_id, owner_id, event_type, payload_json, occurred_at) VALUES ('e1','t1','o1','task.created','{}',1)");
                assertThrows(SQLiteException.class, () -> execute(c,
                        "INSERT INTO client_event(event_id, task_id, owner_id, event_type, payload_json, occurred_at) VALUES ('e1','t1','o1','task.created','{}',2)"));
                execute(c, "INSERT INTO client_event(event_id, task_id, owner_id, source_event_id, event_type, payload_json, occurred_at) VALUES ('e2','t1','o1','src-1','model.call.ended','{}',3)");
                assertThrows(SQLiteException.class, () -> execute(c,
                        "INSERT INTO client_event(event_id, task_id, owner_id, source_event_id, event_type, payload_json, occurred_at) VALUES ('e3','t1','o1','src-1','model.call.ended','{}',4)"));
                // NULL source_event_id rows never collide under the partial index.
                execute(c, "INSERT INTO client_event(event_id, task_id, owner_id, source_event_id, event_type, payload_json, occurred_at) VALUES ('e4','t1','o1',NULL,'command.updated','{}',5)");

                // model_usage_record composite PK and usage_known default.
                execute(c, "INSERT INTO model_usage_record(task_id, model_call_id, occurred_at) VALUES ('t1','mc-1',10)");
                assertThrows(SQLiteException.class, () -> execute(c,
                        "INSERT INTO model_usage_record(task_id, model_call_id, occurred_at) VALUES ('t1','mc-1',11)"));
                execute(c, "INSERT INTO model_usage_record(task_id, model_call_id, occurred_at) VALUES ('t1','mc-2',12)");
                try (var rs = c.createStatement().executeQuery("SELECT usage_known, input_tokens FROM model_usage_record WHERE model_call_id='mc-1'")) {
                    assertTrue(rs.next());
                    assertEquals(0, rs.getInt(1));
                    assertEquals(0, rs.getObject(2) == null ? 0 : 1);
                }
            }

            // Repeated migrate() must be idempotent (same schema_version rows, tables intact).
            int countBefore;
            try (Connection c = db.openWriteConnection(); var rs = c.createStatement().executeQuery("SELECT count(*) FROM schema_version")) {
                rs.next();
                countBefore = rs.getInt(1);
            }
            for (int i = 0; i < 4; i++) {
                db.migrate();
                assertEquals(BusinessSchemaMigrator.CURRENT_VERSION, db.schemaVersion());
            }
            try (Connection c = db.openWriteConnection(); var rs = c.createStatement().executeQuery("SELECT count(*) FROM schema_version")) {
                rs.next();
                assertEquals(countBefore, rs.getInt(1));
            }
        }
        EvidenceSupport.writeJson("m2-4a-schema/schema-v3-migration.json", Map.of(
                "observedVersionSequence", observedVersions,
                "finalVersion", BusinessSchemaMigrator.CURRENT_VERSION,
                "idempotentRepeats", 4,
                "constraintsVerified", List.of("event_id_unique", "ux_client_event_task_source", "model_usage_pk", "nullable_input_tokens", "usage_known_default_0")));
    }

    private static void execute(Connection c, String sql) throws Exception {
        try (Statement st = c.createStatement()) {
            st.executeUpdate(sql);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> invokeSqlList(String name) throws Exception {
        var method = BusinessSchemaMigrator.class.getDeclaredMethod(name);
        method.setAccessible(true);
        return (List<String>) method.invoke(null);
    }
}
