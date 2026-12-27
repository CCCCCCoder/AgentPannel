package local.agentpannel.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;
import org.sqlite.SQLiteException;

class G05SqliteBaselineTest {
    @Test
    void pragmasBeginImmediateSingleDriverAndFormalSchemaConstraints() throws Exception {
        Path workspace = EvidenceSupport.resetDirectory("g05-workspaces/" + System.nanoTime());
        String activeIndexOuter;
        try (BusinessDatabase database = BusinessDatabase.open(workspace)) {
            database.migrate();
            assertEquals(BusinessSchemaMigrator.CURRENT_VERSION, database.schemaVersion());
            try (Connection connection = database.openWriteConnection()) {
                Map<String, String> pragmas = BusinessDatabase.readPragmas(connection);
                assertEquals("wal", pragmas.get("journal_mode").toLowerCase());
                assertEquals("2", pragmas.get("synchronous"));
                assertEquals("1", pragmas.get("foreign_keys"));
                assertEquals("5000", pragmas.get("busy_timeout"));
                assertEquals("1000", pragmas.get("wal_autocheckpoint"));

                // Explicit BEGIN IMMEDIATE while connection autoCommit flag stays true (driver quirk verified).
                connection.createStatement().execute("BEGIN IMMEDIATE");
                connection.createStatement()
                        .execute(
                                "INSERT INTO artifact(artifact_id, task_id, kind, input_revision, physical_name, digest, size, state, created_at) "
                                        + "VALUES ('a-g05-1','t-g05','report','r1','report-1.md','abc',10,'DELIVERED',1)");
                connection.createStatement().execute("COMMIT");
                try (var rs = connection.createStatement().executeQuery("SELECT count(*) FROM artifact WHERE artifact_id='a-g05-1'")) {
                    assertTrue(rs.next());
                    assertEquals(1, rs.getInt(1));
                }

                // Second BEGIN IMMEDIATE inside open transaction must fail with cannot start a transaction within a transaction.
                connection.createStatement().execute("BEGIN IMMEDIATE");
                boolean doubleBeginRejected = false;
                try {
                    connection.createStatement().execute("BEGIN IMMEDIATE");
                } catch (Exception expected) {
                    doubleBeginRejected = true;
                } finally {
                    connection.createStatement().execute("ROLLBACK");
                }
                assertTrue(doubleBeginRejected, "nested BEGIN IMMEDIATE must be rejected by SQLite");

                // Seven formal tables exist with required UNIQUE and partial unique indexes.
                List<String> tables = database.tableNames();
                for (String table : List.of("task", "command", "interaction", "review_input", "review_evidence", "execution_record", "artifact", "schema_version")) {
                    assertTrue(tables.contains(table), "missing formal table " + table);
                }
                List<String> indexes = new ArrayList<>();
                try (var stmt = connection.createStatement();
                     var rs = stmt.executeQuery("SELECT name, sql FROM sqlite_master WHERE type='index'")) {
                    while (rs.next()) {
                        indexes.add(rs.getString("name") + ":" + rs.getString("sql"));
                    }
                }
                activeIndexOuter = indexes.stream().filter(s -> s.startsWith("ux_interaction_active_slot:")).findFirst().orElseThrow();
                assertTrue(activeIndexOuter.contains("WHERE state IN ('PENDING', 'SUBMITTING', 'ACCEPTED', 'RECONCILING')"));

                // Review_input CHECK constraints.
                assertThrowsSqlite(
                        "INSERT INTO review_input(task_id, input_revision, batch_id, data_version, definition_version, threshold, threshold_source, created_at) "
                                + "VALUES ('t-x','r1','B01','v1','def',2,'MODEL_GUESS',1)", connection);
                assertThrowsSqlite(
                        "INSERT INTO review_input(task_id, input_revision, batch_id, data_version, definition_version, threshold, threshold_source, confirmation_ref, created_at) "
                                + "VALUES ('t-x','r1','B01','v1','def',2,'CONFIRMED_INTERACTION',NULL,1)", connection);

                // Command state CHECK constraint.
                assertThrowsSqlite(
                        "INSERT INTO command(owner_id, request_id, task_id, kind, payload_hash, payload_ref, state, created_at, updated_at) "
                                + "VALUES ('o','r','t','CREATE_TASK','h','inputs/r.json','BOGUS',1,1)", connection);
            }

            Map<String, Object> evidence = new java.util.LinkedHashMap<>();
            try (Connection connection = database.openWriteConnection()) {
                evidence.put("sqliteJdbcImplementationVersion", org.sqlite.JDBC.class.getPackage().getImplementationVersion());
                try (var rs = connection.createStatement().executeQuery("select sqlite_version()")) {
                    rs.next();
                    evidence.put("sqliteVersion", rs.getString(1));
                }
                evidence.put("pragmas", BusinessDatabase.readPragmas(connection));
            }
            evidence.put("driver", "org.xerial:sqlite-jdbc:3.50.3.0");
            evidence.put("explicitBeginImmediate", "verified-no-auto-begin-when-autocommit-true");
            evidence.put("doubleBeginRejected", true);
            evidence.put("tables", database.tableNames());
            evidence.put("activeSlotPartialUniqueIndex", activeIndexOuter);
            evidence.put("constraintViolationsRejected", 3);
            EvidenceSupport.writeJson("g05/g05-sqlite-baseline.json", evidence);
        }
    }

    private static void assertThrowsSqlite(String sql, Connection connection) throws Exception {
        boolean thrown = false;
        try (var stmt = connection.createStatement()) {
            stmt.executeUpdate(sql);
        } catch (SQLiteException expected) {
            thrown = SqliteErrorClassifier.categoryOf(expected) == SqliteErrorClassifier.Category.CONSTRAINT;
        }
        assertTrue(thrown, "expected deterministic SQLITE_CONSTRAINT for: " + sql);
    }

    @Test
    void v1ToV2MigrationIsCompatibleAndIdempotent() throws Exception {
        Path ws = EvidenceSupport.resetDirectory("g05-migration/ws-" + System.nanoTime());
        // Simulate a database already at v1 before v2 migration.
        try (BusinessDatabase db = BusinessDatabase.open(ws)) {
            // Manually run v1 only via raw connection to simulate pre-v2 installation.
            try (Connection raw = db.openWriteConnection()) {
                raw.createStatement().execute(
                        "CREATE TABLE schema_version (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)");
                for (String sql : readV1StatementsViaReflection()) {
                    raw.createStatement().executeUpdate(sql);
                }
                raw.createStatement().execute("INSERT INTO schema_version(version, applied_at) VALUES (1, 1)");
            }
            assertEquals(1, db.schemaVersion(), "precondition: simulated v1 database");
            db.migrate();
            assertEquals(BusinessSchemaMigrator.CURRENT_VERSION, db.schemaVersion());
            db.migrate();
            assertEquals(BusinessSchemaMigrator.CURRENT_VERSION, db.schemaVersion(), "second migrate must be idempotent");
            assertTrue(db.tableNames().contains("supplement_input"));
            db.writer().submitInternal("v2-columns-present", "v2-check", c -> {
                try (var rs = c.createStatement().executeQuery("SELECT plan_synchronized, plan_sync_warning FROM task")) {
                    // Columns exist (0 rows is fine).
                }
                return null;
            });
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> readV1StatementsViaReflection() throws Exception {
        var m = BusinessSchemaMigrator.class.getDeclaredMethod("v1Statements");
        m.setAccessible(true);
        return (List<String>) m.invoke(null);
    }
}
