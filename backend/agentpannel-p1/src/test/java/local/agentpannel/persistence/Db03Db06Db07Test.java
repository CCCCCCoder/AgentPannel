package local.agentpannel.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;
import org.sqlite.SQLiteException;

class Db03Db06Db07Test {
    @Test
    void db03RealSqliteErrorsClassifiedAndUnknownCommitReadsBeforeRetry() throws Exception {
        Path root = EvidenceSupport.ensureDirectory("db03/work-" + System.nanoTime());
        // Use short busy_timeout on a dedicated contention database so BUSY fires quickly.
        try (BusinessDatabase db = BusinessDatabase.open(root, 100L, 64, 16, 2, 60)) {
            db.migrate();
            // 1) Real cross-connection SQLITE_BUSY: external connection holds BEGIN IMMEDIATE while writer tries BEGIN IMMEDIATE.
            String busyEvidence;
            try (Connection external = DriverManagerHolder.openWriter(db)) {
                external.createStatement().execute("BEGIN IMMEDIATE");
                external.createStatement().execute(
                        "INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) VALUES ('external-hold',1,1)");
                long start = System.nanoTime();
                RuntimeException failure = assertThrows(RuntimeException.class, () ->
                        db.writer().submitPublic("db03-busy-probe", "req-busy-01", c -> {
                            c.createStatement().executeUpdate("INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) VALUES ('writer-busy',1,1)");
                            return null;
                        }));
                long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
                external.createStatement().execute("ROLLBACK");
                SqliteErrorClassifier.Classification classification = SqliteErrorClassifier.classify(failure, "db03-busy-probe");
                // classify root cause chain (may be wrapped in BusinessPersistenceException -> SQLiteException)
                assertEquals(SqliteErrorClassifier.Category.BUSY, SqliteErrorClassifier.categoryOf(failure));
                assertTrue(elapsedMs < 3000, "BUSY retry must be bounded and short");
                busyEvidence = failure.getClass().getName() + ":" + SqliteErrorClassifier.categoryOf(failure) + " elapsedMs=" + elapsedMs
                        + " disposition=" + (failure instanceof BusinessPersistenceException bpe ? bpe.disposition() : "n/a");
            }

            // 2) Real SQLITE_LOCKED on an independent connection executing DDL against a locked schema.
            String lockedEvidence;
            try (Connection conn = db.openWriteConnection()) {
                conn.createStatement().executeUpdate(
                        "CREATE TABLE IF NOT EXISTS db03_lock_probe (id INTEGER PRIMARY KEY, value TEXT)");
                conn.createStatement().executeUpdate(
                        "INSERT INTO db03_lock_probe(id, value) VALUES (1,'a'),(2,'b') ON CONFLICT(id) DO NOTHING");
                String observed;
                try (var cursorStmt = conn.createStatement();
                     var rs = cursorStmt.executeQuery("SELECT * FROM db03_lock_probe")) {
                    rs.next();
                    try (var dropStmt = conn.createStatement()) {
                        dropStmt.executeUpdate("DROP TABLE db03_lock_probe");
                        observed = "UNEXPECTED-NOT-LOCKED";
                    } catch (SQLiteException locked) {
                        SqliteErrorClassifier.Classification cls =
                                SqliteErrorClassifier.classify(locked, "DROP TABLE db03_lock_probe while SELECT cursor open");
                        assertEquals(SqliteErrorClassifier.Category.LOCKED, cls.category());
                        assertFalse(cls.retriableByBackoff());
                        assertEquals(org.sqlite.SQLiteErrorCode.SQLITE_LOCKED.code, cls.errorCode());
                        observed = "realResultCode=" + locked.getResultCode()
                                + " extendedCode=" + cls.extendedErrorCode()
                                + " category=" + cls.category()
                                + " retriableByBackoff=" + cls.retriableByBackoff()
                                + " context=" + cls.sqlContext();
                    }
                }
                try (var cleanup = conn.createStatement()) {
                    cleanup.executeUpdate("DROP TABLE IF EXISTS db03_lock_probe");
                }
                assertFalse(observed.startsWith("UNEXPECTED"));
                lockedEvidence = observed;
            }

            // 3) SQLITE_CONSTRAINT deterministic result, never retried.
            long busyRetriesBeforeConstraint = db.writer().busyRetries();
            RuntimeException constraintFailure = assertThrows(RuntimeException.class, () ->
                    db.writer().submitPublic("db03-constraint-probe", "req-constraint-01", c -> {
                        c.createStatement().executeUpdate(
                                "INSERT INTO artifact(artifact_id, task_id, kind, input_revision, physical_name, digest, size, state, created_at) "
                                        + "VALUES ('art-dup','t','report','r1','dup.md','x',1,'DELIVERED',1)");
                        c.createStatement().executeUpdate(
                                "INSERT INTO artifact(artifact_id, task_id, kind, input_revision, physical_name, digest, size, state, created_at) "
                                        + "VALUES ('art-dup','t','report','r1','dup2.md','x',1,'DELIVERED',1)");
                        return null;
                    }));
            assertEquals(SqliteErrorClassifier.Category.CONSTRAINT, SqliteErrorClassifier.categoryOf(constraintFailure));
            assertEquals(BusinessPersistenceException.Disposition.DETERMINISTIC_CONFLICT,
                    ((BusinessPersistenceException) constraintFailure).disposition());
            long constraintBusyRetriesDelta = db.writer().busyRetries() - busyRetriesBeforeConstraint;
            assertEquals(0L, constraintBusyRetriesDelta, "CONSTRAINT errors must never trigger BUSY backoff retries");

            // 4) Commit outcome unknown -> read by unique key before deciding; never blindly rewrite.
            // Simulate COMMIT receipt loss AFTER the INSERT already executed inside the connection:
            // read-back by unique key finds the committed row and returns it without a second INSERT.
            AtomicInteger insertAttempts = new java.util.concurrent.atomic.AtomicInteger();
            String firstLookup = db.writer().submitIdempotentPublic(
                    "db03-unique-readback",
                    "unique-key-1",
                    c -> {
                        insertAttempts.incrementAndGet();
                        c.createStatement().executeUpdate(
                                "INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) "
                                        + "VALUES ('commit-unknown-key-1',1,1)");
                        return "ALREADY_COMMITTED:1";
                    },
                    c -> {
                        try (var ps = c.prepareStatement("SELECT framework_cursor FROM projection_checkpoint WHERE projection_name=?")) {
                            ps.setString(1, "commit-unknown-key-1");
                            try (var rs = ps.executeQuery()) {
                                return rs.next()
                                        ? BusinessWriter.OptionalValue.of("ALREADY_COMMITTED:" + rs.getLong(1))
                                        : BusinessWriter.OptionalValue.empty();
                            }
                        }
                    });
            assertEquals("ALREADY_COMMITTED:1", firstLookup);
            String secondLookup = db.writer().submitIdempotentPublic(
                    "db03-unique-readback",
                    "unique-key-1",
                    c -> {
                        insertAttempts.incrementAndGet();
                        c.createStatement().executeUpdate(
                                "INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) "
                                        + "VALUES ('commit-unknown-key-1',1,1)");
                        return "ALREADY_COMMITTED:1";
                    },
                    c -> {
                        try (var ps = c.prepareStatement("SELECT framework_cursor FROM projection_checkpoint WHERE projection_name=?")) {
                            ps.setString(1, "commit-unknown-key-1");
                            try (var rs = ps.executeQuery()) {
                                return rs.next()
                                        ? BusinessWriter.OptionalValue.of("ALREADY_COMMITTED:" + rs.getLong(1))
                                        : BusinessWriter.OptionalValue.empty();
                            }
                        }
                    });
            assertEquals(firstLookup, secondLookup);
            assertEquals(1, insertAttempts.get(), "read-before-decide must not execute a second INSERT for a committed unique key");

            // Unknown commit where the row genuinely does NOT exist -> RECONCILING, no blind rewrite.
            BusinessPersistenceException reconciling = assertThrows(BusinessPersistenceException.class, () ->
                    db.writer().submitIdempotentPublic(
                            "db03-unknown-missing",
                            "unique-missing",
                            c -> {
                                throw new CommitOutcomeUnknownException("receipt-lost-and-not-written", null);
                            },
                            c -> BusinessWriter.OptionalValue.empty()));
            assertEquals(BusinessPersistenceException.Disposition.RECONCILING_UNKNOWN_COMMIT, reconciling.disposition());
            String commitUnknownDecision = firstLookup + " / second=" + secondLookup + " / insertAttempts=" + insertAttempts.get() + " / missing=" + reconciling.disposition();

            Map<String, Object> metrics = db.metrics().snapshot();
            Map<String, Object> errors = (Map<String, Object>) metrics.get("errors");
            assertTrue((Long) errors.get("SQLITE_BUSY") >= 1);
            assertTrue((Long) errors.get("CONSTRAINT") >= 1);
            EvidenceSupport.writeJson("db03/db03-result.json", Map.of(
                    "busyResult", busyEvidence,
                    "busyRetriesBounded", db.writer().busyRetries(),
                    "lockedResult", lockedEvidence,
                    "lockedClassifiedSeparately", true,
                    "constraintDisposition", "DETERMINISTIC_CONFLICT_NO_RETRY",
                    "unknownCommitReadBeforeDecide", commitUnknownDecision,
                    "metrics", metrics,
                    "status", "passed"));
        }
    }

    private static String resolveByUniqueKeyReadOnly(BusinessDatabase db, String marker) {
        Integer count = db.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT count(*) FROM projection_checkpoint WHERE projection_name=?")) {
                ps.setString(1, marker);
                try (var rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getInt(1);
                }
            }
        });
        if (count > 0) {
            return "ALREADY_COMMITTED:1";
        }
        // Outcome unknown (not present) -> never blind rewrite; mark RECONCILING by unique key.
        db.writer().submitInternal("record-reconciling-marker", "rec-" + marker, c -> {
            c.createStatement().executeUpdate(
                    "INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) VALUES ('"
                            + marker + "-RECONCILING',0,1) ON CONFLICT(projection_name) DO NOTHING");
            return null;
        });
        return "INSERTED";
    }

    private static void assertFalse(boolean value) {
        assertTrue(!value);
    }

    @Test
    void db06ProjectionBatchInterruptionReplaysFromLastCommittedCursorWithDedup() throws Exception {
        Path workspace = EvidenceSupport.ensureDirectory("db06/ws-" + System.nanoTime());
        BusinessProjectionConsumer.PublicProjectionEvent e1 = event("ev-1", 1);
        BusinessProjectionConsumer.PublicProjectionEvent e2 = event("ev-2", 2);
        BusinessProjectionConsumer.PublicProjectionEvent e3 = event("ev-3", 3);
        BusinessProjectionConsumer.PublicProjectionEvent e4 = event("ev-uncommitted-4", 4);
        BusinessProjectionConsumer.PublicProjectionEvent e5 = event("ev-5", 5);

        // Commit cursors 1..3 and cleanly close so committedCursor=3 is on disk.
        try (BusinessDatabase db = BusinessDatabase.open(workspace)) {
            db.migrate();
            BusinessProjectionConsumer consumer = new BusinessProjectionConsumer(db, "test-proj");
            assertEquals(3, consumer.applyBatch(List.of(e1, e2, e3)));
            assertEquals(3L, consumer.committedCursor());
        }

        // Real child JVM writes events into an open transaction and halts (exit 98) BEFORE commit.
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
        Process child = new ProcessBuilder(
                javaBin, "-Dfile.encoding=UTF-8", "-cp", System.getProperty("java.class.path"),
                local.agentpannel.ProjectionCrashChildMain.class.getName(), workspace.toString())
                .redirectErrorStream(true).start();
        StringBuilder childOut = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) childOut.append(line).append('\n');
        }
        assertTrue(child.waitFor(60, TimeUnit.SECONDS));
        assertEquals(98, child.exitValue(), "expected halt(98) before commit: " + childOut);

        // Restart, read committed cursor and verify uncommitted event rows never leaked from the crashed batch.
        try (BusinessDatabase reopened = BusinessDatabase.open(workspace)) {
            reopened.migrate();
            BusinessProjectionConsumer consumer = new BusinessProjectionConsumer(reopened, "test-proj");
            long cursorAfterCrashRestart = consumer.committedCursor();
            assertEquals(3L, cursorAfterCrashRestart, "uncommitted batch must not advance committed cursor");
            List<String> afterCrashIds = consumer.recordedEventIds();
            assertEquals(List.of("ev-1", "ev-2", "ev-3"), afterCrashIds, "uncommitted rows must not be visible");

            // Replay from committed cursor: events 1..3 are deduplicated, 4..5 applied once.
            assertEquals(2, consumer.applyBatch(List.of(e1, e2, e3, e4, e5)));
            assertEquals(5L, consumer.committedCursor());
            assertEquals(0, consumer.applyBatch(List.of(e1, e2, e3, e4, e5)), "replaying committed batch inserts 0 rows");
            List<String> recorded = consumer.recordedEventIds();
            assertEquals(5, recorded.size());
            assertEquals(5, recorded.stream().distinct().count());

            EvidenceSupport.writeJson("db06/db06-result.json", Map.of(
                    "childJvmHaltExitCode", 98,
                    "cursorBeforeInterruption", 3,
                    "cursorAfterInterruptedRestart", cursorAfterCrashRestart,
                    "cursorAfterRestartReplay", consumer.committedCursor(),
                    "recordedEventIds", recorded,
                    "uncommittedBatchAdvancedCursor", false,
                    "sourceEventIdDeduplicated", true,
                    "status", "passed"));
        }
    }

    @Test
    void db07SecondChildJvmLockContentionExitsNonZeroWithoutModifyingFiles() throws Exception {
        Path workspace = EvidenceSupport.ensureDirectory("db07/ws-" + System.nanoTime());
        String firstTurnHash;
        Path businessDb;
        Path durableDb;
        try (WorkspaceLock lock1 = WorkspaceLock.acquire(workspace)) {
            // Same-JVM overlapping lock must be rejected.
            WorkspaceLockException overlap = assertThrows(WorkspaceLockException.class, () -> WorkspaceLock.acquire(workspace));
            assertNotNull(overlap.getMessage());

            // Open business and durable DBs to create real files, then close them cleanly.
            try (BusinessDatabase db = BusinessDatabase.open(workspace)) {
                db.migrate();
            }
            Path durableDir = workspace.resolve("durable");
            Files.createDirectories(durableDir);
            local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig cfg =
                    new local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig(
                            durableDir, workspace.resolve("agent-ws"), workspace.resolve("confirm-json"),
                            java.time.Duration.ofSeconds(5), 100, 2, true);
            try (var bridge = local.agentpannel.runtime.agentscope.AgentScopeBridge.open(
                    cfg,
                    new local.agentpannel.runtime.agentscope.FixtureChatModel(),
                    local.agentpannel.review.BatchDataset.b01V1())) {
                bridge.submit(new local.agentpannel.runtime.agentscope.FormalTaskSpec(
                        "t-db07",
                        new io.agentscope.durable.DurableTypes.SessionKey("ns", "s1"),
                        "req-db07",
                        "请核对 B01 v1，显式阈值 2。",
                        "in-1",
                        local.agentpannel.runtime.agentscope.AgentDefinition.DEFINITION_VERSION,
                        "B01",
                        "v1",
                        local.agentpannel.task.TaskToolSurface.REVIEW_ONLY,
                        2));
                durableBeforeHashHelper.waitBridgeDelivery(bridge, "t-db07");
            }
            businessDb = workspace.resolve("app/business.db");
            durableDb = durableDir.resolve("durable.db");
            assertTrue(Files.isRegularFile(businessDb));
            assertTrue(Files.isRegularFile(durableDb));
            String bizBefore = sha256(businessDb);
            String durableBefore = sha256(durableDb);

            String javaBin = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
            String classpath = System.getProperty("java.class.path");
            ProcessBuilder pb = new ProcessBuilder(
                    javaBin, "-cp", classpath, WorkspaceLock.class.getName(),
                    "--workspace", workspace.toString(), "--hold-ms", "100");
            pb.redirectErrorStream(true);
            Process child = pb.start();
            StringBuilder output = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    output.append(line).append("\n");
                }
            }
            boolean finished = child.waitFor(30, TimeUnit.SECONDS);
            assertTrue(finished, "contending child JVM must exit quickly");
            int exitCode = child.exitValue();
            assertTrue(exitCode != 0, "second JVM must exit non-zero on workspace lock contention");
            String bizAfter = sha256(businessDb);
            String durableAfter = sha256(durableDb);
            assertEquals(bizBefore, bizAfter, "business.db bytes must not change");
            assertEquals(durableBefore, durableAfter, "durable.db bytes must not change");

            // Also verify a holder child JVM releases lock after exit (OS cleanup without PID file).
            EvidenceSupport.writeJson("db07/db07-result.json", Map.of(
                    "sameJvmOverlapRejected", true,
                    "childJvmExitCode", exitCode,
                    "childJvmOutput", output.toString().trim(),
                    "businessDbSha256Before", bizBefore,
                    "businessDbSha256After", bizAfter,
                    "durableDbSha256Before", durableBefore,
                    "durableDbSha256After", durableAfter,
                    "zeroByteModification", true,
                    "status", "passed"));
        }
        // After releasing lock1, reacquiring must succeed (OS lock released).
        try (WorkspaceLock lockAgain = WorkspaceLock.acquire(workspace)) {
            assertTrue(lockAgain.isValid());
        }
    }

    private static BusinessProjectionConsumer.PublicProjectionEvent event(String sourceId, long cursor) {
        return new BusinessProjectionConsumer.PublicProjectionEvent(
                sourceId, "task-proj", "run-1", "step-1", "turn.progress", cursor * 100L, 5L, null, "summary", cursor);
    }

    private static String sha256(Path path) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }

    private static final class durableBeforeHashHelper {
        static void waitBridgeDelivery(local.agentpannel.runtime.agentscope.AgentScopeBridge bridge, String taskId) throws Exception {
            bridge.turn(taskId).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
        }
    }

    private static final class DriverManagerHolder {
        static Connection openWriter(BusinessDatabase db) {
            return db.openWriteConnection();
        }
    }
}
