package local.agentpannel.persistence;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteConnection;

/**
 * Owns business.db connection factory and the single dedicated write connection. Framework
 * LocalBackend lives separately under {@code <workspace>/durable/}.
 */
public final class BusinessDatabase implements AutoCloseable {
    public static final String DB_RELATIVE_PATH = "app/business.db";
    public static final int DEFAULT_BUSY_TIMEOUT_MS = 5000;

    private final Path workspace;
    private final Path databasePath;
    private final long slowTransactionThresholdMs;
    private final int busyTimeoutMs;
    private final BusinessWriter writer;
    private volatile BusinessReadExecutor readExecutor;
    private final AtomicBoolean closed = new AtomicBoolean();

    private BusinessDatabase(
            Path workspace,
            long slowTransactionThresholdMs,
            int queueCapacity,
            int reservedInternalQuota,
            int readPoolSize,
            int busyTimeoutMs) {
        this.workspace = workspace.toAbsolutePath().normalize();
        this.databasePath = this.workspace.resolve(DB_RELATIVE_PATH);
        this.slowTransactionThresholdMs = slowTransactionThresholdMs;
        this.busyTimeoutMs = busyTimeoutMs;
        this.writer = BusinessWriter.create(this, queueCapacity, reservedInternalQuota);
        this.readExecutor = new BusinessReadExecutor(this, readPoolSize);
    }

    public static BusinessDatabase open(Path workspace) {
        return open(workspace, 100L, 256, 64, 4, DEFAULT_BUSY_TIMEOUT_MS);
    }

    public static BusinessDatabase open(
            Path workspace,
            long slowTransactionThresholdMs,
            int queueCapacity,
            int reservedInternalQuota,
            int readPoolSize) {
        return open(workspace, slowTransactionThresholdMs, queueCapacity, reservedInternalQuota, readPoolSize, DEFAULT_BUSY_TIMEOUT_MS);
    }

    public static BusinessDatabase open(
            Path workspace,
            long slowTransactionThresholdMs,
            int queueCapacity,
            int reservedInternalQuota,
            int readPoolSize,
            int busyTimeoutMs) {
        return new BusinessDatabase(
                workspace,
                slowTransactionThresholdMs,
                queueCapacity,
                reservedInternalQuota,
                readPoolSize,
                busyTimeoutMs);
    }

    public Path workspace() {
        return workspace;
    }

    public Path databasePath() {
        return databasePath;
    }

    public BusinessWriter writer() {
        return writer;
    }

    public BusinessReadExecutor readExecutor() {
        return readExecutor;
    }

    public PersistenceMetrics metrics() {
        return writer.metrics();
    }

    public long slowTransactionThresholdMs() {
        return slowTransactionThresholdMs;
    }

    /** Opens and initializes one write-capable connection. Caller must close it. */
    public Connection openWriteConnection() {
        RuntimeException lastFailure = null;
        for (int attempt = 0; attempt < 6; attempt++) {
            try {
                return openWriteConnectionOnce();
            } catch (RuntimeException error) {
                lastFailure = error;
                if (!String.valueOf(error.getMessage()).contains("unable to open business SQLite connection")
                        || error.getCause() == null
                        || !String.valueOf(error.getCause().getMessage()).contains("SQLITE_IOERR")) {
                    throw error;
                }
                try {
                    Thread.sleep(40L * (attempt + 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw error;
                }
            }
        }
        throw lastFailure;
    }

    private Connection openWriteConnectionOnce() {
        try {
            java.nio.file.Files.createDirectories(databasePath.getParent());
            Properties props = baseProperties();
            props.setProperty("open_mode", "6"); // SQLITE_OPEN_READWRITE (2) | SQLITE_OPEN_CREATE (4)
            SQLiteConnection connection =
                    (SQLiteConnection)
                            DriverManager.getConnection(
                                    "jdbc:sqlite:" + databasePath.toAbsolutePath(), props);
            applyPragmas(connection, false);
            return connection;
        } catch (Exception error) {
            throw new IllegalStateException("unable to open business SQLite connection", error);
        }
    }

    public Connection openReadOnlyConnection() {
        try {
            Properties props = baseProperties();
            props.setProperty("open_mode", "1"); // SQLITE_OPEN_READONLY
            SQLiteConnection connection =
                    (SQLiteConnection)
                            DriverManager.getConnection(
                                    "jdbc:sqlite:" + databasePath.toAbsolutePath(), props);
            applyPragmas(connection, true);
            try (Statement statement = connection.createStatement()) {
                statement.execute("PRAGMA query_only=ON");
            }
            return connection;
        } catch (Exception error) {
            throw new IllegalStateException("unable to open read-only business SQLite connection", error);
        }
    }

    private Properties baseProperties() {
        SQLiteConfig config = new SQLiteConfig();
        config.setBusyTimeout(busyTimeoutMs);
        return config.toProperties();
    }

    private void applyPragmas(Connection connection, boolean readOnly) throws SQLException {
        if (!readOnly) {
            ensureWalMode(connection);
        }
        try (Statement statement = connection.createStatement()) {
            statement.execute("PRAGMA synchronous=FULL");
            statement.execute("PRAGMA foreign_keys=ON");
            statement.execute("PRAGMA busy_timeout=" + busyTimeoutMs);
            statement.execute("PRAGMA wal_autocheckpoint=1000");
            if (readOnly) {
                statement.execute("PRAGMA query_only=ON");
            }
        }
        Map<String, String> verified = readPragmas(connection);
        if (!"wal".equalsIgnoreCase(verified.get("journal_mode"))
                || !"2".equals(verified.get("synchronous"))
                || !"1".equals(verified.get("foreign_keys"))
                || verified.get("busy_timeout") == null
                || Integer.parseInt(verified.get("busy_timeout")) <= 0
                || !"1000".equals(verified.get("wal_autocheckpoint"))) {
            throw new IllegalStateException("business SQLite PRAGMA verification failed: " + verified);
        }
        if (readOnly && !"1".equals(verified.get("query_only"))) {
            throw new IllegalStateException("read-only SQLite connection lacks query_only=ON: " + verified);
        }
    }

    private static void ensureWalMode(Connection connection) throws SQLException {
        SQLException lastFailure = null;
        for (int attempt = 0; attempt < 6; attempt++) {
            try (Statement statement = connection.createStatement()) {
                String mode;
                try (var rs = statement.executeQuery("PRAGMA journal_mode")) {
                    mode = rs.next() ? rs.getString(1) : "";
                }
                if (!"wal".equalsIgnoreCase(mode)) {
                    statement.execute("PRAGMA journal_mode=WAL");
                }
                return;
            } catch (SQLException error) {
                lastFailure = error;
                String msg = String.valueOf(error.getMessage());
                if (!msg.contains("IOERR_TRUNCATE") && !msg.contains("SQLITE_IOERR") && !msg.contains("SQLITE_BUSY")) {
                    throw error;
                }
                try {
                    Thread.sleep(40L * (attempt + 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw error;
                }
            }
        }
        throw lastFailure;
    }

    public static Map<String, String> readPragmas(Connection connection) throws SQLException {
        Map<String, String> values = new LinkedHashMap<>();
        for (String pragma :
                List.of(
                        "journal_mode",
                        "synchronous",
                        "foreign_keys",
                        "busy_timeout",
                        "wal_autocheckpoint",
                        "query_only")) {
            try (Statement statement = connection.createStatement();
                    var rs = statement.executeQuery("PRAGMA " + pragma)) {
                if (rs.next()) {
                    values.put(pragma, rs.getString(1));
                }
            }
        }
        return values;
    }

    /** Migration on the writer connection inside explicit BEGIN IMMEDIATE transactions. */
    public void migrate() {
        ensureOpen();
        BusinessSchemaMigrator migrator = new BusinessSchemaMigrator();
        writer.submitInternal("schema-migrate", connection -> {
            migrator.migrate(connection);
            return null;
        });
    }

    public int schemaVersion() {
        return readExecutor.query(
                connection -> {
                    BusinessSchemaMigrator migrator = new BusinessSchemaMigrator();
                    try {
                        return migrator.currentVersion(connection);
                    } catch (SQLException error) {
                        throw new IllegalStateException(error);
                    }
                });
    }

    public static <T> T runImmediate(
            Connection connection,
            String transactionName,
            long slowThresholdMs,
            PersistenceMetrics metrics,
            TransactionWork<T> work) {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.NESTED_WRITE_TRANSACTION);
        long started = System.nanoTime();
        boolean began = false;
        boolean committed = false;
        try {
            executeControl(connection, "BEGIN IMMEDIATE");
            began = true;
            AfterCommitRegistry.clear();
            TransactionGuard.enter(transactionName);
            T result = work.run(connection);
            TransactionGuard.exit();
            executeControl(connection, "COMMIT");
            committed = true;
            AfterCommitRegistry.runAfterCommit();
            long durationMs = (System.nanoTime() - started) / 1_000_000L;
            if (metrics != null) {
                metrics.recordTimings(0, durationMs, durationMs, durationMs > slowThresholdMs);
            }
            return result;
        } catch (Throwable error) {
            TransactionGuard.exit();
            AfterCommitRegistry.clear();
            if (began && !committed) {
                try {
                    executeControl(connection, "ROLLBACK");
                } catch (Throwable rollbackError) {
                    error.addSuppressed(rollbackError);
                }
            }
            if (error instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IllegalStateException("write transaction failed: " + transactionName, error);
        }
    }

    static void executeControl(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    public void checkpointTruncate() {
        ensureOpen();
        writer.submitInternal(
                "wal-checkpoint",
                connection -> {
                    long started = System.nanoTime();
                    boolean ok = false;
                    try (Statement statement = connection.createStatement();
                            var rs = statement.executeQuery("PRAGMA wal_checkpoint(PASSIVE)")) {
                        ok = rs.next() && rs.getInt(1) == 0;
                    } finally {
                        writer.metrics()
                                .recordCheckpoint(
                                        (System.nanoTime() - started) / 1_000_000L, ok);
                    }
                    return null;
                });
    }

    public List<String> tableNames() {
        return readExecutor.query(
                connection -> {
                    List<String> tables = new ArrayList<>();
                    try (var statement = connection.createStatement();
                            var rs =
                                    statement.executeQuery(
                                            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")) {
                        while (rs.next()) {
                            tables.add(rs.getString(1));
                        }
                    } catch (SQLException error) {
                        throw new IllegalStateException(error);
                    }
                    return tables;
                });
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("BusinessDatabase is closed");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        readExecutor.close();
        writer.close();
    }

    @FunctionalInterface
    public interface TransactionWork<T> {
        T run(Connection connection) throws Exception;
    }
}
