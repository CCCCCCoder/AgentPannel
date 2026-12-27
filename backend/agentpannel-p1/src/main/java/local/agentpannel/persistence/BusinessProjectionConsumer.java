package local.agentpannel.persistence;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Projects a batch of public events and advances frameworkCursor in the same BEGIN IMMEDIATE
 * transaction. On failure the transaction rolls back and the cursor stays at the last committed value.
 */
public final class BusinessProjectionConsumer {
    public static final String DEFAULT_PROJECTION = "public-events";

    public record PublicProjectionEvent(
            String sourceEventId,
            String taskId,
            String runId,
            String stepId,
            String type,
            long occurredAt,
            Long durationMs,
            String usage,
            String summary,
            long frameworkCursor) {}

    private final BusinessDatabase database;
    private final String projectionName;
    private volatile long retryCount;

    public BusinessProjectionConsumer(BusinessDatabase database, String projectionName) {
        this.database = database;
        this.projectionName = projectionName == null ? DEFAULT_PROJECTION : projectionName;
    }

    public long committedCursor() {
        return database.readExecutor()
                .query(
                        c -> {
                            try (PreparedStatement ps =
                                    c.prepareStatement(
                                            "SELECT framework_cursor FROM projection_checkpoint WHERE projection_name=?")) {
                                ps.setString(1, projectionName);
                                try (ResultSet rs = ps.executeQuery()) {
                                    return rs.next() ? rs.getLong(1) : 0L;
                                }
                            } catch (SQLException error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    public int applyBatch(List<PublicProjectionEvent> events) {
        List<PublicProjectionEvent> sorted =
                events.stream().sorted(java.util.Comparator.comparingLong(PublicProjectionEvent::frameworkCursor)).toList();
        long lastCommitted = committedCursor();
        long expected = lastCommitted + 1;
        for (PublicProjectionEvent event : sorted) {
            if (event.frameworkCursor() <= lastCommitted) {
                continue;
            }
            if (event.frameworkCursor() != expected) {
                throw new IllegalStateException(
                        "projection gap: expected cursor " + expected + " but got " + event.frameworkCursor());
            }
            expected++;
        }
        try {
            Integer inserted =
                    database.writer()
                            .submitInternal(
                                    "projection-batch",
                                    projectionName + "@" + expected,
                                    c -> applyOnWriter(c, sorted));
            metricsRecord();
            return inserted;
        } catch (RuntimeException error) {
            retryCount++;
            metricsRecord();
            throw error;
        }
    }

    private Integer applyOnWriter(Connection c, List<PublicProjectionEvent> sorted) throws Exception {
        int inserted = 0;
        long maxCursor = committedCursorOn(c);
        for (PublicProjectionEvent event : sorted) {
            if (event.frameworkCursor() <= maxCursor) {
                continue;
            }
            int changed = insertEvent(c, event);
            inserted += changed;
            maxCursor = event.frameworkCursor();
        }
        try (PreparedStatement ps =
                c.prepareStatement(
                        "INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) "
                                + "VALUES (?,?,?) ON CONFLICT(projection_name) DO UPDATE SET "
                                + "framework_cursor=excluded.framework_cursor, updated_at=excluded.updated_at")) {
            ps.setString(1, projectionName);
            ps.setLong(2, maxCursor);
            ps.setLong(3, System.currentTimeMillis());
            ps.executeUpdate();
        }
        return inserted;
    }

    private static int insertEvent(Connection c, PublicProjectionEvent event) throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "INSERT INTO execution_record(task_id, source_event_id, run_id, step_id, type, occurred_at, "
                                + "duration_ms, usage, summary, framework_cursor, created_at) "
                                + "VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(task_id, source_event_id) DO NOTHING")) {
            ps.setString(1, event.taskId());
            ps.setString(2, event.sourceEventId());
            ps.setString(3, event.runId());
            ps.setString(4, event.stepId());
            ps.setString(5, event.type());
            ps.setLong(6, event.occurredAt());
            if (event.durationMs() != null) {
                ps.setLong(7, event.durationMs());
            } else {
                ps.setObject(7, null);
            }
            ps.setString(8, event.usage());
            ps.setString(9, event.summary());
            ps.setLong(10, event.frameworkCursor());
            ps.setLong(11, System.currentTimeMillis());
            return ps.executeUpdate();
        }
    }

    private long committedCursorOn(Connection c) throws SQLException {
        try (PreparedStatement ps =
                c.prepareStatement(
                        "SELECT framework_cursor FROM projection_checkpoint WHERE projection_name=?")) {
            ps.setString(1, projectionName);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private void metricsRecord() {
        database.metrics().recordProjection(0L, retryCount, System.currentTimeMillis());
    }

    public long retryCount() {
        return retryCount;
    }

    public List<String> recordedEventIds() {
        return database.readExecutor()
                .query(
                        c -> {
                            List<String> ids = new ArrayList<>();
                            try (PreparedStatement ps =
                                            c.prepareStatement("SELECT source_event_id FROM execution_record ORDER BY rowid");
                                    ResultSet rs = ps.executeQuery()) {
                                while (rs.next()) {
                                    ids.add(rs.getString(1));
                                }
                            } catch (SQLException error) {
                                throw new IllegalStateException(error);
                            }
                            return ids;
                        });
    }
}