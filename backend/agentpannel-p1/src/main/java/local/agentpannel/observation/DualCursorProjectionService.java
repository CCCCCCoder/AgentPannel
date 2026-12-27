package local.agentpannel.observation;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.domain.ExecutionState;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.domain.TaskDisplayStatusResolver;
import local.agentpannel.domain.TaskSnapshotView;
import local.agentpannel.persistence.AfterCommitRegistry;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.CommandRecord;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.TransactionGuard;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.DiagnosticSanitizer;
import local.agentpannel.task.TaskNotFoundException;

/**
 * Atomic dual-cursor projection (frameworkCursor + clientCursor) and gap-free client catch-up.
 * Framework reads happen strictly outside SQLite write transactions.
 */
public final class DualCursorProjectionService {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String PAGE_CURSOR_PREFIX = "ap1page.";
    private static final int DEFAULT_PAGE_SIZE = 200;

    public record EventBatch(
            List<ClientEventRecord> events,
            String clientCursor,
            boolean resyncRequired,
            TaskFullSnapshot snapshot) {}

    public record SyncResult(
            int frameworkEventsRead,
            int clientEventsAppended,
            String frameworkCursor,
            String clientCursor) {}

    public record CatchUpSubscription(
            boolean resyncRequired, TaskFullSnapshot resyncSnapshot, AutoCloseable closeHandle)
            implements AutoCloseable {
        @Override
        public void close() {
            try {
                closeHandle.close();
            } catch (Exception error) {
                throw new IllegalStateException("failed closing catch-up subscription", error);
            }
        }
    }

    private final BusinessDatabase database;
    private final AgentScopeBridge bridge;
    private final ClientEventBroadcaster broadcaster;
    private final TaskCommandRepository repository = new TaskCommandRepository();
    private final String configuredSecret;
    private final int pageSize;

    public DualCursorProjectionService(BusinessDatabase database, AgentScopeBridge bridge) {
        this(database, bridge, new ClientEventBroadcaster(), System.getenv("APP_MODEL_API_KEY"));
    }

    public DualCursorProjectionService(
            BusinessDatabase database, AgentScopeBridge bridge, ClientEventBroadcaster broadcaster) {
        this(database, bridge, broadcaster, System.getenv("APP_MODEL_API_KEY"));
    }

    public DualCursorProjectionService(
            BusinessDatabase database,
            AgentScopeBridge bridge,
            ClientEventBroadcaster broadcaster,
            String configuredSecret) {
        this(database, bridge, broadcaster, configuredSecret, DEFAULT_PAGE_SIZE);
    }

    public DualCursorProjectionService(
            BusinessDatabase database,
            AgentScopeBridge bridge,
            ClientEventBroadcaster broadcaster,
            String configuredSecret,
            int pageSize) {
        this.database = java.util.Objects.requireNonNull(database);
        this.bridge = bridge;
        this.broadcaster = broadcaster == null ? new ClientEventBroadcaster() : broadcaster;
        this.configuredSecret = configuredSecret;
        this.pageSize = pageSize > 0 ? pageSize : DEFAULT_PAGE_SIZE;
    }

    public ClientEventBroadcaster broadcaster() {
        return broadcaster;
    }

    public List<ClientEventRecord> projectFrameworkBatch(
            String taskId,
            String ownerId,
            List<FrameworkEventEnvelope> events,
            String nextFrameworkCursor) {
        List<FrameworkEventEnvelope> safeEvents = events == null ? List.of() : events;
        List<PreparedFrameworkEvent> prepared = new ArrayList<>();
        for (FrameworkEventEnvelope event : safeEvents) {
            if (event == null || event.sourceEventId() == null || event.sourceEventId().isBlank()) {
                continue;
            }
            Map<String, Object> cleanPayload = sanitizePayload(event.publicPayload());
            String payloadJson = writeJson(cleanPayload);
            assertNoFrameworkCursor(payloadJson);
            String usageText =
                    event.inputTokens() != null || event.outputTokens() != null
                            ? "{\"inputTokens\":" + event.inputTokens() + ",\"outputTokens\":" + event.outputTokens() + "}"
                            : null;
            String summary = DiagnosticSanitizer.redact(event.summary(), configuredSecret);
            if (summary != null) {
                summary = summary.replaceAll("session-events\\.[A-Za-z0-9._~+/=-]+", "[REDACTED_CURSOR]");
            }
            prepared.add(
                    new PreparedFrameworkEvent(
                            event,
                            payloadJson,
                            usageText,
                            summary,
                            mapClientEventType(event.eventType()),
                            extractLogicalMessageId(cleanPayload),
                            extractMessageVersion(cleanPayload)));
        }
        List<ClientEventRecord> committed = database.writer().submitInternal(
                "dual-cursor-framework-batch",
                taskId + "-" + System.nanoTime(),
                c -> projectFrameworkBatchInTx(c, taskId, ownerId, prepared, nextFrameworkCursor));
        broadcaster.publishAll(committed);
        return committed;
    }

    private List<ClientEventRecord> projectFrameworkBatchInTx(
            Connection c,
            String taskId,
            String ownerId,
            List<PreparedFrameworkEvent> events,
            String nextFrameworkCursor)
            throws SQLException {
        TaskRecord task = repository.findTask(c, taskId).orElse(null);
        if (task == null || !task.ownerId().equals(ownerId)) {
            throw TaskNotFoundException.generic();
        }
        List<ClientEventRecord> insertedEvents = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (PreparedFrameworkEvent item : events) {
            FrameworkEventEnvelope source = item.source();
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "INSERT INTO execution_record(task_id, source_event_id, run_id, step_id, type, occurred_at, "
                                    + "duration_ms, usage, summary, framework_cursor, created_at) "
                                    + "VALUES (?,?,?,?,?,?,?,?,?,0,?) ON CONFLICT(task_id, source_event_id) DO NOTHING")) {
                ps.setString(1, taskId);
                ps.setString(2, source.sourceEventId());
                ps.setString(3, source.runId());
                ps.setString(4, source.stepId());
                ps.setString(5, source.eventType());
                ps.setLong(6, source.occurredAt());
                ps.setObject(7, source.durationMs());
                ps.setString(8, item.usageText());
                ps.setString(9, item.summary());
                ps.setLong(10, now);
                ps.executeUpdate();
            }

            if (source.modelCallId() != null && !source.modelCallId().isBlank()) {
                try (PreparedStatement ps =
                        c.prepareStatement(
                                "INSERT OR IGNORE INTO model_usage_record(task_id, model_call_id, run_id, model_name, "
                                        + "input_tokens, output_tokens, usage_known, details_json, occurred_at) "
                                        + "VALUES (?,?,?,?,?,?,?,?,?)")) {
                    ps.setString(1, taskId);
                    ps.setString(2, source.modelCallId());
                    ps.setString(3, source.runId());
                    ps.setString(4, source.modelName());
                    ps.setObject(5, source.inputTokens());
                    ps.setObject(6, source.outputTokens());
                    ps.setInt(7, source.usageKnown() ? 1 : 0);
                    ps.setString(8, source.detailsJson());
                    ps.setLong(9, source.occurredAt());
                    ps.executeUpdate();
                }
                if (source.usageKnown()) {
                    try (PreparedStatement ps =
                            c.prepareStatement(
                                    "UPDATE model_usage_record SET input_tokens=COALESCE(?, input_tokens), "
                                            + "output_tokens=COALESCE(?, output_tokens), usage_known=1, "
                                            + "model_name=COALESCE(?, model_name), details_json=COALESCE(?, details_json) "
                                            + "WHERE task_id=? AND model_call_id=? AND usage_known=0")) {
                        ps.setObject(1, source.inputTokens());
                        ps.setObject(2, source.outputTokens());
                        ps.setString(3, source.modelName());
                        ps.setString(4, source.detailsJson());
                        ps.setString(5, taskId);
                        ps.setString(6, source.modelCallId());
                        ps.executeUpdate();
                    }
                }
            }

            ClientEventRecord appended =
                    insertClientEventInTx(
                            c,
                            ownerId,
                            taskId,
                            source.sourceEventId(),
                            item.clientEventType(),
                            item.logicalMessageId(),
                            item.messageVersion(),
                            item.payloadJson(),
                            source.occurredAt());
            if (appended != null) {
                insertedEvents.add(appended);
            }
        }

        long maxSeq = committedHighWatermark(c, taskId);
        String latestClientCursor = OpaqueClientCursor.encode(ownerId, taskId, maxSeq);
        try (PreparedStatement ps =
                c.prepareStatement(
                        "UPDATE task SET framework_cursor=COALESCE(?, framework_cursor), "
                                + "client_cursor=?, updated_at=? WHERE task_id=?")) {
            if (nextFrameworkCursor != null && !nextFrameworkCursor.isBlank()) {
                ps.setString(1, nextFrameworkCursor);
            } else {
                ps.setNull(1, java.sql.Types.VARCHAR);
            }
            ps.setString(2, latestClientCursor);
            ps.setLong(3, now);
            ps.setString(4, taskId);
            ps.executeUpdate();
        }
        database.metrics().recordProjection(0L, 0L, now);
        return insertedEvents;
    }

    public ClientEventRecord appendPlatformEventInTx(
            Connection c,
            String ownerId,
            String taskId,
            String eventType,
            String logicalMessageId,
            Integer messageVersion,
            Map<String, Object> sanitizedPayload)
            throws SQLException {
        TaskRecord task = repository.findTask(c, taskId).orElse(null);
        if (task == null || !task.ownerId().equals(ownerId)) {
            throw TaskNotFoundException.generic();
        }
        Map<String, Object> clean = sanitizePayload(sanitizedPayload);
        String payloadJson = writeJson(clean);
        assertNoFrameworkCursor(payloadJson);
        ClientEventRecord record = insertClientEventInTx(
                c, task.ownerId(), taskId, null, eventType,
                logicalMessageId, messageVersion, payloadJson, System.currentTimeMillis());
        if (record != null) {
            try (PreparedStatement ps =
                    c.prepareStatement("UPDATE task SET client_cursor=?, updated_at=? WHERE task_id=?")) {
                ps.setString(1, record.clientCursor());
                ps.setLong(2, System.currentTimeMillis());
                ps.setString(3, taskId);
                ps.executeUpdate();
            }
            AfterCommitRegistry.register(() -> broadcaster.publish(record));
        }
        return record;
    }

    public ClientEventRecord appendPlatformEvent(
            String ownerId,
            String taskId,
            String eventType,
            String logicalMessageId,
            Integer messageVersion,
            Map<String, Object> sanitizedPayload) {
        return database.writer().submitInternal(
                "platform-client-event",
                taskId + "-" + UUID.randomUUID(),
                c -> appendPlatformEventInTx(
                        c, ownerId, taskId, eventType, logicalMessageId, messageVersion, sanitizedPayload));
    }

    private ClientEventRecord insertClientEventInTx(
            Connection c,
            String ownerId,
            String taskId,
            String sourceEventId,
            String eventType,
            String logicalMessageId,
            Integer messageVersion,
            String payloadJson,
            long occurredAt)
            throws SQLException {
        if (sourceEventId != null) {
            try (PreparedStatement ps =
                    c.prepareStatement(
                            "SELECT seq FROM client_event WHERE task_id=? AND source_event_id=?")) {
                ps.setString(1, taskId);
                ps.setString(2, sourceEventId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return null;
                    }
                }
            }
        }
        String eventId = "cev-" + UUID.randomUUID();
        try (PreparedStatement ps =
                c.prepareStatement(
                        "INSERT INTO client_event(event_id, task_id, owner_id, source_event_id, event_type, "
                                + "logical_message_id, message_version, payload_json, occurred_at) "
                                + "VALUES (?,?,?,?,?,?,?,?,?)",
                        Statement.RETURN_GENERATED_KEYS)) {
            ps.setString(1, eventId);
            ps.setString(2, taskId);
            ps.setString(3, ownerId);
            ps.setString(4, sourceEventId);
            ps.setString(5, eventType);
            ps.setString(6, logicalMessageId);
            ps.setObject(7, messageVersion);
            ps.setString(8, payloadJson);
            ps.setLong(9, occurredAt);
            ps.executeUpdate();
            try (ResultSet keys = ps.getGeneratedKeys()) {
                long seq = keys.next() ? keys.getLong(1) : 0L;
                return new ClientEventRecord(
                        seq, eventId, taskId, ownerId, sourceEventId, eventType,
                        logicalMessageId, messageVersion, payloadJson, occurredAt);
            }
        }
    }

    private final java.util.concurrent.ConcurrentMap<String, Object> syncLocks = new java.util.concurrent.ConcurrentHashMap<>();

    public SyncResult syncFrameworkEvents(String taskId) {
        Object lock = syncLocks.computeIfAbsent(taskId, ignored -> new Object());
        synchronized (lock) {
            return syncFrameworkEventsLocked(taskId);
        }
    }

    private SyncResult syncFrameworkEventsLocked(String taskId) {
        TransactionGuard.checkFrameworkEntry();
        TaskRecord task = database.readExecutor()
                .query(c -> repository.findTask(c, taskId).orElse(null));
        if (task == null || bridge == null) {
            throw TaskNotFoundException.generic();
        }
        DurableSession session = bridge.findDurableSession(
                new SessionKey(task.sessionNamespace(), task.sessionId()));
        if (session == null) {
            throw TaskNotFoundException.generic();
        }
        String current = task.frameworkCursor();
        if (current == null || !current.startsWith("session-events.")) {
            current = null;
        }
        int read = 0;
        int appended = 0;
        int pages = 0;
        while (pages++ < 500) {
            EventPage page = session.listEvents(current, pageSize);
            List<PublicEvent> list = page.events() == null ? List.of() : page.events();
            read += list.size();
            if (!list.isEmpty()) {
                List<FrameworkEventEnvelope> envelopes = new ArrayList<>();
                for (PublicEvent ev : list) {
                    envelopes.add(FrameworkEventEnvelope.fromPublicEvent(ev, configuredSecret));
                }
                List<ClientEventRecord> added =
                        projectFrameworkBatch(taskId, task.ownerId(), envelopes, page.cursor());
                appended += added.size();
            } else if (page.cursor() != null) {
                projectFrameworkBatch(taskId, task.ownerId(), List.of(), page.cursor());
            }
            String next = page.cursor();
            if (next == null || next.equals(current) || list.isEmpty()
                    || (page.highWatermark() != null && next.equals(page.highWatermark()))) {
                current = next != null ? next : current;
                break;
            }
            current = next;
        }
        final String finalCurrent = current;
        String latestClientCursor = database.readExecutor().query(c -> {
            try {
                TaskRecord fresh = repository.findTask(c, taskId).orElseThrow();
                long seq = maxSeqOn(c, taskId);
                return OpaqueClientCursor.encode(fresh.ownerId(), taskId, seq);
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
        return new SyncResult(read, appended, finalCurrent, latestClientCursor);
    }

    public TaskFullSnapshot readSnapshot(String ownerId, String taskId) {
        return database.readExecutor().query(c -> {
            try {
                try (Statement statement = c.createStatement()) {
                    statement.execute("BEGIN");
                    try {
                        TaskFullSnapshot snapshot = readSnapshotOn(c, ownerId, taskId);
                        statement.execute("COMMIT");
                        return snapshot;
                    } catch (Throwable error) {
                        try {
                            statement.execute("ROLLBACK");
                        } catch (SQLException suppressed) {
                            error.addSuppressed(suppressed);
                        }
                        throw error;
                    }
                }
            } catch (SQLException error) {
                throw new IllegalStateException("snapshot read failed", error);
            }
        });
    }

    public TaskFullSnapshot readSnapshotOn(Connection c, String ownerId, String taskId)
            throws SQLException {
        TaskRecord task = repository.findTask(c, taskId).orElse(null);
        if (task == null || ownerId == null || !task.ownerId().equals(ownerId)) {
            throw TaskNotFoundException.generic();
        }
        boolean hasForm = hasAnswerableForm(c, taskId, task.turnId());
        boolean fence = "CANCELED".equals(task.cancelStatus())
                || "CANCEL_REQUESTED".equals(task.cancelStatus());
        boolean cancelReconciling = "CANCEL_RECONCILING".equals(task.cancelStatus());
        ExecutionState exec = parseEnum(ExecutionState.class, task.executionState(), ExecutionState.PENDING);
        BlockReason block = parseEnum(BlockReason.class, task.blockReason(), BlockReason.NONE);
        DeliveryState delivery = parseEnum(DeliveryState.class, task.deliveryState(), DeliveryState.NOT_READY);
        if ("CANCELED".equals(task.cancelStatus())) {
            exec = ExecutionState.CANCELED;
        }
        var display = TaskDisplayStatusResolver.resolve(new TaskSnapshotView(
                taskId, exec, block, delivery, hasForm, fence, cancelReconciling, task.definitionVersion()));

        boolean planSync = true;
        String planWarning = null;
        try (PreparedStatement ps = c.prepareStatement("SELECT plan_synchronized, plan_sync_warning FROM task WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    planSync = rs.getInt(1) != 0;
                    planWarning = rs.getString(2);
                }
            }
        }

        Map<String, Object> pendingInteraction = null;
        if (display.status() == TaskDisplayStatus.WAITING_INPUT && task.turnId() != null) {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT interaction_id FROM interaction WHERE task_id=? AND turn_id=? "
                            + "AND state IN ('PENDING','SUBMITTING','ACCEPTED','RECONCILING') ORDER BY updated_at DESC LIMIT 1")) {
                ps.setString(1, taskId);
                ps.setString(2, task.turnId());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        Map<String, Object> form = new LinkedHashMap<>();
                        form.put("id", rs.getString(1));
                        form.put("turnId", task.turnId());
                        form.put("kind", "number");
                        form.put("field", "threshold");
                        form.put("min", 0);
                        form.put("max", 10000);
                        pendingInteraction = form;
                    }
                }
            }
        }

        Integer confirmedThreshold = null;
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT threshold FROM review_input WHERE task_id=? ORDER BY rowid DESC LIMIT 1")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    confirmedThreshold = rs.getInt(1);
                }
            }
        }
        if (confirmedThreshold == null) {
            confirmedThreshold = task.explicitThreshold();
        }

        List<Map<String, Object>> supplements = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT request_id, turn_id, text, state, reason, created_at, updated_at FROM supplement_input "
                        + "WHERE task_id=? ORDER BY created_at, request_id")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("requestId", rs.getString(1));
                    row.put("turnId", rs.getString(2));
                    row.put("text", rs.getString(3));
                    row.put("state", rs.getString(4));
                    row.put("reason", rs.getString(5));
                    row.put("createdAt", rs.getLong(6));
                    row.put("updatedAt", rs.getLong(7));
                    supplements.add(row);
                }
            }
        }

        List<Map<String, Object>> messages = readCommittedMessages(c, taskId);

        List<Map<String, Object>> evidences = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT tool_call_id, input_revision, batch_version, threshold, anomaly_ids, counts, evidence_json, created_at "
                        + "FROM review_evidence WHERE task_id=? ORDER BY created_at, tool_call_id")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String toolCallId = rs.getString(1);
                    String inputRevision = rs.getString(2);
                    Map<String, Object> evidenceJson = readJsonMap(rs.getString(7));
                    String name = evidenceJson.get("name") instanceof String n ? n : null;
                    String content = evidenceJson.get("content") instanceof String text ? text : "";
                    Map<String, Object> parsedContent =
                            local.agentpannel.persistence.SqliteToolEvidenceLedger.parseContent(content);
                    Map<String, Object> row =
                            new LinkedHashMap<>(local.agentpannel.persistence.SqliteToolEvidenceLedger
                                    .summarizeValues(name, toolCallId, inputRevision, parsedContent));
                    if (row.get("batchVersion") == null || "".equals(row.get("batchVersion"))) {
                        row.put("batchVersion", rs.getString(3));
                    }
                    if (!row.containsKey("threshold") && rs.getInt(4) != 0) {
                        row.put("threshold", rs.getInt(4));
                    }
                    row.put("createdAt", rs.getLong(8));
                    evidences.add(row);
                }
            }
        }

        List<Map<String, Object>> artifacts = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT artifact_id, kind, input_revision, digest, size, state, created_at "
                        + "FROM artifact WHERE task_id=? ORDER BY created_at, artifact_id")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("artifactId", rs.getString(1));
                    row.put("kind", rs.getString(2));
                    row.put("inputRevision", rs.getString(3));
                    row.put("digest", rs.getString(4));
                    row.put("size", rs.getLong(5));
                    row.put("state", rs.getString(6));
                    row.put("createdAt", rs.getLong(7));
                    artifacts.add(row);
                }
            }
        }

        UsageSummary usage = readUsageSummary(c, taskId);
        long maxSeq = committedHighWatermark(c, taskId);
        String clientCursor = OpaqueClientCursor.encode(ownerId, taskId, maxSeq);

        return new TaskFullSnapshot(
                taskId, ownerId, task.batchId(), task.dataVersion(), task.definitionVersion(),
                task.inputRevision(), task.revision(), task.turnId(), exec.name(), block.name(),
                delivery.name(), display.status().name(), display.label(), display.allowedActions(),
                clientCursor, pendingInteraction, confirmedThreshold, planSync, planWarning,
                supplements, messages, evidences, usage, artifacts, task.updatedAt());
    }

    public TaskSummaryPage listTasks(String ownerId, int limit, String pageCursor, boolean prioritizeAttention) {
        int pageLimit = limit <= 0 ? 20 : Math.min(limit, 200);
        long lastUpdatedAt = Long.MAX_VALUE;
        String lastTaskId = "";
        long lastRank = 0L;
        if (pageCursor != null && !pageCursor.isBlank()) {
            if (!pageCursor.startsWith(PAGE_CURSOR_PREFIX)) {
                throw new InvalidCursorException("invalid page cursor prefix");
            }
            try {
                String decoded = new String(
                        Base64.getUrlDecoder().decode(pageCursor.substring(PAGE_CURSOR_PREFIX.length())),
                        StandardCharsets.UTF_8);
                String[] parts = decoded.split(":", 3);
                lastRank = Long.parseLong(parts[0]);
                lastUpdatedAt = Long.parseLong(parts[1]);
                lastTaskId = parts.length > 2 ? parts[2] : "";
            } catch (Exception error) {
                throw new InvalidCursorException("invalid page cursor");
            }
        }
        final long updatedBefore = lastUpdatedAt;
        final String tieTaskId = lastTaskId;
        final long rankBefore = lastRank;
        final boolean hasCursor = pageCursor != null && !pageCursor.isBlank();
        final boolean prioritize = prioritizeAttention;

        return database.readExecutor().query(c -> {
            String sql;
            if (!prioritize) {
                sql = "SELECT task_id, updated_at FROM task WHERE owner_id=? AND "
                        + "(updated_at < ? OR (updated_at = ? AND task_id < ?)) "
                        + "ORDER BY updated_at DESC, task_id DESC LIMIT ?";
            } else {
                sql = "SELECT task_id, updated_at FROM ("
                        + "SELECT task_id, updated_at, (CASE WHEN block_reason IN ('UNKNOWN','NATIVE_TOOL_RECONCILIATION','DEFINITION_MISSING') "
                        + "OR (execution_state='WAITING' AND block_reason='USER_INPUT') THEN 0 ELSE 1 END) AS attention_rank "
                        + "FROM task WHERE owner_id=?) WHERE (attention_rank > ? OR (attention_rank = ? AND "
                        + "(updated_at < ? OR (updated_at = ? AND task_id < ?)))) "
                        + "ORDER BY attention_rank ASC, updated_at DESC, task_id DESC LIMIT ?";
            }
            List<String[]> keys = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                int idx = 1;
                ps.setString(idx++, ownerId);
                if (prioritize) {
                    ps.setLong(idx++, hasCursor ? rankBefore : -1L);
                    ps.setLong(idx++, rankBefore);
                }
                ps.setLong(idx++, updatedBefore);
                ps.setLong(idx++, updatedBefore);
                ps.setString(idx++, tieTaskId);
                ps.setInt(idx, pageLimit + 1);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        keys.add(new String[]{rs.getString("task_id"), String.valueOf(rs.getLong("updated_at"))});
                    }
                }
            } catch (SQLException error) {
                throw new IllegalStateException(error);
            }
            boolean hasMore = keys.size() > pageLimit;
            List<String[]> visibleKeys = hasMore ? keys.subList(0, pageLimit) : keys;
            List<TaskFullSnapshot> items = new ArrayList<>();
            String nextCursor = null;
            try {
                for (String[] k : visibleKeys) {
                    items.add(readSnapshotOn(c, ownerId, k[0]));
                }
            } catch (SQLException error) {
                throw new IllegalStateException(error);
            }
            if (hasMore && !items.isEmpty()) {
                TaskFullSnapshot last = items.get(items.size() - 1);
                long rank = !prioritize ? 0L : isAttentionStatus(last.displayStatus()) ? 0L : 1L;
                String raw = rank + ":" + last.updatedAt() + ":" + last.taskId();
                nextCursor = PAGE_CURSOR_PREFIX + Base64.getUrlEncoder().withoutPadding()
                        .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
            }
            return new TaskSummaryPage(List.copyOf(items), nextCursor, hasMore);
        });
    }

    private static boolean isAttentionStatus(String displayStatus) {
        return "WAITING_INPUT".equals(displayStatus)
                || "NEEDS_RECONCILIATION".equals(displayStatus)
                || "DEFINITION_MISSING".equals(displayStatus);
    }

    public EventBatch readEventsAfter(String ownerId, String taskId, String afterCursor, int limit) {
        int pageLimit = limit <= 0 ? Integer.MAX_VALUE - 8 : limit;
        return database.readExecutor().query(c -> {
            try (Statement statement = c.createStatement()) {
                statement.execute("BEGIN");
                try {
                    EventBatch result = readEventsAfterOn(c, ownerId, taskId, afterCursor, pageLimit);
                    statement.execute("COMMIT");
                    return result;
                } catch (Throwable error) {
                    statement.execute("ROLLBACK");
                    if (error instanceof RuntimeException runtimeException) {
                        throw runtimeException;
                    }
                    throw new IllegalStateException(error);
                }
            } catch (SQLException error) {
                throw new IllegalStateException("event read failed", error);
            }
        });
    }

    private EventBatch readEventsAfterOn(Connection c, String ownerId, String taskId, String afterCursor, int pageLimit)
            throws SQLException {
        TaskRecord task = repository.findTask(c, taskId).orElse(null);
        if (task == null || ownerId == null || !task.ownerId().equals(ownerId)) {
            throw TaskNotFoundException.generic();
        }
        long minRetained = minRetainedSeqOn(c, taskId);
        long maxSeq = maxSeqOn(c, taskId);
        OpaqueClientCursor.CursorValidationResult validation =
                OpaqueClientCursor.validate(ownerId, taskId, afterCursor, minRetained, maxSeq);
        long afterSeq = validation.seq();
        if (validation.resyncRequired()) {
            TaskFullSnapshot latest = readSnapshotOn(c, ownerId, taskId);
            return new EventBatch(List.of(), latest.clientCursor(), true, latest);
        }
        List<ClientEventRecord> events = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT seq, event_id, task_id, owner_id, source_event_id, event_type, logical_message_id, "
                        + "message_version, payload_json, occurred_at FROM client_event "
                        + "WHERE task_id=? AND seq>? ORDER BY seq ASC LIMIT ?")) {
            ps.setString(1, taskId);
            ps.setLong(2, afterSeq);
            ps.setInt(3, pageLimit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    events.add(mapClientEvent(rs));
                }
            }
        }
        long lastSeq = events.isEmpty() ? afterSeq : events.get(events.size() - 1).seq();
        return new EventBatch(
                List.copyOf(events), OpaqueClientCursor.encode(ownerId, taskId, lastSeq), false, null);
    }

    public CatchUpSubscription openCatchUpSubscription(
            String ownerId, String taskId, String afterCursor, Consumer<ClientEventRecord> consumer) {
        EventBatch initial = readEventsAfter(ownerId, taskId, afterCursor, Integer.MAX_VALUE - 8);
        if (initial.resyncRequired()) {
            return new CatchUpSubscription(true, initial.snapshot(), () -> {});
        }
        OpaqueClientCursor.CursorValidationResult check = OpaqueClientCursor.inspect(
                ownerId, taskId, afterCursor, 0L, Long.MAX_VALUE);
        final long startSeq = check.seq();
        final Object lock = new Object();
        final List<ClientEventRecord> liveBuffer = new ArrayList<>();
        final boolean[] catchingUp = {true};
        final long[] lastSeq = {startSeq};
        final Set<Long> seenSeq = new HashSet<>();
        final Set<String> seenIds = new HashSet<>();
        final Consumer<ClientEventRecord> sink = java.util.Objects.requireNonNull(consumer);

        ClientEventBroadcaster.Subscription liveSub = broadcaster.subscribe(taskId, event -> {
            synchronized (lock) {
                if (catchingUp[0]) {
                    liveBuffer.add(event);
                } else {
                    deliverIncrementalLocked(ownerId, taskId, event, lastSeq, seenSeq, seenIds, sink);
                }
            }
        });

        synchronized (lock) {
            long cursor = startSeq;
            for (ClientEventRecord event : initial.events()) {
                if (event.seq() > cursor && seenSeq.add(event.seq()) && seenIds.add(event.eventId())) {
                    sink.accept(event);
                    cursor = event.seq();
                }
            }
            lastSeq[0] = cursor;
            liveBuffer.sort(Comparator.comparingLong(ClientEventRecord::seq));
            catchingUp[0] = false;
            for (ClientEventRecord buffered : liveBuffer) {
                deliverIncrementalLocked(ownerId, taskId, buffered, lastSeq, seenSeq, seenIds, sink);
            }
            liveBuffer.clear();
        }
        return new CatchUpSubscription(false, null, liveSub);
    }

    private void deliverIncrementalLocked(
            String ownerId,
            String taskId,
            ClientEventRecord incoming,
            long[] lastSeq,
            Set<Long> seenSeq,
            Set<String> seenIds,
            Consumer<ClientEventRecord> sink) {
        if (incoming.seq() <= lastSeq[0] || seenSeq.contains(incoming.seq()) || seenIds.contains(incoming.eventId())) {
            return;
        }
        if (incoming.seq() > lastSeq[0] + 1) {
            EventBatch fill = readEventsAfter(
                    ownerId, taskId, OpaqueClientCursor.encode(ownerId, taskId, lastSeq[0]), pageSize);
            if (!fill.resyncRequired()) {
                List<ClientEventRecord> merged = new ArrayList<>(fill.events());
                merged.add(incoming);
                merged.sort(Comparator.comparingLong(ClientEventRecord::seq));
                for (ClientEventRecord candidate : merged) {
                    if (candidate.seq() > lastSeq[0] && seenSeq.add(candidate.seq()) && seenIds.add(candidate.eventId())) {
                        sink.accept(candidate);
                        lastSeq[0] = candidate.seq();
                    }
                }
                return;
            }
        }
        if (seenSeq.add(incoming.seq()) && seenIds.add(incoming.eventId())) {
            sink.accept(incoming);
            lastSeq[0] = incoming.seq();
        }
    }

    public void pruneEventsBefore(String taskId, long keepFromSeq) {
        database.writer().submitInternal("client-event-prune", taskId + "-prune", c -> {
            long now = System.currentTimeMillis();
            try (PreparedStatement ps = c.prepareStatement("DELETE FROM client_event WHERE task_id=? AND seq<?")) {
                ps.setString(1, taskId);
                ps.setLong(2, keepFromSeq);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO client_cursor_retention(task_id, min_retained_seq, updated_at) VALUES (?,?,?) "
                            + "ON CONFLICT(task_id) DO UPDATE SET min_retained_seq=excluded.min_retained_seq, updated_at=excluded.updated_at")) {
                ps.setString(1, taskId);
                ps.setLong(2, keepFromSeq);
                ps.setLong(3, now);
                ps.executeUpdate();
            }
            return null;
        });
    }

    public Optional<CommandRecord> queryCommand(String ownerId, String requestId) {
        return database.readExecutor().query(c -> {
            try {
                Optional<CommandRecord> cmd = repository.findCommand(c, ownerId, requestId);
                if (cmd.isEmpty()) {
                    return Optional.<CommandRecord>empty();
                }
                TaskRecord task = repository.findTask(c, cmd.get().taskId()).orElse(null);
                if (task == null || !task.ownerId().equals(ownerId)) {
                    throw TaskNotFoundException.generic();
                }
                return cmd;
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
    }

    private static UsageSummary readUsageSummary(Connection c, String taskId) throws SQLException {
        long known = 0;
        long unknown = 0;
        Long sumInput = null;
        Long sumOutput = null;
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT input_tokens, output_tokens, usage_known FROM model_usage_record WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    if (rs.getInt("usage_known") == 1) {
                        known++;
                        Integer input = rs.getInt(1);
                        if (!rs.wasNull()) {
                            sumInput = (sumInput == null ? 0L : sumInput) + input;
                        }
                        Integer output = rs.getInt(2);
                        if (!rs.wasNull()) {
                            sumOutput = (sumOutput == null ? 0L : sumOutput) + output;
                        }
                    } else {
                        unknown++;
                    }
                }
            }
        }
        return UsageSummary.of(known, unknown, sumInput, sumOutput);
    }

    private List<Map<String, Object>> readCommittedMessages(Connection c, String taskId) throws SQLException {
        Map<String, Map<String, Object>> byLogical = new LinkedHashMap<>();
        List<Map<String, Object>> unkeyed = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT event_id, logical_message_id, message_version, payload_json, seq, occurred_at FROM client_event "
                        + "WHERE task_id=? AND (logical_message_id IS NOT NULL OR event_type IN ('message.committed','message.completed')) "
                        + "ORDER BY seq ASC")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String logical = rs.getString("logical_message_id");
                    int mvInt = rs.getInt("message_version");
                    Integer messageVersion = rs.wasNull() ? null : mvInt;
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("eventId", rs.getString("event_id"));
                    row.put("logicalMessageId", logical);
                    row.put("messageVersion", messageVersion);
                    row.put("occurredAt", rs.getLong("occurred_at"));
                    row.put("payload", readJsonMap(rs.getString("payload_json")));
                    if (logical != null) {
                        Map<String, Object> prev = byLogical.get(logical);
                        Object prevVersion = prev == null ? null : prev.get("messageVersion");
                        if (prev == null
                                || (messageVersion != null && prevVersion instanceof Integer pv && messageVersion >= pv)
                                || prevVersion == null) {
                            byLogical.put(logical, row);
                        }
                    } else {
                        unkeyed.add(row);
                    }
                }
            }
        }
        List<Map<String, Object>> all = new ArrayList<>(byLogical.values());
        all.addAll(unkeyed);
        return all;
    }

    private static long maxSeqOn(Connection c, String taskId) throws SQLException {
        return committedHighWatermark(c, taskId);
    }

    private static long committedHighWatermark(Connection c, String taskId) throws SQLException {
        long high = 0;
        try (PreparedStatement ps = c.prepareStatement("SELECT COALESCE(MAX(seq),0) FROM client_event WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                high = rs.next() ? rs.getLong(1) : 0L;
            }
        }
        // task.client_cursor persists the last committed seq even after old rows are pruned.
        try (PreparedStatement ps = c.prepareStatement("SELECT client_cursor, owner_id FROM task WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    String raw = rs.getString(1);
                    String owner = rs.getString(2);
                    if (raw != null && raw.startsWith(OpaqueClientCursor.PREFIX)) {
                        var check = OpaqueClientCursor.inspect(owner, taskId, raw, 0L, Long.MAX_VALUE);
                        if (check.seq() > high) {
                            high = check.seq();
                        }
                    }
                }
            }
        }
        return high;
    }

    private static long minRetainedSeqOn(Connection c, String taskId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT min_retained_seq FROM client_cursor_retention WHERE task_id=?")) {
            ps.setString(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    private static boolean hasAnswerableForm(Connection c, String taskId, String turnId) throws SQLException {
        if (turnId == null) {
            return false;
        }
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT 1 FROM interaction WHERE task_id=? AND turn_id=? "
                        + "AND state IN ('PENDING','SUBMITTING','ACCEPTED','RECONCILING') LIMIT 1")) {
            ps.setString(1, taskId);
            ps.setString(2, turnId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static ClientEventRecord mapClientEvent(ResultSet rs) throws SQLException {
        int mv = rs.getInt("message_version");
        Integer messageVersion = rs.wasNull() ? null : mv;
        return new ClientEventRecord(
                rs.getLong("seq"), rs.getString("event_id"), rs.getString("task_id"),
                rs.getString("owner_id"), rs.getString("source_event_id"), rs.getString("event_type"),
                rs.getString("logical_message_id"), messageVersion, rs.getString("payload_json"),
                rs.getLong("occurred_at"));
    }

    private static Map<String, Object> sanitizePayload(Map<String, Object> payload) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (payload == null) {
            return out;
        }
        for (Map.Entry<String, Object> entry : payload.entrySet()) {
            String key = entry.getKey();
            if (key == null) {
                continue;
            }
            String lower = key.toLowerCase(java.util.Locale.ROOT);
            if (lower.contains("frameworkcursor") || lower.equals("framework_cursor")
                    || lower.contains("apikey") || lower.equals("api_key")
                    || lower.equals("csrf") || lower.equals("cookie") || lower.equals("password")) {
                continue;
            }
            Object value = entry.getValue();
            if (value instanceof String s && s.contains("session-events.")) {
                out.put(key, s.replaceAll("session-events\\.[A-Za-z0-9._~+/=-]+", "[REDACTED_FRAMEWORK_CURSOR]"));
            } else if (value instanceof Map<?, ?> nested) {
                @SuppressWarnings("unchecked")
                Map<String, Object> cast = (Map<String, Object>) nested;
                out.put(key, sanitizePayload(cast));
            } else {
                out.put(key, value);
            }
        }
        return out;
    }

    private static void assertNoFrameworkCursor(String payloadJson) {
        if (payloadJson != null && payloadJson.contains("session-events.")) {
            throw new IllegalArgumentException("framework cursor must never enter client_event payload");
        }
    }

    private static String mapClientEventType(String frameworkType) {
        if (frameworkType == null) {
            return "task.state_changed";
        }
        return switch (frameworkType) {
            case "tool.call.updated", "tool.result" -> "tool.updated";
            case "message.completed", "message.committed" -> "message.committed";
            case "turn.state_changed", "turn.completed", "turn.started", "turn.failed" -> "task.state_changed";
            default -> frameworkType;
        };
    }

    private static String extractLogicalMessageId(Map<String, Object> payload) {
        for (String key : List.of("logicalMessageId", "messageId", "replyId")) {
            Object value = payload.get(key);
            if (value instanceof String s && !s.isBlank()) {
                return s;
            }
        }
        return null;
    }

    private static Integer extractMessageVersion(Map<String, Object> payload) {
        Object v = payload.get("messageVersion");
        if (v instanceof Number n) {
            return n.intValue();
        }
        return payload.get("logicalMessageId") != null ? 1 : null;
    }

    private static String writeJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception error) {
            throw new IllegalStateException("failed serializing sanitized payload", error);
        }
    }

    private static Object readJsonList(String json) {
        try {
            return MAPPER.readValue(json, List.class);
        } catch (Exception error) {
            return List.of();
        }
    }

    private static Map<String, Object> readJsonMap(String json) {
        try {
            return MAPPER.readValue(json, Map.class);
        } catch (Exception error) {
            return Map.of();
        }
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> type, String raw, E fallback) {
        if (raw == null) {
            return fallback;
        }
        try {
            return Enum.valueOf(type, raw);
        } catch (IllegalArgumentException e) {
            return fallback;
        }
    }

    private record PreparedFrameworkEvent(
            FrameworkEventEnvelope source,
            String payloadJson,
            String usageText,
            String summary,
            String clientEventType,
            String logicalMessageId,
            Integer messageVersion) {}
}
