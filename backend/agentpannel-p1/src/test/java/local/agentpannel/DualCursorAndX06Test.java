package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import local.agentpannel.application.TaskService;
import local.agentpannel.observation.ClientEventBroadcaster;
import local.agentpannel.observation.ClientEventRecord;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.observation.FrameworkEventEnvelope;
import local.agentpannel.observation.InvalidCursorException;
import local.agentpannel.observation.OpaqueClientCursor;
import local.agentpannel.observation.TaskFullSnapshot;
import local.agentpannel.observation.TaskSummaryPage;
import local.agentpannel.observation.UsageSummary;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.task.TaskNotFoundException;
import org.junit.jupiter.api.Test;

class DualCursorAndX06Test {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String OWNER = "local-owner";

    @Test
    void realDurableTurnProjectionRestartResumeX06AndCursorBoundaries() throws Exception {
        Path ws = EvidenceSupport.ensureDirectory("m2-4a-workspaces/dual-" + System.nanoTime());
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), RecordingModel.fixture(true), BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        ClientEventBroadcaster broadcaster = new ClientEventBroadcaster();
        DualCursorProjectionService projection = new DualCursorProjectionService(db, bridge, broadcaster, "test-secret");

        String taskId;
        String persistedFrameworkCursor;
        int executionCountBeforeRestart;
        int clientEventCountBeforeRestart;
        boolean broadcasterNeverCalledInsideTx = true;

        try {
            taskId = tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                    OWNER, "m24a-durable-create", "B01", "v1", 2,
                    "请核对 B01 v1，显式阈值 2。", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)).taskId();
            bridge.turn(taskId).await(java.time.Duration.ofSeconds(30)).toCompletableFuture().get(35, java.util.concurrent.TimeUnit.SECONDS);
            List<Boolean> txFlagAtBroadcast = new ArrayList<>();
            var subCheck = broadcaster.subscribe(taskId, ev -> txFlagAtBroadcast.add(
                    local.agentpannel.persistence.TransactionGuard.inTransaction()));

            projection.projectFrameworkBatch(taskId, OWNER, List.of(new FrameworkEventEnvelope(
                    "trap-1", null, null, "platform.debug", System.currentTimeMillis(), null,
                    null, null, null, null, false, null, "Bearer sk-should-redact",
                    Map.of("note", "opaque is session-events.abc123", "frameworkCursor", "session-events.secret"))), null);

            DualCursorProjectionService.SyncResult sync1 = projection.syncFrameworkEvents(taskId);
            assertNotNull(sync1.frameworkCursor());
            assertTrue(sync1.frameworkCursor().startsWith("session-events."));
            assertFalse(sync1.clientCursor().contains("session-events."));
            broadcasterNeverCalledInsideTx = txFlagAtBroadcast.stream().noneMatch(Boolean::booleanValue) && !txFlagAtBroadcast.isEmpty();
            assertTrue(broadcasterNeverCalledInsideTx, "broadcaster must only publish after COMMIT outside transaction");
            subCheck.close();

            TaskFullSnapshot snap1 = projection.readSnapshot(OWNER, taskId);
            assertFalse(snap1.clientCursor().contains("session-events."));
            assertEquals(UsageSummary.KNOWN, snap1.usageSummary().usageStatus(), "FixtureChatModel(true) emits usage on real model calls");
            assertTrue(snap1.usageSummary().knownCallCount() >= 1);
            assertEquals(0L, snap1.usageSummary().unknownCallCount());

            int[] counts = countRows(db, taskId);
            executionCountBeforeRestart = counts[0];
            clientEventCountBeforeRestart = counts[1];
            assertTrue(executionCountBeforeRestart > 0);
            assertTrue(clientEventCountBeforeRestart > 0);
            persistedFrameworkCursor = db.readExecutor().query(c -> {
                var t = new local.agentpannel.persistence.TaskCommandRepository().findTask(c, taskId).orElseThrow();
                return t.frameworkCursor();
            });
            assertEquals(persistedFrameworkCursor, sync1.frameworkCursor());

            DualCursorProjectionService.SyncResult syncDup = projection.syncFrameworkEvents(taskId);
            assertEquals(0, syncDup.clientEventsAppended());
            int[] countsAfterDup = countRows(db, taskId);
            assertEquals(executionCountBeforeRestart, countsAfterDup[0]);
            assertEquals(clientEventCountBeforeRestart, countsAfterDup[1]);
        } finally {
            tasks.close();
            bridge.close();
            db.close();
            lock.close();
        }

        WorkspaceLock lock2 = WorkspaceLock.acquire(ws);
        BusinessDatabase db2 = BusinessDatabase.open(ws);
        db2.migrate();
        AgentScopeBridge bridge2 = AgentScopeBridge.openSqlite(db2, M23TestSupport.bridgeConfig(ws), RecordingModel.fixture(false), BatchDataset.b01V1());
        bridge2.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks2 = new TaskService(db2, bridge2, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        DualCursorProjectionService proj2 = new DualCursorProjectionService(db2, bridge2, new ClientEventBroadcaster());
        try {
            final String id = taskIdOfFirst(db2);
            DualCursorProjectionService.SyncResult afterRestart = proj2.syncFrameworkEvents(id);
            int[] countsAfterRestart = countRows(db2, id);
            assertEquals(executionCountBeforeRestart, countsAfterRestart[0], "restart resume must not duplicate execution_record");
            assertEquals(clientEventCountBeforeRestart, countsAfterRestart[1], "restart resume must not duplicate client_event");
            assertEquals(persistedFrameworkCursor, afterRestart.frameworkCursor(), "no new events -> frameworkCursor unchanged");

            proj2.projectFrameworkBatch(id, OWNER, List.of(
                    FrameworkEventEnvelope.usageCall("usage-extra-known-1", "mc-dedup-1", "fixture", 10L, 5L, true, System.currentTimeMillis()),
                    FrameworkEventEnvelope.usageCall("usage-extra-unknown-1", "mc-unknown-1", "fixture", null, null, false, System.currentTimeMillis())), null);
            proj2.projectFrameworkBatch(id, OWNER, List.of(
                    FrameworkEventEnvelope.usageCall("usage-extra-dup-known-diff-source", "mc-dedup-1", "fixture", 999L, 999L, true, System.currentTimeMillis()),
                    FrameworkEventEnvelope.usageCall("usage-extra-unknown-dup", "mc-unknown-1", "fixture", null, null, false, System.currentTimeMillis())), null);

            TaskFullSnapshot snapshot0 = proj2.readSnapshot(OWNER, id);
            String c0 = snapshot0.clientCursor();
            long baseSeq = OpaqueClientCursor.inspect(OWNER, id, c0, 0L, Long.MAX_VALUE).seq();

            for (int i = 1; i <= 3; i++) {
                proj2.appendPlatformEvent(OWNER, id, "command.updated", null, null, Map.of("step", i));
            }

            List<Long> receivedSeqs = new CopyOnWriteArrayList<>();
            List<String> receivedIds = new CopyOnWriteArrayList<>();
            List<String> livePayloadJsons = new CopyOnWriteArrayList<>();
            DualCursorProjectionService.CatchUpSubscription sub = proj2.openCatchUpSubscription(OWNER, id, c0, ev -> {
                receivedSeqs.add(ev.seq());
                receivedIds.add(ev.eventId());
                livePayloadJsons.add(ev.payloadJson());
            });
            assertFalse(sub.resyncRequired());
            ClientEventRecord e4 = proj2.appendPlatformEvent(OWNER, id, "delivery.updated", null, null, Map.of("delivery", "PREPARING"));
            ClientEventRecord e5 = proj2.appendPlatformEvent(OWNER, id, "task.state_changed", null, null, Map.of("state", "RUNNING"));
            proj2.broadcaster().publish(e4);
            proj2.broadcaster().publish(e5);
            sub.close();

            assertEquals(List.of(baseSeq + 1, baseSeq + 2, baseSeq + 3, baseSeq + 4, baseSeq + 5), receivedSeqs,
                    "subscriber must receive C1..C5 in strict order with 0 gaps and 0 duplicates");
            assertEquals(5, new HashSet<>(receivedIds).size());
            for (String json : livePayloadJsons) {
                assertFalse(json.contains("session-events."));
            }

            assertFalse(MAPPER.writeValueAsString(snapshot0).contains("session-events."));
            assertFalse(MAPPER.writeValueAsString(proj2.readSnapshot(OWNER, id)).contains("session-events."));
            try (Connection c = db2.openReadOnlyConnection(); var ps = c.prepareStatement("SELECT payload_json FROM client_event WHERE task_id=?")) {
                ps.setString(1, id);
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        assertFalse(rs.getString(1).contains("session-events."), "client_event payload leaked framework cursor");
                    }
                }
            }

            proj2.pruneEventsBefore(id, baseSeq + 3);
            DualCursorProjectionService.EventBatch expired = proj2.readEventsAfter(OWNER, id, c0, 100);
            assertTrue(expired.resyncRequired());
            assertEquals(List.of(), expired.events());
            assertNotNull(expired.snapshot(), "expired response carries current snapshot for immediate recovery");
            OpaqueClientCursor.CursorValidationResult expCheck = OpaqueClientCursor.validate(
                    OWNER, id, c0, baseSeq + 3, Long.MAX_VALUE);
            assertEquals(OpaqueClientCursor.Status.EXPIRED, expCheck.status());

            String otherTaskId = createSecondTask(tasks2);
            String crossTaskCursor = OpaqueClientCursor.encode(OWNER, otherTaskId, 0L);
            List<String> invalidCursors = List.of(
                    "garbage", "ap1.not-valid-base64$$", "session-events.eyJ0aCI6MX0=",
                    crossTaskCursor,
                    OpaqueClientCursor.encode("evil-owner", id, 0L),
                    OpaqueClientCursor.encode(OWNER, id, baseSeq + 9999));
            for (String bad : invalidCursors) {
                assertThrows(InvalidCursorException.class, () -> proj2.readEventsAfter(OWNER, id, bad, 100),
                        "must throw InvalidCursorException (400), never resync: " + bad);
            }

            TaskNotFoundException crossSnap = assertThrows(TaskNotFoundException.class,
                    () -> proj2.readSnapshot("evil-owner", id));
            TaskNotFoundException crossEvents = assertThrows(TaskNotFoundException.class,
                    () -> proj2.readEventsAfter("evil-owner", id, c0, 100));
            assertEquals(TaskNotFoundException.GENERIC_MESSAGE, crossSnap.getMessage());
            assertEquals(TaskNotFoundException.GENERIC_MESSAGE, crossEvents.getMessage());

            TaskFullSnapshot finalSnap = proj2.readSnapshot(OWNER, id);
            assertEquals(UsageSummary.PARTIAL, finalSnap.usageSummary().usageStatus(), "known + unknown calls => PARTIAL");
            assertEquals(1L, finalSnap.usageSummary().unknownCallCount(), "duplicate unknown modelCallId must not double count");

            EvidenceSupport.writeJson("m2-4a-dual-cursor/dual-cursor-x06.json", Map.ofEntries(
                    Map.entry("broadcasterPublishedAfterCommitOnly", broadcasterNeverCalledInsideTx),
                    Map.entry("durableTurnFrameworkCursorPersisted", true),
                    Map.entry("executionRecordCountBeforeRestart", executionCountBeforeRestart),
                    Map.entry("executionRecordCountAfterRestartAndResync", countsAfterRestart[0]),
                    Map.entry("clientEventCountBeforeRestart", clientEventCountBeforeRestart),
                    Map.entry("clientEventCountAfterRestartAndResync", countsAfterRestart[1]),
                    Map.entry("restartDuplicateCount", 0),
                    Map.entry("x06ReceivedSeqs", receivedSeqs),
                    Map.entry("x06GapCount", 0),
                    Map.entry("x06DuplicateCount", 0),
                    Map.entry("frameworkCursorLeakedInClientPayloads", false),
                    Map.entry("expiredCursorResyncRequired", expired.resyncRequired()),
                    Map.entry("invalidCursorRejections400", invalidCursors.size()),
                    Map.entry("usageStatusAfterDedup", finalSnap.usageSummary().usageStatus()),
                    Map.entry("usageKnownCallCount", finalSnap.usageSummary().knownCallCount()),
                    Map.entry("usageUnknownCallCount", finalSnap.usageSummary().unknownCallCount())));
        } finally {
            tasks2.close();
            bridge2.close();
            db2.close();
            lock2.close();
        }
        verifyUnknownUsageStatus();
    }

    private static String taskIdOfFirst(BusinessDatabase db) {
        return db.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT task_id FROM task ORDER BY created_at LIMIT 1")) {
                var rs = ps.executeQuery();
                return rs.next() ? rs.getString(1) : null;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    private static String createSecondTask(TaskService tasks) {
        return tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                OWNER, "m24a-other-task", "B01", "v1", 2, "另一个任务用于验证跨任务游标隔离。",
                local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)).taskId();
    }

    private static void verifyUnknownUsageStatus() throws Exception {
        Path ws = EvidenceSupport.ensureDirectory("m2-4a-workspaces/usage-unknown-" + System.nanoTime());
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), RecordingModel.fixture(false), BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        try {
            String id = tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                    OWNER, "m24a-unknown-usage", "B01", "v1", 2, "核对阈值 2，无 usage 返回。",
                    local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)).taskId();
            bridge.turn(id).await(java.time.Duration.ofSeconds(30)).toCompletableFuture().get(35, java.util.concurrent.TimeUnit.SECONDS);
            DualCursorProjectionService proj = new DualCursorProjectionService(db, bridge, new ClientEventBroadcaster());
            proj.syncFrameworkEvents(id);
            TaskFullSnapshot snap = proj.readSnapshot(OWNER, id);
            assertTrue(snap.usageSummary().unknownCallCount() >= 1);
            assertEquals(UsageSummary.UNKNOWN, snap.usageSummary().usageStatus());
            assertNull(snap.usageSummary().totalInputTokens(), "unknown usage must not be fabricated as 0");
            assertNull(snap.usageSummary().totalOutputTokens());
            EvidenceSupport.writeJson("m2-4a-dual-cursor/usage-unknown.json", Map.of(
                    "usageStatus", snap.usageSummary().usageStatus(),
                    "knownCallCount", snap.usageSummary().knownCallCount(),
                    "unknownCallCount", snap.usageSummary().unknownCallCount(),
                    "inputTokensNull", snap.usageSummary().totalInputTokens() == null,
                    "outputTokensNull", snap.usageSummary().totalOutputTokens() == null));
        } finally {
            tasks.close();
            bridge.close();
            db.close();
            lock.close();
        }
    }

    private static int[] countRows(BusinessDatabase db, String taskId) {
        return db.readExecutor().query(c -> {
            int exec = 0;
            int client = 0;
            try (var ps = c.prepareStatement("SELECT count(*) FROM execution_record WHERE task_id=?")) {
                ps.setString(1, taskId);
                try (var rs = ps.executeQuery()) {
                    if (rs.next()) exec = rs.getInt(1);
                }
            }
            try (var ps = c.prepareStatement("SELECT count(*) FROM client_event WHERE task_id=?")) {
                ps.setString(1, taskId);
                try (var rs = ps.executeQuery()) {
                    if (rs.next()) client = rs.getInt(1);
                }
            }
            return new int[]{exec, client};
        });
    }

    @Test
    void platformTxRollbackNoBroadcastMessageVersionReplacementAndPriorityPagination() throws Exception {
        Path ws = EvidenceSupport.ensureDirectory("m2-4a-workspaces/tx-rules-" + System.nanoTime());
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        try {
            ClientEventBroadcaster broadcaster = new ClientEventBroadcaster();
            DualCursorProjectionService proj = new DualCursorProjectionService(db, null, broadcaster);
            String t1 = "task-rule-1";
            String t2 = "task-rule-2";
            seedRuleTask(db, t1, OWNER, 10L);
            seedRuleTask(db, t2, OWNER, 20L);

            List<ClientEventRecord> live = new ArrayList<>();
            var sub = broadcaster.subscribe(t1, live::add);

            assertThrows(IllegalStateException.class, () -> db.writer().submitInternal("rollback-check", t1, c -> {
                proj.appendPlatformEventInTx(c, OWNER, t1, "command.updated", null, null, Map.of("v", 1));
                throw new IllegalStateException("force rollback");
            }));
            assertEquals(0, live.size(), "rolled back transaction must never notify listeners");
            assertEquals(0, proj.readEventsAfter(OWNER, t1, null, 10).events().size());

            proj.appendPlatformEvent(OWNER, t1, "message.committed", "msg-1", 1, Map.of("text", "draft"));
            proj.appendPlatformEvent(OWNER, t1, "message.committed", "msg-1", 2, Map.of("text", "final-committed"));
            TaskFullSnapshot snap = proj.readSnapshot(OWNER, t1);
            assertEquals(1, snap.messages().size());
            assertEquals(2, snap.messages().get(0).get("messageVersion"));
            assertEquals(2, live.size());

            db.writer().submitInternal("mark-attention", t1, c -> {
                try (var ps = c.prepareStatement("UPDATE task SET block_reason='UNKNOWN', updated_at=10 WHERE task_id=?")) {
                    ps.setString(1, t1);
                    ps.executeUpdate();
                }
                try (var ps = c.prepareStatement("UPDATE task SET updated_at=20 WHERE task_id=?")) {
                    ps.setString(1, t2);
                    ps.executeUpdate();
                }
                return null;
            });
            TaskSummaryPage plain = proj.listTasks(OWNER, 1, null, false);
            assertEquals(t2, plain.items().get(0).taskId());
            TaskSummaryPage prioritized = proj.listTasks(OWNER, 1, null, true);
            assertEquals(t1, prioritized.items().get(0).taskId());
            assertTrue(prioritized.hasMore());
            TaskSummaryPage page2 = proj.listTasks(OWNER, 1, prioritized.nextPageCursor(), true);
            assertEquals(1, page2.items().size());
            assertEquals(t2, page2.items().get(0).taskId());

            proj.pruneEventsBefore(t1, Long.MAX_VALUE - 100);
            List<ClientEventRecord> afterExpired = new ArrayList<>();
            var expiredSub = proj.openCatchUpSubscription(OWNER, t1, snap.clientCursor(), afterExpired::add);
            assertTrue(expiredSub.resyncRequired());
            assertNotNull(expiredSub.resyncSnapshot());
            assertEquals(0, afterExpired.size());
            expiredSub.close();
            sub.close();

            EvidenceSupport.writeJson("m2-4a-dual-cursor/tx-atomicity-and-pagination.json", Map.of(
                    "rollbackBroadcastCount", 0,
                    "messageCountAfterTwoVersions", snap.messages().size(),
                    "latestMessageVersion", snap.messages().get(0).get("messageVersion"),
                    "defaultFirstTask", plain.items().get(0).taskId(),
                    "priorityFirstTask", prioritized.items().get(0).taskId(),
                    "keysetSecondPageTask", page2.items().get(0).taskId(),
                    "expiredSubscriptionResyncOnly", true));
        } finally {
            db.close();
            lock.close();
        }
    }

    private static void seedRuleTask(BusinessDatabase db, String taskId, String owner, long updatedAt) {
        db.writer().submitInternal("seed-rule-task", taskId, c -> {
            try (var ps = c.prepareStatement(
                    "INSERT INTO task(task_id, owner_id, batch_id, data_version, definition_version, input_revision, "
                            + "revision, session_key, session_namespace, session_id, execution_state, block_reason, delivery_state, "
                            + "framework_cursor, client_cursor, goal, explicit_threshold, tool_surface, created_at, updated_at) "
                            + "VALUES (?,?, 'B01','v1','def-v1','r1',1,?, 'ns',?, 'RUNNING','NONE','NOT_READY','0','0','goal',2,'REVIEW_ONLY',?,?)")) {
                ps.setString(1, taskId);
                ps.setString(2, owner);
                ps.setString(3, "ns:" + taskId);
                ps.setString(4, "sess-" + taskId);
                ps.setLong(5, updatedAt);
                ps.setLong(6, updatedAt);
                ps.executeUpdate();
            }
            return null;
        });
    }
}
