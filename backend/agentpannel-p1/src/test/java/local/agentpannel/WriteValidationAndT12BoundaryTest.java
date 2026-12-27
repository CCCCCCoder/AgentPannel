package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.application.WriteCommandValidator;
import local.agentpannel.application.WriteCommandValidator.WriteCommandRequest;
import local.agentpannel.observation.ClientEventBroadcaster;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.observation.TaskSummaryPage;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.FixtureChatModel;
import local.agentpannel.security.BootstrapSessionManager;
import local.agentpannel.security.LocalOriginPolicy;
import local.agentpannel.security.PrincipalProvider;
import local.agentpannel.security.SecurityForbiddenException;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.InvalidCommandException;
import local.agentpannel.task.RevisionConflictException;
import local.agentpannel.task.SemanticValidationException;
import local.agentpannel.task.TaskNotFoundException;
import org.junit.jupiter.api.Test;

class WriteValidationAndT12BoundaryTest {
    private static final String HOST = "127.0.0.1:18087";
    private static final String ORIGIN = "http://127.0.0.1:18087";

    static final class TestPrincipalBProvider implements PrincipalProvider {
        private final AtomicReference<String> current = new AtomicReference<>("principal-A");
        void use(String owner) { current.set(owner); }
        @Override public String currentOwnerId() { return current.get(); }
    }

    @Test
    void nineStepOrderingT12E1ToE4AndSameOwnerIdempotency() throws Exception {
        Path ws = EvidenceSupport.ensureDirectory("m2-4a-workspaces/t12-" + System.nanoTime());
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(
                db, M23TestSupport.bridgeConfig(ws), new FixtureChatModel(true), BatchDataset.b01V1());
        TestPrincipalBProvider principals = new TestPrincipalBProvider();
        BootstrapSessionManager sessions = new BootstrapSessionManager();
        LocalOriginPolicy originPolicy = new LocalOriginPolicy(sessions);
        DualCursorProjectionService projection = new DualCursorProjectionService(db, bridge, new ClientEventBroadcaster());
        WriteCommandValidator validator = new WriteCommandValidator(db, originPolicy, principals, projection);
        TaskCommandRepository repo = new TaskCommandRepository();
        String taskA = "task-A-1";
        try {
            TaskRecord seed = new TaskRecord(
                    "task-A-1", "principal-A", "B01", "v1", "def-v1", "in-r1", 5L,
                    "ns:s-A", "ns", "s-A", "main", "turn-A", "WAITING", "USER_INPUT", "NOT_READY",
                    "session-events.hidden", "0", null, null, "A goal", 2, "ASK_THRESHOLD",
                    "NONE", null, 0L, System.currentTimeMillis(), System.currentTimeMillis());
            db.writer().submitInternal("seed-task-A", "seed-A", c -> {
                repo.insertTaskAndCommand(c, seed, "req-A-seed", "CREATE_TASK", "B01", "hA", "inputs/a.json", 2, System.currentTimeMillis());
                try (var ps = c.prepareStatement(
                        "INSERT INTO interaction(task_id, interaction_id, turn_id, slot_key, state, request_id, version, snapshot_json, updated_at) "
                                + "VALUES ('task-A-1','int-A-1','turn-A','threshold','PENDING','form-A',0,'{}',1)")) {
                    ps.executeUpdate();
                }
                return null;
            });
            projection.appendPlatformEvent("principal-A", taskA, "task.created", null, null, Map.of("taskId", taskA));
            principals.use("principal-B");

            TaskRecord seedB = new TaskRecord(
                    "task-B-1", "principal-B", "B01", "v1", "def-v1", "in-r1", 1L,
                    "ns:s-B", "ns", "s-B", null, null, "PENDING", "NONE", "NOT_READY",
                    "0", "0", null, null, "B goal", 2, "REVIEW_ONLY",
                    "NONE", null, 0L, System.currentTimeMillis(), System.currentTimeMillis());
            db.writer().submitInternal("seed-task-B", "seed-B", c -> {
                repo.insertTaskAndCommand(c, seedB, "req-B-existing", "CREATE_TASK", "B01", "hB", "inputs/b.json", 2, System.currentTimeMillis());
                return null;
            });

            BootstrapSessionManager.LocalSession session = sessions.getOrCreateSession(null);
            LocalOriginPolicy.RequestSecurityContext validBSecurity = security(session);
            Map<String, String> badCsrf = new HashMap<>();
            badCsrf.put("Host", HOST);
            badCsrf.put("Origin", ORIGIN);
            badCsrf.put("Cookie", "AP_P1_SID=" + session.sessionId());
            badCsrf.put("X-XSRF-TOKEN", "wrong");
            assertThrows(SecurityForbiddenException.class, () -> validator.execute(
                    LocalOriginPolicy.RequestSecurityContext.of("POST", "/api/tasks/nope/actions", badCsrf, null),
                    new WriteCommandRequest("req-sec-1", "CANCEL", "nonexistent-task", null, null, Map.of(), 100), null));
            assertThrows(InvalidCommandException.class, () -> validator.execute(
                    validBSecurity,
                    new WriteCommandRequest("bad request id spaces", "ANSWER_INTERACTION", taskA, "int-A-1", 5L, Map.of("threshold", -5), 50), null));

            assertUniform404(() -> projection.readSnapshot("principal-B", taskA));
            TaskSummaryPage bList = projection.listTasks("principal-B", 20, null, false);
            assertEquals(1, bList.items().size());
            assertEquals("task-B-1", bList.items().get(0).taskId());
            assertThrows(TaskNotFoundException.class, () -> projection.readEventsAfter("principal-B", taskA, null, 100));
            assertTrue(projection.queryCommand("principal-B", "req-A-seed").isEmpty());

            assertUniform404(() -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-B-existing", "CANCEL", taskA, taskA, 5L, Map.of(), 60), null));
            assertUniform404(() -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-B-new-2", "CANCEL", taskA, taskA, 5L, Map.of(), 60), null));
            assertUniform404(() -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-B-existing", "CANCEL", "task-does-not-exist", null, 1L, Map.of(), 60), null));
            assertUniform404(() -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-B-new-4", "ANSWER_INTERACTION", taskA, "int-A-1", 5L, Map.of("threshold", -5), 80), null));
            assertUniform404(() -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-cross-int", "ANSWER_INTERACTION", taskA, "int-does-not-exist", 5L, Map.of("threshold", 2), 80), null));

            principals.use("principal-A");
            WriteCommandValidator.AcceptedResult first = validator.execute(validBSecurity,
                    new WriteCommandRequest("req-A-answer-1", "ANSWER_INTERACTION", taskA, "int-A-1", 5L, Map.of("threshold", 2), 80),
                    (c, locked) -> "answer-accepted:" + locked.revision());
            assertEquals(202, first.statusCode());
            assertFalse(first.replayed());
            assertNotNull(first.snapshot());

            WriteCommandValidator.AcceptedResult replay = validator.execute(validBSecurity,
                    new WriteCommandRequest("req-A-answer-1", "ANSWER_INTERACTION", taskA, "int-A-1", 999L, Map.of("threshold", 2), 80), null);
            assertEquals(202, replay.statusCode());
            assertTrue(replay.replayed());
            assertEquals(first.command().requestId(), replay.command().requestId());
            assertEquals(first.command().payloadHash(), replay.command().payloadHash());

            assertEquals(409, assertThrows(CommandConflictException.class, () -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-A-answer-1", "ANSWER_INTERACTION", taskA, "int-A-1", 5L, Map.of("threshold", 3), 80), null)).statusCode());

            TaskRecord currentTask = db.readExecutor().query(c -> repo.findTask(c, taskA).orElseThrow());
            assertEquals(400, assertThrows(InvalidCommandException.class, () -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-A-no-rev", "ANSWER_INTERACTION", taskA, "int-A-1", null, Map.of("threshold", 2), 80), null)).statusCode());

            RevisionConflictException staleRev = assertThrows(RevisionConflictException.class, () -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-A-stale-rev", "ANSWER_INTERACTION", taskA, "int-A-1", currentTask.revision() - 1, Map.of("threshold", 2), 80), null));
            assertEquals(409, staleRev.statusCode());
            assertEquals(currentTask.revision(), staleRev.currentRevision());
            assertEquals("/api/tasks/" + taskA, staleRev.snapshotPath());

            assertEquals(422, assertThrows(SemanticValidationException.class, () -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-A-bad-threshold", "ANSWER_INTERACTION", taskA, "int-A-1", currentTask.revision(), Map.of("threshold", -5), 80), null)).statusCode());
            assertThrows(SemanticValidationException.class, () -> validator.execute(validBSecurity,
                    new WriteCommandRequest("req-A-extra-field", "ANSWER_INTERACTION", taskA, "int-A-1", currentTask.revision(), Map.of("threshold", 2, "note", "x"), 80), null));

            EvidenceSupport.writeJson("m2-4a-t12/write-validation-t12.json", Map.ofEntries(
                    Map.entry("securityBeforeOwnershipStatus", 403),
                    Map.entry("structureBeforeOwnershipStatus", 400),
                    Map.entry("t12E1Status", 404),
                    Map.entry("t12E2Status", 404),
                    Map.entry("t12E3Status", 404),
                    Map.entry("t12E4Status", 404),
                    Map.entry("crossOwnerSnapshotListEventsHidden", true),
                    Map.entry("crossOwnerErrorMessage", TaskNotFoundException.GENERIC_MESSAGE),
                    Map.entry("replayAfterRevisionAdvanceStatus", 202),
                    Map.entry("replayOriginalCommandPreserved", true),
                    Map.entry("sameRequestIdDifferentPayloadStatus", 409),
                    Map.entry("missingObservedRevisionStatus", 400),
                    Map.entry("staleObservedRevisionStatus", 409),
                    Map.entry("staleSnapshotPath", staleRev.snapshotPath()),
                    Map.entry("outOfRangeThresholdStatus", 422),
                    Map.entry("testPrincipalProviderPackage", TestPrincipalBProvider.class.getPackageName())));
        } finally {
            bridge.close();
            db.close();
            lock.close();
        }
    }

    private static LocalOriginPolicy.RequestSecurityContext security(BootstrapSessionManager.LocalSession session) {
        Map<String, String> headers = new HashMap<>();
        headers.put("Host", HOST);
        headers.put("Origin", ORIGIN);
        headers.put("Cookie", "AP_P1_SID=" + session.sessionId());
        headers.put("X-XSRF-TOKEN", session.csrfToken());
        headers.put("Sec-Fetch-Site", "same-origin");
        return LocalOriginPolicy.RequestSecurityContext.of("POST", "/api/tasks/x/commands", headers, null);
    }

    private interface CheckedRun {
        Object run() throws Exception;
    }

    private static void assertUniform404(CheckedRun action) throws Exception {
        try {
            action.run();
            throw new AssertionError("expected TaskNotFoundException (404)");
        } catch (TaskNotFoundException e) {
            assertEquals(TaskNotFoundException.GENERIC_MESSAGE, e.getMessage());
            assertEquals(404, e.statusCode());
            assertFalse(e.getMessage().contains("task-A"));
        }
    }
}
