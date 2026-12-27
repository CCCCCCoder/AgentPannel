package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.TurnStatus;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import local.agentpannel.application.StartupRecoveryCoordinator;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskToolSurface;
import org.junit.jupiter.api.Test;

class M23RecoveryX05AndX01Test {
    @Test
    void x01MissingDefinitionVersionMarkedDefinitionMissingAndNeverExecuted() throws Exception {
        M23TestSupport.Env env = M23TestSupport.openFresh("x01", RecordingModel.fixture());
        Path ws = env.db.workspace();
        String taskId;
        String turnId;
        try {
            taskId = M23TestSupport.createExplicitTask(env, "x01-create", 2);
            turnId = env.control.getDisplayInfo(taskId).turnId();
            // Simulate a legacy definitionVersion stored in business.db that current runtime registry does NOT know.
            env.db.writer().submitInternal("simulate-missing-def", taskId, c -> {
                c.createStatement().executeUpdate("UPDATE task SET definition_version='missing-legacy-def-v0' WHERE task_id='" + taskId + "'");
                return null;
            });
        } finally {
            env.close();
        }

        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), RecordingModel.fixture(), BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        TaskControlService control = new TaskControlService(db, bridge, new local.agentpannel.application.CommandDispatcher(4));
        try {
            StartupRecoveryCoordinator coordinator = new StartupRecoveryCoordinator(db, () -> bridge, tasks, control);
            var summary = coordinator.recoverAll(true, db.schemaVersion());
            assertEquals(1, summary.definitionMissingCount());
            TaskControlService.TaskDisplayInfo display = control.getDisplayInfo(taskId);
            assertEquals(TaskDisplayStatus.DEFINITION_MISSING, display.displayStatus());
            assertEquals(List.of("inspect"), display.allowedActions());
            // Original data preserved; Turn was not executed by new runtime.
            assertEquals(turnId, display.turnId());
            assertEquals("missing-legacy-def-v0", display.definitionVersion());

            EvidenceSupport.writeJson("x01/x01-result.json", Map.of(
                    "definitionMissingCount", summary.definitionMissingCount(),
                    "displayStatus", display.displayStatus().name(),
                    "allowedActions", display.allowedActions(),
                    "originalTurnPreserved", display.turnId(),
                    "definitionVersionPreserved", display.definitionVersion(),
                    "status", "passed"));
        } finally {
            tasks.close();
            bridge.close();
            db.close();
            lock.close();
        }
    }

    @Test
    void x05AUnprovenDispatchStaysReconcilingWithoutBlindResendOnRestart() throws Exception {
        M23TestSupport.Env env = M23TestSupport.openFresh("x05a", RecordingModel.thresholdRequired());
        Path ws = env.db.workspace();
        String taskId;
        try {
            taskId = M23TestSupport.createAskTask(env, "x05a-create");
            M23TestSupport.awaitUntil(() -> env.control.syncAndGetDisplay(taskId).displayStatus() == TaskDisplayStatus.WAITING_INPUT, "x05a WAITING_INPUT");
            // Inject Phase A committed SUBMITTING snapshot with a requestId never dispatched to framework (Phase A committed, dispatch not proven).
            DurableTurn turn = env.bridge.turn(taskId);
            Interaction pending = turn.pendingInteractions().get(0);
            String reqId = "x05a-never-dispatched-answer";
            ConfirmationCommand cc = new ConfirmationCommand(
                    taskId, turn.sessionKey().namespace(), turn.sessionKey().sessionId(), "main", turn.turnId(),
                    pending.id(), pending.requestId(), reqId,
                    env.control.getDisplayInfo(taskId).inputRevision(),
                    AgentDefinition.DEFINITION_VERSION, "B01", "v1", new local.agentpannel.task.CandidateThreshold(2), TaskToolSurface.ASK_THRESHOLD);
            InteractionConfirmationSnapshot sub = new InteractionConfirmationSnapshot(cc, InteractionConfirmationState.SUBMITTING, null, null, null, 1);
            env.db.writer().submitInternal("clear-form-cache", reqId, c -> {
                c.createStatement().executeUpdate("DELETE FROM interaction WHERE task_id='" + taskId + "' AND snapshot_json='{}'");
                return null;
            });
            new local.agentpannel.persistence.SqliteConfirmationSnapshotStore(env.db).saveIfVersion(sub, -1);
            env.db.writer().submitInternal("x05a-cmd-seed", reqId, c -> {
                c.createStatement().executeUpdate(
                        "INSERT INTO command(owner_id, request_id, task_id, kind, target_id, payload_hash, payload_ref, state, created_at, updated_at) "
                                + "VALUES ('owner-1','" + reqId + "','" + taskId + "','ANSWER_INTERACTION','" + pending.id() + "','hash-x05a','inputs/x05a.json','DISPATCHING',1,1)");
                return null;
            });
        } finally {
            env.close();
        }

        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), RecordingModel.thresholdRequired(), BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        TaskControlService control = new TaskControlService(db, bridge, new local.agentpannel.application.CommandDispatcher(4));
        try {
            var summary = new StartupRecoveryCoordinator(db, () -> bridge, tasks, control).recoverAll(true, db.schemaVersion());
            var fact = summary.facts().stream().filter(f -> f.requestId().equals("x05a-never-dispatched-answer")).findFirst().orElseThrow();
            assertTrue(List.of("UNKNOWN", "NOT_SUBMITTED").contains(fact.classification()), "expected UNKNOWN/NOT_SUBMITTED without blind resend: " + fact);
            var snap = bridge.confirmationStateMachine().current(taskId).orElseThrow();
            assertEquals(InteractionConfirmationState.SUBMITTING, snap.state(), "unproven dispatch must stay non-confirmed without blind resend");
            // No response signal was written to framework Turn.
            assertTrue(envTurnHasNoAnswer(bridge.turn(taskId)), "framework must not receive blind resend for unproven requestId");

            EvidenceSupport.writeJson("x05/x05-a-result.json", Map.of(
                    "factClassification", fact.classification(),
                    "commandKeptUnconfirmed", snap.state().name(),
                    "blindResendCount", 0,
                    "status", "passed"));
        } finally {
            tasks.close();
            bridge.close();
            db.close();
            lock.close();
        }
    }

    @Test
    void x05BFrameworkAcceptedButLocalResponseLostRestartReconcilesAcceptedAndConfirms() throws Exception {
        M23TestSupport.Env env = M23TestSupport.openFresh("x05b", RecordingModel.thresholdRequired());
        Path ws = env.db.workspace();
        String taskId;
        String answerRequestId = "x05b-answer-accepted-in-fw";
        try {
            taskId = M23TestSupport.createAskTask(env, "x05b-create");
            M23TestSupport.awaitUntil(() -> env.control.syncAndGetDisplay(taskId).displayStatus() == TaskDisplayStatus.WAITING_INPUT, "x05b WAITING_INPUT");
            DurableTurn turn = env.bridge.turn(taskId);
            Interaction pending = turn.pendingInteractions().get(0);
            // Submit respond directly on framework Turn WITHOUT local ACCEPTED write-back (simulate X05-B window) and immediately close.
            turn.respond(answerRequestId, pending.id(), io.agentscope.durable.DurableJson.value(Map.of("threshold", 2)));
            // Persist SUBMITTING state locally (as Phase A did) and leave command DISPATCHING (no local ACCEPTED write).
            ConfirmationCommand cc = new ConfirmationCommand(
                    taskId, turn.sessionKey().namespace(), turn.sessionKey().sessionId(), "main", turn.turnId(),
                    pending.id(), pending.requestId(), answerRequestId,
                    env.control.getDisplayInfo(taskId).inputRevision(),
                    AgentDefinition.DEFINITION_VERSION, "B01", "v1", new local.agentpannel.task.CandidateThreshold(2), TaskToolSurface.ASK_THRESHOLD);
            env.db.writer().submitInternal("clear-form-cache", answerRequestId, c -> {
                c.createStatement().executeUpdate("DELETE FROM interaction WHERE task_id='" + taskId + "' AND snapshot_json='{}'");
                return null;
            });
            new local.agentpannel.persistence.SqliteConfirmationSnapshotStore(env.db).saveIfVersion(
                    new InteractionConfirmationSnapshot(cc, InteractionConfirmationState.SUBMITTING, null, null, null, 1), -1);
            env.db.writer().submitInternal("x05b-cmd-seed", answerRequestId, c -> {
                c.createStatement().executeUpdate(
                        "INSERT INTO command(owner_id, request_id, task_id, kind, target_id, payload_hash, payload_ref, state, created_at, updated_at) "
                                + "VALUES ('owner-1','" + answerRequestId + "','" + taskId + "','ANSWER_INTERACTION','" + pending.id() + "','hash-x05b','inputs/x05b.json','DISPATCHING',1,1)");
                return null;
            });
            // Do NOT call runtime.start() -> stop before framework finishes new run so restart observes pre-projection or committed state.
        } finally {
            env.close();
        }

        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), RecordingModel.thresholdRequired(), BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        TaskControlService control = new TaskControlService(db, bridge, new local.agentpannel.application.CommandDispatcher(4));
        try {
            var summary = new StartupRecoveryCoordinator(db, () -> bridge, tasks, control).recoverAll(true, db.schemaVersion());
            M23TestSupport.awaitUntil(() -> {
                var s = bridge.confirmationStateMachine().current(taskId).orElse(null);
                return s != null && s.state() == InteractionConfirmationState.CONFIRMED;
            }, "X05-B restart confirms via six-element projection");
            var snap = bridge.confirmationStateMachine().current(taskId).orElseThrow();
            assertEquals(2, snap.reviewInput().threshold());
            var cmd = tasks.getCommandRecord("owner-1", answerRequestId);
            assertEquals("APPLIED", cmd.state());
            // Reconcile did NOT re-send a second respond: only 1 respond requestId in public events.
            int respondCount = 0;
            for (var ev : bridge.turn(taskId).listEvents(null, 500).events()) {
                if (ev.data() != null && ev.data().toString().contains(answerRequestId) && "signal.accepted".equals(ev.type())) {
                    respondCount++;
                }
            }
            assertEquals(1, respondCount, "X05-B must not resend duplicate respond");

            EvidenceSupport.writeJson("x05/x05-b-result.json", Map.of(
                    "afterRestartInteractionState", snap.state().name(),
                    "commandState", cmd.state(),
                    "confirmedThreshold", snap.reviewInput().threshold(),
                    "frameworkSignalAcceptedCount", respondCount,
                    "noDuplicateRespond", true,
                    "status", "passed"));
        } finally {
            tasks.close();
            bridge.close();
            db.close();
            lock.close();
        }
    }

    @Test
    void x05CFrameworkEffectiveBeforeBusinessTxCommitRestartAtomicallyProjectsConfirmedAndReviewInput() throws Exception {
        M23TestSupport.Env env = M23TestSupport.openFresh("x05c", RecordingModel.thresholdRequired());
        Path ws = env.db.workspace();
        String taskId;
        try {
            taskId = M23TestSupport.createAskTask(env, "x05c-create");
            M23TestSupport.awaitUntil(() -> env.control.syncAndGetDisplay(taskId).displayStatus() == TaskDisplayStatus.WAITING_INPUT, "x05c WAITING_INPUT");
            DurableTurn turn = env.bridge.turn(taskId);
            Interaction pending = turn.pendingInteractions().get(0);
            String answerRequestId = "x05c-answer";
            // Let framework accept and finish, but ensure business.db has only SUBMITTING (close projector before it projects by stopping bridge before framework runs completion).
            // We stop bridge right after respond accepted (before projector commits).
            turn.respond(answerRequestId, pending.id(), io.agentscope.durable.DurableJson.value(Map.of("threshold", 2)));
            ConfirmationCommand cc = new ConfirmationCommand(
                    taskId, turn.sessionKey().namespace(), turn.sessionKey().sessionId(), "main", turn.turnId(),
                    pending.id(), pending.requestId(), answerRequestId,
                    env.control.getDisplayInfo(taskId).inputRevision(),
                    AgentDefinition.DEFINITION_VERSION, "B01", "v1", new local.agentpannel.task.CandidateThreshold(2), TaskToolSurface.ASK_THRESHOLD);
            env.db.writer().submitInternal("clear-form-cache", answerRequestId, c -> {
                c.createStatement().executeUpdate("DELETE FROM interaction WHERE task_id='" + taskId + "' AND snapshot_json='{}'");
                return null;
            });
            new local.agentpannel.persistence.SqliteConfirmationSnapshotStore(env.db).saveIfVersion(
                    new InteractionConfirmationSnapshot(cc, InteractionConfirmationState.SUBMITTING, null, null, null, 1), -1);
            env.db.writer().submitInternal("x05c-cmd-seed", answerRequestId, c -> {
                c.createStatement().executeUpdate(
                        "INSERT INTO command(owner_id, request_id, task_id, kind, target_id, payload_hash, payload_ref, state, created_at, updated_at) "
                                + "VALUES ('owner-1','" + answerRequestId + "','" + taskId + "','ANSWER_INTERACTION','" + pending.id() + "','hash-x05c','inputs/x05c.json','DISPATCHING',1,1)");
                return null;
            });
        } finally {
            env.close();
        }

        // Restart WITHOUT auto projector first: bridge.reconcileNow runs six-element verification and commits CONFIRMED + review_input atomically.
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), RecordingModel.thresholdRequired(), BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), M23TestSupport.VALIDATOR);
        TaskControlService control = new TaskControlService(db, bridge, new local.agentpannel.application.CommandDispatcher(4));
        try {
            new StartupRecoveryCoordinator(db, () -> bridge, tasks, control).recoverAll(true, db.schemaVersion());
            M23TestSupport.awaitUntil(() -> {
                var s = bridge.confirmationStateMachine().current(taskId).orElse(null);
                return s != null && s.state() == InteractionConfirmationState.CONFIRMED;
            }, "X05-C projected CONFIRMED");
            var snap = bridge.confirmationStateMachine().current(taskId).orElseThrow();
            assertEquals(local.agentpannel.review.ThresholdSource.CONFIRMED_INTERACTION, snap.reviewInput().thresholdSource());
            assertNotNull(snap.reviewInput().confirmationRef());

            // review_input row in SQLite matches frozen ReviewInput and confirmation_ref.
            Map<String, Object> ri = db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery(
                        "SELECT threshold, threshold_source, confirmation_ref FROM review_input WHERE task_id='" + taskId + "'")) {
                    rs.next();
                    return Map.of("threshold", rs.getInt(1), "source", rs.getString(2), "ref", rs.getString(3));
                }
            });
            assertEquals(2, ri.get("threshold"));
            assertEquals("CONFIRMED_INTERACTION", ri.get("source"));
            assertEquals(snap.reviewInput().confirmationRef(), ri.get("ref"));
            // Task resumed and completed on original turn without asking again.
            bridge.turn(taskId).await(Duration.ofSeconds(20)).toCompletableFuture().get(25, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(TurnStatus.SUCCEEDED, bridge.turn(taskId).status().status());
            assertTrue(tasks.evaluateDeliveryDetailed(taskId).delivered());

            EvidenceSupport.writeJson("x05/x05-c-result.json", Map.of(
                    "interactionState", snap.state().name(),
                    "reviewInputRow", ri,
                    "thresholdSource", snap.reviewInput().thresholdSource().name(),
                    "askedAgain", false,
                    "deliveredAfterRestart", true,
                    "status", "passed"));
        } finally {
            tasks.close();
            bridge.close();
            db.close();
            lock.close();
        }
    }

    private static boolean envTurnHasNoAnswer(DurableTurn turn) {
        return turn.pendingInteractions().size() == 1
                && turn.listEvents(null, 200).events().stream().noneMatch(e -> e.data() != null && e.data().toString().contains("never-dispatched-answer"));
    }
}
