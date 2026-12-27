package local.agentpannel.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import local.agentpannel.EvidenceSupport;
import local.agentpannel.task.AcceptedAnswerReceipt;
import local.agentpannel.task.CandidateThreshold;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskToolSurface;
import org.junit.jupiter.api.Test;

class SqliteRepositoriesTest {
    @Test
    void partialUniqueIndexRetainsHistoryAndRepositoriesPersistAcrossReopen() throws Exception {
        Path workspace = EvidenceSupport.ensureDirectory("schema-ws-" + System.nanoTime());
        try (BusinessDatabase db = BusinessDatabase.open(workspace)) {
            db.migrate();
            SqliteConfirmationSnapshotStore snapshots = new SqliteConfirmationSnapshotStore(db);
            SqliteTaskCancelStore cancelStore = new SqliteTaskCancelStore(db);

            // Insert parent task row directly via writer tx for FK integrity.
            db.writer().submitInternal("seed-task", "task-i", c -> {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO task(task_id, owner_id, batch_id, data_version, definition_version, input_revision, "
                                + "session_key, session_namespace, session_id, execution_state, goal, tool_surface, created_at, updated_at) "
                                + "VALUES ('task-i','owner-1','B01','v1','def-v1','input-1','ns:task-i','ns','task-i','RUNNING','goal','ASK_THRESHOLD',1,1)")) {
                    ps.executeUpdate();
                }
                return null;
            });

            // Slot 1: interaction-1 PENDING -> SUBMITTING -> CONFIRMED (using answer-1).
            InteractionConfirmationSnapshot s0 = snapshot("interaction-1", "answer-1", InteractionConfirmationState.PENDING, 0L, null);
            assertTrue(snapshots.saveIfVersion(s0, -1).isPresent());
            InteractionConfirmationSnapshot s1 = snapshot("interaction-1", "answer-1", InteractionConfirmationState.SUBMITTING, 1L, null);
            assertTrue(snapshots.saveIfVersion(s1, 0).isPresent());

            // Same active slot cannot be claimed by a different interactionId / requestId.
            InteractionConfirmationSnapshot competing = snapshot("interaction-2", "answer-2", InteractionConfirmationState.PENDING, 0L, null);
            assertThrows(BusinessPersistenceException.class, () -> snapshots.saveIfVersion(competing, -1));

            // Confirm slot 1 with verified answer (writes review_input CONFIRMED_INTERACTION + confirmation_ref).
            InteractionConfirmationSnapshot confirmed1 = snapshot("interaction-1", "answer-1", InteractionConfirmationState.CONFIRMED, 2L, "conf-ref-1");
            assertTrue(snapshots.saveIfVersion(confirmed1, 1).isPresent());

            // Close historical slot 1 (state becomes CLOSED, row retained; close frees active slot by moving snapshot state, then create slot 2).
            // For history retention without deleting rows, transition slot 1 directly to CLOSED via writer SQL as projector close does,
            // then insert a NEW row for interaction-2 (different interaction_id) in the same slot_key.
            db.writer().submitInternal("close-history-slot", "close-1", c -> {
                c.createStatement().executeUpdate(
                        "UPDATE interaction SET state='CLOSED' WHERE task_id='task-i' AND state='CONFIRMED'");
                return null;
            });
            // Old row still exists (not deleted).
            assertTrue(snapshots.findByInteraction("task-i", "interaction-1").isPresent());

            // New slot 2 with interaction-2 in the same Turn/slot_key now succeeds because slot 1 is CLOSED (not in active states).
            InteractionConfirmationSnapshot nextSlot = new InteractionConfirmationSnapshot(
                    command("interaction-2", "answer-2"),
                    InteractionConfirmationState.PENDING, null, null, null, 0);
            assertTrue(snapshots.saveIfVersion(nextSlot, -1).isPresent(), "active slot freed by state transition without deleting history");
            List<InteractionConfirmationSnapshot> history = snapshots.historyForTask("task-i");
            assertTrue(history.size() >= 2);
            assertTrue(history.stream().anyMatch(s -> s.state() == InteractionConfirmationState.CONFIRMED));

            // Cancel store persistence + version monotonicity.
            TaskCancelRecordSaved(saved(cancelStore, "task-i", TaskCancelStatus.CANCEL_REQUESTED, "cancel-req-1", 1));
            assertEquals(1L, cancelStore.find("task-i").orElseThrow().version());
            assertEquals("CANCEL_REQUESTED", db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery("SELECT cancel_status FROM task WHERE task_id='task-i'")) {
                    rs.next();
                    return rs.getString(1);
                }
            }));

            // review_input CHECK verified earlier; verify our confirmed input has confirmation_ref persisted.
            String source = db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery(
                        "SELECT threshold_source || ':' || COALESCE(confirmation_ref,'NULL') FROM review_input WHERE task_id='task-i'")) {
                    return rs.next() ? rs.getString(1) : "MISSING";
                }
            });
            assertTrue(source.startsWith("CONFIRMED_INTERACTION:"), source);

            EvidenceSupport.writeJson("schema/sqlite-repositories-result.json", Map.of(
                    "interactionRowsRetained", history.size(),
                    "competingActiveSlotRejected", true,
                    "nextSlotAfterCloseSucceeded", true,
                    "reviewInputSource", source,
                    "cancelVersionPersisted", cancelStore.find("task-i").orElseThrow().version(),
                    "status", "passed"));
        }
    }

    private static void TaskCancelRecordSaved(local.agentpannel.task.TaskCancelRecord ignored) {}

    private static local.agentpannel.task.TaskCancelRecord saved(
            SqliteTaskCancelStore store, String taskId, TaskCancelStatus status, String req, long version) {
        return store.save(taskId, status, req, version);
    }

    private static ConfirmationCommand command(String interactionId, String answerRequestId) {
        return new ConfirmationCommand(
                "task-i", "ns", "task-i", "main", "turn-1",
                interactionId, "interaction-req-" + interactionId, answerRequestId,
                "input-1", "def-v1", "B01", "v1", new CandidateThreshold(2), TaskToolSurface.ASK_THRESHOLD);
    }

    private static InteractionConfirmationSnapshot snapshot(
            String interactionId, String answerRequestId, InteractionConfirmationState state, long version, String confirmationRef) {
        ConfirmationCommand command = command(interactionId, answerRequestId);
        if (state != InteractionConfirmationState.CONFIRMED) {
            return new InteractionConfirmationSnapshot(command, state, null, null, null, version);
        }
        var verified = new local.agentpannel.task.VerifiedAnswer(
                "ns", "task-i", "main", "turn-1", interactionId, "interaction-req-" + interactionId,
                answerRequestId, 2, "msg-1", "evt-1");
        var input = local.agentpannel.review.ReviewInput.confirmed(
                "task-i", "input-1", "def-v1", "B01", "v1", 2, verified.confirmationRef());
        return new InteractionConfirmationSnapshot(command, state, null, verified, input, version);
    }
}
