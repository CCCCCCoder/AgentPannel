package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchScope;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import org.junit.jupiter.api.Test;

class DurableIdempotencyRecoveryTest {
    @Test
    void submitReplayReturnsOriginalTurnAndChangedInputConflicts() {
        Path backendDir =
                EvidenceSupport.resetDirectory(
                        "m1-b-workspaces/idempotent-submit/backend");
        Path workspace =
                EvidenceSupport.resetDirectory(
                        "m1-b-workspaces/idempotent-submit/agent-workspace");
        AgentScopeAdapter adapter =
                DurableTestSupport.harnessAdapter(
                        RecordingModel.fixture(),
                        () -> ReviewInput.explicit("B01", "v1", 2),
                        BatchDataset.b01V1(),
                        false,
                        false,
                        workspace,
                        false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, adapter)) {
            var session =
                    runtime.createSession(
                            DurableTestSupport.newSessionKey("idempotent-submit"),
                            AgentDefinition.AGENT_ID);
            String request = "same-submit-request";
            var first = session.submit(request, "请核对 B01 v1，显式阈值 2。");
            var replay = session.submit(request, "请核对 B01 v1，显式阈值 2。");
            assertEquals(first.turnId(), replay.turnId());

            DurableException conflict =
                    assertThrows(
                            DurableException.class,
                            () -> session.submit(request, "请核对 B01 v1，显式阈值 4。"));
            assertEquals(DurableException.Code.CONFLICT, conflict.code());
            EvidenceSupport.writeJson(
                    "m1-b/idempotency-submit.json",
                    Map.of(
                            "requestId", request,
                            "firstTurnId", first.turnId(),
                            "replayTurnId", replay.turnId(),
                            "sameTurn", first.turnId().equals(replay.turnId()),
                            "conflictCode", conflict.code().name()));
        }
    }

    @Test
    void waitingInteractionSurvivesRestartAndContinuesOriginalTurn() {
        String label = "idempotent-recovery";
        Path backendDir =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/backend");
        Path workspace =
                EvidenceSupport.resetDirectory(
                        "m1-b-workspaces/" + label + "/agent-workspace");
        var key = DurableTestSupport.newSessionKey(label);
        AtomicReference<ReviewInput> trusted = new AtomicReference<>();
        BatchScope scope =
                new BatchScope(BatchDataset.B01_ID, BatchDataset.B01_VERSION);
        String turnId;
        String interactionId;
        String interactionRequestId;
        AgentScopeAdapter firstAdapter =
                DurableTestSupport.scopedHarnessAdapter(
                        RecordingModel.thresholdRequired(),
                        () -> scope,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        workspace,
                        false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, firstAdapter)) {
            var session = runtime.createSession(key, AgentDefinition.AGENT_ID);
            var turn = session.submit("recovery-submit", "核对 B01，生成异常清单");
            runtime.start();
            DurableTestSupport.awaitPending(session, turn);
            turnId = turn.turnId();
            interactionId = turn.pendingInteractions().get(0).id();
            interactionRequestId = turn.pendingInteractions().get(0).requestId();
        }

        AgentScopeAdapter secondAdapter =
                DurableTestSupport.scopedHarnessAdapter(
                        RecordingModel.thresholdRequired(),
                        () -> scope,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        workspace,
                        false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, secondAdapter)) {
            var session = runtime.getSession(key);
            var turn = session.getTurn(turnId);
            assertEquals(interactionId, turn.pendingInteractions().get(0).id());
            assertNull(trusted.get());
            var receipt =
                    turn.respond(
                            "recovery-respond",
                            interactionId,
                            DurableJson.value(Map.of("threshold", 2)));
            assertEquals("accepted", receipt.status());
            runtime.start();
            var result =
                    turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
            assertEquals(TurnStatus.SUCCEEDED, result.status());
            assertEquals(turnId, turn.result().turnId());
            assertTrue(turn.pendingInteractions().isEmpty());
            var runs =
                    turn.listRuns(null, 10).items().stream()
                            .sorted(
                                    java.util.Comparator.comparingLong(
                                            io.agentscope.durable.DurableTypes.RunView::preparedAt))
                            .toList();
            assertTrue(runs.size() >= 2);
            assertNotNull(runs.get(runs.size() - 1).previousRunId());
            AnswerCredentialVerifier.verify(
                    session.history(null, 128),
                    turn.listEvents(null, 256),
                    key,
                    turnId,
                    interactionId,
                    interactionRequestId,
                    "recovery-respond",
                    2);
            assertNull(trusted.get());
            EvidenceSupport.writeJson(
                    "m1-b/idempotency-recovery.json",
                    Map.of(
                            "session", key,
                            "turnId", turnId,
                            "interactionId", interactionId,
                            "receipt", receipt,
                            "finalStatus", result.status(),
                            "runCount", runs.size(),
                            "resumedRun", runs.get(runs.size() - 1),
                            "trustedInput", "null",
                            "credentialVerified", true));
        }
    }
}
