package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableTypes.RunView;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import org.junit.jupiter.api.Test;

class DurablePauseResumeTest {
    @Test
    void pausedTurnSurvivesReopenAndResumesOriginalTurnWithPreviousRun() {
        String label = "pause-resume";
        Path backendDir =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/backend");
        Path workspace =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/agent-workspace");
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        AtomicBoolean delayedLookupStarted = new AtomicBoolean();
        AgentScopeAdapter firstAdapter =
                DurableTestSupport.harnessAdapter(
                        RecordingModel.fixture(),
                        () -> input,
                        delayedDataSource(delayedLookupStarted, 1_000),
                        false,
                        false,
                        workspace,
                        false);
        var key = DurableTestSupport.newSessionKey(label);
        String turnId;
        long pausedRevision;
        List<RunView> pausedRuns;
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, firstAdapter)) {
            var session = runtime.createSession(key, AgentDefinition.AGENT_ID);
            var turn = session.submit(label + "-submit", "核对 B01，显式阈值 2。");
            runtime.start();
            DurableTestSupport.awaitCondition(
                    session,
                    () ->
                            turn.status().status() == TurnStatus.RUNNING
                                    && delayedLookupStarted.get()
                                    && turn.listRuns(null, 10).items().stream()
                                            .anyMatch(run -> run.startedAt() != null),
                    "running delayed lookup");
            var pauseReceipt = turn.pause(label + "-pause");
            assertEquals("accepted", pauseReceipt.status());
            DurableTestSupport.await(
                    () -> turn.status().status() == TurnStatus.PAUSED,
                    "turn to reach PAUSED");
            turnId = turn.turnId();
            pausedRevision = turn.status().revision();
            pausedRuns = turn.listRuns(null, 20).items();
            EvidenceSupport.writeJson(
                    "m1-b/pause-resume/01-paused.json",
                    Map.of(
                            "session", key,
                            "turnId", turnId,
                            "pauseReceipt", pauseReceipt,
                            "status", turn.status(),
                            "runs", pausedRuns));
        }

        AgentScopeAdapter recoveredAdapter =
                DurableTestSupport.harnessAdapter(
                        RecordingModel.fixture(),
                        () -> input,
                        BatchDataset.b01V1(),
                        false,
                        false,
                        workspace,
                        false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, recoveredAdapter)) {
            var session = runtime.getSession(key);
            var turn = session.getTurn(turnId);
            assertEquals(TurnStatus.PAUSED, turn.status().status());
            assertEquals(pausedRevision, turn.status().revision());
            runtime.start();
            DurableTestSupport.sleep(350);
            assertEquals(TurnStatus.PAUSED, turn.status().status());
            assertEquals(pausedRevision, turn.status().revision());
            assertEquals(pausedRuns.size(), turn.listRuns(null, 20).items().size());
            assertTrue(
                    turn.listRuns(null, 20).items().stream()
                            .allMatch(run -> run.status().terminal()));

            String previousRunId =
                    turn.listRuns(null, 20).items().stream()
                            .max(java.util.Comparator.comparingLong(RunView::preparedAt))
                            .orElseThrow()
                            .runId();
            var resumeReceipt =
                    turn.resume(label + "-resume", pausedRevision);
            assertEquals("accepted", resumeReceipt.status());
            var terminal =
                    turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
            assertEquals(TurnStatus.SUCCEEDED, terminal.status());
            assertEquals(turnId, turn.result().turnId());
            assertFalse(turn.listRuns(null, 20).items().isEmpty());
            RunView resumed =
                    turn.listRuns(null, 20).items().stream()
                            .max(java.util.Comparator.comparingLong(RunView::preparedAt))
                            .orElseThrow();
            assertNotNull(resumed.previousRunId());
            assertEquals(previousRunId, resumed.previousRunId());

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("session", key);
            evidence.put("turnId", turnId);
            evidence.put("pausedStatus", TurnStatus.PAUSED);
            evidence.put("pausedRevision", pausedRevision);
            evidence.put("remainingPausedAfterReopen", true);
            evidence.put("resumeReceipt", resumeReceipt);
            evidence.put("finalStatus", terminal.status());
            evidence.put("runs", turn.listRuns(null, 30).items());
            evidence.put("resumedRun", resumed);
            EvidenceSupport.writeJson("m1-b/pause-resume/02-resumed.json", evidence);
        }
    }

    private static ReviewDataSource delayedDataSource(
            AtomicBoolean started, long delayMillis) {
        BatchDataset delegate = BatchDataset.b01V1();
        return (batchId, dataVersion) -> {
            started.set(true);
            try {
                Thread.sleep(delayMillis);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            return delegate.lookup(batchId, dataVersion);
        };
    }
}
