package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableTypes.ModelCallView;
import io.agentscope.durable.DurableTypes.RunStatus;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import org.junit.jupiter.api.Test;

class DurableUsageAndBoundaryTest {
    @Test
    void modelCallsExposeIdsKnownUsageAndCompleteness() {
        RunEvidence evidence = run("usage-known", RecordingModel.fixture(true), false);
        assertEquals(TurnStatus.SUCCEEDED, evidence.status());
        assertFalse(evidence.events().isEmpty());
        assertFalse(evidence.modelCalls().isEmpty());
        List<String> callIds =
                evidence.modelCalls().stream().map(ModelCallView::modelCallId).toList();
        assertEquals(callIds.size(), Set.copyOf(callIds).size());
        assertTrue(callIds.stream().allMatch(id -> !id.isBlank()));
        assertTrue(evidence.modelCalls().stream().allMatch(ModelCallView::usageComplete));
        assertTrue(
                evidence.modelCalls().stream()
                        .allMatch(
                                call ->
                                        call.usage() != null
                                                && Long.valueOf(12).equals(call.usage().inputTokens())
                                                && Long.valueOf(3).equals(call.usage().outputTokens())));
        Map<String, Long> started =
                evidence.events().stream()
                        .filter(event -> event.type().equals("model.call.started"))
                        .collect(
                                Collectors.groupingBy(
                                        event -> event.data().path("modelCallId").asText(),
                                        Collectors.counting()));
        Map<String, Long> ended =
                evidence.events().stream()
                        .filter(event -> event.type().equals("model.call.ended"))
                        .collect(
                                Collectors.groupingBy(
                                        event -> event.data().path("modelCallId").asText(),
                                        Collectors.counting()));
        assertEquals(Set.copyOf(callIds), started.keySet());
        assertEquals(started.keySet(), ended.keySet());
        assertTrue(started.values().stream().allMatch(count -> count == 1));
        assertTrue(ended.values().stream().allMatch(count -> count == 1));

        Map<String, Object> output = new LinkedHashMap<>();
        output.put("modelCalls", evidence.modelCalls());
        output.put("modelEvents",
                evidence.events().stream()
                        .filter(event -> event.type().startsWith("model.call."))
                        .map(
                                event ->
                                        Map.of(
                                                "type", event.type(),
                                                "runId", event.runId(),
                                                "data", event.data()))
                        .toList());
        EvidenceSupport.writeJson("m1-b/usage-known.json", output);
    }

    @Test
    void missingUsageIsPersistedAsUnknownWithoutBreakingTheRun() {
        RunEvidence evidence = run("usage-missing", RecordingModel.fixture(false), false);
        assertEquals(TurnStatus.SUCCEEDED, evidence.status());
        assertFalse(evidence.modelCalls().isEmpty());
        for (ModelCallView call : evidence.modelCalls()) {
            assertFalse(call.usageComplete());
            assertTrue(
                    call.usage() == null
                            || call.usage().inputTokens() == null
                            && call.usage().outputTokens() == null);
        }
        EvidenceSupport.writeJson(
                "m1-b/usage-missing.json",
                Map.of(
                        "finalStatus", evidence.status(),
                        "modelCallCount", evidence.modelCalls().size(),
                        "usage", "unknown",
                        "usageComplete", false,
                        "modelCalls", evidence.modelCalls()));
    }

    @Test
    void durableAdapterRejectsLocalAsyncTimeoutOwnership() {
        RunEvidence evidence = run("async-boundary", RecordingModel.fixture(), true);
        assertEquals(TurnStatus.FAILED, evidence.status());
        assertNotNull(evidence.turnError());
        assertTrue(
                evidence.turnError()
                        .contains("Register asynchronous tools and subagents with the execution host"),
                evidence.turnError());
        EvidenceSupport.writeJson(
                "m1-b/async-boundary.json",
                Map.of(
                        "turnStatus", evidence.status(),
                        "error", evidence.turnError(),
                        "modelInvocationCount", evidence.modelCalls().size(),
                        "note",
                                "AgentScopeAdapter forces executionHostHandlesAsyncWork; a builder-supplied local async config is rejected before model inference"));
    }

    private static RunEvidence run(
            String label, RecordingModel model, boolean conflict) {
        Path backendDir =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/backend");
        Path workspace =
                EvidenceSupport.resetDirectory(
                        "m1-b-workspaces/" + label + "/agent-workspace");
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        AgentScopeAdapter adapter =
                DurableTestSupport.harnessAdapter(
                        model,
                        () -> input,
                        BatchDataset.b01V1(),
                        false,
                        false,
                        workspace,
                        conflict);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, adapter)) {
            var session =
                    runtime.createSession(
                            DurableTestSupport.newSessionKey(label),
                            AgentDefinition.AGENT_ID);
            var turn = session.submit(label + "-request", "核对 B01，显式阈值 2。");
            runtime.start();
            var status =
                    turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
            List<ModelCallView> calls =
                    turn.listRuns(null, 100).items().stream()
                            .filter(run -> run.status() == RunStatus.COMPLETED)
                            .flatMap(
                                    candidate ->
                                            turn.listModelCalls(
                                                                    candidate.runId(),
                                                                    null,
                                                                    null,
                                                                    100)
                                                            .items()
                                                            .stream())
                            .toList();
            return new RunEvidence(
                    status.status(),
                    status.error(),
                    calls,
                    turn.listEvents(null, 256).events());
        }
    }

    private record RunEvidence(
            TurnStatus status,
            String turnError,
            List<ModelCallView> modelCalls,
            List<io.agentscope.durable.DurableTypes.PublicEvent> events) {}
}
