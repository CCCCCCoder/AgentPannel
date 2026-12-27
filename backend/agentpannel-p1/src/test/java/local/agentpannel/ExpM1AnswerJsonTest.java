package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableTypes.CommandReceipt;
import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.HistoryPage;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.RunView;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchScope;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ExpM1AnswerJsonTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String PROMPT = "核对 B01，生成异常清单";
    private static final BatchScope SCOPE =
            new BatchScope(BatchDataset.B01_ID, BatchDataset.B01_VERSION);

    @Test
    void expM1AnswerJsonAVerifiesAppliedResponseAfterReopenWithoutFreezingInput() {
        SourceFlow flow = runUnfrozenAnswerFlow("exp-m1-answer-json-a", 2);

        assertEquals(TurnStatus.SUCCEEDED, flow.terminal());
        assertNull(flow.trustedInput());
        assertEquals(2, flow.verified().threshold());
        assertEquals("main", flow.pending().threadId());
        assertEquals("external_execution", flow.pending().kind());
        assertFalse(flow.pending().automatic());
        assertEquals("ask_user", flow.pending().call().path("name").asText());
        assertEquals("threshold", flow.pending().call().path("arguments").path("field").asText());
        assertFalse(flow.pending().call().path("arguments").has("answer"));

        assertEquals("accepted", flow.receipt().status());
        assertEquals("RESPOND", flow.receipt().operation());
        assertNotNull(flow.resumedRun().previousRunId());
        assertTrue(
                flow.runs().stream()
                        .anyMatch(run -> run.runId().equals(flow.resumedRun().previousRunId())));
        assertEquals(0, flow.readbackModelInvocations());

        RecordingModel.ToolResultObservation askResult =
                flow.resumedModel().invocations().stream()
                        .flatMap(invocation -> invocation.toolResults().stream())
                        .filter(result -> result.name().equals("ask_user"))
                        .findFirst()
                        .orElseThrow();
        assertEquals(ToolResultState.SUCCESS, askResult.state());
        assertEquals("{\"threshold\":2}", askResult.output());
        RecordingModel.ToolResultObservation checkResult =
                flow.resumedModel().invocations().stream()
                        .flatMap(invocation -> invocation.toolResults().stream())
                        .filter(result -> result.name().equals("check_batch"))
                        .reduce((first, second) -> second)
                        .orElseThrow();
        assertEquals(ToolResultState.ERROR, checkResult.state());
        assertEquals("INVALID_INPUT", checkResult.metadata().get(ReviewTools.ERROR_CODE));
        assertTrue(flow.verified().answerRequestId().startsWith("exp-m1-answer-json-a-"));
    }

    @Test
    void expM1AnswerJsonBRejectsCheckWhenNoConfirmedThresholdExists() {
        ReviewTools tools =
                ReviewTools.scoped(() -> SCOPE, () -> null, BatchDataset.b01V1());
        AgentTool check =
                tools.tools().stream()
                        .filter(tool -> tool.getName().equals("check_batch"))
                        .findFirst()
                        .orElseThrow();
        var result =
                check.callAsync(ToolCallParam.builder().input(Map.of()).build()).block();
        assertNotNull(result);
        assertEquals(ToolResultState.ERROR, result.getState());
        assertEquals(
                "INVALID_INPUT", result.getMetadata().get(ReviewTools.ERROR_CODE));
        assertFalse(result.getState() == ToolResultState.SUCCESS);
        EvidenceSupport.writeJson(
                "m1-b/exp-m1-answer-json/04-unconfirmed-check-rejected.json",
                Map.of(
                        "state", result.getState().name(),
                        "metadata", result.getMetadata(),
                        "successEvidenceProduced", false));
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 4})
    void expM1AnswerJsonBFreezesOnlyVerifiedThresholdThenSchedulesRealTools(int threshold)
            throws Exception {
        SourceFlow flow =
                runUnfrozenAnswerFlow(
                        "exp-m1-answer-json-b-threshold-" + threshold, threshold);
        assertNull(flow.trustedInput());
        assertEquals(threshold, flow.verified().threshold());

        ReviewInput frozen =
                ReviewInput.confirmed(
                        BatchDataset.B01_ID,
                        BatchDataset.B01_VERSION,
                        flow.verified().threshold(),
                        "interaction:" + flow.verified().interactionId());
        RecordingModel model = RecordingModel.fixture();
        String output;
        try (var agent =
                AgentDefinition.standalone(
                        model,
                        ReviewTools.forInput(frozen, BatchDataset.b01V1()),
                        EvidenceSupport.resetDirectory(
                                "workspaces/exp-m1-answer-json-b-tools-" + threshold))) {
            output = agent.call(PROMPT).block().getTextContent();
        }

        JsonNode checked = parseCheck(output);
        assertEquals(threshold, checked.path("threshold").asInt());
        assertEquals(4, checked.path("scannedCount").asInt());
        if (threshold == 2) {
            assertEquals(2, checked.path("anomalyCount").asInt());
            JsonNode anomalies = checked.path("anomalies");
            assertEquals("R03", anomalies.get(0).path("recordId").asText());
            assertEquals(76, anomalies.get(0).path("actual").asInt());
            assertEquals(80, anomalies.get(0).path("expected").asInt());
            assertEquals(4, anomalies.get(0).path("difference").asLong());
            assertEquals("LOWER", anomalies.get(0).path("direction").asText());
            assertEquals("R04", anomalies.get(1).path("recordId").asText());
            assertEquals(53, anomalies.get(1).path("actual").asInt());
            assertEquals(50, anomalies.get(1).path("expected").asInt());
            assertEquals(3, anomalies.get(1).path("difference").asLong());
            assertEquals("HIGHER", anomalies.get(1).path("direction").asText());
        } else {
            assertEquals(0, checked.path("anomalyCount").asInt());
            assertEquals(0, checked.path("anomalies").size());
        }
        assertEquals(
                java.util.Set.of("lookup_batch", "check_batch"),
                java.util.Set.copyOf(
                        model.invocations().stream()
                        .map(invocation -> invocation.schemas().names())
                        .reduce((first, second) -> second)
                        .orElseThrow()));

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("sourceVerifiedCredential", flow.verified());
        evidence.put("frozenReviewInput", frozen);
        evidence.put(
                "modelInvocations",
                model.invocations().stream().map(RecordingModel.Invocation::summary).toList());
        evidence.put("output", output);
        evidence.put("parsedCheck", checked);
        EvidenceSupport.writeJson(
                "m1-b/exp-m1-answer-json/b-threshold-" + threshold + "-verified-tools.json",
                evidence);
    }

    private SourceFlow runUnfrozenAnswerFlow(String label, int answerThreshold) {
        String submitRequestId = label + "-submit";
        String answerRequestId = label + "-respond";
        Path backendDir =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/backend");
        Path agentWorkspace =
                EvidenceSupport.resetDirectory(
                        "m1-b-workspaces/" + label + "/agent-workspace");
        SessionKey sessionKey = DurableTestSupport.newSessionKey(label);
        AtomicReference<ReviewInput> trusted = new AtomicReference<>();

        RecordingModel firstModel = RecordingModel.thresholdRequired();
        AgentScopeAdapter firstAdapter =
                DurableTestSupport.scopedHarnessAdapter(
                        firstModel,
                        () -> SCOPE,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        agentWorkspace,
                        false);
        Interaction pending;
        String turnId;
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, firstAdapter)) {
            var session = runtime.createSession(sessionKey, AgentDefinition.AGENT_ID);
            var turn = session.submit(submitRequestId, PROMPT);
            runtime.start();
            DurableTestSupport.awaitPending(session, turn);
            pending = turn.pendingInteractions().get(0);
            turnId = turn.turnId();
            assertEquals("main", pending.threadId());
            assertEquals(turnId, pending.turnId());
            EvidenceSupport.writeJson(
                    "m1-b/exp-m1-answer-json/"
                            + label
                            + "/01-pending-interaction.json",
                    Map.of(
                            "session", sessionKey,
                            "turnId", turnId,
                            "interaction", pending,
                            "turnStatus", turn.status(),
                            "trustedInput", "null"));
        }

        RecordingModel resumedModel = RecordingModel.thresholdRequired();
        AgentScopeAdapter resumedAdapter =
                DurableTestSupport.scopedHarnessAdapter(
                        resumedModel,
                        () -> SCOPE,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        agentWorkspace,
                        false);
        CommandReceipt receipt;
        List<RunView> runs;
        EventPage events;
        HistoryPage history;
        TurnStatus terminal;
        AnswerCredentialVerifier.VerifiedAnswer verified;
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, resumedAdapter)) {
            var session = runtime.getSession(sessionKey);
            var turn = session.getTurn(turnId);
            assertEquals(pending.id(), turn.pendingInteractions().get(0).id());
            receipt =
                    turn.respond(
                            answerRequestId,
                            pending.id(),
                            DurableJson.value(Map.of("threshold", answerThreshold)));
            assertEquals("accepted", receipt.status());
            runtime.start();
            var terminalView =
                    turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
            terminal = terminalView.status();
            assertEquals(TurnStatus.SUCCEEDED, terminal);
            assertTrue(turn.pendingInteractions().isEmpty());
            runs =
                    turn.listRuns(null, 20).items().stream()
                            .sorted(Comparator.comparingLong(RunView::preparedAt))
                            .toList();
            events = turn.listEvents(null, 256);
            history = session.history(null, 256);
            assertTrue(runs.size() >= 2);
            assertNotNull(runs.get(runs.size() - 1).previousRunId());

            verified =
                    AnswerCredentialVerifier.verify(
                            history,
                            events,
                            sessionKey,
                            turnId,
                            pending.id(),
                            pending.requestId(),
                            answerRequestId,
                            answerThreshold);
            EvidenceSupport.writeJson(
                    "m1-b/exp-m1-answer-json/"
                            + label
                            + "/02-respond-and-complete.json",
                    Map.of(
                            "session", sessionKey,
                            "threadId", pending.threadId(),
                            "turnId", turnId,
                            "interaction", pending,
                            "commandReceipt", receipt,
                            "runs", runs,
                            "events", eventMaps(events),
                            "history", history.items(),
                            "verifiedCredential", verified,
                            "trustedInput", "null"));
        }
        return finishReadback(
                label,
                backendDir,
                agentWorkspace,
                sessionKey,
                turnId,
                pending,
                answerRequestId,
                answerThreshold,
                trusted,
                firstModel,
                resumedModel,
                receipt,
                runs,
                events,
                history,
                terminal,
                verified);
    }

    private SourceFlow finishReadback(
            String label,
            Path backendDir,
            Path agentWorkspace,
            SessionKey sessionKey,
            String turnId,
            Interaction pending,
            String answerRequestId,
            int threshold,
            AtomicReference<ReviewInput> trusted,
            RecordingModel firstModel,
            RecordingModel resumedModel,
            CommandReceipt receipt,
            List<RunView> runs,
            EventPage events,
            HistoryPage history,
            TurnStatus terminal,
            AnswerCredentialVerifier.VerifiedAnswer verified) {
        RecordingModel restartModel = RecordingModel.thresholdRequired();
        AgentScopeAdapter restartAdapter =
                DurableTestSupport.scopedHarnessAdapter(
                        restartModel,
                        () -> SCOPE,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        agentWorkspace,
                        false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, restartAdapter)) {
            var session = runtime.getSession(sessionKey);
            var turn = session.getTurn(turnId);
            EventPage restartEvents = turn.listEvents(null, 256);
            HistoryPage restartHistory = session.history(null, 256);
            assertEquals(TurnStatus.SUCCEEDED, turn.status().status());
            assertTrue(turn.pendingInteractions().isEmpty());
            AnswerCredentialVerifier.verify(
                    restartHistory,
                    restartEvents,
                    sessionKey,
                    turnId,
                    pending.id(),
                    pending.requestId(),
                    answerRequestId,
                    threshold);
            assertTrue(restartModel.invocations().isEmpty());
            EvidenceSupport.writeJson(
                    "m1-b/exp-m1-answer-json/" + label + "/03-reopen-readback.json",
                    Map.of(
                            "session", sessionKey,
                            "turnId", turnId,
                            "status", turn.status(),
                            "events", eventMaps(restartEvents),
                            "history", restartHistory.items(),
                            "modelInvocations", restartModel.invocations().size()));
        }
        return new SourceFlow(
                pending,
                receipt,
                turnId,
                terminal,
                runs,
                resumedModel,
                firstModel.invocations().size(),
                restartModel.invocations().size(),
                verified,
                trusted.get());
    }

    private static List<Map<String, Object>> eventMaps(EventPage page) {
        List<Map<String, Object>> values = new ArrayList<>();
        for (PublicEvent event : page.events()) {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("eventId", event.eventId());
            value.put("session", event.session());
            value.put("threadId", event.threadId());
            value.put("turnId", event.turnId());
            value.put("runId", event.runId());
            value.put("stepId", event.stepId());
            value.put("sequence", event.sequence());
            value.put("cursor", event.cursor());
            value.put("type", event.type());
            value.put("data", event.data());
            values.add(value);
        }
        return values;
    }

    private static JsonNode parseCheck(String output) throws Exception {
        int start = output.indexOf('{');
        assertTrue(start >= 0, output);
        return MAPPER.readTree(output.substring(start));
    }

    private record SourceFlow(
            Interaction pending,
            CommandReceipt receipt,
            String turnId,
            TurnStatus terminal,
            List<RunView> runs,
            RecordingModel resumedModel,
            int firstModelInvocations,
            int readbackModelInvocations,
            AnswerCredentialVerifier.VerifiedAnswer verified,
            ReviewInput trustedInput) {
        private RunView resumedRun() {
            return runs.get(runs.size() - 1);
        }
    }
}
