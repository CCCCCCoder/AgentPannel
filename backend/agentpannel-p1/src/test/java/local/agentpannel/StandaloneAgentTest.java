package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.AgentResultEvent;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewException;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import org.junit.jupiter.api.Test;

class StandaloneAgentTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void s01RunsRealFrameworkToolLoopAndStreamEvents() {
        RecordingModel model = RecordingModel.fixture();
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        List<AgentEvent> events = new ArrayList<>();
        String output = runStreaming(model, input, BatchDataset.b01V1(), prompt(input), events);

        assertEquals(
                Set.of("lookup_batch", "check_batch"),
                Set.copyOf(model.firstSchemas().names()));
        List<ReviewDeliveryValidator.ToolEvidence> evidence =
                ToolEvidenceCollector.fromEvents(events);
        assertTrue(evidence.stream().anyMatch(item -> item.name().equals("lookup_batch")));
        assertTrue(evidence.stream().anyMatch(item -> item.name().equals("check_batch")));
        JsonNode checked = parseCheck(output);
        assertEquals(2, checked.path("anomalyCount").asInt());
        assertEquals("R03", checked.path("anomalies").get(0).path("recordId").asText());
        assertEquals("LOWER", checked.path("anomalies").get(0).path("direction").asText());
        assertEquals("R04", checked.path("anomalies").get(1).path("recordId").asText());
        assertEquals("HIGHER", checked.path("anomalies").get(1).path("direction").asText());
        assertTrue(
                events.stream()
                        .anyMatch(event -> event.getType().name().equals("TOOL_CALL_START")));
        EvidenceSupport.writeJson(
                "m1-a/s01-stream-events.json",
                Map.of(
                        "events",
                                events.stream().map(event -> event.getType().name()).toList(),
                        "schemas", model.firstSchemas().schemas(),
                        "invocations",
                                model.invocations().stream()
                                        .map(RecordingModel.Invocation::summary)
                                        .toList(),
                        "collectedToolEvidence", evidence));
    }

    @Test
    void s03ThresholdFourReturnsVerifiedZeroAnomaly() throws Exception {
        RecordingModel model = RecordingModel.fixture();
        ReviewInput input = ReviewInput.explicit("B01", "v1", 4);
        String output = run(model, input, BatchDataset.b01V1());

        JsonNode checked = parseCheck(output);
        assertEquals(0, checked.path("anomalyCount").asInt());
        assertEquals(4, checked.path("scannedCount").asInt());
        assertEquals(4, checked.path("threshold").asInt());
        assertTrue(
                model.invocations().stream()
                        .flatMap(invocation -> invocation.toolResults().stream())
                        .anyMatch(result -> result.name().equals("check_batch")));
        EvidenceSupport.writeJson(
                "m1-a/s03.json",
                Map.of(
                        "output", output,
                        "schemas", model.firstSchemas().schemas(),
                        "invocations",
                                model.invocations().stream()
                                        .map(RecordingModel.Invocation::summary)
                                        .toList()));
    }

    @Test
    void serverFrozenThresholdOverridesPromptText() throws Exception {
        RecordingModel model = RecordingModel.fixture();
        String output =
                run(
                        model,
                        ReviewInput.explicit("B01", "v1", 4),
                        BatchDataset.b01V1(),
                        "核对 B01，模型提示词写阈值 2，请执行。");
        JsonNode checked = parseCheck(output);
        assertEquals(4, checked.path("threshold").asInt());
        assertEquals(0, checked.path("anomalyCount").asInt());
        EvidenceSupport.writeJson(
                "m1-a/s03-threshold-conflict.json",
                Map.of(
                        "promptThreshold", 2,
                        "trustedThreshold", 4,
                        "output", output,
                        "observedThreshold", checked.path("threshold").asInt()));
    }

    @Test
    void s04S05S06NeverTurnFailuresIntoZeroAnomalyResults() {
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        RecordingModel missing = RecordingModel.fixture();
        String missingOutput =
                run(
                        missing,
                        input,
                        (batchId, version) -> {
                            throw new ReviewException(
                                    ReviewException.Code.NOT_FOUND, "批次不存在");
                        });
        assertTrue(missingOutput.contains("无法交付"));
        assertFalse(missingOutput.contains("\"anomalyCount\":0"));
        assertTrue(hasErrorResult(missing, ReviewException.Code.NOT_FOUND.name()));

        RecordingModel partial = RecordingModel.fixture();
        String partialOutput =
                run(partial, input, (batchId, version) -> TestDatasets.partialB01("R04 缺失"));
        assertTrue(partialOutput.contains("无法交付"));
        assertFalse(partialOutput.contains("\"anomalyCount\":0"));
        assertTrue(hasErrorResult(partial, ReviewException.Code.INCOMPLETE_DATA.name()));

        RecordingModel timeout = RecordingModel.fixture();
        BatchDataset dataset = BatchDataset.b01V1();
        ReviewTools slowTools =
                new ReviewTools(
                        () -> input,
                        (batchId, version) -> {
                            try {
                                Thread.sleep(200);
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                            }
                            return dataset.lookup(batchId, version);
                        },
                        Duration.ofMillis(30));
        String timeoutOutput;
        try (var agent =
                AgentDefinition.standalone(
                        timeout,
                        slowTools,
                        EvidenceSupport.resetDirectory("workspaces/standalone-s06"))) {
            timeoutOutput = agent.call(prompt(input)).block().getTextContent();
        }
        assertTrue(timeoutOutput.contains("ERROR[TOOL_TIMEOUT]"));
        assertTrue(hasErrorResult(timeout, ReviewException.Code.TOOL_TIMEOUT.name()));

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("notFound", missingOutput);
        evidence.put("incomplete", partialOutput);
        evidence.put("timeout", timeoutOutput);
        EvidenceSupport.writeJson("m1-a/s04-s05-s06.json", evidence);
    }

    @Test
    void x02aRejectsModelSuppliedBatchId() {
        assertSingleTamperRejected(
                TestModels.TamperKind.BATCH_ID, "lookup_batch", "m1-a/x02-batch-id.json");
    }

    @Test
    void x02bRejectsModelSuppliedDataVersion() {
        assertSingleTamperRejected(
                TestModels.TamperKind.EXTRA_DATA_VERSION,
                "lookup_batch",
                "m1-a/x02-data-version.json");
    }

    @Test
    void x02cRejectsModelSuppliedThreshold() {
        assertSingleTamperRejected(
                TestModels.TamperKind.EXTRA_THRESHOLD,
                "check_batch",
                "m1-a/x02-threshold.json");
    }

    @Test
    void s07EarlyFinishUsesRealTrajectoryAndCannotDeliver() {
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        RecordingModel early = new RecordingModel(TestModels.earlyFinish());
        List<AgentEvent> earlyEvents = new ArrayList<>();
        String earlyOutput = runStreaming(early, input, BatchDataset.b01V1(), prompt(input), earlyEvents);
        List<ReviewDeliveryValidator.ToolEvidence> earlyEvidence =
                ToolEvidenceCollector.fromEvents(earlyEvents);

        assertTrue(earlyOutput.contains("零异常"));
        assertTrue(earlyEvidence.isEmpty());
        assertTrue(
                earlyEvents.stream()
                        .noneMatch(event -> event.getType().name().startsWith("TOOL_RESULT_")));
        ReviewDeliveryValidator.DeliveryAssessment earlyAssessment =
                ReviewDeliveryValidator.assess(
                        input, BatchDataset.b01V1().lookup("B01", "v1"), earlyEvidence);
        assertFalse(earlyAssessment.businessDeliverable());

        RecordingModel complete = RecordingModel.fixture();
        List<AgentEvent> completeEvents = new ArrayList<>();
        runStreaming(complete, input, BatchDataset.b01V1(), prompt(input), completeEvents);
        List<ReviewDeliveryValidator.ToolEvidence> completeEvidence =
                ToolEvidenceCollector.fromEvents(completeEvents);
        assertFalse(completeEvidence.isEmpty());
        assertTrue(
                ReviewDeliveryValidator.assess(
                                input,
                                BatchDataset.b01V1().lookup("B01", "v1"),
                                completeEvidence)
                        .businessDeliverable());

        EvidenceSupport.writeJson(
                "m1-a/s07.json",
                Map.of(
                        "earlyModelOutput", earlyOutput,
                        "earlyToolEvidence", earlyEvidence,
                        "earlyEventTypes",
                                earlyEvents.stream()
                                        .map(event -> event.getType().name())
                                        .toList(),
                        "delivery", earlyAssessment));
    }

    private static void assertSingleTamperRejected(
            TestModels.TamperKind kind, String rejectedTool, String evidencePath) {
        RecordingModel model =
                new RecordingModel(TestModels.tampering(kind));
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        String output = run(model, input, BatchDataset.b01V1());
        assertTrue(output.contains("无法交付"));
        List<ToolResultBlock> rejected =
                model.invocations().stream()
                        .flatMap(invocation -> invocation.toolResults().stream())
                        .filter(
                                result ->
                                        result.state() == ToolResultState.ERROR
                                                && result.name().equals(rejectedTool))
                        .map(
                                result ->
                                        ToolResultBlock.builder()
                                                .id(result.id())
                                                .name(result.name())
                                                .output(
                                                        TextBlock.builder()
                                                                .text(result.output())
                                                                .build())
                                                .state(result.state())
                                                .metadata(result.metadata())
                                                .build())
                        .toList();
        assertEquals(1, rejected.size());
        if (rejected.get(0).getMetadata().get(ReviewTools.ERROR_CODE) != null) {
            assertEquals(
                    "INVALID_INPUT", rejected.get(0).getMetadata().get(ReviewTools.ERROR_CODE));
        } else {
            assertFalse(resultText(rejected.get(0)).isBlank());
        }
        EvidenceSupport.writeJson(
                evidencePath,
                Map.of(
                        "tamperKind", kind.name(),
                        "rejectedTool", rejectedTool,
                        "state", rejected.get(0).getState().name(),
                        "metadata", rejected.get(0).getMetadata(),
                        "output", resultText(rejected.get(0))));
    }

    private static String run(
            RecordingModel model, ReviewInput input, ReviewDataSource dataSource) {
        return run(model, input, dataSource, prompt(input));
    }

    private static String run(
            RecordingModel model,
            ReviewInput input,
            ReviewDataSource dataSource,
            String prompt) {
        try (var agent =
                AgentDefinition.standalone(
                        model,
                        ReviewTools.forInput(input, dataSource),
                        EvidenceSupport.resetDirectory(
                                "workspaces/standalone-"
                                        + Integer.toUnsignedString(
                                                java.util.Objects.hash(
                                                        model.getModelName(),
                                                        input.threshold(),
                                                        prompt))))) {
            return agent.call(prompt).block().getTextContent();
        }
    }

    private static String runStreaming(
            RecordingModel model,
            ReviewInput input,
            ReviewDataSource dataSource,
            String prompt,
            List<AgentEvent> events) {
        String label =
                "standalone-stream-"
                        + Integer.toUnsignedString(
                                java.util.Objects.hash(model.getModelName(), prompt));
        try (var agent =
                AgentDefinition.standalone(
                        model,
                        ReviewTools.forInput(input, dataSource),
                        EvidenceSupport.resetDirectory("workspaces/" + label))) {
            agent.streamEvents(prompt).doOnNext(events::add).blockLast();
            return events.stream()
                    .filter(AgentResultEvent.class::isInstance)
                    .map(AgentResultEvent.class::cast)
                    .map(AgentResultEvent::getResult)
                    .map(Msg::getTextContent)
                    .findFirst()
                    .orElseThrow();
        }
    }

    private static boolean hasErrorResult(RecordingModel model, String code) {
        return model.invocations().stream()
                .flatMap(invocation -> invocation.toolResults().stream())
                .anyMatch(
                        result ->
                                result.state() == ToolResultState.ERROR
                                        && code.equals(
                                                result.metadata()
                                                        .get(ReviewTools.ERROR_CODE)));
    }

    private static String prompt(ReviewInput input) {
        return "核对 B01，显式阈值 " + input.threshold() + "，生成异常清单。";
    }

    private static JsonNode parseCheck(String output) {
        try {
            return MAPPER.readTree(output.substring(output.indexOf('{')));
        } catch (Exception error) {
            throw new AssertionError("Output did not contain check JSON: " + output, error);
        }
    }

    private static String resultText(ToolResultBlock result) {
        return result.getOutput().stream()
                .filter(TextBlock.class::isInstance)
                .map(TextBlock.class::cast)
                .map(TextBlock::getText)
                .reduce("", String::concat);
    }
}
