package local.agentpannel.review;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import local.agentpannel.review.ReviewDeliveryValidator.ToolEvidence;
import local.agentpannel.review.ReviewDeliveryValidator.ToolState;
import org.junit.jupiter.api.Test;

class ReviewDeliveryValidatorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final ReviewInput INPUT =
            ReviewInput.explicit("B01", "v1", 2);

    @Test
    void dv01RejectsThresholdTwentyMasqueradingAsTwo() throws Exception {
        Fixture fixture = fixture();
        ToolEvidence check =
                rewrite(fixture.check(), "check_batch", node -> node.put("threshold", 20));
        assertRejected(List.of(fixture.lookup(), check));
    }

    @Test
    void dv02CorrectEvidenceRefWithTamperedAnomalyCountIsRejected() throws Exception {
        Fixture fixture = fixture();
        ToolEvidence check =
                rewrite(fixture.check(), "check_batch", node -> node.put("anomalyCount", 1));
        assertRejected(List.of(fixture.lookup(), check));
    }

    @Test
    void dv03TamperedScannedCountIsRejected() throws Exception {
        Fixture fixture = fixture();
        ToolEvidence check =
                rewrite(fixture.check(), "check_batch", node -> node.put("scannedCount", 3));
        assertRejected(List.of(fixture.lookup(), check));
    }

    @Test
    void dv04DirectionTamperingIsRejected() throws Exception {
        Fixture fixture = fixture();
        ToolEvidence check =
                rewrite(
                        fixture.check(),
                        "check_batch",
                        node ->
                                ((ObjectNode) node.get("anomalies").get(0))
                                        .put("direction", "HIGHER"));
        assertRejected(List.of(fixture.lookup(), check));
    }

    @Test
    void dv05IncompleteLookupIsRejected() throws Exception {
        Fixture fixture = fixture();
        ToolEvidence lookup =
                rewrite(
                        fixture.lookup(),
                        "lookup_batch",
                        node -> {
                            node.put("complete", false);
                            node.putArray("issues").add("R04 缺失");
                        });
        assertRejected(List.of(lookup, fixture.check()));
    }

    @Test
    void dv06DifferentInputRevisionOrVersionIsRejected() throws Exception {
        Fixture fixture = fixture();
        ToolEvidence changedRevision =
                rewrite(
                        fixture.lookup(),
                        "lookup_batch",
                        node -> node.put("inputRevision", "scope-sha256:other"));
        assertRejected(List.of(changedRevision, fixture.check()));

        ToolEvidence changedVersion =
                rewrite(
                        fixture.lookup(),
                        "lookup_batch",
                        node -> node.put("dataVersion", "v2"));
        assertRejected(List.of(changedVersion, fixture.check()));
    }

    @Test
    void dv07ErrorOrNonTerminalToolEvidenceIsRejected() {
        Fixture fixture = fixture();
        ToolEvidence error =
                new ToolEvidence(
                        fixture.check().toolCallId(),
                        fixture.check().name(),
                        ToolState.ERROR,
                        fixture.check().content(),
                        fixture.check().inputRevision());
        assertRejected(List.of(fixture.lookup(), error));

        ToolEvidence nonTerminal =
                new ToolEvidence(
                        fixture.lookup().toolCallId(),
                        fixture.lookup().name(),
                        ToolState.NON_TERMINAL,
                        fixture.lookup().content(),
                        fixture.lookup().inputRevision());
        assertRejected(List.of(nonTerminal, fixture.check()));
    }

    @Test
    void dv08EmptyTrajectoryIsRejected() {
        assertFalse(
                ReviewDeliveryValidator.assess(
                                INPUT,
                                BatchDataset.b01V1().lookup("B01", "v1"),
                                List.of())
                        .businessDeliverable());
    }

    @Test
    void dv09ExactlyMatchingLookupAndCheckEvidenceAllowsBusinessDelivery() {
        Fixture fixture = fixture();
        ReviewDeliveryValidator.DeliveryAssessment assessment =
                ReviewDeliveryValidator.assess(
                        INPUT,
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        List.of(fixture.lookup(), fixture.check()));
        assertTrue(assessment.businessDeliverable(), assessment.reason());
        assertFalse(assessment.planSynchronized());
    }

    @Test
    void dv10IncompleteOrMissingTodoDoesNotBlockBusinessDeliveryButPlanIsNotSynchronized() {
        Fixture fixture = fixture();
        ReviewDeliveryValidator.DeliveryAssessment missing =
                ReviewDeliveryValidator.assess(
                        INPUT,
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        List.of(fixture.lookup(), fixture.check()));
        assertTrue(missing.businessDeliverable());
        assertFalse(missing.planSynchronized());

        ToolEvidence incompleteTodo =
                new ToolEvidence(
                        "call_todo_1",
                        "todo_write",
                        ToolState.SUCCESS,
                        "2 open todo(s):\n- [~] 查询冻结批次\n- [ ] 执行确定性核对",
                        null);
        ReviewDeliveryValidator.DeliveryAssessment incomplete =
                ReviewDeliveryValidator.assess(
                        INPUT,
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        List.of(fixture.lookup(), fixture.check(), incompleteTodo));
        assertTrue(incomplete.businessDeliverable());
        assertFalse(incomplete.planSynchronized());

        ToolEvidence completedTodo =
                new ToolEvidence(
                        "call_todo_2",
                        "todo_write",
                        ToolState.SUCCESS,
                        "0 open todo(s):\n- [x] 查询冻结批次\n- [x] 执行确定性核对",
                        null);
        ReviewDeliveryValidator.DeliveryAssessment completed =
                ReviewDeliveryValidator.assess(
                        INPUT,
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        List.of(
                                fixture.lookup(),
                                fixture.check(),
                                incompleteTodo,
                                completedTodo));
        assertTrue(completed.businessDeliverable());
        assertTrue(completed.planSynchronized());
    }

    @Test
    void dv11BoundEvidenceMustMatchFrameworkRunAndToolCallAcrossRuns() {
        Fixture fixture = fixture();
        ExecutionContext lookupContext =
                context(INPUT, "turn-dv11", "run-dv11-lookup");
        ExecutionContext checkContext =
                context(INPUT, "turn-dv11", "run-dv11-check");
        ToolEvidence lookup = bound(fixture.lookup(), lookupContext);
        ToolEvidence check = bound(fixture.check(), checkContext);
        java.util.function.Function<String, ReviewDeliveryValidator.ResolvedToolExecution>
                actual =
                        toolCallId ->
                                new ReviewDeliveryValidator.ResolvedToolExecution(
                                        "turn-dv11",
                                        toolCallId.equals(lookup.toolCallId())
                                                ? lookupContext.runId()
                                                : checkContext.runId());
        ReviewDeliveryValidator.DeliveryAssessment accepted =
                ReviewDeliveryValidator.assessBound(
                        INPUT,
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        List.of(lookup, check),
                        "turn-dv11",
                        actual);
        assertTrue(accepted.businessDeliverable(), accepted.reason());

        ReviewDeliveryValidator.DeliveryAssessment forged =
                ReviewDeliveryValidator.assessBound(
                        INPUT,
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        List.of(lookup, check),
                        "turn-dv11",
                        toolCallId ->
                                new ReviewDeliveryValidator.ResolvedToolExecution(
                                        "turn-dv11", "run-not-executed"));
        assertFalse(forged.businessDeliverable());
    }

    private static Fixture fixture() {
        ReviewTools tools =
                ReviewTools.forInput(INPUT, BatchDataset.b01V1());
        String lookup = tool(tools, "lookup_batch", Map.of("batchId", "B01"));
        String check = tool(tools, "check_batch", Map.of());
        return new Fixture(
                evidence("call_lookup_1", "lookup_batch", lookup),
                evidence("call_check_1", "check_batch", check));
    }

    private static ToolEvidence evidence(String id, String name, String content) {
        return new ToolEvidence(
                id,
                name,
                ToolState.SUCCESS,
                content,
                ReviewDeliveryValidator.inputRevisionFromContent(content));
    }

    private static String tool(ReviewTools tools, String name, Map<String, Object> input) {
        AgentTool tool =
                tools.tools().stream()
                        .filter(candidate -> candidate.getName().equals(name))
                        .findFirst()
                        .orElseThrow();
        ToolResultBlock result =
                tool.callAsync(
                                ToolCallParam.builder()
                                        .input(input)
                                        .build())
                        .block();
        if (result == null || result.getState() != io.agentscope.core.message.ToolResultState.SUCCESS) {
            throw new AssertionError("Tool fixture failed: " + name + " -> " + result);
        }
        return result.getOutput().stream()
                .filter(TextBlock.class::isInstance)
                .map(TextBlock.class::cast)
                .map(TextBlock::getText)
                .reduce("", String::concat);
    }

    private static ToolEvidence rewrite(
            ToolEvidence original,
            String name,
            java.util.function.Consumer<ObjectNode> change)
            throws Exception {
        ObjectNode node = (ObjectNode) MAPPER.readTree(original.content());
        change.accept(node);
        String content = MAPPER.writeValueAsString(node);
        return new ToolEvidence(
                original.toolCallId(),
                name,
                ToolState.SUCCESS,
                content,
                ReviewDeliveryValidator.inputRevisionFromContent(content));
    }

    private static void assertRejected(List<ToolEvidence> evidence) {
        ReviewDeliveryValidator.DeliveryAssessment assessment =
                ReviewDeliveryValidator.assess(
                        INPUT,
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        evidence);
        assertFalse(assessment.businessDeliverable(), assessment.reason());
    }

    private static ExecutionContext context(
            ReviewInput input, String turnId, String runId) {
        return new ExecutionContext(
                input.taskId(),
                turnId,
                runId,
                input.inputRevision(),
                input.definitionVersion());
    }

    private static ToolEvidence bound(
            ToolEvidence original, ExecutionContext context) {
        return new ToolEvidence(
                original.toolCallId(),
                original.name(),
                original.state(),
                original.content(),
                original.inputRevision(),
                context);
    }

    private record Fixture(ToolEvidence lookup, ToolEvidence check) {}
}
