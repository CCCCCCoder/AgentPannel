package local.agentpannel.review;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import java.util.List;
import java.util.Map;
import local.agentpannel.TestDatasets;
import org.junit.jupiter.api.Test;

class ReviewToolsTest {
    private static final BatchScope SCOPE =
            new BatchScope("B01", "v1");

    @Test
    void lookupUsesFrozenBatchScopeBeforeAThresholdIsConfirmed() {
        ReviewTools tools =
                ReviewTools.scoped(() -> SCOPE, () -> null, BatchDataset.b01V1());
        ToolResultBlock lookup =
                invoke(tools, "lookup_batch", Map.of("batchId", "B01"));
        ToolResultBlock check = invoke(tools, "check_batch", Map.of());

        assertEquals(ToolResultState.SUCCESS, lookup.getState());
        assertEquals(ToolResultState.ERROR, check.getState());
        assertEquals(
                ReviewException.Code.INVALID_INPUT.name(),
                check.getMetadata().get(ReviewTools.ERROR_CODE));
        assertTrue(output(lookup).contains("\"inputRevision\":\"scope-sha256:"));
    }

    @Test
    void incompleteLookupReturnsStructuredIncompleteDataError() {
        ReviewTools tools =
                ReviewTools.scoped(
                        () -> SCOPE,
                        () -> null,
                        (batchId, version) -> TestDatasets.partialB01("R04 缺失"));
        ToolResultBlock lookup =
                invoke(tools, "lookup_batch", Map.of("batchId", "B01"));

        assertEquals(ToolResultState.ERROR, lookup.getState());
        assertEquals(
                ReviewException.Code.INCOMPLETE_DATA.name(),
                lookup.getMetadata().get(ReviewTools.ERROR_CODE));
    }

    @Test
    void lookupRejectsTamperedFixedBaselineEvenWhenCompleteClaimIsTrue() {
        BatchLookup tampered =
                new BatchLookup(
                        "B01",
                        "v1",
                        3,
                        BatchDataset.B01_V1_RECORDS.subList(0, 3),
                        true,
                        List.of());
        ReviewTools tools =
                ReviewTools.scoped(() -> SCOPE, () -> null, (batchId, version) -> tampered);
        ToolResultBlock lookup =
                invoke(tools, "lookup_batch", Map.of("batchId", "B01"));

        assertEquals(ToolResultState.ERROR, lookup.getState());
        assertEquals(
                ReviewException.Code.CORRUPT_DATA.name(),
                lookup.getMetadata().get(ReviewTools.ERROR_CODE));
    }

    private static ToolResultBlock invoke(
            ReviewTools tools, String name, Map<String, Object> input) {
        AgentTool tool =
                tools.tools().stream()
                        .filter(candidate -> candidate.getName().equals(name))
                        .findFirst()
                        .orElseThrow();
        return tool.callAsync(ToolCallParam.builder().input(input).build()).block();
    }

    private static String output(ToolResultBlock result) {
        return result.getOutput().stream()
                .filter(TextBlock.class::isInstance)
                .map(TextBlock.class::cast)
                .map(TextBlock::getText)
                .reduce("", String::concat);
    }
}
