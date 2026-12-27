package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.List;
import java.util.Map;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.domain.ExecutionState;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.domain.TaskDisplayStatusResolver;
import local.agentpannel.domain.TaskSnapshotView;
import local.agentpannel.domain.ToolFailureCategory;
import local.agentpannel.domain.ToolFailureClassifier;
import local.agentpannel.review.ReviewException;
import org.junit.jupiter.api.Test;

class M23StateAndFailureMatrixTest {
    @Test
    void displayEightPriorityRulesAndWaitingIsNotWaitingInput() {
        // Priority 1: UNKNOWN beats DEFINITION_MISSING / CANCELING / SUCCEEDED+DELIVERED
        var p1 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.SUCCEEDED, BlockReason.UNKNOWN, DeliveryState.DELIVERED, true, false, false, "v1"));
        assertEquals(TaskDisplayStatus.NEEDS_RECONCILIATION, p1.status());
        assertEquals(1, p1.matchedPriority());
        var p1Native = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.WAITING, BlockReason.NATIVE_TOOL_RECONCILIATION, DeliveryState.NOT_READY, true, false, false, "v1"));
        assertEquals(TaskDisplayStatus.NEEDS_RECONCILIATION, p1Native.status());

        // Priority 2: DEFINITION_MISSING beats DELIVERY_ERROR / PREPARING / CANCELING
        var p2 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.CANCELING, BlockReason.DEFINITION_MISSING, DeliveryState.PREPARING, true, true, false, "v1"));
        assertEquals(TaskDisplayStatus.DEFINITION_MISSING, p2.status());

        // Priority 3: DELIVERY_ERROR beats PREPARING / CANCELING? (only when not 1/2)
        var p3 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.SUCCEEDED, BlockReason.DELIVERY_CONFLICT, DeliveryState.DELIVERY_FAILED, false, false, false, "v1"));
        assertEquals(TaskDisplayStatus.DELIVERY_ERROR, p3.status());
        var p3Also = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.SUCCEEDED, BlockReason.NONE, DeliveryState.RECONCILING, false, false, false, "v1"));
        assertEquals(TaskDisplayStatus.DELIVERY_ERROR, p3Also.status());

        // Priority 4: DELIVERING beats CANCELING
        var p4 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.CANCELING, BlockReason.NONE, DeliveryState.PREPARING, false, true, false, "v1"));
        assertEquals(TaskDisplayStatus.DELIVERING, p4.status());

        // Priority 5: CANCELING / CANCELED beat WAITING_INPUT / PAUSED / SUCCEEDED+DELIVERED
        var p5 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.CANCELING, BlockReason.USER_INPUT, DeliveryState.NOT_READY, true, true, true, "v1"));
        assertEquals(TaskDisplayStatus.CANCELING, p5.status());
        assertEquals(List.of(), p5.allowedActions());
        var p5Term = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.CANCELED, BlockReason.NONE, DeliveryState.NOT_READY, false, true, false, "v1"));
        assertEquals(TaskDisplayStatus.CANCELED, p5Term.status());

        // Priority 6: WAITING + USER_INPUT + answerable form -> WAITING_INPUT; bare framework WAITING NEVER
        var p6 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.WAITING, BlockReason.USER_INPUT, DeliveryState.NOT_READY, true, false, false, "v1"));
        assertEquals(TaskDisplayStatus.WAITING_INPUT, p6.status());
        assertEquals(List.of("answer", "cancel"), p6.allowedActions());
        var bareWaitingNoForm = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.WAITING, BlockReason.USER_INPUT, DeliveryState.NOT_READY, false, false, false, "v1"));
        assertNotEquals(TaskDisplayStatus.WAITING_INPUT, bareWaitingNoForm.status());
        var waitingAutoTool = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.WAITING, BlockReason.AUTO_TOOL, DeliveryState.NOT_READY, true, false, false, "v1"));
        assertNotEquals(TaskDisplayStatus.WAITING_INPUT, waitingAutoTool.status());
        assertEquals(TaskDisplayStatus.WAITING_AUTO_TOOL, waitingAutoTool.status());

        // Priority 7: PAUSED allows resume/cancel, not answer; RECOVERY_BACKOFF -> WAITING_RECOVERY
        var p7 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.PAUSED, BlockReason.NONE, DeliveryState.NOT_READY, true, false, false, "v1"));
        assertEquals(TaskDisplayStatus.PAUSED, p7.status());
        assertEquals(List.of("resume", "cancel"), p7.allowedActions());
        var p7Rec = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.WAITING, BlockReason.RECOVERY_BACKOFF, DeliveryState.NOT_READY, false, false, false, "v1"));
        assertEquals(TaskDisplayStatus.WAITING_RECOVERY, p7Rec.status());

        // Priority 8: SUCCEEDED + DELIVERED -> COMPLETED (only with no higher rules)
        var p8 = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.SUCCEEDED, BlockReason.NONE, DeliveryState.DELIVERED, false, false, false, "v1"));
        assertEquals(TaskDisplayStatus.COMPLETED, p8.status());
        var s8NotDelivered = TaskDisplayStatusResolver.resolve(new TaskSnapshotView("t", ExecutionState.SUCCEEDED, BlockReason.NONE, DeliveryState.NOT_READY, false, false, false, "v1"));
        assertNotEquals(TaskDisplayStatus.COMPLETED, s8NotDelivered.status());

        // NEEDS_RECONCILIATION never allows automatic retry or resume
        assertFalse(p1.allowedActions().contains("resume"));
        assertFalse(p1.allowedActions().contains("answer"));

        EvidenceSupport.writeJson("m23-state/matrix-result.json", Map.of(
                "p1", p1.status().name(), "p2", p2.status().name(), "p3", p3.status().name(), "p4", p4.status().name(),
                "p5", p5.status().name(), "p6", p6.status().name(), "p7", p7.status().name(), "p8", p8.status().name(),
                "bareWaitingNotWaitingInput", true, "status", "passed"));
    }

    @Test
    void fiveToolFailureCategoriesAndUnknownMappingNeverGeneratesZeroReport() {
        // 1. Transient retryable within budget
        var t1 = ToolFailureClassifier.classify(new ReviewException(ReviewException.Code.TOOL_FAILURE, "temp network"), false, 0, 2);
        assertEquals(ToolFailureCategory.TRANSIENT_RETRYABLE, t1.category());
        assertEquals(true, t1.retryAllowed());
        assertEquals(false, t1.generateReport());
        var t1Exhausted = ToolFailureClassifier.classify(new ReviewException(ReviewException.Code.TOOL_FAILURE, "temp"), false, 2, 2);
        assertEquals(ExecutionState.FAILED, t1Exhausted.executionState());
        assertEquals(false, t1Exhausted.generateReport());

        // 2. Deterministic business rejection (batch missing / incomplete data)
        var t2 = ToolFailureClassifier.classify(new ReviewException(ReviewException.Code.NOT_FOUND, "batch missing"), false, 0, 2);
        assertEquals(ToolFailureCategory.DETERMINISTIC_BUSINESS_REJECTION, t2.category());
        assertEquals(false, t2.retryAllowed());
        var t2Incomplete = ToolFailureClassifier.classify(new ReviewException(ReviewException.Code.INCOMPLETE_DATA, "partial batch"), false, 0, 2);
        assertEquals(ToolFailureCategory.DETERMINISTIC_BUSINESS_REJECTION, t2Incomplete.category());

        // 3. Confirmation timeout NOT effective -> bounded retry or failed, never treated as effect committed
        var t3 = ToolFailureClassifier.classify(new ReviewException(ReviewException.Code.THRESHOLD_NOT_COMMITTED, "not committed"), false, 0, 2);
        assertEquals(ToolFailureCategory.CONFIRMATION_TIMEOUT_NOT_EFFECTIVE, t3.category());

        // 4. Effect may have committed timeout -> UNKNOWN -> NEEDS_RECONCILIATION, never WAITING_INPUT, never auto retry, never FAILED
        var t4 = ToolFailureClassifier.classify(new ReviewException(ReviewException.Code.TOOL_TIMEOUT, "timeout after possible side effect"), false, 0, 3);
        assertEquals(ToolFailureCategory.EFFECT_MAY_HAVE_COMMITTED_TIMEOUT, t4.category());
        assertEquals(BlockReason.UNKNOWN, t4.blockReason());
        assertEquals(TaskDisplayStatus.NEEDS_RECONCILIATION, t4.displayStatus());
        assertFalse(t4.retryAllowed());
        assertFalse(t4.generateReport());

        // 5. Cancellation overlapping execution -> monotonic cancel, never success
        var t5 = ToolFailureClassifier.classify(new ReviewException(ReviewException.Code.TASK_CANCELLED, "cancelled"), true, 0, 2);
        assertEquals(ToolFailureCategory.CANCELLATION_EXECUTION_OVERLAP, t5.category());
        assertFalse(t5.generateReport());

        // Framework enums: ToolExecutionStatus.UNKNOWN, TOOL_OUTCOME_UNCONFIRMED, native-tool-reconciliation
        var fUnknown = ToolFailureClassifier.classifyFrameworkObservation(
                io.agentscope.durable.DurableTypes.ToolExecutionStatus.UNKNOWN, null, null);
        assertEquals(BlockReason.UNKNOWN, fUnknown.blockReason());
        var fUnconfirmed = ToolFailureClassifier.classifyFrameworkObservation(
                io.agentscope.durable.DurableTypes.ToolExecutionStatus.RUNNING,
                io.agentscope.durable.DurableTypes.BlockerKind.TOOL_OUTCOME_UNCONFIRMED, null);
        assertEquals(BlockReason.UNKNOWN, fUnconfirmed.blockReason());
        var fNative = ToolFailureClassifier.classifyFrameworkObservation(
                null, io.agentscope.durable.DurableTypes.BlockerKind.NATIVE_TOOL_RECONCILIATION, "native-tool-reconciliation");
        assertEquals(BlockReason.NATIVE_TOOL_RECONCILIATION, fNative.blockReason());

        EvidenceSupport.writeJson("m23-state/tool-failure-classification.json", Map.of(
                "category1", t1.category().name(), "category2", t2.category().name(), "category3", t3.category().name(),
                "category4", t4.category().name(), "category4Display", t4.displayStatus().name(), "category4RetryAllowed", t4.retryAllowed(),
                "category5", t5.category().name(), "nativeBlockReason", fNative.blockReason().name(), "status", "passed"));
    }
}
