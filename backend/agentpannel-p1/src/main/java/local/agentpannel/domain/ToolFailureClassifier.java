package local.agentpannel.domain;

import io.agentscope.durable.DurableTypes.BlockerKind;
import io.agentscope.durable.DurableTypes.ToolExecutionStatus;
import io.agentscope.durable.DurableTypes.WaitCondition;
import local.agentpannel.review.ReviewException;

/** Classifies the 5 ordinary tool failure classes and UNKNOWN/native reconciliation signals. */
public final class ToolFailureClassifier {
    public record Decision(
            ToolFailureCategory category,
            BlockReason blockReason,
            ExecutionState executionState,
            TaskDisplayStatus displayStatus,
            boolean retryAllowed,
            boolean generateReport) {}

    private ToolFailureClassifier() {}

    public static Decision classifyFrameworkObservation(
            ToolExecutionStatus toolStatus,
            BlockerKind blockerKind,
            String waitConditionKey) {
        if (toolStatus == ToolExecutionStatus.UNKNOWN
                || blockerKind == BlockerKind.TOOL_OUTCOME_UNCONFIRMED) {
            return new Decision(
                    ToolFailureCategory.EFFECT_MAY_HAVE_COMMITTED_TIMEOUT,
                    BlockReason.UNKNOWN,
                    ExecutionState.WAITING,
                    TaskDisplayStatus.NEEDS_RECONCILIATION,
                    false,
                    false);
        }
        if (blockerKind == BlockerKind.NATIVE_TOOL_RECONCILIATION
                || (waitConditionKey != null && waitConditionKey.equals(WaitCondition.NATIVE_TOOL_RECONCILIATION))) {
            return new Decision(
                    ToolFailureCategory.NATIVE_TOOL_RECONCILIATION_REQUIRED,
                    BlockReason.NATIVE_TOOL_RECONCILIATION,
                    ExecutionState.WAITING,
                    TaskDisplayStatus.NEEDS_RECONCILIATION,
                    false,
                    false);
        }
        return null;
    }

    public static Decision classify(Throwable error, boolean cancellationRequested, int attemptsSoFar, int maxRetries) {
        if (cancellationRequested || (error instanceof ReviewException re && re.code() == ReviewException.Code.TASK_CANCELLED)) {
            return new Decision(
                    ToolFailureCategory.CANCELLATION_EXECUTION_OVERLAP,
                    BlockReason.NONE,
                    ExecutionState.CANCELING,
                    TaskDisplayStatus.CANCELING,
                    false,
                    false);
        }
        if (error instanceof ReviewException re) {
            return switch (re.code()) {
                case THRESHOLD_NOT_COMMITTED -> new Decision(
                        ToolFailureCategory.CONFIRMATION_TIMEOUT_NOT_EFFECTIVE,
                        BlockReason.RECOVERY_BACKOFF,
                        ExecutionState.WAITING,
                        TaskDisplayStatus.WAITING_RECOVERY,
                        attemptsSoFar < maxRetries,
                        false);
                case TOOL_TIMEOUT -> new Decision(
                        ToolFailureCategory.EFFECT_MAY_HAVE_COMMITTED_TIMEOUT,
                        BlockReason.UNKNOWN,
                        ExecutionState.WAITING,
                        TaskDisplayStatus.NEEDS_RECONCILIATION,
                        false,
                        false);
                case INVALID_INPUT, CORRUPT_DATA, NOT_FOUND, INCOMPLETE_DATA -> new Decision(
                        ToolFailureCategory.DETERMINISTIC_BUSINESS_REJECTION,
                        BlockReason.NONE,
                        ExecutionState.FAILED,
                        TaskDisplayStatus.FAILED,
                        false,
                        false);
                case TOOL_FAILURE -> {
                    if (attemptsSoFar < maxRetries) {
                        yield new Decision(
                                ToolFailureCategory.TRANSIENT_RETRYABLE,
                                BlockReason.RECOVERY_BACKOFF,
                                ExecutionState.WAITING,
                                TaskDisplayStatus.WAITING_RECOVERY,
                                true,
                                false);
                    }
                    yield new Decision(
                            ToolFailureCategory.TRANSIENT_RETRYABLE,
                            BlockReason.NONE,
                            ExecutionState.FAILED,
                            TaskDisplayStatus.FAILED,
                            false,
                            false);
                }
                default -> new Decision(
                        ToolFailureCategory.DETERMINISTIC_BUSINESS_REJECTION,
                        BlockReason.NONE,
                        ExecutionState.FAILED,
                        TaskDisplayStatus.FAILED,
                        false,
                        false);
            };
        }
        // Unclassified timeout after side effects might have happened -> UNKNOWN (never blind retry).
        return new Decision(
                ToolFailureCategory.EFFECT_MAY_HAVE_COMMITTED_TIMEOUT,
                BlockReason.UNKNOWN,
                ExecutionState.WAITING,
                TaskDisplayStatus.NEEDS_RECONCILIATION,
                false,
                false);
    }
}
