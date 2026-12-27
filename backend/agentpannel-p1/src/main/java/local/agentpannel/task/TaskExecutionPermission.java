package local.agentpannel.task;

import java.util.concurrent.CompletableFuture;

public interface TaskExecutionPermission {
    enum RuleExecutionDecision {
        GRANTED,
        CANCEL_PENDING,
        CANCELLED
    }

    default RuleExecutionDecision decideRuleExecution(
            String taskId, String turnId, String runId, String toolCallId) {
        return tryAcquireRuleExecution(taskId, turnId, runId, toolCallId)
                ? RuleExecutionDecision.GRANTED
                : RuleExecutionDecision.CANCELLED;
    }

    boolean tryAcquireRuleExecution(
            String taskId, String turnId, String runId, String toolCallId);

    boolean isExecutionPermitted(String taskId);

    default CompletableFuture<Boolean> awaitTemporaryCancelResolution(String taskId) {
        return CompletableFuture.completedFuture(isExecutionPermitted(taskId));
    }
}
