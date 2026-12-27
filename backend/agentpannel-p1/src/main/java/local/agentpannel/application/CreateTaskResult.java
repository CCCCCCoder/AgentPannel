package local.agentpannel.application;

public record CreateTaskResult(
        String ownerId,
        String requestId,
        String taskId,
        String sessionKey,
        String turnId,
        String commandState,
        String executionState,
        long revision,
        boolean replayed) {
    public CreateTaskResult asReplayed() {
        return new CreateTaskResult(
                ownerId, requestId, taskId, sessionKey, turnId, commandState, executionState, revision, true);
    }
}