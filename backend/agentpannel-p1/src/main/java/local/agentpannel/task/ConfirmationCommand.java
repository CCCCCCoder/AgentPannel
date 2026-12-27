package local.agentpannel.task;

public record ConfirmationCommand(
        String taskId,
        String sessionNamespace,
        String sessionId,
        String threadId,
        String turnId,
        String interactionId,
        String interactionRequestId,
        String answerRequestId,
        String inputRevision,
        String definitionVersion,
        String batchId,
        String dataVersion,
        CandidateThreshold candidateThreshold,
        TaskToolSurface toolSurface) {
    public ConfirmationCommand {
        taskId = required(taskId, "taskId");
        sessionNamespace = required(sessionNamespace, "sessionNamespace");
        sessionId = required(sessionId, "sessionId");
        threadId = required(threadId, "threadId");
        if (!"main".equals(threadId)) {
            throw new ConfirmationStateException("confirmation must bind to the main thread");
        }
        turnId = required(turnId, "turnId");
        interactionId = required(interactionId, "interactionId");
        interactionRequestId = required(interactionRequestId, "interactionRequestId");
        answerRequestId = required(answerRequestId, "answerRequestId");
        inputRevision = required(inputRevision, "inputRevision");
        definitionVersion = required(definitionVersion, "definitionVersion");
        batchId = required(batchId, "batchId");
        dataVersion = required(dataVersion, "dataVersion");
        if (candidateThreshold == null) {
            throw new ConfirmationStateException("candidateThreshold is required");
        }
        if (toolSurface == null) {
            throw new ConfirmationStateException("toolSurface is required");
        }
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new ConfirmationStateException(field + " is required");
        }
        return value;
    }
}
