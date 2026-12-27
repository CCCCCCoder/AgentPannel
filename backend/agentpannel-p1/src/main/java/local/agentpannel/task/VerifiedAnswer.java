package local.agentpannel.task;

public record VerifiedAnswer(
        String sessionNamespace,
        String sessionId,
        String threadId,
        String turnId,
        String interactionId,
        String interactionRequestId,
        String answerRequestId,
        int threshold,
        String messageId,
        String resolvedEventId) {
    public VerifiedAnswer {
        sessionNamespace = required(sessionNamespace, "sessionNamespace");
        sessionId = required(sessionId, "sessionId");
        threadId = required(threadId, "threadId");
        if (!"main".equals(threadId)) {
            throw new ConfirmationStateException("verified answer threadId must be main");
        }
        turnId = required(turnId, "turnId");
        interactionId = required(interactionId, "interactionId");
        interactionRequestId = required(interactionRequestId, "interactionRequestId");
        answerRequestId = required(answerRequestId, "answerRequestId");
        messageId = required(messageId, "messageId");
        resolvedEventId = required(resolvedEventId, "resolvedEventId");
    }

    public String confirmationRef() {
        return "interaction:" + interactionId + ":answer:" + answerRequestId;
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new ConfirmationStateException(field + " is required");
        }
        return value;
    }
}
