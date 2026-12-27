package local.agentpannel.task;

public record AcceptedAnswerReceipt(
        String requestId,
        String turnId,
        String operation,
        String status,
        String cursor,
        Long acceptedAt) {
    public AcceptedAnswerReceipt {
        if (requestId == null || requestId.isBlank()) {
            throw new ConfirmationStateException("accepted receipt requestId is required");
        }
        if (turnId == null || turnId.isBlank()) {
            throw new ConfirmationStateException("accepted receipt turnId is required");
        }
        if (status == null || status.isBlank()) {
            throw new ConfirmationStateException("accepted receipt status is required");
        }
    }
}
