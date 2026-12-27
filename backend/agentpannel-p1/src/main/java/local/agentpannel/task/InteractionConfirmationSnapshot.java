package local.agentpannel.task;

import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ThresholdSource;

public record InteractionConfirmationSnapshot(
        ConfirmationCommand command,
        InteractionConfirmationState state,
        AcceptedAnswerReceipt acceptedReceipt,
        VerifiedAnswer verifiedAnswer,
        ReviewInput reviewInput,
        long version) {
    public InteractionConfirmationSnapshot {
        if (command == null || state == null) {
            throw new ConfirmationStateException("confirmation command and state are required");
        }
        if (version < 0) {
            throw new ConfirmationStateException("confirmation snapshot version is invalid");
        }
        if (acceptedReceipt != null
                && (!command.answerRequestId().equals(acceptedReceipt.requestId())
                        || !command.turnId().equals(acceptedReceipt.turnId()))) {
            throw new ConfirmationStateException(
                    "accepted receipt is outside the confirmation identity");
        }
        if (state == InteractionConfirmationState.CONFIRMED
                && (verifiedAnswer == null || reviewInput == null)) {
            throw new ConfirmationStateException(
                    "confirmed snapshot must contain verified answer and frozen input");
        }
        if (verifiedAnswer != null
                && command.candidateThreshold().value() != verifiedAnswer.threshold()) {
            throw new ConfirmationConflictException(
                    "verified answer threshold differs from the submitted candidate threshold");
        }
        if (verifiedAnswer != null
                && (!command.sessionNamespace().equals(verifiedAnswer.sessionNamespace())
                        || !command.sessionId().equals(verifiedAnswer.sessionId())
                        || !command.turnId().equals(verifiedAnswer.turnId())
                        || !command.interactionId().equals(verifiedAnswer.interactionId())
                        || !command.interactionRequestId()
                                .equals(verifiedAnswer.interactionRequestId())
                        || !command.answerRequestId().equals(verifiedAnswer.answerRequestId()))) {
            throw new ConfirmationStateException(
                    "verified answer is outside the confirmation identity");
        }
        if (reviewInput != null) {
            if (reviewInput.thresholdSource() != ThresholdSource.CONFIRMED_INTERACTION
                    || !command.taskId().equals(reviewInput.taskId())
                    || !command.inputRevision().equals(reviewInput.inputRevision())
                    || !command.definitionVersion().equals(reviewInput.definitionVersion())
                    || !command.batchId().equals(reviewInput.batchId())
                    || !command.dataVersion().equals(reviewInput.dataVersion())) {
                throw new ConfirmationStateException(
                        "frozen review input is outside the confirmation context");
            }
            if (verifiedAnswer != null
                    && reviewInput.threshold() != verifiedAnswer.threshold()) {
                throw new ConfirmationConflictException(
                        "frozen threshold differs from verified answer");
            }
        }
        if (state == InteractionConfirmationState.CONFIRMED
                && (verifiedAnswer.threshold() != reviewInput.threshold()
                        || reviewInput.threshold()
                                != command.candidateThreshold().value())) {
            throw new ConfirmationConflictException(
                    "confirmed candidate, verified answer, and frozen input thresholds must match");
        }
    }

    public String taskId() {
        return command.taskId();
    }

    public CandidateThreshold candidateThreshold() {
        return command.candidateThreshold();
    }
}
