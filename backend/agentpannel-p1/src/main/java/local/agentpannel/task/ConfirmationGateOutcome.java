package local.agentpannel.task;

import local.agentpannel.review.ReviewInput;

public record ConfirmationGateOutcome(
        Status status,
        ReviewInput reviewInput,
        InteractionConfirmationState confirmationState,
        String reason) {
    public enum Status {
        CONFIRMED,
        CLOSED,
        CONFLICT,
        NOT_YET_AVAILABLE,
        TIMEOUT
    }

    public ConfirmationGateOutcome {
        if (status == null || confirmationState == null) {
            throw new ConfirmationStateException(
                    "confirmation gate outcome status and state are required");
        }
        if (status == Status.CONFIRMED && reviewInput == null) {
            throw new ConfirmationStateException(
                    "confirmed gate outcome requires frozen review input");
        }
    }

    public static ConfirmationGateOutcome confirmed(ReviewInput input) {
        return new ConfirmationGateOutcome(
                Status.CONFIRMED,
                input,
                InteractionConfirmationState.CONFIRMED,
                "confirmation credential verified");
    }

    public static ConfirmationGateOutcome closed(
            InteractionConfirmationState state, String reason) {
        return new ConfirmationGateOutcome(Status.CLOSED, null, state, reason);
    }

    public static ConfirmationGateOutcome conflict(
            InteractionConfirmationState state, String reason) {
        return new ConfirmationGateOutcome(Status.CONFLICT, null, state, reason);
    }

    public static ConfirmationGateOutcome notYetAvailable(
            InteractionConfirmationState state) {
        return new ConfirmationGateOutcome(
                Status.NOT_YET_AVAILABLE,
                null,
                state,
                "confirmation is not ready for bounded waiting");
    }

    public static ConfirmationGateOutcome timeout(
            InteractionConfirmationState state) {
        return new ConfirmationGateOutcome(
                Status.TIMEOUT,
                null,
                state,
                "confirmation projection did not settle before the bounded wait");
    }
}
