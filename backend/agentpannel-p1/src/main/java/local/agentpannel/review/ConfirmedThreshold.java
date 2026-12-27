package local.agentpannel.review;

public record ConfirmedThreshold(
        int value, ThresholdSource source, String confirmationRef) {
    public ConfirmedThreshold {
        ThresholdValidator.validateValue(value);
        if (source == null) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT, "thresholdSource is required");
        }
        if (source == ThresholdSource.CONFIRMED_INTERACTION
                && (confirmationRef == null || confirmationRef.isBlank())) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT,
                    "confirmationRef is required for CONFIRMED_INTERACTION");
        }
    }
}
