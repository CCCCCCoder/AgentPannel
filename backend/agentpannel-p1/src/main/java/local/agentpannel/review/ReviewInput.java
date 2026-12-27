package local.agentpannel.review;

import java.util.Set;

public record ReviewInput(
        String taskId,
        String inputRevision,
        String definitionVersion,
        String principalId,
        Set<String> authorizedBatchIds,
        String batchId,
        String dataVersion,
        int threshold,
        ThresholdSource thresholdSource,
        String confirmationRef) {
    public ReviewInput {
        if (taskId == null || taskId.isBlank()) {
            throw invalid("taskId must not be blank");
        }
        if (inputRevision == null || inputRevision.isBlank()) {
            throw invalid("inputRevision must not be blank");
        }
        if (definitionVersion == null || definitionVersion.isBlank()) {
            throw invalid("definitionVersion must not be blank");
        }
        if (principalId == null || principalId.isBlank()) {
            throw invalid("principalId must not be blank");
        }
        authorizedBatchIds = Set.copyOf(authorizedBatchIds);
        if (authorizedBatchIds.isEmpty()) {
            throw invalid("authorizedBatchIds must not be empty");
        }
        if (batchId == null || batchId.isBlank() || !authorizedBatchIds.contains(batchId)) {
            throw invalid("batchId is outside the authorized scope");
        }
        if (dataVersion == null || dataVersion.isBlank()) {
            throw invalid("dataVersion must not be blank");
        }
        ThresholdValidator.validateValue(threshold);
        if (thresholdSource == null) {
            throw invalid("thresholdSource is required");
        }
        if (thresholdSource == ThresholdSource.CONFIRMED_INTERACTION
                && (confirmationRef == null || confirmationRef.isBlank())) {
            throw invalid("confirmationRef is required for CONFIRMED_INTERACTION");
        }
    }

    public static ReviewInput explicit(
            String batchId, String dataVersion, int threshold) {
        BatchScope scope = new BatchScope(batchId, dataVersion);
        return new ReviewInput(
                "legacy-" + batchId,
                scope.inputRevision(),
                "legacy-review-v1",
                "local-owner",
                Set.of(batchId),
                batchId,
                dataVersion,
                threshold,
                ThresholdSource.EXPLICIT_INPUT,
                null);
    }

    public static ReviewInput explicit(
            String taskId,
            String inputRevision,
            String definitionVersion,
            String batchId,
            String dataVersion,
            int threshold) {
        return new ReviewInput(
                taskId,
                inputRevision,
                definitionVersion,
                "local-owner",
                Set.of(batchId),
                batchId,
                dataVersion,
                threshold,
                ThresholdSource.EXPLICIT_INPUT,
                null);
    }

    public static ReviewInput confirmed(
            String batchId, String dataVersion, int threshold, String confirmationRef) {
        BatchScope scope = new BatchScope(batchId, dataVersion);
        return new ReviewInput(
                "legacy-" + batchId,
                scope.inputRevision(),
                "legacy-review-v1",
                "local-owner",
                Set.of(batchId),
                batchId,
                dataVersion,
                threshold,
                ThresholdSource.CONFIRMED_INTERACTION,
                confirmationRef);
    }

    public static ReviewInput confirmed(
            String taskId,
            String inputRevision,
            String definitionVersion,
            String batchId,
            String dataVersion,
            int threshold,
            String confirmationRef) {
        return new ReviewInput(
                taskId,
                inputRevision,
                definitionVersion,
                "local-owner",
                Set.of(batchId),
                batchId,
                dataVersion,
                threshold,
                ThresholdSource.CONFIRMED_INTERACTION,
                confirmationRef);
    }

    public BatchScope scope() {
        return new BatchScope(batchId, dataVersion);
    }

    public ConfirmedThreshold confirmedThreshold() {
        return new ConfirmedThreshold(threshold, thresholdSource, confirmationRef);
    }

    private static ReviewException invalid(String message) {
        return new ReviewException(ReviewException.Code.INVALID_INPUT, message);
    }
}
