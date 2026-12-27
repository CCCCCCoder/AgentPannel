package local.agentpannel.application;

import java.util.List;
import local.agentpannel.review.ReviewResult;

public record MinimalDeliveryRecord(
        String taskId,
        String turnId,
        String inputRevision,
        String definitionVersion,
        String evidenceRef,
        String resultDigest,
        List<ReviewResult.Anomaly> anomalies) {
    public MinimalDeliveryRecord {
        if (taskId == null
                || taskId.isBlank()
                || turnId == null
                || turnId.isBlank()
                || inputRevision == null
                || inputRevision.isBlank()
                || definitionVersion == null
                || definitionVersion.isBlank()
                || evidenceRef == null
                || evidenceRef.isBlank()
                || resultDigest == null
                || resultDigest.isBlank()) {
            throw new IllegalArgumentException("minimal delivery identity is incomplete");
        }
        anomalies = List.copyOf(anomalies);
    }
}
