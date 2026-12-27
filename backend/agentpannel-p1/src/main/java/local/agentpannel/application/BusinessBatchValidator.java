package local.agentpannel.application;

import local.agentpannel.review.ThresholdValidator;

/**
 * Generic task control validates existence and threshold range through this business boundary only.
 * No batch identifiers or review rules are hardcoded in task control / recovery code.
 */
public interface BusinessBatchValidator {
    String resolveDataVersion(String batchId, String requestedDataVersion);

    default void validateThreshold(Integer threshold) {
        if (threshold != null) {
            ThresholdValidator.validateValue(threshold);
        }
    }
}