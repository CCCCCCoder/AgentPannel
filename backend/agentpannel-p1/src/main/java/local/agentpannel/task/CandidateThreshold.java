package local.agentpannel.task;

import local.agentpannel.review.ThresholdValidator;

public record CandidateThreshold(int value) {
    public CandidateThreshold {
        ThresholdValidator.validateValue(value);
    }
}
