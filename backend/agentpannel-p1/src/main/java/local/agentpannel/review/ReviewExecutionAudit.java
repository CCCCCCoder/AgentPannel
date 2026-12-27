package local.agentpannel.review;

import java.time.Instant;

@FunctionalInterface
public interface ReviewExecutionAudit {
    ReviewExecutionAudit NOOP = event -> {};

    enum Phase {
        TOOL_ENTERED,
        RULE_EXECUTION_CLAIMED,
        RULE_EVALUATION_STARTED,
        RULE_EVALUATED,
        SUCCESS_COMMITTED,
        TOOL_RESULT_IGNORED_AFTER_SETTLE
    }

    record Event(
            Phase phase,
            Instant occurredAt,
            String threadName,
            String taskId,
            String turnId,
            String runId,
            String toolName,
            String toolCallId) {
        public Event {
            if (phase == null || occurredAt == null) {
                throw new IllegalArgumentException("audit phase and time are required");
            }
        }
    }

    void record(Event event);
}
