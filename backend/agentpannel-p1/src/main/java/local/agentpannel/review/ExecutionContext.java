package local.agentpannel.review;

import com.fasterxml.jackson.annotation.JsonIgnore;

public record ExecutionContext(
        String taskId,
        String turnId,
        String runId,
        String inputRevision,
        String definitionVersion,
        @JsonIgnore java.util.function.Supplier<String> currentInputRevisionSupplier) {
    public ExecutionContext(
            String taskId,
            String turnId,
            String runId,
            String inputRevision,
            String definitionVersion) {
        this(taskId, turnId, runId, inputRevision, definitionVersion, null);
    }

    @Override
    public String inputRevision() {
        return currentInputRevisionSupplier != null
                ? java.util.Objects.requireNonNullElse(currentInputRevisionSupplier.get(), inputRevision)
                : inputRevision;
    }
    public ExecutionContext {
        taskId = required(taskId, "taskId");
        turnId = required(turnId, "turnId");
        runId = required(runId, "runId");
        inputRevision = required(inputRevision, "inputRevision");
        definitionVersion = required(definitionVersion, "definitionVersion");
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new ReviewException(
                    ReviewException.Code.CORRUPT_DATA,
                    "tool execution context is missing " + field);
        }
        return value;
    }
}
