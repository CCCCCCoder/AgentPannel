package local.agentpannel.runtime.agentscope;

import io.agentscope.durable.DurableTypes.SessionKey;
import local.agentpannel.task.TaskToolSurface;

public record FormalTaskSpec(
        String taskId,
        SessionKey sessionKey,
        String initialRequestId,
        String prompt,
        String inputRevision,
        String definitionVersion,
        String batchId,
        String dataVersion,
        TaskToolSurface toolSurface,
        Integer explicitThreshold) {
    public FormalTaskSpec {
        taskId = required(taskId, "taskId");
        if (sessionKey == null) {
            throw new IllegalArgumentException("sessionKey is required");
        }
        initialRequestId = required(initialRequestId, "initialRequestId");
        prompt = required(prompt, "prompt");
        inputRevision = required(inputRevision, "inputRevision");
        definitionVersion = required(definitionVersion, "definitionVersion");
        if (!AgentDefinition.DEFINITION_VERSION.equals(definitionVersion)) {
            throw new IllegalArgumentException(
                    "formal tasks must use the locked AgentDefinition version");
        }
        batchId = required(batchId, "batchId");
        dataVersion = required(dataVersion, "dataVersion");
        if (toolSurface == null) {
            throw new IllegalArgumentException("toolSurface is required");
        }
        if (explicitThreshold == null && !toolSurface.includesAskUser()) {
            throw new IllegalArgumentException(
                    "tasks without an explicit threshold must include ask_user");
        }
    }

    private static String required(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
        return value;
    }
}
