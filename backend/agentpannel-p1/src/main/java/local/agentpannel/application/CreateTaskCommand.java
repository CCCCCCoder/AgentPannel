package local.agentpannel.application;

import local.agentpannel.task.TaskToolSurface;

public record CreateTaskCommand(
        String ownerId,
        String requestId,
        String batchId,
        String dataVersion,
        Integer threshold,
        String goal,
        TaskToolSurface toolSurface) {
    public CreateTaskCommand {
        if (ownerId == null || ownerId.isBlank()) {
            throw new IllegalArgumentException("ownerId is required");
        }
        if (requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("requestId is required");
        }
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId is required");
        }
        if (goal == null || goal.isBlank()) {
            throw new IllegalArgumentException("goal is required");
        }
        if (toolSurface == null) {
            toolSurface = TaskToolSurface.REVIEW_ONLY;
        }
    }

    public CreateTaskCommand(
            String ownerId, String requestId, String batchId, Integer threshold, String goal) {
        this(ownerId, requestId, batchId, "v1", threshold, goal, TaskToolSurface.REVIEW_ONLY);
    }
}