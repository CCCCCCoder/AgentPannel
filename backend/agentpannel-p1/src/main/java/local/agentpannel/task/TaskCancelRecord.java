package local.agentpannel.task;

public record TaskCancelRecord(
        String taskId,
        TaskCancelStatus status,
        String requestId,
        long version,
        long updatedAtEpochMs) {
    public TaskCancelRecord {
        if (taskId == null || taskId.isBlank() || status == null) {
            throw new ConfirmationStateException("cancel taskId and status are required");
        }
        if (version < 0) {
            throw new ConfirmationStateException("cancel version must not be negative");
        }
    }

    public static TaskCancelRecord none(String taskId) {
        return new TaskCancelRecord(taskId, TaskCancelStatus.NONE, null, 0L, 0L);
    }
}
