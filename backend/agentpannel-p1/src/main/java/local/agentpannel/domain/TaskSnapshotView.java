package local.agentpannel.domain;

public record TaskSnapshotView(
        String taskId,
        ExecutionState executionState,
        BlockReason blockReason,
        DeliveryState deliveryState,
        boolean hasAnswerablePendingInteraction,
        boolean irreversibleCancelFence,
        boolean cancelReconciling,
        String definitionVersion) {
    public TaskSnapshotView(
            ExecutionState executionState,
            BlockReason blockReason,
            DeliveryState deliveryState,
            boolean hasAnswerablePendingInteraction) {
        this("task", executionState, blockReason, deliveryState, hasAnswerablePendingInteraction, false, false, "current");
    }
}
