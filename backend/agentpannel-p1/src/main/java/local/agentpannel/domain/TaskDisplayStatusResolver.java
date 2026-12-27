package local.agentpannel.domain;

import java.util.List;
import java.util.Set;

/** Strict 8-priority display status resolution (first match wins) and allowed action derivation. */
public final class TaskDisplayStatusResolver {
    public record DisplayResolution(
            TaskDisplayStatus status,
            String label,
            List<String> allowedActions,
            int matchedPriority) {}

    private TaskDisplayStatusResolver() {}

    public static DisplayResolution resolve(TaskSnapshotView view) {
        if (view == null) {
            return finish(TaskDisplayStatus.NEEDS_RECONCILIATION, 1, List.of("reconcile"));
        }
        BlockReason block = view.blockReason() == null ? BlockReason.NONE : view.blockReason();
        ExecutionState exec = view.executionState() == null ? ExecutionState.PENDING : view.executionState();
        DeliveryState delivery = view.deliveryState() == null ? DeliveryState.NOT_READY : view.deliveryState();

        // 1. Unknown external effect / native tool reconciliation -> NEEDS_RECONCILIATION
        if (block == BlockReason.UNKNOWN || block == BlockReason.NATIVE_TOOL_RECONCILIATION) {
            return finish(TaskDisplayStatus.NEEDS_RECONCILIATION, 1, List.of("reconcile"));
        }
        // 2. Missing definition version -> DEFINITION_MISSING
        if (block == BlockReason.DEFINITION_MISSING) {
            return finish(TaskDisplayStatus.DEFINITION_MISSING, 2, List.of("inspect"));
        }
        // 3. Turn succeeded but delivery failed/reconciling or delivery conflict -> DELIVERY_ERROR
        if ((exec == ExecutionState.SUCCEEDED
                && (delivery == DeliveryState.DELIVERY_FAILED || delivery == DeliveryState.RECONCILING))
                || block == BlockReason.DELIVERY_CONFLICT) {
            return finish(TaskDisplayStatus.DELIVERY_ERROR, 3, List.of("retryDelivery", "reconcile", "cancel"));
        }
        // 4. Delivery in preparation -> DELIVERING
        if (delivery == DeliveryState.PREPARING) {
            return finish(TaskDisplayStatus.DELIVERING, 4, List.of("cancel"));
        }
        // 5. Cancel requested/confirmed -> CANCELING / CANCELED
        if (exec == ExecutionState.CANCELED) {
            return finish(TaskDisplayStatus.CANCELED, 5, List.of());
        }
        if (exec == ExecutionState.CANCELING || view.irreversibleCancelFence() || view.cancelReconciling()) {
            return finish(TaskDisplayStatus.CANCELING, 5, List.of());
        }
        // 6. WAITING + USER_INPUT + answerable persisted interaction -> WAITING_INPUT (framework WAITING alone is NOT enough)
        if (exec == ExecutionState.WAITING && block == BlockReason.USER_INPUT && view.hasAnswerablePendingInteraction()) {
            return finish(TaskDisplayStatus.WAITING_INPUT, 6, List.of("answer", "cancel"));
        }
        // 7. Paused / auto tool / recovery backoff
        if (exec == ExecutionState.PAUSED) {
            return finish(TaskDisplayStatus.PAUSED, 7, List.of("resume", "cancel"));
        }
        if (block == BlockReason.AUTO_TOOL) {
            return finish(TaskDisplayStatus.WAITING_AUTO_TOOL, 7, List.of("cancel"));
        }
        if (block == BlockReason.RECOVERY_BACKOFF) {
            return finish(TaskDisplayStatus.WAITING_RECOVERY, 7, List.of("cancel"));
        }
        // 8. SUCCEEDED + DELIVERED with verified evidence
        if (exec == ExecutionState.SUCCEEDED && delivery == DeliveryState.DELIVERED) {
            return finish(TaskDisplayStatus.COMPLETED, 8, List.of("read-report"));
        }
        // Remaining standard states
        if (exec == ExecutionState.PENDING) {
            return finish(TaskDisplayStatus.ACCEPTED, 9, List.of("cancel"));
        }
        if (exec == ExecutionState.QUEUED) {
            return finish(TaskDisplayStatus.QUEUED, 9, List.of("cancel", "pause"));
        }
        if (exec == ExecutionState.RUNNING) {
            return finish(TaskDisplayStatus.RUNNING, 9, List.of("pause", "cancel", "appendInput"));
        }
        if (exec == ExecutionState.FAILED) {
            return finish(TaskDisplayStatus.FAILED, 9, List.of());
        }
        // Unknown combination (including bare framework WAITING without USER_INPUT) -> NEEDS_RECONCILIATION.
        return finish(TaskDisplayStatus.NEEDS_RECONCILIATION, 10, List.of("reconcile"));
    }

    private static DisplayResolution finish(TaskDisplayStatus status, int priority, List<String> actions) {
        return new DisplayResolution(status, status.label(), List.copyOf(actions), priority);
    }
}
