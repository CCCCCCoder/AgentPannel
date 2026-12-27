package local.agentpannel.runtime.agentscope;

public interface ConfirmationLifecycleObserver {
    enum CommitPoint {
        BEFORE_CONFIRM_COMMIT,
        AFTER_CONFIRM_COMMIT
    }

    ConfirmationLifecycleObserver NOOP = (point, taskId) -> {};

    void at(CommitPoint point, String taskId);
}
