package local.agentpannel.task;

public enum TaskCancelStatus {
    NONE(false),
    CANCEL_REQUESTED(true),
    CANCEL_RECONCILING(true),
    CANCEL_ACCEPTED(true),
    CANCELLED(true);

    private final boolean blocksExecution;

    TaskCancelStatus(boolean blocksExecution) {
        this.blocksExecution = blocksExecution;
    }

    public boolean blocksExecution() {
        return blocksExecution;
    }
}
