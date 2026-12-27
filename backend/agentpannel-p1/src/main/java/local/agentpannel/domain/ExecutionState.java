package local.agentpannel.domain;

public enum ExecutionState {
    PENDING,
    QUEUED,
    RUNNING,
    WAITING,
    PAUSED,
    CANCELING,
    SUCCEEDED,
    FAILED,
    CANCELED
}
