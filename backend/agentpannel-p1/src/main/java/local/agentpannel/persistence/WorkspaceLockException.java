package local.agentpannel.persistence;

public final class WorkspaceLockException extends RuntimeException {
    public WorkspaceLockException(String message, Throwable cause) {
        super(message, cause);
    }

    public WorkspaceLockException(String message) {
        super(message);
    }
}
