package local.agentpannel.task;

/** Deterministic HTTP 409 semantic conflict for idempotency key or business slot misuse. */
public final class CommandConflictException extends RuntimeException {
    public CommandConflictException(String message) {
        super(message);
    }

    public int statusCode() {
        return 409;
    }
}
