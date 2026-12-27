package local.agentpannel.task;

/** HTTP 400 semantic: malformed or missing observedRevision / structural field. */
public final class InvalidCommandException extends RuntimeException {
    public InvalidCommandException(String message) {
        super(message);
    }

    public int statusCode() {
        return 400;
    }
}
