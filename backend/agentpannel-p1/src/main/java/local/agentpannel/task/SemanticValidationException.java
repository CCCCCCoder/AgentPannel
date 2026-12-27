package local.agentpannel.task;

/** HTTP 422 semantic: invalid business answer or forbidden input modification. */
public final class SemanticValidationException extends RuntimeException {
    public SemanticValidationException(String message) {
        super(message);
    }

    public int statusCode() {
        return 422;
    }
}
