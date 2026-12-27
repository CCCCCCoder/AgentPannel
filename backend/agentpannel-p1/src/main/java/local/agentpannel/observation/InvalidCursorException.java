package local.agentpannel.observation;

/** HTTP 400 semantic: malformed, cross-scope, forged or non-ap1 client cursor (never resync). */
public final class InvalidCursorException extends RuntimeException {
    public InvalidCursorException(String message) {
        super(message);
    }

    public int statusCode() {
        return 400;
    }
}
