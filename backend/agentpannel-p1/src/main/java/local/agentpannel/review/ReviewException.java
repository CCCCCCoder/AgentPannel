package local.agentpannel.review;

public final class ReviewException extends RuntimeException {
    public enum Code {
        INVALID_INPUT,
        NOT_FOUND,
        INCOMPLETE_DATA,
        CORRUPT_DATA,
        TOOL_TIMEOUT,
        TOOL_FAILURE,
        THRESHOLD_NOT_COMMITTED,
        TASK_CANCELLED
    }

    private final Code code;

    public ReviewException(Code code, String message) {
        super(message);
        this.code = code;
    }

    public ReviewException(Code code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public Code code() {
        return code;
    }
}
