package local.agentpannel.task;

/** HTTP 404 semantic: resource missing or cross-owner access. */
public final class TaskNotFoundException extends RuntimeException {
    public static final String GENERIC_MESSAGE = "resource not found";

    public TaskNotFoundException(String message) {
        super(message);
    }

    public static TaskNotFoundException generic() {
        return new TaskNotFoundException(GENERIC_MESSAGE);
    }

    public int statusCode() {
        return 404;
    }
}
