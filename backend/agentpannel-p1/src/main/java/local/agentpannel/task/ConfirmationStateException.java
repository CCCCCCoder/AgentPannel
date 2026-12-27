package local.agentpannel.task;

public class ConfirmationStateException extends RuntimeException {
    public ConfirmationStateException(String message) {
        super(message);
    }

    public ConfirmationStateException(String message, Throwable cause) {
        super(message, cause);
    }
}
