package local.agentpannel.persistence;

public final class TransactionBoundaryViolationException extends RuntimeException {
    public TransactionBoundaryViolationException(String message) {
        super(message);
    }
}
