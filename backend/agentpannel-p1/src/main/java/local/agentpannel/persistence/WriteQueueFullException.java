package local.agentpannel.persistence;

public final class WriteQueueFullException extends RuntimeException {
    private final boolean retriable = true;
    private final String requestId;
    private final String queryHint;

    public WriteQueueFullException(String requestId) {
        super("business write queue public quota is exhausted; retry with the same requestId");
        this.requestId = requestId;
        this.queryHint =
                "query command status by (ownerId, requestId) with requestId="
                        + String.valueOf(requestId);
    }

    public boolean retriable() {
        return retriable;
    }

    public String requestId() {
        return requestId;
    }

    public String queryHint() {
        return queryHint;
    }
}
