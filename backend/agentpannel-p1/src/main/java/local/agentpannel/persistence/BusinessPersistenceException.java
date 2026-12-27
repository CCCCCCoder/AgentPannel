package local.agentpannel.persistence;

public final class BusinessPersistenceException extends RuntimeException {
    public enum Disposition {
        RETRIABLE_BUSY,
        LOCKED_CONFLICT,
        DETERMINISTIC_CONFLICT,
        RECONCILING_UNKNOWN_COMMIT,
        OTHER
    }

    private final SqliteErrorClassifier.Classification classification;
    private final Disposition disposition;
    private final String requestId;
    private final String transactionName;

    public BusinessPersistenceException(
            String message,
            Throwable cause,
            SqliteErrorClassifier.Classification classification,
            String requestId,
            String transactionName) {
        this(message, cause, classification, requestId, transactionName, classification.category());
    }

    private BusinessPersistenceException(
            String message,
            Throwable cause,
            SqliteErrorClassifier.Classification classification,
            String requestId,
            String transactionName,
            SqliteErrorClassifier.Category effectiveCategory) {
        super(message, cause);
        this.classification = classification;
        this.requestId = requestId;
        this.transactionName = transactionName;
        this.disposition =
                switch (effectiveCategory) {
                    case BUSY ->
                            classification.retriableByBackoff()
                                    ? Disposition.RETRIABLE_BUSY
                                    : Disposition.RECONCILING_UNKNOWN_COMMIT;
                    case LOCKED -> Disposition.LOCKED_CONFLICT;
                    case CONSTRAINT -> Disposition.DETERMINISTIC_CONFLICT;
                    case OTHER ->
                            message != null && message.contains("commit outcome unknown")
                                    ? Disposition.RECONCILING_UNKNOWN_COMMIT
                                    : Disposition.OTHER;
                };
    }

    public static BusinessPersistenceException reconciliationUnknown(
            String message, Throwable cause, String requestId, String transactionName) {
        return new BusinessPersistenceException(
                message,
                cause,
                new SqliteErrorClassifier.Classification(
                        SqliteErrorClassifier.Category.OTHER,
                        -1,
                        -1,
                        false,
                        false,
                        transactionName),
                requestId,
                transactionName,
                SqliteErrorClassifier.Category.BUSY);
    }

    public SqliteErrorClassifier.Classification classification() {
        return classification;
    }

    public Disposition disposition() {
        return disposition;
    }

    public String requestId() {
        return requestId;
    }

    public String transactionName() {
        return transactionName;
    }
}
