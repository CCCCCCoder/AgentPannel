package local.agentpannel.persistence;

/**
 * Enforces transaction boundaries inside BusinessWriter short transactions and at framework entry
 * points. Prevents recursive queue waits, framework calls and file/model delivery inside write tx.
 */
public final class TransactionGuard {
    public enum ForbiddenOperation {
        RECURSIVE_WRITE_SUBMIT_AND_WAIT,
        DURABLE_FRAMEWORK_OPERATION,
        MODEL_OPERATION,
        FILE_DELIVERY_OPERATION,
        NESTED_WRITE_TRANSACTION
    }

    private static final ThreadLocal<String> CURRENT_TRANSACTION = new ThreadLocal<>();

    private TransactionGuard() {}

    public static boolean inTransaction() {
        return CURRENT_TRANSACTION.get() != null;
    }

    public static String currentTransactionName() {
        return CURRENT_TRANSACTION.get();
    }

    static void enter(String transactionName) {
        if (CURRENT_TRANSACTION.get() != null) {
            throw new TransactionBoundaryViolationException(
                    "nested write transaction attempted inside " + CURRENT_TRANSACTION.get());
        }
        CURRENT_TRANSACTION.set(transactionName);
    }

    static void exit() {
        CURRENT_TRANSACTION.remove();
    }

    public static void check(ForbiddenOperation operation) {
        String current = CURRENT_TRANSACTION.get();
        if (current != null) {
            throw new TransactionBoundaryViolationException(
                    "forbidden operation " + operation + " inside write transaction " + current);
        }
    }

    public static void checkFrameworkEntry() {
        check(ForbiddenOperation.DURABLE_FRAMEWORK_OPERATION);
    }
}
