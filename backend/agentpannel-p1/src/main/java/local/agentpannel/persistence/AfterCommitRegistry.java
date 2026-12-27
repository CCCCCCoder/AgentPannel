package local.agentpannel.persistence;

import java.util.ArrayList;
import java.util.List;

/** Thread-local post-commit callbacks; runs strictly after COMMIT and discards on rollback. */
public final class AfterCommitRegistry {
    private static final ThreadLocal<List<Runnable>> CALLBACKS =
            ThreadLocal.withInitial(ArrayList::new);

    private AfterCommitRegistry() {}

    public static void register(Runnable callback) {
        if (!TransactionGuard.inTransaction()) {
            throw new TransactionBoundaryViolationException(
                    "after-commit callback registered outside a write transaction");
        }
        CALLBACKS.get().add(callback);
    }

    public static void runAfterCommit() {
        List<Runnable> callbacks = new ArrayList<>(CALLBACKS.get());
        CALLBACKS.remove();
        for (Runnable callback : callbacks) {
            try {
                callback.run();
            } catch (RuntimeException ignored) {
                // A failed listener must never roll back or fail an already committed transaction.
            }
        }
    }

    public static void clear() {
        CALLBACKS.remove();
    }
}
