package local.agentpannel.persistence;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.sqlite.SQLiteException;

/**
 * Single writer thread for business.db with ReentrantLock/Condition immediate wakeup, internal-queue
 * priority and separate bounded public/internal quotas.
 */
public final class BusinessWriter implements AutoCloseable {
    public record SlowTransactionWarning(
            String transactionName, long durationMs, String correlationId, long epochMs) {}

    private record WorkItem<T>(
            String transactionName,
            String correlationId,
            String requestId,
            boolean internal,
            long enqueuedAtNanos,
            BusinessDatabase.TransactionWork<T> work,
            CompletableFuture<T> future) {}

    private final BusinessDatabase database;
    private final int capacity;
    private final int reservedInternal;
    private final ReentrantLock queueLock = new ReentrantLock();
    private final Condition queueNotEmpty = queueLock.newCondition();
    private final ArrayDeque<WorkItem<?>> publicQueue;
    private final ArrayDeque<WorkItem<?>> internalQueue;
    private final ConcurrentLinkedQueue<SlowTransactionWarning> slowWarnings =
            new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<SqliteErrorClassifier.Classification> errorLog =
            new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Consumer<SlowTransactionWarning>> slowListeners =
            new ConcurrentLinkedQueue<>();
    private final Thread thread;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final PersistenceMetrics metrics;
    private final AtomicLong busyRetries = new AtomicLong();
    private volatile Connection connection;

    private BusinessWriter(BusinessDatabase database, int capacity, int reservedInternal) {
        if (capacity < 2) {
            throw new IllegalArgumentException("queue capacity must be >= 2");
        }
        if (reservedInternal < 0 || reservedInternal >= capacity) {
            throw new IllegalArgumentException("reservedInternal must satisfy 0 <= reserved < capacity");
        }
        this.database = database;
        this.capacity = capacity;
        this.reservedInternal = reservedInternal;
        this.publicQueue = new ArrayDeque<>(Math.max(1, capacity - reservedInternal));
        this.internalQueue = new ArrayDeque<>(Math.max(1, reservedInternal));
        this.metrics =
                new PersistenceMetrics(
                        capacity,
                        reservedInternal,
                        database.databasePath(),
                        this::totalQueueDepth,
                        this::internalQueueDepth);
        this.connection = database.openWriteConnection();
        this.thread = new Thread(this::runLoop, "business-writer");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    static BusinessWriter create(BusinessDatabase database, int capacity, int reservedInternal) {
        return new BusinessWriter(database, capacity, reservedInternal);
    }

    public PersistenceMetrics metrics() {
        return metrics;
    }

    public Connection writerConnection() {
        return connection;
    }

    public Thread writerThread() {
        return thread;
    }

    public void onSlowTransaction(Consumer<SlowTransactionWarning> listener) {
        slowListeners.add(listener);
    }

    public List<SlowTransactionWarning> slowWarnings() {
        return List.copyOf(slowWarnings);
    }

    public List<SqliteErrorClassifier.Classification> recentErrors() {
        return List.copyOf(errorLog);
    }

    public long busyRetries() {
        return busyRetries.get();
    }

    public int publicQueueDepth() {
        queueLock.lock();
        try {
            return publicQueue.size();
        } finally {
            queueLock.unlock();
        }
    }

    public int internalQueueDepth() {
        queueLock.lock();
        try {
            return internalQueue.size();
        } finally {
            queueLock.unlock();
        }
    }

    private int totalQueueDepth() {
        queueLock.lock();
        try {
            return publicQueue.size() + internalQueue.size();
        } finally {
            queueLock.unlock();
        }
    }

    public int publicQueueCapacity() {
        return capacity - reservedInternal;
    }

    public int totalCapacity() {
        return capacity;
    }

    public <T> T submitPublic(String transactionName, String requestId, BusinessDatabase.TransactionWork<T> work) {
        EventLoopBlockingGuard.assertNotEventLoop();
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.RECURSIVE_WRITE_SUBMIT_AND_WAIT);
        WorkItem<T> item =
                new WorkItem<>(transactionName, requestId, requestId, false, System.nanoTime(), work, new CompletableFuture<>());
        enqueuePublic(item);
        return await(item.future(), requestId);
    }

    private void enqueuePublic(WorkItem<?> item) {
        queueLock.lock();
        try {
            if (publicQueue.size() >= publicQueueCapacity()
                    || (reservedInternal > 0 && internalQueue.size() >= reservedInternal)) {
                metrics.incrementPublicRejectedQueueFull();
                throw new WriteQueueFullException(item.requestId);
            }
            publicQueue.addLast(item);
            queueNotEmpty.signal();
        } finally {
            queueLock.unlock();
        }
    }

    public <T> T submitInternal(String transactionName, BusinessDatabase.TransactionWork<T> work) {
        return submitInternal(transactionName, "internal-" + System.nanoTime(), work);
    }

    public <T> T submitInternal(
            String transactionName, String correlationId, BusinessDatabase.TransactionWork<T> work) {
        EventLoopBlockingGuard.assertNotEventLoop();
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.RECURSIVE_WRITE_SUBMIT_AND_WAIT);
        WorkItem<T> item =
                new WorkItem<>(transactionName, correlationId, correlationId, true, System.nanoTime(), work, new CompletableFuture<>());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!offerInternalInternal(item)) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("internal reserved write quota exhausted for " + transactionName);
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted enqueuing internal write", e);
            }
        }
        return await(item.future(), correlationId);
    }

    private boolean offerInternalInternal(WorkItem<?> item) {
        queueLock.lock();
        try {
            if (reservedInternal == 0) {
                if (publicQueue.size() >= publicQueueCapacity()) {
                    return false;
                }
                publicQueue.addLast(item);
            } else {
                if (internalQueue.size() >= reservedInternal) {
                    return false;
                }
                internalQueue.addLast(item);
            }
            queueNotEmpty.signal();
            return true;
        } finally {
            queueLock.unlock();
        }
    }

    /**
     * Idempotent write where the read-back function returns the persisted result if the unique key
     * was already committed. On uncertain commit outcome it reads first by unique key before deciding.
     */
    public <T> T submitIdempotentPublic(
            String transactionName,
            String requestId,
            BusinessDatabase.TransactionWork<T> work,
            BusinessDatabase.TransactionWork<OptionalValue<T>> readBackByUniqueKey) {
        OptionalValue<T> before = database.readExecutor().query(c -> readBackByUniqueKey.run(c));
        if (before.present) {
            return before.value;
        }
        try {
            return submitPublic(transactionName, requestId, work);
        } catch (BusinessPersistenceException uncertain) {
            OptionalValue<T> after = database.readExecutor().query(c -> readBackByUniqueKey.run(c));
            if (after.present) {
                return after.value;
            }
            throw uncertain;
        } catch (CommitOutcomeUnknownException unknown) {
            OptionalValue<T> after = database.readExecutor().query(c -> readBackByUniqueKey.run(c));
            if (after.present) {
                return after.value;
            }
            throw BusinessPersistenceException.reconciliationUnknown(
                    "commit outcome unknown after read-back by unique key: " + requestId,
                    unknown,
                    requestId,
                    transactionName);
        }
    }

    public record OptionalValue<T>(boolean present, T value) {
        public static <T> OptionalValue<T> of(T value) {
            return new OptionalValue<>(true, value);
        }

        public static <T> OptionalValue<T> empty() {
            return new OptionalValue<>(false, null);
        }
    }

    public boolean offerPublicAsync(
            String transactionName,
            String requestId,
            BusinessDatabase.TransactionWork<Void> work,
            CompletableFuture<Void> future) {
        if (TransactionGuard.inTransaction()) {
            TransactionGuard.check(TransactionGuard.ForbiddenOperation.RECURSIVE_WRITE_SUBMIT_AND_WAIT);
        }
        WorkItem<Void> item =
                new WorkItem<>(transactionName, requestId, requestId, false, System.nanoTime(), work, future);
        queueLock.lock();
        try {
            if (publicQueue.size() >= publicQueueCapacity()
                    || (reservedInternal > 0 && internalQueue.size() >= reservedInternal)) {
                metrics.incrementPublicRejectedQueueFull();
                return false;
            }
            publicQueue.addLast(item);
            queueNotEmpty.signal();
            return true;
        } finally {
            queueLock.unlock();
        }
    }

    public boolean offerInternalAsync(
            String transactionName,
            String correlationId,
            BusinessDatabase.TransactionWork<Void> work,
            CompletableFuture<Void> future) {
        if (TransactionGuard.inTransaction()) {
            TransactionGuard.check(TransactionGuard.ForbiddenOperation.RECURSIVE_WRITE_SUBMIT_AND_WAIT);
        }
        WorkItem<Void> item =
                new WorkItem<>(transactionName, correlationId, correlationId, true, System.nanoTime(), work, future);
        return offerInternalInternal(item);
    }

    private <T> T await(CompletableFuture<T> future, String requestId) {
        if (TransactionGuard.inTransaction()) {
            TransactionGuard.check(TransactionGuard.ForbiddenOperation.RECURSIVE_WRITE_SUBMIT_AND_WAIT);
        }
        try {
            return future.get(60, TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted waiting for business write " + requestId, error);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException("business write failed: " + requestId, cause);
        } catch (TimeoutException error) {
            throw new IllegalStateException("timed out waiting for business write " + requestId, error);
        }
    }

    private void runLoop() {
        while (!closed.get() || queuesNonEmpty()) {
            WorkItem<?> item;
            queueLock.lock();
            try {
                while (!closed.get() && internalQueue.isEmpty() && publicQueue.isEmpty()) {
                    try {
                        queueNotEmpty.await(500, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException error) {
                        if (closed.get()) {
                            break;
                        }
                    }
                }
                item = !internalQueue.isEmpty() ? internalQueue.pollFirst() : publicQueue.pollFirst();
            } finally {
                queueLock.unlock();
            }
            if (item != null) {
                try {
                    executeItem(item);
                } catch (Throwable error) {
                    item.future.completeExceptionally(error);
                }
            }
        }
    }

    private boolean queuesNonEmpty() {
        queueLock.lock();
        try {
            return !internalQueue.isEmpty() || !publicQueue.isEmpty();
        } finally {
            queueLock.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    private void executeItem(WorkItem<?> rawItem) {
        WorkItem<Object> item = (WorkItem<Object>) rawItem;
        long started = System.nanoTime();
        long queueWaitMs = (started - item.enqueuedAtNanos) / 1_000_000L;
        try {
            Object result = runWithBusyRetry(item);
            long totalMs = (System.nanoTime() - item.enqueuedAtNanos) / 1_000_000L;
            metrics.recordTimings(queueWaitMs, totalMs, totalMs, false);
            item.future.complete(result);
        } catch (Throwable error) {
            metrics.recordTimings(
                    queueWaitMs, (System.nanoTime() - item.enqueuedAtNanos) / 1_000_000L, 0, false);
            item.future.completeExceptionally(error);
        }
    }

    private Object runWithBusyRetry(WorkItem<Object> item) throws Exception {
        int maxRetries = 3;
        for (int attempt = 0; ; attempt++) {
            boolean began = false;
            long txStart = System.nanoTime();
            try {
                beginImmediate();
                began = true;
                AfterCommitRegistry.clear();
                TransactionGuard.enter(item.transactionName);
                Object result = item.work.run(connection);
                TransactionGuard.exit();
                try {
                    commit();
                } catch (SQLException commitError) {
                    began = false;
                    throw new CommitOutcomeUnknownException(
                            "COMMIT statement raised an error for " + item.transactionName, commitError);
                }
                began = false;
                AfterCommitRegistry.runAfterCommit();
                long durationMs = (System.nanoTime() - txStart) / 1_000_000L;
                if (durationMs > database.slowTransactionThresholdMs()) {
                    SlowTransactionWarning warning =
                            new SlowTransactionWarning(
                                    item.transactionName, durationMs, item.correlationId, System.currentTimeMillis());
                    slowWarnings.add(warning);
                    metrics.recordTimings(0, durationMs, durationMs, true);
                    for (Consumer<SlowTransactionWarning> listener : slowListeners) {
                        listener.accept(warning);
                    }
                } else {
                    metrics.recordTimings(0, durationMs, durationMs, false);
                }
                return result;
            } catch (Throwable error) {
                TransactionGuard.exit();
                AfterCommitRegistry.clear();
                if (began) {
                    try {
                        rollback();
                    } catch (Throwable rollbackError) {
                        error.addSuppressed(rollbackError);
                    }
                }
                SqliteErrorClassifier.Classification classification =
                        SqliteErrorClassifier.classify(error, item.transactionName);
                if (classification.category() != SqliteErrorClassifier.Category.OTHER) {
                    metrics.recordSqlError(classification.category());
                    errorLog.add(classification);
                } else if (error instanceof SQLException) {
                    metrics.recordSqlError(SqliteErrorClassifier.Category.OTHER);
                }
                if (classification.category() == SqliteErrorClassifier.Category.BUSY
                        && !began
                        && attempt < maxRetries) {
                    busyRetries.incrementAndGet();
                    sleepBackoff(attempt);
                    continue;
                }
                if (error instanceof TransactionBoundaryViolationException violation) {
                    throw violation;
                }
                if (error instanceof BusinessPersistenceException bpe) {
                    throw bpe;
                }
                if (error instanceof CommitOutcomeUnknownException unknown) {
                    throw unknown;
                }
                if (classification.category() == SqliteErrorClassifier.Category.BUSY && began) {
                    throw BusinessPersistenceException.reconciliationUnknown(
                            "commit outcome unknown or mid-transaction BUSY after write began",
                            error, item.requestId, item.transactionName);
                }
                if (error instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new BusinessPersistenceException(
                        "business write failed [" + classification.category() + "] in " + item.transactionName + ": " + error.getMessage(),
                        error, classification, item.requestId, item.transactionName);
            }
        }
    }

    private void beginImmediate() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("BEGIN IMMEDIATE");
        }
    }

    private void commit() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("COMMIT");
        }
    }

    private void rollback() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("ROLLBACK");
        }
    }

    private static void sleepBackoff(int attempt) {
        try {
            Thread.sleep(5L * (1L << attempt));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        queueLock.lock();
        try {
            queueNotEmpty.signalAll();
        } finally {
            queueLock.unlock();
        }
        try {
            thread.join(10_000);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // Best effort on shutdown.
            }
        }
    }
}
