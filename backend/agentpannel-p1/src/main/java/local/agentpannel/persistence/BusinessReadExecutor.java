package local.agentpannel.persistence;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** Independent read-only connection pool (2-4 connections) with PRAGMA query_only=ON. */
public final class BusinessReadExecutor implements AutoCloseable {
    private final ArrayBlockingQueue<Connection> pool;
    private final ExecutorService executor;
    private final PersistenceMetrics metrics;
    private final Set<String> readerThreadNames = ConcurrentHashMap.newKeySet();
    private final Set<String> connectionIdentityHashes = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    BusinessReadExecutor(BusinessDatabase database, int poolSize) {
        if (poolSize < 2 || poolSize > 4) {
            throw new IllegalArgumentException("read pool size must be 2..4");
        }
        this.metrics = database.metrics();
        this.pool = new ArrayBlockingQueue<>(poolSize);
        for (int i = 0; i < poolSize; i++) {
            pool.add(database.openReadOnlyConnection());
        }
        AtomicInteger index = new AtomicInteger();
        this.executor =
                Executors.newFixedThreadPool(
                        poolSize,
                        runnable -> {
                            Thread thread = new Thread(runnable, "business-reader-" + index.getAndIncrement());
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    public <T> T query(BusinessDatabase.TransactionWork<T> query) {
        EventLoopBlockingGuard.assertNotEventLoop();
        try {
            return queryAsync(query).get(30, TimeUnit.SECONDS);
        } catch (Exception error) {
            Throwable cause = error.getCause() != null ? error.getCause() : error;
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IllegalStateException("business read query failed", cause);
        }
    }

    public <T> CompletableFuture<T> queryAsync(BusinessDatabase.TransactionWork<T> work) {
        if (closed.get()) {
            throw new IllegalStateException("BusinessReadExecutor is closed");
        }
        TransactionGuard.checkFrameworkEntry();
        long enqueuedAt = System.nanoTime();
        return CompletableFuture.supplyAsync(
                () -> {
                    Connection connection;
                    try {
                        connection = pool.poll(10, TimeUnit.SECONDS);
                        if (connection == null) {
                            metrics.incrementReadPoolWaits();
                            connection = pool.take();
                        }
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("interrupted acquiring read connection", error);
                    }
                    try {
                        if (System.nanoTime() - enqueuedAt > 5_000_000L) {
                            metrics.incrementReadPoolWaits();
                        }
                        readerThreadNames.add(Thread.currentThread().getName());
                        connectionIdentityHashes.add(
                                Integer.toHexString(System.identityHashCode(connection)));
                        TransactionGuard.enter("read-only-query");
                        return work.run(connection);
                    } catch (RuntimeException error) {
                        throw error;
                    } catch (Exception error) {
                        throw new IllegalStateException("business read query failed", error);
                    } finally {
                        TransactionGuard.exit();
                        pool.offer(connection);
                    }
                },
                executor);
    }

    public Set<String> readerThreadNames() {
        return Set.copyOf(readerThreadNames);
    }

    public int distinctConnectionCount() {
        return connectionIdentityHashes.size();
    }

    public <T> List<T> queryConsistent(Function<Connection, List<T>> query) {
        return query(
                connection -> {
                    try (Statement statement = connection.createStatement()) {
                        statement.execute("BEGIN");
                        try {
                            return query.apply(connection);
                        } finally {
                            statement.execute("ROLLBACK");
                        }
                    }
                });
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        executor.shutdownNow();
        for (Connection connection : pool) {
            try {
                connection.close();
            } catch (Exception ignored) {
                // Best effort on close.
            }
        }
    }
}
