package local.agentpannel.application;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import local.agentpannel.persistence.TransactionGuard;

/** Executes framework commands serially per taskId and in parallel across different taskIds. */
public final class CommandDispatcher implements AutoCloseable {
    private final ExecutorService pool;
    private final ConcurrentMap<String, Object> locks = new ConcurrentHashMap<>();

    public CommandDispatcher(int parallelism) {
        this.pool =
                Executors.newFixedThreadPool(
                        Math.max(2, parallelism),
                        runnable -> {
                            Thread thread = new Thread(runnable, "command-dispatcher");
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    public <T> T dispatch(String taskId, Supplier<T> operation) {
        TransactionGuard.checkFrameworkEntry();
        Object lock = locks.computeIfAbsent(taskId, key -> new Object());
        CompletableFuture<T> future =
                CompletableFuture.supplyAsync(
                        () -> {
                            synchronized (lock) {
                                TransactionGuard.checkFrameworkEntry();
                                return operation.get();
                            }
                        },
                        pool);
        try {
            return future.get(60, TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted dispatching task " + taskId, error);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException("dispatch failed for task " + taskId, cause);
        } catch (TimeoutException error) {
            throw new IllegalStateException("dispatch timed out for task " + taskId, error);
        }
    }

    public <T> CompletableFuture<T> dispatchAsync(String taskId, Supplier<T> operation) {
        return CompletableFuture.supplyAsync(() -> dispatch(taskId, operation));
    }

    @Override
    public void close() {
        pool.shutdownNow();
    }
}