package local.agentpannel.persistence;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** Seven minimum persistence metrics from docs/03 section 5.3. */
public final class PersistenceMetrics {
    private final int capacity;
    private final int reservedInternal;
    private final Path databasePath;
    private final ConcurrentLinkedQueue<Long> queueWaitMs = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Long> totalCommitMs = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Long> transactionMs = new ConcurrentLinkedQueue<>();
    private final AtomicLong busyErrors = new AtomicLong();
    private final AtomicLong lockedErrors = new AtomicLong();
    private final AtomicLong constraintErrors = new AtomicLong();
    private final AtomicLong otherErrors = new AtomicLong();
    private final AtomicLong slowTransactions = new AtomicLong();
    private final AtomicLong checkpointCount = new AtomicLong();
    private final AtomicLong checkpointTotalMs = new AtomicLong();
    private final AtomicLong checkpointFailures = new AtomicLong();
    private final AtomicLong projectionRetries = new AtomicLong();
    private final AtomicLong projectionLag = new AtomicLong();
    private final AtomicLong lastProjectionSuccessEpochMs = new AtomicLong();
    private final AtomicLong readPoolWaits = new AtomicLong();
    private final AtomicLong deliveryConflicts = new AtomicLong();
    private final AtomicLong deliveryExceptions = new AtomicLong();
    private final AtomicLong publicRejectedQueueFull = new AtomicLong();
    private final LongSupplier depthSupplier;
    private final LongSupplier internalDepthSupplier;

    PersistenceMetrics(
            int capacity,
            int reservedInternal,
            Path databasePath,
            LongSupplier depthSupplier,
            LongSupplier internalDepthSupplier) {
        this.capacity = capacity;
        this.reservedInternal = reservedInternal;
        this.databasePath = databasePath;
        this.depthSupplier = depthSupplier;
        this.internalDepthSupplier = internalDepthSupplier;
    }

    void recordTimings(long queueWait, long totalCommit, long txDuration, boolean slow) {
        queueWaitMs.add(queueWait);
        totalCommitMs.add(totalCommit);
        transactionMs.add(txDuration);
        if (slow) {
            slowTransactions.incrementAndGet();
        }
        trimIfLarge(queueWaitMs);
        trimIfLarge(totalCommitMs);
        trimIfLarge(transactionMs);
    }

    public void recordSqlError(SqliteErrorClassifier.Category category) {
        switch (category) {
            case BUSY -> busyErrors.incrementAndGet();
            case LOCKED -> lockedErrors.incrementAndGet();
            case CONSTRAINT -> constraintErrors.incrementAndGet();
            case OTHER -> otherErrors.incrementAndGet();
        }
    }

    public void recordCheckpoint(long durationMs, boolean success) {
        checkpointCount.incrementAndGet();
        checkpointTotalMs.addAndGet(Math.max(0, durationMs));
        if (!success) {
            checkpointFailures.incrementAndGet();
        }
    }

    public void recordProjection(long lag, long retryCount, long lastSuccessEpochMs) {
        projectionLag.set(Math.max(0, lag));
        projectionRetries.set(Math.max(0, retryCount));
        if (lastSuccessEpochMs > 0) {
            lastProjectionSuccessEpochMs.set(lastSuccessEpochMs);
        }
    }

    public void incrementReadPoolWaits() {
        readPoolWaits.incrementAndGet();
    }

    public void incrementDeliveryConflicts() {
        deliveryConflicts.incrementAndGet();
    }

    public void incrementDeliveryExceptions() {
        deliveryExceptions.incrementAndGet();
    }

    void incrementPublicRejectedQueueFull() {
        publicRejectedQueueFull.incrementAndGet();
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> snapshot = new LinkedHashMap<>();
        int depth = (int) depthSupplier.getAsLong();
        int internalDepth = (int) internalDepthSupplier.getAsLong();
        Map<String, Object> queue = new LinkedHashMap<>();
        queue.put("depth", depth);
        queue.put("capacity", capacity);
        queue.put("publicQuota", capacity - reservedInternal);
        queue.put("reservedInternalQuota", reservedInternal);
        queue.put("internalDepth", internalDepth);
        queue.put("reservedUsageRatio", reservedInternal == 0 ? 0.0 : (double) internalDepth / reservedInternal);
        queue.put("publicRejectedQueueFull", publicRejectedQueueFull.get());
        snapshot.put("writeQueue", queue);

        Map<String, Object> timings = new LinkedHashMap<>();
        timings.put("queueWaitMs", distribution(queueWaitMs));
        timings.put("enqueueToCommitMs", distribution(totalCommitMs));
        snapshot.put("timings", timings);

        Map<String, Object> tx = new LinkedHashMap<>(distribution(transactionMs));
        tx.put("slowCount", slowTransactions.get());
        snapshot.put("transactions", tx);

        Map<String, Object> errors = new LinkedHashMap<>();
        errors.put("SQLITE_BUSY", busyErrors.get());
        errors.put("SQLITE_LOCKED", lockedErrors.get());
        errors.put("CONSTRAINT", constraintErrors.get());
        errors.put("OTHER", otherErrors.get());
        snapshot.put("errors", errors);

        Map<String, Object> walStats = new LinkedHashMap<>();
        long walSize = 0;
        try {
            Path wal = databasePath.resolveSibling(databasePath.getFileName() + "-wal");
            if (Files.exists(wal)) {
                walSize = Files.size(wal);
            }
        } catch (IOException ignored) {
            // Size remains best-effort if checkpoint deleted the file concurrently.
        }
        walStats.put("sizeBytes", walSize);
        walStats.put("checkpointCount", checkpointCount.get());
        walStats.put("checkpointTotalMs", checkpointTotalMs.get());
        walStats.put("checkpointFailures", checkpointFailures.get());
        snapshot.put("wal", walStats);

        Map<String, Object> projection = new LinkedHashMap<>();
        projection.put("frameworkCursorLag", projectionLag.get());
        projection.put("failureRetries", projectionRetries.get());
        projection.put("lastSuccessEpochMs", lastProjectionSuccessEpochMs.get());
        snapshot.put("projection", projection);

        Map<String, Object> read = new LinkedHashMap<>();
        read.put("poolWaitCount", readPoolWaits.get());
        read.put("deliveryConflicts", deliveryConflicts.get());
        read.put("deliveryExceptions", deliveryExceptions.get());
        snapshot.put("readAndDelivery", read);
        return snapshot;
    }

    private static Map<String, Object> distribution(ConcurrentLinkedQueue<Long> source) {
        List<Long> sorted = new ArrayList<>(source);
        sorted.sort(Comparator.naturalOrder());
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("count", sorted.size());
        result.put("p50", percentile(sorted, 0.50));
        result.put("p95", percentile(sorted, 0.95));
        result.put("max", sorted.isEmpty() ? 0 : sorted.get(sorted.size() - 1));
        return result;
    }

    private static long percentile(List<Long> sorted, double p) {
        if (sorted.isEmpty()) {
            return 0;
        }
        int index = (int) Math.ceil(p * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
    }

    private static void trimIfLarge(ConcurrentLinkedQueue<Long> queue) {
        while (queue.size() > 20000) {
            queue.poll();
        }
    }
}
