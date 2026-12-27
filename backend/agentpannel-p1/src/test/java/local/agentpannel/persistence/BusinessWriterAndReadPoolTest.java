package local.agentpannel.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

class BusinessWriterAndReadPoolTest {
    @Test
    void db01QueueBackpressurePreservesReservedInternalWrites() throws Exception {
        PathHolder holder = new PathHolder("db01");
        try (BusinessDatabase db = BusinessDatabase.open(holder.root, 100L, 12, 4, 2)) {
            db.migrate();
            BusinessWriter writer = db.writer();
            // Occupy the single writer thread with a blocking gate item submitted to internal queue.
            CountDownLatch writerEntered = new CountDownLatch(1);
            CountDownLatch writerRelease = new CountDownLatch(1);
            CompletableFuture<Void> gateFuture = new CompletableFuture<>();
            assertTrue(writer.offerInternalAsync("gate", "gate-0", c -> {
                writerEntered.countDown();
                try {
                    assertTrue(writerRelease.await(20, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return null;
            }, gateFuture));
            assertTrue(writerEntered.await(5, TimeUnit.SECONDS));

            // Public quota is 12 - 4 = 8. Fill all 8 slots while writer is blocked.
            List<CompletableFuture<Void>> publicFutures = new ArrayList<>();
            List<String> acceptedIds = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                String reqId = "pub-req-" + i;
                CompletableFuture<Void> f = new CompletableFuture<>();
                assertTrue(writer.offerPublicAsync("public-insert", reqId, c -> {
                    try (PreparedStatement ps = c.prepareStatement(
                            "INSERT INTO execution_record(task_id, source_event_id, type, occurred_at, created_at) VALUES (?,?,?,?,?)")) {
                        ps.setString(1, "task-" + reqId);
                        ps.setString(2, reqId);
                        ps.setString(3, "public");
                        ps.setLong(4, 1L);
                        ps.setLong(5, System.currentTimeMillis());
                        ps.executeUpdate();
                    }
                    return null;
                }, f));
                publicFutures.add(f);
                acceptedIds.add(reqId);
            }

            List<String> rejectedIds = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                String reqId = "pub-overflow-" + i;
                try {
                    writer.submitPublic("public-overflow", reqId, c -> null);
                    rejectedIds.add("UNEXPECTED-" + reqId);
                } catch (WriteQueueFullException full) {
                    assertTrue(full.retriable());
                    assertEquals(reqId, full.requestId());
                    assertTrue(full.queryHint().contains(reqId));
                    rejectedIds.add(reqId);
                }
            }

            // Now saturate the 4 reserved internal slots and verify new public writes are also rejected
            // even after public slots would have been admitted, while all 4 internal writes succeed.
            List<CompletableFuture<Void>> internalFutures = new ArrayList<>();
            List<String> internalIds = new ArrayList<>();
            for (int internalIndex = 0; internalIndex < 4; internalIndex++) {
                final int i = internalIndex;
                String internalId = "proj-batch-" + i;
                CompletableFuture<Void> f = new CompletableFuture<>();
                assertTrue(writer.offerInternalAsync("projection-internal", internalId, c -> {
                    try (PreparedStatement ps = c.prepareStatement(
                            "INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) VALUES (?,?,?)")) {
                        ps.setString(1, internalId);
                        ps.setLong(2, i + 1L);
                        ps.setLong(3, System.currentTimeMillis());
                        ps.executeUpdate();
                    }
                    return null;
                }, f));
                internalFutures.add(f);
                internalIds.add(internalId);
            }
            assertThrows(WriteQueueFullException.class,
                    () -> writer.submitPublic("public-when-internal-full", "pub-when-internal-full", c -> null));

            writerRelease.countDown();
            CompletableFuture.allOf(gateFuture).get(20, TimeUnit.SECONDS);
            for (CompletableFuture<Void> f : publicFutures) f.get(20, TimeUnit.SECONDS);
            for (CompletableFuture<Void> f : internalFutures) f.get(20, TimeUnit.SECONDS);

            List<String> persistedPublic = queryStrings(db, "SELECT source_event_id FROM execution_record");
            List<String> persistedInternal = queryStrings(db, "SELECT projection_name FROM projection_checkpoint");
            assertEquals(8, persistedPublic.size());
            assertEquals(Set.copyOf(acceptedIds), Set.copyOf(persistedPublic));
            assertEquals(Set.copyOf(internalIds), Set.copyOf(persistedInternal));
            assertTrue(rejectedIds.stream().noneMatch(s -> s.startsWith("UNEXPECTED")));
            assertTrue(writer.metrics().snapshot().toString().contains("publicRejectedQueueFull"));

            EvidenceSupport.writeJson("db01/db01-result.json", Map.of(
                    "queueCapacity", 12,
                    "reservedInternal", 4,
                    "publicAcceptedAndCommitted", persistedPublic.size(),
                    "publicRejectedFastWithRequestId", rejectedIds.size(),
                    "internalSubmitted", internalIds.size(),
                    "internalCommittedWithoutLoss", persistedInternal.size(),
                    "publicRejectedWhenReservedExhausted", true,
                    "metrics", writer.metrics().snapshot(),
                    "status", "passed"));
        }
    }

    @Test
    void db02ConcurrentReadsAndSingleThreadWrites() throws Exception {
        PathHolder holder = new PathHolder("db02");
        try (BusinessDatabase db = BusinessDatabase.open(holder.root, 100L, 64, 16, 4)) {
            db.migrate();
            AtomicInteger counter = new AtomicInteger();
            for (int i = 0; i < 20; i++) {
                int index = i;
                db.writer().submitInternal("seed", "seed-" + i, c -> {
                    try (PreparedStatement ps = c.prepareStatement(
                            "INSERT INTO execution_record(task_id, source_event_id, type, occurred_at, created_at) VALUES (?,?,?,?,?)")) {
                        ps.setString(1, "t");
                        ps.setString(2, "ev-" + index);
                        ps.setString(3, "seed");
                        ps.setLong(4, index);
                        ps.setLong(5, System.currentTimeMillis());
                        ps.executeUpdate();
                    }
                    return null;
                });
            }

            Set<String> writerThreads = ConcurrentSet();
            Set<String> readerThreads = ConcurrentSet();
            ExecutorService pool = Executors.newFixedThreadPool(8);
            List<CompletableFuture<Void>> jobs = new ArrayList<>();
            for (int r = 0; r < 6; r++) {
                jobs.add(CompletableFuture.runAsync(() -> {
                    for (int k = 0; k < 80; k++) {
                        List<Integer> counts = db.readExecutor().queryConsistent(c -> {
                            try {
                                List<Integer> list = new ArrayList<>();
                                try (var rs = c.createStatement().executeQuery("SELECT count(*) FROM execution_record")) {
                                    while (rs.next()) list.add(rs.getInt(1));
                                }
                                return list;
                            } catch (java.sql.SQLException error) {
                                throw new IllegalStateException(error);
                            }
                        });
                        assertEquals(1, counts.size());
                        assertTrue(counts.get(0) >= 20);
                        readerThreads.add(Thread.currentThread().getName());
                    }
                }, pool));
            }
            for (int w = 0; w < 4; w++) {
                int worker = w;
                jobs.add(CompletableFuture.runAsync(() -> {
                    for (int k = 0; k < 30; k++) {
                        String id = "w-" + worker + "-" + k;
                        db.writer().submitPublic("insert-item", id, c -> {
                            writerThreads.add(Thread.currentThread().getName());
                            try (PreparedStatement ps = c.prepareStatement(
                                    "INSERT INTO execution_record(task_id, source_event_id, type, occurred_at, created_at) VALUES (?,?,?,?,?)")) {
                                ps.setString(1, "t");
                                ps.setString(2, id);
                                ps.setString(3, "write");
                                ps.setLong(4, counter.incrementAndGet());
                                ps.setLong(5, System.currentTimeMillis());
                                ps.executeUpdate();
                            }
                            return null;
                        });
                    }
                }, pool));
            }
            CompletableFuture.allOf(jobs.toArray(new CompletableFuture[0])).get(60, TimeUnit.SECONDS);
            pool.shutdownNow();

            // Direct read-only connection rejects writes.
            List<String> writeRejectionCodes = new ArrayList<>();
            try (Connection readOnly = db.openReadOnlyConnection()) {
                assertEquals("1", BusinessDatabase.readPragmas(readOnly).get("query_only"));
                try (var stmt = readOnly.createStatement()) {
                    stmt.executeUpdate("INSERT INTO execution_record(task_id, source_event_id, type, occurred_at, created_at) VALUES ('x','y','z',1,1)");
                } catch (Exception e) {
                    writeRejectionCodes.add(String.valueOf(e.getMessage()));
                }
                // BEGIN IMMEDIATE on read-only connection also rejected by SQLite.
                try (var stmt = readOnly.createStatement()) {
                    stmt.execute("BEGIN IMMEDIATE");
                    stmt.execute("ROLLBACK");
                    writeRejectionCodes.add("UNEXPECTED-BEGIN-IMMEDIATE");
                } catch (Exception e) {
                    writeRejectionCodes.add(String.valueOf(e.getMessage()));
                }
            }
            assertEquals(Set.of("business-writer"), writerThreads);
            assertTrue(readerThreads.size() >= 2);
            assertFalse(writeRejectionCodes.isEmpty());
            assertTrue(writeRejectionCodes.stream().noneMatch(s -> s.startsWith("UNEXPECTED")));
            Integer total = queryInt(db, "SELECT count(*) FROM execution_record");
            assertEquals(140, total);
            EvidenceSupport.writeJson("db02/db02-result.json", Map.of(
                    "writerThreads", writerThreads,
                    "readerThreads", readerThreads,
                    "distinctReadConnections", db.readExecutor().distinctConnectionCount(),
                    "committedRows", total,
                    "readOnlyWriteAndBeginImmediateRejected", writeRejectionCodes,
                    "status", "passed"));
        }
    }

    @Test
    void db04SlowTransactionWarningPreservesAtomicity() throws Exception {
        PathHolder holder2 = new PathHolder("db04-verify");
        try (BusinessDatabase db = BusinessDatabase.open(holder2.root, 100L, 64, 16, 2)) {
            db.migrate();
            List<BusinessWriter.SlowTransactionWarning> list = new ArrayList<>();
            db.writer().onSlowTransaction(list::add);
            db.writer().submitPublic("db04-atomic-slow", "corr-db04-atomic", c -> {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) VALUES (?,?,?)")) {
                    ps.setString(1, "committed-row");
                    ps.setLong(2, 7L);
                    ps.setLong(3, System.currentTimeMillis());
                    ps.executeUpdate();
                }
                Thread.sleep(150);
                return null;
            });
            assertEquals(1, list.size());
            BusinessWriter.SlowTransactionWarning warning = list.get(0);
            assertEquals("db04-atomic-slow", warning.transactionName());
            assertEquals("corr-db04-atomic", warning.correlationId());
            assertTrue(warning.durationMs() >= 150);

            assertThrows(RuntimeException.class, () ->
                    db.writer().submitPublic("db04-atomic-rollback", "corr-db04-rollback-2", c -> {
                        c.createStatement().executeUpdate("INSERT INTO projection_checkpoint(projection_name, framework_cursor, updated_at) VALUES ('partial-row',1,1)");
                        Thread.sleep(140);
                        throw new IllegalStateException("boom");
                    }));
            Integer partialCount = db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery("SELECT count(*) FROM projection_checkpoint WHERE projection_name='partial-row'")) {
                    rs.next();
                    return rs.getInt(1);
                }
            });
            assertEquals(0, partialCount);
            EvidenceSupport.writeJson("db04/db04-result.json", Map.of(
                    "warning", Map.of("transactionName", warning.transactionName(), "correlationId", warning.correlationId(), "durationMs", warning.durationMs()),
                    "partialRowAfterRollback", partialCount,
                    "metrics", db.metrics().snapshot(),
                    "status", "passed"));
        }
    }

    @Test
    void db05TransactionGuardRejectsRecursiveWritesAndFrameworkCallsWithoutDeadlock() throws Exception {
        PathHolder holder = new PathHolder("db05");
        try (BusinessDatabase db = BusinessDatabase.open(holder.root, 100L, 64, 16, 2)) {
            db.migrate();
            long start = System.nanoTime();
            TransactionBoundaryViolationException recursive =
                    assertThrows(TransactionBoundaryViolationException.class, () ->
                            db.writer().submitPublic("db05-outer", "req-db05-1", c -> {
                                return db.writer().submitPublic("db05-inner", "req-db05-2", inner -> null);
                            }));
            assertTrue(recursive.getMessage().contains("RECURSIVE_WRITE_SUBMIT_AND_WAIT")
                    || recursive.getMessage().contains("forbidden operation"));

            // Framework operation inside transaction is rejected by TransactionGuard.
            TransactionBoundaryViolationException frameworkViolation =
                    assertThrows(TransactionBoundaryViolationException.class, () ->
                            db.writer().submitPublic("db05-framework", "req-db05-3", c -> {
                                TransactionGuard.checkFrameworkEntry();
                                return null;
                            }));

            // Direct submitInternal from writer thread also rejected before enqueue.
            TransactionBoundaryViolationException internalViolation =
                    assertThrows(TransactionBoundaryViolationException.class, () ->
                            db.writer().submitPublic("db05-internal", "req-db05-4", c ->
                                    db.writer().submitInternal("db05-inner-internal", inner -> null)));

            // Outer transaction committed cleanly after rejected attempts; no deadlock, writer remains usable.
            TransactionBoundaryViolationException modelViolation =
                    assertThrows(TransactionBoundaryViolationException.class, () ->
                            db.writer().submitPublic("db05-model", "req-db05-model", c -> {
                                TransactionGuard.check(TransactionGuard.ForbiddenOperation.MODEL_OPERATION);
                                return null;
                            }));
            TransactionBoundaryViolationException fileViolation =
                    assertThrows(TransactionBoundaryViolationException.class, () ->
                            db.writer().submitPublic("db05-file", "req-db05-file", c -> {
                                TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
                                return null;
                            }));
            String ping = db.writer().submitPublic("db05-after-guard", "req-db05-5", c -> {
                assertEquals("db05-after-guard", TransactionGuard.currentTransactionName());
                return "healthy";
            });
            assertEquals("healthy", ping);
            long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
            assertTrue(elapsedMs < 5000, "TransactionGuard checks must not deadlock");
            EvidenceSupport.writeJson("db05/db05-result.json", Map.of(
                    "recursiveWriteRejected", recursive.getMessage(),
                    "frameworkCallRejected", frameworkViolation.getMessage(),
                    "internalRecursiveRejected", internalViolation.getMessage(),
                    "modelCallRejected", modelViolation.getMessage(),
                    "fileDeliveryRejected", fileViolation.getMessage(),
                    "postCheckWriterHealthy", ping,
                    "elapsedMs", elapsedMs,
                    "status", "passed"));
        }
    }

    private static Set<String> ConcurrentSet() {
        return java.util.concurrent.ConcurrentHashMap.newKeySet();
    }

    private static List<String> queryStrings(BusinessDatabase db, String sql) {
        return db.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery(sql)) {
                List<String> rows = new ArrayList<>();
                while (rs.next()) rows.add(rs.getString(1));
                return rows;
            }
        });
    }

    private static Integer queryInt(BusinessDatabase db, String sql) {
        return db.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery(sql)) {
                rs.next();
                return rs.getInt(1);
            }
        });
    }

    static final class PathHolder {
        final java.nio.file.Path root;
        PathHolder(String name) {
            this.root = EvidenceSupport.ensureDirectory("m2-2-workspaces/" + name + "-" + System.nanoTime());
        }
    }
}
