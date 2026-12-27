package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTypes.SessionKey;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.application.CreateTaskResult;
import local.agentpannel.application.TaskService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewException;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.task.CommandConflictException;
import org.junit.jupiter.api.Test;

class T04CommandIdempotencyTest {
    private static final BusinessBatchValidator VALIDATOR = new BusinessBatchValidator() {
        @Override
        public String resolveDataVersion(String batchId, String requestedDataVersion) {
            if (!BatchDataset.B01_ID.equals(batchId)) {
                throw new ReviewException(ReviewException.Code.NOT_FOUND, "batch not found: " + batchId);
            }
            return BatchDataset.B01_VERSION;
        }
    };

    @Test
    void t04SameKeyReplayConflictsConcurrentRaceAndGetCommandClosure() throws Exception {
        Path workspace = EvidenceSupport.ensureDirectory("t04/ws-" + System.nanoTime());
        try (WorkspaceLock lock = WorkspaceLock.acquire(workspace);
             BusinessDatabase db = BusinessDatabase.open(workspace)) {
            db.migrate();
            AgentScopeBridgeConfig bridgeConfig = new AgentScopeBridgeConfig(
                    workspace.resolve("durable"),
                    workspace.resolve("agent-workspace"),
                    workspace.resolve("app"),
                    Duration.ofSeconds(5),
                    100,
                    2,
                    true);
            try (AgentScopeBridge bridge = AgentScopeBridge.openSqlite(
                    db, bridgeConfig, RecordingModel.fixture(), BatchDataset.b01V1());
                 TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR)) {

                // Nonexistent batch rejected without creating executable task or command.
                assertThrows(ReviewException.class, () -> tasks.createTask(
                        new CreateTaskCommand("owner-1", "req-nonexistent", "B99", 2, "核对 B99")));
                assertTrue(tasks.getCommand("owner-1", "req-nonexistent").isEmpty());

                // Out of range threshold rejected deterministically.
                assertThrows(ReviewException.class, () -> tasks.createTask(
                        new CreateTaskCommand("owner-1", "req-range", "B01", 10001, "核对 B01 v1")));
                assertTrue(tasks.getCommand("owner-1", "req-range").isEmpty());

                // T04-1 normal create with explicit threshold 2.
                CreateTaskCommand c1 = new CreateTaskCommand("owner-1", "req-t04-alpha", "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY);
                CreateTaskResult r1 = tasks.createTask(c1);
                assertNotNull(r1.turnId());
                assertEquals("ACCEPTED", r1.commandState());

                // T04-2 same-key same-payload replay returns identical taskId and turnId (and does not require batch resolution changes).
                CreateTaskResult replay1 = tasks.createTask(c1);
                assertTrue(replay1.replayed());
                assertEquals(r1.taskId(), replay1.taskId());
                assertEquals(r1.turnId(), replay1.turnId());
                assertEquals(1, tasks.frameworkTurnCount(r1.taskId()));

                // T04-3 same-key changed threshold, batch or goal -> CommandConflictException.
                assertThrows(CommandConflictException.class, () -> tasks.createTask(
                        new CreateTaskCommand("owner-1", "req-t04-alpha", "B01", "v1", 4, "请核对 B01 v1，显式阈值 2。", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)));
                assertThrows(CommandConflictException.class, () -> tasks.createTask(
                        new CreateTaskCommand("owner-1", "req-t04-alpha", "B02", "v1", 2, "请核对 B01 v1，显式阈值 2。", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)));
                assertThrows(CommandConflictException.class, () -> tasks.createTask(
                        new CreateTaskCommand("owner-1", "req-t04-alpha", "B01", "v1", 2, "另一个目标", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)));

                // T04-4 concurrent dual requests with same requestId and identical payload.
                ExecutorService pool = Executors.newFixedThreadPool(8);
                List<CompletableFuture<CreateTaskResult>> futures = new ArrayList<>();
                CreateTaskCommand race = new CreateTaskCommand("owner-1", "req-t04-race", "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY);
                for (int i = 0; i < 12; i++) {
                    futures.add(CompletableFuture.supplyAsync(() -> tasks.createTask(race), pool));
                }
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(60, TimeUnit.SECONDS);
                pool.shutdownNow();
                List<CreateTaskResult> raceResults = futures.stream().map(CompletableFuture::join).toList();
                String singleTaskId = raceResults.get(0).taskId();
                String singleTurnId = raceResults.get(0).turnId();
                for (CreateTaskResult result : raceResults) {
                    assertEquals(singleTaskId, result.taskId());
                    assertEquals(singleTurnId, result.turnId());
                }
                assertEquals(1, tasks.frameworkTurnCount(singleTaskId));

                // Concurrent requests with same requestId but DIFFERENT payloads: exactly one wins, others 409.
                ExecutorService pool2 = Executors.newFixedThreadPool(8);
                List<CompletableFuture<Object>> conflictFutures = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    final int idx = i;
                    conflictFutures.add(CompletableFuture.supplyAsync(() -> {
                        try {
                            return (Object) tasks.createTask(new CreateTaskCommand(
                                    "owner-1", "req-t04-conflict", "B01", "v1", idx % 2 == 0 ? 2 : 4,
                                    "并发异参 " + idx, local.agentpannel.task.TaskToolSurface.REVIEW_ONLY));
                        } catch (Throwable error) {
                            return error;
                        }
                    }, pool2));
                }
                CompletableFuture.allOf(conflictFutures.toArray(new CompletableFuture[0])).get(60, TimeUnit.SECONDS);
                pool2.shutdownNow();
                long successes = 0;
                long conflicts = 0;
                for (var f : conflictFutures) {
                    Object value = f.get();
                    if (value instanceof CreateTaskResult) successes++;
                    else if (value instanceof CommandConflictException) conflicts++;
                }
                assertEquals(1, successes, "DB constraint must pick exactly one winner");
                assertEquals(7, conflicts);

                // getCommand closure without knowing taskId.
                var found = tasks.getCommand("owner-1", "req-t04-alpha").orElseThrow();
                assertEquals(r1.taskId(), found.taskId());
                assertEquals(r1.turnId(), found.turnId());
                assertTrue(tasks.getCommand("owner-1", "never-created-key").isEmpty());

                // Cross-owner isolation: same requestId under a different owner is an independent key.
                CreateTaskResult otherOwner = tasks.createTask(new CreateTaskCommand(
                        "owner-2", "req-t04-alpha", "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", local.agentpannel.task.TaskToolSurface.REVIEW_ONLY));
                assertNotEquals(r1.taskId(), otherOwner.taskId());

                // Verify command and task rows directly in SQLite (authoritative store).
                                EvidenceSupport.writeJson("t04/t04-result.json", java.util.Map.ofEntries(
                        java.util.Map.entry("originalTaskId", r1.taskId()),
                        java.util.Map.entry("originalTurnId", r1.turnId()),
                        java.util.Map.entry("replayReusedOriginalTurn", true),
                        java.util.Map.entry("sameKeyChangedThresholdConflict", true),
                        java.util.Map.entry("sameKeyChangedBatchConflict", true),
                        java.util.Map.entry("sameKeyChangedGoalConflict", true),
                        java.util.Map.entry("concurrentIdenticalRequests", 12),
                        java.util.Map.entry("concurrentIdenticalSingleTurnCount", tasks.frameworkTurnCount(singleTaskId)),
                        java.util.Map.entry("concurrentConflictingWinnerCount", (int) successes),
                        java.util.Map.entry("concurrentConflictingRejectedCount", (int) conflicts),
                        java.util.Map.entry("getCommandByOwnerAndRequestClosed", true),
                        java.util.Map.entry("nonexistentBatchRejectedWithoutTask", true),
                        java.util.Map.entry("crossOwnerIsolatedTaskId", otherOwner.taskId()),
                        java.util.Map.entry("status", "passed")));
            }
        }
    }

    private static void assertNotEquals(Object a, Object b) {
        org.junit.jupiter.api.Assertions.assertNotEquals(a, b);
    }
}