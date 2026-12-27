package local.agentpannel.review;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import local.agentpannel.EvidenceSupport;
import local.agentpannel.application.MinimalDeliveryCoordinator;
import local.agentpannel.application.MinimalDeliveryOutcome;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import org.junit.jupiter.api.Test;

final class ToolEvidenceLedgerRegressionTest {
    private static final String TASK = "task-le";
    private static final String TURN = "turn-le";
    private static final String RUN = "run-le";
    private static final String INPUT_REVISION = "input-le-r1";
    private static final ReviewInput INPUT =
            ReviewInput.explicit(
                    TASK,
                    INPUT_REVISION,
                    AgentDefinition.DEFINITION_VERSION,
                    "B01",
                    "v1",
                    2);
    private static final ExecutionContext CONTEXT =
            new ExecutionContext(
                    TASK,
                    TURN,
                    RUN,
                    INPUT_REVISION,
                    AgentDefinition.DEFINITION_VERSION);

    @Test
    void le01PersistenceFailureLeavesNoInMemoryOrDiskSuccess() throws Exception {
        Path directory = EvidenceSupport.resetDirectory("le/le01-ledger");
        AtomicBoolean failOnce = new AtomicBoolean(true);
        ToolEvidenceLedger ledger =
                new ToolEvidenceLedger(
                        directory,
                        (targetDirectory, taskId, evidence) -> {
                            if (failOnce.compareAndSet(true, false)) {
                                throw new IOException("injected evidence persistence failure");
                            }
                            ToolEvidenceLedger.writeEvidenceFile(
                                    targetDirectory, taskId, evidence);
                        });
        ReviewDeliveryValidator.ToolEvidence progress = checkEvidence("call-le01", RUN);
        assertThrows(
                ReviewException.class, () -> ledger.record(TASK, progress));
        assertTrue(ledger.evidence(TASK).isEmpty());
        assertTrue(
                Files.list(directory).noneMatch(path -> path.getFileName().toString().endsWith(".json")));
        assertTrue(new ToolEvidenceLedger(directory).evidence(TASK).isEmpty());
        EvidenceSupport.writeJson(
                "le/le01-failed-persist.json",
                Map.of("memoryCount", 0, "diskCount", 0, "successCount", 0));
    }

    @Test
    void le02RetryAfterPersistenceRecoveryRecordsEvidenceAndDelivers() {
        Path directory = EvidenceSupport.resetDirectory("le/le02-ledger");
        AtomicBoolean failOnce = new AtomicBoolean(true);
        ToolEvidenceLedger ledger =
                new ToolEvidenceLedger(
                        directory,
                        (targetDirectory, taskId, evidence) -> {
                            if (failOnce.compareAndSet(true, false)) {
                                throw new IOException("injected evidence persistence failure");
                            }
                            ToolEvidenceLedger.writeEvidenceFile(
                                    targetDirectory, taskId, evidence);
                        });
        ReviewDeliveryValidator.ToolEvidence lookup =
                lookupEvidence("call-le02-lookup", RUN);
        assertThrows(ReviewException.class, () -> ledger.record(TASK, lookup));
        ledger.record(TASK, lookup);
        ledger.record(TASK, checkEvidence("call-le02-check", RUN));
        assertEquals(2, ledger.evidence(TASK).size());

        MinimalDeliveryCoordinator coordinator =
                new MinimalDeliveryCoordinator(
                        new EmptyStore(),
                        BatchDataset.b01V1(),
                        ledger,
                        ignored ->
                                new MinimalDeliveryCoordinator.ExplicitInputBinding(
                                        INPUT, TURN),
                        (taskId, toolCallId) ->
                                new ReviewDeliveryValidator.ResolvedToolExecution(
                                        TURN, RUN));
        MinimalDeliveryOutcome outcome =
                coordinator.coordinate(TASK, TURN, true, false);
        assertTrue(outcome.delivered(), outcome.reason());
        assertEquals(2, outcome.record().anomalies().size());
        EvidenceSupport.writeJson("le/le02-retry-delivered.json", outcome);
    }

    @Test
    void le03DuplicateActualCheckIsVisibleToIndependentSidecarButDeduplicatedByLedger() {
        ToolEvidenceLedger ledger = new ToolEvidenceLedger();
        CopyOnWriteArrayList<ReviewExecutionAudit.Event> audit = new CopyOnWriteArrayList<>();
        AtomicInteger dataLookups = new AtomicInteger();
        ReviewDataSource counted =
                (batchId, version) -> {
                    dataLookups.incrementAndGet();
                    return BatchDataset.b01V1().lookup(batchId, version);
                };
        ReviewTools tools =
                ReviewTools.durable(
                        () -> INPUT.scope(),
                        () -> INPUT,
                        counted,
                        CONTEXT,
                        null,
                        ledger,
                        audit::add,
                        Duration.ofSeconds(5));
        AgentTool check =
                tools.tools().stream()
                        .filter(tool -> tool.getName().equals("check_batch"))
                        .findFirst()
                        .orElseThrow();
        ToolCallParam call = toolCall("call-le03-check", "check_batch", Map.of());
        ToolResultBlock first = check.callAsync(call).block();
        ToolResultBlock second = check.callAsync(call).block();
        assertEquals(io.agentscope.core.message.ToolResultState.SUCCESS, first.getState());
        assertEquals(io.agentscope.core.message.ToolResultState.SUCCESS, second.getState());

        assertEquals(2, dataLookups.get());
        assertEquals(2, count(audit, ReviewExecutionAudit.Phase.TOOL_ENTERED));
        assertEquals(2, count(audit, ReviewExecutionAudit.Phase.RULE_EVALUATED));
        assertEquals(1, count(audit, ReviewExecutionAudit.Phase.SUCCESS_COMMITTED));
        assertEquals(1, ledger.evidence(TASK).size());
        assertFalse(ledger.evidence(TASK).isEmpty());
        EvidenceSupport.writeJson(
                "le/le03-duplicate-actual-execution.json",
                Map.of(
                        "dataLookups", dataLookups.get(),
                        "entered", count(audit, ReviewExecutionAudit.Phase.TOOL_ENTERED),
                        "ruleEvaluations", count(audit, ReviewExecutionAudit.Phase.RULE_EVALUATED),
                        "successCommits", count(audit, ReviewExecutionAudit.Phase.SUCCESS_COMMITTED),
                        "ledgerRecords", ledger.evidence(TASK).size(),
                        "audit",
                                audit.stream()
                                        .map(
                                                event ->
                                                        Map.of(
                                                                "phase",
                                                                event.phase().name(),
                                                                "occurredAt",
                                                                event.occurredAt().toString(),
                                                                "thread",
                                                                event.threadName(),
                                                                "runId",
                                                                event.runId(),
                                                                "toolCallId",
                                                                event.toolCallId()))
                                        .toList()));
    }

    @Test
    void loadRejectsFilenameDigestAndTaskContextTampering() throws Exception {
        Path directory = EvidenceSupport.resetDirectory("le/load-validation");
        ToolEvidenceLedger original = new ToolEvidenceLedger(directory);
        original.record(TASK, lookupEvidence("load-validation-call", RUN));
        Path persisted =
                Files.list(directory)
                        .filter(path -> path.getFileName().toString().endsWith(".json"))
                        .findFirst()
                        .orElseThrow();
        Path renamed = directory.resolve("renamed.json");
        Files.copy(persisted, renamed);
        assertThrows(ReviewException.class, () -> new ToolEvidenceLedger(directory));
        Files.delete(renamed);

        ObjectNode file =
                (ObjectNode) new ObjectMapper().readTree(persisted.toFile());
        ((ObjectNode) file.get("evidence").get(0).get("executionContext"))
                .put("taskId", "another-task");
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(persisted.toFile(), file);
        assertThrows(ReviewException.class, () -> new ToolEvidenceLedger(directory));
        EvidenceSupport.writeJson(
                "le/load-validation.json",
                Map.of(
                        "wrongFilenameRejected", true,
                        "wrongTaskContextRejected", true));
    }

    @Test
    void le04FailedFirstPersistKeepsStableLockForConcurrentWriters() throws Exception {
        Path directory = EvidenceSupport.resetDirectory("le/le04-stable-lock");
        String taskId = "task-le04";
        AtomicBoolean failFirst = new AtomicBoolean(true);
        CountDownLatch aEnteredWriter = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            ToolEvidenceLedger ledger =
                    new ToolEvidenceLedger(
                            directory,
                            (targetDirectory, writtenTaskId, evidence) -> {
                                if (failFirst.compareAndSet(true, false)) {
                                    aEnteredWriter.countDown();
                                    awaitCondition(
                                            () -> Thread.getAllStackTraces().keySet().stream()
                                                    .anyMatch(
                                                            thread ->
                                                                    thread.getName()
                                                                            .equals("le04-b")
                                                                            && isBlockedEnteringRecord(
                                                                                    thread)),
                                            "B blocked on ledger monitor before A releases");
                                    throw new IOException(
                                            "injected LE04 first persist failure");
                                }
                                ToolEvidenceLedger.writeEvidenceFile(
                                        targetDirectory, writtenTaskId, evidence);
                            });
            ReviewDeliveryValidator.ToolEvidence a =
                    withTask(lookupEvidence("call-le04-a", "run-le04-a"), taskId, "run-le04-a");
            ReviewDeliveryValidator.ToolEvidence b =
                    withTask(lookupEvidence("call-le04-b", "run-le04-b"), taskId, "run-le04-b");
            ReviewDeliveryValidator.ToolEvidence c =
                    withTask(lookupEvidence("call-le04-c", "run-le04-c"), taskId, "run-le04-c");

            Future<Throwable> futureA =
                    executor.submit(
                            () -> {
                                try {
                                    ledger.record(taskId, a);
                                    return null;
                                } catch (Throwable error) {
                                    return error;
                                }
                            });
            assertTrue(
                    aEnteredWriter.await(5, TimeUnit.SECONDS),
                    "A must enter controlled writer failure");

            Thread threadB = new Thread(() -> ledger.record(taskId, b), "le04-b");
            threadB.start();

            Throwable errorA = futureA.get(10, TimeUnit.SECONDS);
            assertTrue(errorA instanceof ReviewException, "A must fail with ReviewException");
            threadB.join(10_000);
            assertFalse(threadB.isAlive(), "B must finish after A releases monitor");

            Future<?> futureC = executor.submit(() -> ledger.record(taskId, c));
            futureC.get(10, TimeUnit.SECONDS);

            List<ReviewDeliveryValidator.ToolEvidence> memory = ledger.evidence(taskId);
            List<String> memoryIds =
                    memory.stream().map(ReviewDeliveryValidator.ToolEvidence::toolCallId).toList();
            assertEquals(List.of(b.toolCallId(), c.toolCallId()), memoryIds);
            assertFalse(memory.stream().anyMatch(item -> item.toolCallId().equals(a.toolCallId())));

            Path jsonFile;
            try (var paths = Files.list(directory)) {
                jsonFile =
                        paths.filter(path -> path.toString().endsWith(".json"))
                                .findFirst()
                                .orElseThrow();
            }
            ObjectMapper mapper = new ObjectMapper();
            var root = mapper.readTree(jsonFile.toFile());
            assertEquals(taskId, root.path("taskId").asText());
            List<String> diskIds = new ArrayList<>();
            root.path("evidence").forEach(node -> diskIds.add(node.path("toolCallId").asText()));
            assertEquals(memoryIds, diskIds);

            List<ReviewDeliveryValidator.ToolEvidence> reloaded =
                    new ToolEvidenceLedger(directory).evidence(taskId);
            assertEquals(memory, reloaded);
            EvidenceSupport.writeJson(
                    "le/le04-stable-lock.json",
                    Map.of(
                            "threadAOutcome", "FAILED_ROLLED_BACK",
                            "threadBToolCallId", b.toolCallId(),
                            "threadCToolCallId", c.toolCallId(),
                            "memoryIds", memoryIds,
                            "diskIds", diskIds,
                            "reloadedIds",
                                    reloaded.stream()
                                            .map(ReviewDeliveryValidator.ToolEvidence::toolCallId)
                                            .toList(),
                            "memoryEqualsDiskAndReloaded", true));
        } finally {
            executor.shutdownNow();
        }
    }

    private static ReviewDeliveryValidator.ToolEvidence withTask(
            ReviewDeliveryValidator.ToolEvidence source, String taskId, String runId) {
        return new ReviewDeliveryValidator.ToolEvidence(
                source.toolCallId(),
                source.name(),
                source.state(),
                source.content(),
                source.inputRevision(),
                new ExecutionContext(
                        taskId,
                        TURN,
                        runId,
                        INPUT_REVISION,
                        AgentDefinition.DEFINITION_VERSION));
    }

    private static boolean isBlockedEnteringRecord(Thread thread) {
        if (thread.getState() != Thread.State.BLOCKED) {
            return false;
        }
        StackTraceElement[] stack = thread.getStackTrace();
        for (int index = 0; index < stack.length; index++) {
            StackTraceElement frame = stack[index];
            if ("local.agentpannel.review.ToolEvidenceLedger".equals(frame.getClassName())
                    && "record".equals(frame.getMethodName())) {
                return index == 0;
            }
        }
        return false;
    }

    private static void awaitCondition(
            java.util.function.BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + description);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    private static long count(
            List<ReviewExecutionAudit.Event> events, ReviewExecutionAudit.Phase phase) {
        return events.stream().filter(event -> event.phase() == phase).count();
    }

    private static ToolCallParam toolCall(
            String id, String name, Map<String, Object> input) {
        return toolCall(id, name, input, RUN);
    }

    private static ToolCallParam toolCall(
            String id, String name, Map<String, Object> input, String runId) {
        return ToolCallParam.builder()
                .runtimeContext(
                        RuntimeContext.builder()
                                .sessionId("session-le")
                                .userId("local-owner")
                                .threadId("main")
                                .turnId(TURN)
                                .runId(runId)
                                .build())
                .toolUseBlock(
                        ToolUseBlock.builder()
                                .id(id)
                                .name(name)
                                .input(input)
                                .build())
                .input(input)
                .build();
    }

    private static ReviewDeliveryValidator.ToolEvidence lookupEvidence(
            String toolCallId, String runId) {
        return evidence(toolCallId, "lookup_batch", Map.of("batchId", "B01"), runId);
    }

    private static ReviewDeliveryValidator.ToolEvidence checkEvidence(
            String toolCallId, String runId) {
        return evidence(toolCallId, "check_batch", Map.of(), runId);
    }

    private static ReviewDeliveryValidator.ToolEvidence evidence(
            String toolCallId, String name, Map<String, Object> input, String runId) {
        ExecutionContext context =
                new ExecutionContext(
                        TASK,
                        TURN,
                        runId,
                        INPUT_REVISION,
                        AgentDefinition.DEFINITION_VERSION);
        ReviewTools tools =
                ReviewTools.durable(
                        () -> INPUT.scope(),
                        () -> INPUT,
                        BatchDataset.b01V1(),
                        context,
                        null,
                        new ToolEvidenceLedger(),
                        ReviewExecutionAudit.NOOP,
                        Duration.ofSeconds(5));
        AgentTool tool =
                tools.tools().stream()
                        .filter(candidate -> candidate.getName().equals(name))
                        .findFirst()
                        .orElseThrow();
        ToolResultBlock result =
                tool.callAsync(toolCall(toolCallId, name, input, runId)).block();
        String content =
                result.getOutput().stream()
                        .filter(TextBlock.class::isInstance)
                        .map(TextBlock.class::cast)
                        .map(TextBlock::getText)
                        .reduce("", String::concat);
        return new ReviewDeliveryValidator.ToolEvidence(
                toolCallId,
                name,
                ReviewDeliveryValidator.ToolState.SUCCESS,
                content,
                INPUT_REVISION,
                context);
    }

    private static final class EmptyStore implements ConfirmationSnapshotStore {
        @Override
        public Optional<InteractionConfirmationSnapshot> find(String taskId) {
            return Optional.empty();
        }

        @Override
        public List<InteractionConfirmationSnapshot> list() {
            return List.of();
        }

        @Override
        public Optional<InteractionConfirmationSnapshot> saveIfVersion(
                InteractionConfirmationSnapshot snapshot, long expectedVersion) {
            return Optional.empty();
        }
    }
}
