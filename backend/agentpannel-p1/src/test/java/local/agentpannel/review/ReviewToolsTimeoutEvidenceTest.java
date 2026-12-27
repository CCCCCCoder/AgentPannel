package local.agentpannel.review;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.EvidenceSupport;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import org.junit.jupiter.api.Test;

final class ReviewToolsTimeoutEvidenceTest {
    @Test
    void lateSuccessCannotOverwriteCommittedTimeoutEvidence() throws Exception {
        String taskId = "timeout-task";
        String turnId = "timeout-turn";
        String runId = "timeout-run";
        ReviewInput input =
                ReviewInput.explicit(
                        taskId,
                        "timeout-input-r1",
                        AgentDefinition.DEFINITION_VERSION,
                        "B01",
                        "v1",
                        2);
        ExecutionContext context =
                new ExecutionContext(
                        taskId,
                        turnId,
                        runId,
                        input.inputRevision(),
                        AgentDefinition.DEFINITION_VERSION);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch ignored = new CountDownLatch(1);
        AtomicBoolean release = new AtomicBoolean();
        AtomicInteger successCommitEvents = new AtomicInteger();
        ReviewDataSource blocking =
                (batchId, version) -> {
                    started.countDown();
                    while (!release.get()) {
                        Thread.interrupted();
                        java.util.concurrent.locks.LockSupport.parkNanos(
                                TimeUnit.MILLISECONDS.toNanos(1));
                    }
                    return BatchDataset.b01V1().lookup(batchId, version);
                };
        ToolEvidenceLedger ledger = new ToolEvidenceLedger();
        ReviewExecutionAudit audit =
                event -> {
                    if (event.phase() == ReviewExecutionAudit.Phase.SUCCESS_COMMITTED) {
                        successCommitEvents.incrementAndGet();
                    } else if (event.phase()
                            == ReviewExecutionAudit.Phase
                                    .TOOL_RESULT_IGNORED_AFTER_SETTLE) {
                        ignored.countDown();
                    }
                };
        ReviewTools tools =
                ReviewTools.durable(
                        () -> input.scope(),
                        () -> input,
                        blocking,
                        context,
                        null,
                        ledger,
                        audit,
                        Duration.ofSeconds(5));
        AgentTool check =
                tools.tools().stream()
                        .filter(tool -> tool.getName().equals("check_batch"))
                        .findFirst()
                        .orElseThrow();
        ToolResultBlock result =
                check.callAsync(
                                toolCall(
                                        "timeout-tool-call",
                                        "check_batch",
                                        context))
                        .block(Duration.ofSeconds(10));
        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertEquals(ToolResultState.ERROR, result.getState());
        String output =
                result.getOutput().stream()
                        .filter(TextBlock.class::isInstance)
                        .map(TextBlock.class::cast)
                        .map(TextBlock::getText)
                        .reduce("", String::concat);
        assertTrue(output.contains("TOOL_TIMEOUT"));
        release.set(true);
        assertTrue(ignored.await(5, TimeUnit.SECONDS));

        assertEquals(0, successCommitEvents.get());
        assertEquals(1, ledger.evidence(taskId).size());
        assertEquals(
                ReviewDeliveryValidator.ToolState.ERROR,
                ledger.evidence(taskId).get(0).state());
        assertTrue(ledger.evidence(taskId).get(0).content().contains("TOOL_TIMEOUT"));
        EvidenceSupport.writeJson(
                "timeout/timeout-wins.json",
                Map.of(
                        "toolResult", output,
                        "successCommits", successCommitEvents.get(),
                        "ignoredLateResults", 1,
                        "ledger", ledger.evidence(taskId)));
    }

    private static ToolCallParam toolCall(
            String id, String name, ExecutionContext context) {
        return ToolCallParam.builder()
                .runtimeContext(
                        RuntimeContext.builder()
                                .sessionId("timeout-session")
                                .userId("local-owner")
                                .threadId("main")
                                .turnId(context.turnId())
                                .runId(context.runId())
                                .build())
                .toolUseBlock(
                        ToolUseBlock.builder()
                                .id(id)
                                .name(name)
                                .input(Map.of())
                                .build())
                .input(Map.of())
                .build();
    }
}
