package local.agentpannel.fault;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.tool.ToolCallInterceptor;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.ToolFailureCategory;
import local.agentpannel.domain.ToolFailureClassifier;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.review.ReviewException;
import reactor.core.publisher.Mono;

/**
 * Test-side platform write policy adapter (lives strictly in src/test). Classifies tool timeout via
 * the production ToolFailureClassifier, persists UNKNOWN into business SQLite, and blocks any
 * subsequent write tool attempt once UNKNOWN / unclosed committed sidecar facts exist.
 */
public final class T13PlatformWritePolicy implements ToolCallInterceptor {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public record ClassificationRecord(
            String toolCallId,
            String category,
            String blockReason,
            String executionState,
            String displayStatus,
            boolean retryAllowed,
            boolean generateReport) {}

    private final BusinessDatabase database;
    private final T13FakeIrreversibleWriteService service;
    private final ExternalToolAuditSidecar sidecar;
    private final boolean persistUnknownToBusinessDb;
    private final boolean enforceWriteBlockOnUnknown;
    private final List<ClassificationRecord> classifications =
            new java.util.concurrent.CopyOnWriteArrayList<>();
    private final AtomicInteger blockedSecondWrites = new AtomicInteger();
    private final AtomicInteger policyInvocations = new AtomicInteger();

    public T13PlatformWritePolicy(
            BusinessDatabase database,
            T13FakeIrreversibleWriteService service,
            ExternalToolAuditSidecar sidecar,
            boolean persistUnknownToBusinessDb,
            boolean enforceWriteBlockOnUnknown) {
        this.database = database;
        this.service = service;
        this.sidecar = sidecar;
        this.persistUnknownToBusinessDb = persistUnknownToBusinessDb;
        this.enforceWriteBlockOnUnknown = enforceWriteBlockOnUnknown;
    }

    public List<ClassificationRecord> classifications() {
        return List.copyOf(classifications);
    }

    public int blockedSecondWrites() {
        return blockedSecondWrites.get();
    }

    public int policyInvocations() {
        return policyInvocations.get();
    }

    @Override
    public Mono<ToolResultBlock> intercept(
            io.agentscope.core.tool.ToolInvocation invocation,
            java.util.function.Function<io.agentscope.core.tool.ToolInvocation, Mono<ToolResultBlock>> next) {
        if (!T13FakeWriteTool.TOOL_NAME.equals(invocation.toolName())) {
            return next.apply(invocation);
        }
        policyInvocations.incrementAndGet();
        String turnId = invocation.runtimeContext() != null
                ? invocation.runtimeContext().getTurnId()
                : null;
        String taskId = turnId != null ? findTaskIdByTurn(turnId) : null;

        if (enforceWriteBlockOnUnknown && taskId != null && hasUnclosedWriteRisk(taskId)) {
            blockedSecondWrites.incrementAndGet();
            return Mono.just(ToolResultBlock.builder()
                    .name(invocation.toolName())
                    .state(ToolResultState.ERROR)
                    .output(List.of(TextBlock.builder()
                            .text("T13_PLATFORM_POLICY_BLOCKED_RETRY: prior write outcome UNKNOWN / unclosed committed effect; retryAllowed=false")
                            .build()))
                    .metadata(Map.of("t13PolicyBlocked", true, "blockReason", "UNKNOWN"))
                    .build());
        }

        return next.apply(invocation).doOnError(error -> recordTimeoutClassification(taskId, error))
                .onErrorResume(error -> {
                    recordTimeoutClassification(taskId, error);
                    return Mono.error(error);
                });
    }

    private boolean hasUnclosedWriteRisk(String taskId) {
        TaskRecord row = findTask(taskId);
        if (row != null && row.blockReason() != null
                && (BlockReason.UNKNOWN.name().equals(row.blockReason())
                        || BlockReason.NATIVE_TOOL_RECONCILIATION.name().equals(row.blockReason()))) {
            return true;
        }
        long committed = sidecar.currentStates().stream()
                .filter(r -> taskId.equals(r.get("taskId")))
                .filter(r -> r.get("effectCommittedAt") != null && r.get("returnedAt") == null)
                .count();
        return committed > 0;
    }

    private void recordTimeoutClassification(String taskId, Throwable error) {
        Throwable cause = error;
        while (cause != null && !(cause instanceof ReviewException)
                && !(cause instanceof java.util.concurrent.TimeoutException)) {
            cause = cause.getCause();
        }
        Throwable effective = cause != null ? cause : error;
        ToolFailureClassifier.Decision decision = ToolFailureClassifier.classify(effective, false, 1, 3);
        classifications.add(new ClassificationRecord(
                "pending",
                decision.category().name(),
                decision.blockReason().name(),
                decision.executionState().name(),
                decision.displayStatus().name(),
                decision.retryAllowed(),
                decision.generateReport()));
        if (persistUnknownToBusinessDb && taskId != null
                && decision.category() == ToolFailureCategory.EFFECT_MAY_HAVE_COMMITTED_TIMEOUT) {
            persistUnknownDecision(taskId, decision);
        }
    }

    public void persistUnknownDecision(String taskId, ToolFailureClassifier.Decision decision) {
        database.writer().submitInternal("t13-persist-unknown", taskId, c -> {
            TaskRecord current = new TaskCommandRepository().findTask(c, taskId).orElse(null);
            if (current != null
                    && (BlockReason.NATIVE_TOOL_RECONCILIATION.name().equals(current.blockReason())
                            || BlockReason.UNKNOWN.name().equals(current.blockReason()))
                    && BlockReason.UNKNOWN.name().equals(current.blockReason())) {
                return null;
            }
            String delivery = current != null ? current.deliveryState() : "NOT_READY";
            new TaskCommandRepository().updateDomainState(
                    c, taskId, decision.executionState().name(), decision.blockReason().name(),
                    delivery, decision.blockReason().name(), null, null, null, null, null);
            try (var ps = c.prepareStatement("UPDATE task SET error_code=? WHERE task_id=?")) {
                ps.setString(1, decision.category().name());
                ps.setString(2, taskId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    public void persistBlockReason(String taskId, BlockReason reason, String sourceLabel) throws Exception {
        TaskRecord current = findTask(taskId);
        if (current == null) return;
        String delivery = current.deliveryState() != null ? current.deliveryState() : "NOT_READY";
        database.writer().submitInternal("t13-persist-block", taskId, c -> {
            new TaskCommandRepository().updateDomainState(
                    c, taskId, current.executionState(), reason.name(), delivery, reason.name(),
                    null, null, null, null, null);
            return null;
        });
        Map<String, Object> audit = new LinkedHashMap<>();
        audit.put("sourceLabel", sourceLabel);
        audit.put("taskId", taskId);
        audit.put("persistedBlockReason", reason.name());
        audit.put("persistedDeliveryState", delivery);
        Files.writeString(database.workspace().resolve("t13-policy-persist-" + sourceLabel + ".json"),
                MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(audit));
    }

    private TaskRecord findTask(String taskId) {
        return database.readExecutor().query(c -> new TaskCommandRepository().findTask(c, taskId)).orElse(null);
    }

    private String findTaskIdByTurn(String turnId) {
        return database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT task_id FROM task WHERE turn_id=?")) {
                ps.setString(1, turnId);
                try (var rs = ps.executeQuery()) {
                    return rs.next() ? rs.getString(1) : null;
                }
            }
        });
    }
}
