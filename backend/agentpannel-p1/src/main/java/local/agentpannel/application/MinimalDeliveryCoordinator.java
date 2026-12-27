package local.agentpannel.application;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.review.ExecutionContext;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewResult;
import local.agentpannel.review.ReviewRule;
import local.agentpannel.review.ToolEvidenceLedger;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;

public final class MinimalDeliveryCoordinator {
    public record ExplicitInputBinding(ReviewInput input, String turnId) {
        public ExplicitInputBinding {
            Objects.requireNonNull(input);
            if (turnId == null || turnId.isBlank()) {
                throw new IllegalArgumentException(
                        "explicit input must be bound to its original Turn");
            }
        }
    }

    private final ConfirmationSnapshotStore snapshots;
    private final ReviewDataSource dataSource;
    private final ToolEvidenceLedger evidence;
    private final Function<String, ExplicitInputBinding> explicitInputs;
    private final BiFunction<String, String, ReviewDeliveryValidator.ResolvedToolExecution>
            executionResolver;
    private final Predicate<String> executionPermitted;
    private final ConcurrentMap<String, MinimalDeliveryOutcome> outcomes =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, CompletableFuture<MinimalDeliveryOutcome>> waiters =
            new ConcurrentHashMap<>();
    private final Object monitor = new Object();

    public MinimalDeliveryCoordinator(
            ConfirmationSnapshotStore snapshots,
            ReviewDataSource dataSource,
            ToolEvidenceLedger evidence) {
        this(
                snapshots,
                dataSource,
                evidence,
                ignored -> null,
                (ignoredTask, ignoredCall) -> null);
    }

    public MinimalDeliveryCoordinator(
            ConfirmationSnapshotStore snapshots,
            ReviewDataSource dataSource,
            ToolEvidenceLedger evidence,
            Function<String, ExplicitInputBinding> explicitInputs,
            BiFunction<String, String, ReviewDeliveryValidator.ResolvedToolExecution>
                    executionResolver) {
        this(
                snapshots,
                dataSource,
                evidence,
                explicitInputs,
                executionResolver,
                taskId -> true);
    }

    public MinimalDeliveryCoordinator(
            ConfirmationSnapshotStore snapshots,
            ReviewDataSource dataSource,
            ToolEvidenceLedger evidence,
            Function<String, ExplicitInputBinding> explicitInputs,
            BiFunction<String, String, ReviewDeliveryValidator.ResolvedToolExecution>
                    executionResolver,
            Predicate<String> executionPermitted) {
        this.snapshots = Objects.requireNonNull(snapshots);
        this.dataSource = Objects.requireNonNull(dataSource);
        this.evidence = Objects.requireNonNull(evidence);
        this.explicitInputs =
                explicitInputs == null ? ignored -> null : Objects.requireNonNull(explicitInputs);
        this.executionResolver =
                executionResolver == null
                        ? (ignoredTask, ignoredCall) -> null
                        : Objects.requireNonNull(executionResolver);
        this.executionPermitted =
                executionPermitted == null ? taskId -> true : executionPermitted;
    }

    public MinimalDeliveryOutcome coordinate(
            String taskId,
            String turnId,
            boolean turnSucceeded,
            boolean turnCancelled) {
        MinimalDeliveryOutcome outcome;
        synchronized (monitor) {
            MinimalDeliveryOutcome existing = outcomes.get(taskId);
            if (existing != null) {
                return existing;
            }
            outcome = assess(taskId, turnId, turnSucceeded, turnCancelled);
            if (outcome.delivered()) {
                outcomes.put(taskId, outcome);
            }
        }
        if (outcome.delivered()) {
            CompletableFuture<MinimalDeliveryOutcome> waiter =
                    waiters.computeIfAbsent(taskId, ignored -> new CompletableFuture<>());
            waiter.complete(outcome);
        }
        return outcome;
    }

    public java.util.Optional<MinimalDeliveryOutcome> recorded(String taskId) {
        return java.util.Optional.ofNullable(outcomes.get(taskId));
    }

    public CompletableFuture<MinimalDeliveryOutcome> whenDelivered(String taskId) {
        MinimalDeliveryOutcome existing = outcomes.get(taskId);
        if (existing != null) {
            return CompletableFuture.completedFuture(existing);
        }
        return waiters.computeIfAbsent(taskId, ignored -> new CompletableFuture<>());
    }

    private MinimalDeliveryOutcome assess(
            String taskId,
            String turnId,
            boolean turnSucceeded,
            boolean turnCancelled) {
        if (!executionPermitted.test(taskId)) {
            return MinimalDeliveryOutcome.rejected("任务取消栅栏已立起，禁止最小交付");
        }
        if (!turnSucceeded || turnCancelled) {
            return MinimalDeliveryOutcome.rejected(
                    "原 Durable Turn 尚未有序进入 SUCCEEDED 终态");
        }
        InteractionConfirmationSnapshot snapshot = snapshots.find(taskId).orElse(null);
        ReviewInput input;
        String inputTurnId;
        if (snapshot != null) {
            if (snapshot.state() == InteractionConfirmationState.CLOSED) {
                return MinimalDeliveryOutcome.rejected("交互已关闭，不产生最小交付");
            }
            if (snapshot.state() == InteractionConfirmationState.CONFLICT) {
                return MinimalDeliveryOutcome.rejected("确认投影存在冲突，不产生最小交付");
            }
            if (snapshot.state() != InteractionConfirmationState.CONFIRMED
                    || snapshot.reviewInput() == null) {
                return MinimalDeliveryOutcome.rejected("阈值确认尚未投影为 CONFIRMED");
            }
            input = snapshot.reviewInput();
            inputTurnId = snapshot.command().turnId();
        } else {
            ExplicitInputBinding explicit = explicitInputs.apply(taskId);
            if (explicit == null) {
                return MinimalDeliveryOutcome.rejected(
                        "缺少已确认交互快照或任务显式冻结输入");
            }
            input = explicit.input();
            inputTurnId = explicit.turnId();
        }
        if (!inputTurnId.equals(turnId)) {
            return MinimalDeliveryOutcome.rejected("交付目标不是原 Durable Turn");
        }
        List<ReviewDeliveryValidator.ToolEvidence> taskEvidence = evidence.evidence(taskId);
        long checkCalls =
                taskEvidence.stream().filter(item -> "check_batch".equals(item.name())).count();
        if (checkCalls != 1) {
            return MinimalDeliveryOutcome.rejected(
                    "check_batch 实际调用次数必须恰好为 1，实际为 " + checkCalls);
        }
        for (ReviewDeliveryValidator.ToolEvidence item : taskEvidence) {
            ExecutionContext context = item.executionContext();
            if (context == null || !turnId.equals(context.turnId())) {
                return MinimalDeliveryOutcome.rejected("存在未绑定原 Turn 的工具证据");
            }
        }

        BatchLookup batch;
        ReviewResult expected;
        try {
            batch = dataSource.lookup(input.batchId(), input.dataVersion());
            expected = ReviewRule.evaluate(input, batch);
        } catch (RuntimeException error) {
            return MinimalDeliveryOutcome.rejected("无法复算可信核对结果: " + error.getMessage());
        }
        ReviewDeliveryValidator.DeliveryAssessment assessment =
                ReviewDeliveryValidator.assessBound(
                        input,
                        batch,
                        taskEvidence,
                        turnId,
                        toolCallId -> executionResolver.apply(taskId, toolCallId));
        if (!assessment.businessDeliverable()) {
            return MinimalDeliveryOutcome.rejected(
                    "服务端绑定证据校验未通过: " + assessment.reason());
        }

        MinimalDeliveryRecord record =
                new MinimalDeliveryRecord(
                        taskId,
                        turnId,
                        input.inputRevision(),
                        input.definitionVersion(),
                        expected.evidenceRef(),
                        digest(expected),
                        expected.anomalies());
        return MinimalDeliveryOutcome.delivered(record);
    }

    private static String digest(ReviewResult result) {
        StringBuilder canonical = new StringBuilder();
        canonical
                .append(result.batchId())
                .append('|')
                .append(result.dataVersion())
                .append('|')
                .append(result.threshold())
                .append('|')
                .append(result.evidenceRef());
        for (ReviewResult.Anomaly anomaly : result.anomalies()) {
            canonical
                    .append('|')
                    .append(anomaly.recordId())
                    .append(':')
                    .append(anomaly.direction())
                    .append(':')
                    .append(anomaly.difference());
        }
        try {
            byte[] bytes =
                    MessageDigest.getInstance("SHA-256")
                            .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            return "sha256:" + HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }
}
