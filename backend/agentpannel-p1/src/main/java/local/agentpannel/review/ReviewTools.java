package local.agentpannel.review;

import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import local.agentpannel.task.ConfirmationGate;
import local.agentpannel.task.ConfirmationGateOutcome;
import local.agentpannel.task.ConfirmationGate.WaitKey;
import local.agentpannel.task.TaskExecutionPermission;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

public final class ReviewTools {
    public static final String LOOKUP_BATCH = "lookup_batch";
    public static final String CHECK_BATCH = "check_batch";
    public static final String TRUSTED_REVIEW_INPUT = "local.agentpannel.trusted_review_input";
    public static final String ERROR_CODE = "local.agentpannel.error_code";
    public static final String RETRIABLE = "local.agentpannel.retriable";
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration DEFAULT_CONFIRMATION_WAIT = Duration.ofSeconds(5);

    private final Supplier<BatchScope> trustedScope;
    private final Supplier<ReviewInput> trustedInput;
    private final ReviewDataSource dataSource;
    private final Duration timeout;
    private final ExecutionContext boundContext;
    private final ConfirmationGate confirmationGate;
    private final TaskExecutionPermission executionPermission;
    private final ToolEvidenceLedger evidenceLedger;
    private final ReviewExecutionAudit executionAudit;
    private final Duration confirmationWaitTimeout;
    private final List<AgentTool> tools;
    private final ConcurrentMap<String, TerminalSlot> terminalResults =
            new ConcurrentHashMap<>();

    public ReviewTools(
            Supplier<ReviewInput> trustedInput, ReviewDataSource dataSource, Duration timeout) {
        this(scopeFromInput(trustedInput), trustedInput, dataSource, timeout);
    }

    private ReviewTools(
            Supplier<BatchScope> trustedScope,
            Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            Duration timeout) {
        this(
                trustedScope,
                trustedInput,
                dataSource,
                timeout,
                null,
                null,
                null,
                null,
                ReviewExecutionAudit.NOOP,
                DEFAULT_CONFIRMATION_WAIT);
    }

    private ReviewTools(
            Supplier<BatchScope> trustedScope,
            Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            Duration timeout,
            ExecutionContext boundContext,
            ConfirmationGate confirmationGate,
            ToolEvidenceLedger evidenceLedger,
            ReviewExecutionAudit executionAudit,
            Duration confirmationWaitTimeout) {
        this(
                trustedScope,
                trustedInput,
                dataSource,
                timeout,
                boundContext,
                confirmationGate,
                null,
                evidenceLedger,
                executionAudit,
                confirmationWaitTimeout);
    }

    private ReviewTools(
            Supplier<BatchScope> trustedScope,
            Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            Duration timeout,
            ExecutionContext boundContext,
            ConfirmationGate confirmationGate,
            TaskExecutionPermission executionPermission,
            ToolEvidenceLedger evidenceLedger,
            ReviewExecutionAudit executionAudit,
            Duration confirmationWaitTimeout) {
        this.trustedScope = Objects.requireNonNull(trustedScope);
        this.trustedInput = Objects.requireNonNull(trustedInput);
        this.dataSource = Objects.requireNonNull(dataSource);
        this.timeout = Objects.requireNonNull(timeout);
        this.boundContext = boundContext;
        this.confirmationGate = confirmationGate;
        this.executionPermission = executionPermission;
        this.evidenceLedger = evidenceLedger;
        this.executionAudit =
                executionAudit == null ? ReviewExecutionAudit.NOOP : executionAudit;
        this.confirmationWaitTimeout = Objects.requireNonNull(confirmationWaitTimeout);
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        if (confirmationWaitTimeout.isZero() || confirmationWaitTimeout.isNegative()) {
            throw new IllegalArgumentException("confirmation wait timeout must be positive");
        }
        if (boundContext != null && evidenceLedger == null) {
            throw new IllegalArgumentException(
                    "server-bound tools require a tool evidence ledger");
        }
        if (boundContext == null && confirmationGate != null) {
            throw new IllegalArgumentException(
                    "confirmation gate requires a server-bound execution context");
        }
        this.tools = List.of(new LookupBatchTool(), new CheckBatchTool());
    }

    public ReviewTools(Supplier<ReviewInput> trustedInput, ReviewDataSource dataSource) {
        this(trustedInput, dataSource, DEFAULT_TIMEOUT);
    }

    public static ReviewTools forInput(ReviewInput input, ReviewDataSource dataSource) {
        return new ReviewTools(() -> input, dataSource);
    }

    public static ReviewTools scoped(
            Supplier<BatchScope> trustedScope,
            Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource) {
        return new ReviewTools(trustedScope, trustedInput, dataSource, DEFAULT_TIMEOUT);
    }

    public static ReviewTools durable(
            Supplier<BatchScope> trustedScope,
            Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            ExecutionContext executionContext,
            ConfirmationGate confirmationGate,
            ToolEvidenceLedger evidenceLedger,
            Duration confirmationWaitTimeout) {
        return durable(
                trustedScope,
                trustedInput,
                dataSource,
                executionContext,
                confirmationGate,
                evidenceLedger,
                ReviewExecutionAudit.NOOP,
                confirmationWaitTimeout);
    }

    public static ReviewTools durable(
            Supplier<BatchScope> trustedScope,
            Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            ExecutionContext executionContext,
            ConfirmationGate confirmationGate,
            TaskExecutionPermission executionPermission,
            ToolEvidenceLedger evidenceLedger,
            ReviewExecutionAudit executionAudit,
            Duration confirmationWaitTimeout) {
        return new ReviewTools(
                trustedScope,
                trustedInput,
                dataSource,
                DEFAULT_TIMEOUT,
                Objects.requireNonNull(executionContext),
                confirmationGate,
                executionPermission,
                Objects.requireNonNull(evidenceLedger),
                executionAudit,
                confirmationWaitTimeout == null
                        ? DEFAULT_CONFIRMATION_WAIT
                        : confirmationWaitTimeout);
    }

    public static ReviewTools durable(
            Supplier<BatchScope> trustedScope,
            Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            ExecutionContext executionContext,
            ConfirmationGate confirmationGate,
            ToolEvidenceLedger evidenceLedger,
            ReviewExecutionAudit executionAudit,
            Duration confirmationWaitTimeout) {
        return new ReviewTools(
                trustedScope,
                trustedInput,
                dataSource,
                DEFAULT_TIMEOUT,
                Objects.requireNonNull(executionContext),
                confirmationGate,
                Objects.requireNonNull(evidenceLedger),
                executionAudit,
                confirmationWaitTimeout == null
                        ? DEFAULT_CONFIRMATION_WAIT
                        : confirmationWaitTimeout);
    }

    private static Supplier<BatchScope> scopeFromInput(Supplier<ReviewInput> trustedInput) {
        return () -> {
            ReviewInput input = trustedInput.get();
            return input == null ? null : input.scope();
        };
    }

    public List<AgentTool> tools() {
        return tools;
    }

    private final class LookupBatchTool implements AgentTool {
        @Override
        public String getName() {
            return LOOKUP_BATCH;
        }

        @Override
        public String getDescription() {
            return "只读查询当前任务已授权批次的范围绑定、版本、记录与完整性；此工具不要求阈值已确认。";
        }

        @Override
        public Map<String, Object> getParameters() {
            Map<String, Object> properties = new LinkedHashMap<>();
            properties.put(
                    "batchId",
                    Map.of(
                            "type", "string",
                            "description", "当前任务已授权的批次标识"));
            Map<String, Object> schema = new LinkedHashMap<>();
            schema.put("type", "object");
            schema.put("properties", properties);
            schema.put("required", List.of("batchId"));
            schema.put("additionalProperties", false);
            return schema;
        }

        @Override
        public boolean isReadOnly() {
            return true;
        }

        @Override
        public boolean isEvictable() {
            return false;
        }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            return execute(
                    LOOKUP_BATCH,
                    param,
                    () -> {
                        BatchScope scope = requireTrustedScope();
                        requireOnlyFields(param.getInput(), Map.of("batchId", scope.batchId()));
                        BatchLookup batch = dataSource.lookup(scope.batchId(), scope.dataVersion());
                        ReviewRule.validateBatch(scope, batch);
                        return toJson(
                                lookupMap(
                                        scope,
                                        batch,
                                        boundContext == null
                                                ? scope.inputRevision()
                                                : boundContext.inputRevision()));
                    });
        }
    }

    private final class CheckBatchTool implements AgentTool {
        @Override
        public String getName() {
            return CHECK_BATCH;
        }

        @Override
        public String getDescription() {
            return "按服务端冻结的批次版本和已确认阈值执行 abs(actual-expected)>threshold；不接受模型覆盖参数。";
        }

        @Override
        public Map<String, Object> getParameters() {
            Map<String, Object> schema = new LinkedHashMap<>();
            schema.put("type", "object");
            schema.put("properties", Map.of());
            schema.put("required", List.of());
            schema.put("additionalProperties", false);
            return schema;
        }

        @Override
        public boolean isReadOnly() {
            return true;
        }

        @Override
        public boolean isEvictable() {
            return false;
        }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            if (confirmationGate != null) {
                return executeGatedCheck(param);
            }
            return executeExplicitCheck(param);
        }
    }

    private Mono<ToolResultBlock> executeExplicitCheck(ToolCallParam param) {
        ExecutionContext context;
        try {
            context = boundContext == null ? null : validateBoundCall(param);
            ReviewInput input = requireTrustedInput();
            BatchScope scope = requireTrustedScope();
            if (!input.scope().equals(scope)) {
                throw new ReviewException(
                        ReviewException.Code.CORRUPT_DATA, "已确认输入与冻结批次范围不一致");
            }
            requireOnlyFields(param.getInput(), Map.of());
        } catch (ReviewException error) {
            return Mono.just(failure(CHECK_BATCH, error.code(), error.getMessage(), false));
        }
        ExecutionContext executionContext = context;
        auditEntered(executionContext, CHECK_BATCH, param);
        return executeWithContext(
                CHECK_BATCH,
                param,
                executionContext,
                () -> {
                    ReviewInput input = requireTrustedInput();
                    if (isIrreversiblyCancelled(executionContext)) {
                        throw new ReviewException(
                                ReviewException.Code.TASK_CANCELLED,
                                "任务取消栅栏已立起，禁止启动新的核对规则计算");
                    }
                    long lookupStartedNanos = System.nanoTime();
                    BatchLookup batch =
                            dataSource.lookup(input.batchId(), input.dataVersion());
                    return toJson(
                            resultMap(
                                    input,
                                    evaluateClaimed(
                                            input,
                                            batch,
                                            executionContext,
                                            param,
                                            lookupStartedNanos)));
                });
    }

    private Mono<ToolResultBlock> executeGatedCheck(ToolCallParam param) {
        ExecutionContext context;
        try {
            context = validateBoundCall(param);
            BatchScope scope = requireTrustedScope();
            ReviewInput frozen = trustedInput.get();
            if (frozen != null
                    && !context.inputRevision().equals(frozen.inputRevision())) {
                throw new ReviewException(
                        ReviewException.Code.CORRUPT_DATA,
                        "工具执行上下文与冻结输入修订不一致");
            }
            requireOnlyFields(param.getInput(), Map.of());
        } catch (ReviewException error) {
            return Mono.just(failure(CHECK_BATCH, error.code(), error.getMessage(), false));
        }
        auditEntered(context, CHECK_BATCH, param);

        return confirmationGate
                .awaitCurrent(context.taskId(), confirmationWaitTimeout)
                .flatMap(
                        outcome -> {
                            if (outcome.status() != ConfirmationGateOutcome.Status.CONFIRMED
                                || isIrreversiblyCancelled(context)) {
                                return Mono.fromCallable(
                                                () ->
                                                        confirmationGate.currentKey(
                                                                context.taskId()))
                                        .subscribeOn(Schedulers.boundedElastic())
                                        .map(
                                                key -> {
                                                    ToolResultBlock blocked =
                                                            thresholdNotCommitted(
                                                                    outcome, key);
                                                    return settle(
                                                            context, param, blocked);
                                                });
                            }
                            ReviewInput confirmed = outcome.reviewInput();
                            return executeWithContext(
                                    CHECK_BATCH,
                                    param,
                                    context,
                                    () -> {
                                        if (isIrreversiblyCancelled(context)) {
                                            throw new ReviewException(
                                                    ReviewException.Code.TASK_CANCELLED,
                                                    "任务取消栅栏已立起，禁止启动新的核对规则计算");
                                        }
                                        BatchScope scope = requireTrustedScope();
                                        if (!confirmed.scope().equals(scope)) {
                                            throw new ReviewException(
                                                    ReviewException.Code.CORRUPT_DATA,
                                                    "已确认输入与冻结批次范围不一致");
                                        }
                                        if (!context.taskId().equals(confirmed.taskId())
                                                || !context
                                                        .inputRevision()
                                                        .equals(confirmed.inputRevision())
                                                || !context
                                                        .definitionVersion()
                                                        .equals(
                                                                confirmed
                                                                        .definitionVersion())) {
                                            throw new ReviewException(
                                                    ReviewException.Code.CORRUPT_DATA,
                                                    "已确认输入与服务端执行上下文不一致");
                                        }
                                        long executionStartedNanos = System.nanoTime();
                                        BatchLookup batch =
                                                dataSource.lookup(
                                                        confirmed.batchId(),
                                                        confirmed.dataVersion());
                                        return toJson(
                                                resultMap(
                                                        confirmed,
                                                        evaluateClaimed(
                                                                confirmed,
                                                                batch,
                                                                context,
                                                                param,
                                                                executionStartedNanos)));
                                    });
                        });
    }

    private ReviewResult evaluateClaimed(
            ReviewInput input,
            BatchLookup batch,
            ExecutionContext context,
            ToolCallParam param,
            long startedNanos) {
        awaitRuleExecutionPermission(context, param, startedNanos, budgetNanos(timeout));
        if (context != null) {
            auditPhase(context, param, ReviewExecutionAudit.Phase.RULE_EXECUTION_CLAIMED);
        }
        ReviewResult result =
                ReviewRule.evaluate(
                        input,
                        batch,
                        context == null
                                ? null
                                : () ->
                                        auditPhase(
                                                context,
                                                param,
                                                ReviewExecutionAudit.Phase
                                                        .RULE_EVALUATION_STARTED));
        if (context != null) {
            auditPhase(context, param, ReviewExecutionAudit.Phase.RULE_EVALUATED);
        }
        return result;
    }

    private boolean isIrreversiblyCancelled(ExecutionContext context) {
        if (executionPermission == null || context == null) {
            return false;
        }
        return executionPermission.decideRuleExecution(
                        context.taskId(),
                        context.turnId(),
                        context.runId(),
                        context.taskId() + "-pre-lookup")
                == TaskExecutionPermission.RuleExecutionDecision.CANCELLED;
    }

    private void awaitRuleExecutionPermission(
            ExecutionContext context,
            ToolCallParam param,
            long startedNanos,
            long budgetNanos) {
        if (executionPermission == null || context == null) {
            return;
        }
        String toolCallId = param.getToolUseBlock().getId();
        while (true) {
            TaskExecutionPermission.RuleExecutionDecision decision =
                    executionPermission.decideRuleExecution(
                            context.taskId(),
                            context.turnId(),
                            context.runId(),
                            toolCallId);
            if (decision == TaskExecutionPermission.RuleExecutionDecision.GRANTED) {
                return;
            }
            if (decision == TaskExecutionPermission.RuleExecutionDecision.CANCELLED) {
                throw new ReviewException(
                        ReviewException.Code.TASK_CANCELLED,
                        "任务取消栅栏已立起，禁止启动新的核对规则计算");
            }
            long remainingNanos = budgetNanos - (System.nanoTime() - startedNanos);
            if (remainingNanos <= 0L) {
                throw new ReviewException(
                        ReviewException.Code.TOOL_TIMEOUT,
                        "临时取消决议等待超出工具执行超时预算");
            }
            CompletableFuture<Boolean> resolution =
                    executionPermission.awaitTemporaryCancelResolution(context.taskId());
            try {
                Boolean granted = resolution.get(remainingNanos, TimeUnit.NANOSECONDS);
                if (granted != null && !granted) {
                    throw new ReviewException(
                            ReviewException.Code.TASK_CANCELLED,
                            "任务取消栅栏已立起，禁止启动新的核对规则计算");
                }
            } catch (TimeoutException error) {
                resolution.cancel(false);
                throw new ReviewException(
                        ReviewException.Code.TOOL_TIMEOUT,
                        "临时取消决议等待超出工具执行超时预算",
                        error);
            } catch (InterruptedException error) {
                resolution.cancel(false);
                Thread.currentThread().interrupt();
                throw new ReviewException(
                        ReviewException.Code.TASK_CANCELLED,
                        "等待临时取消决议被中断",
                        error);
            } catch (ExecutionException error) {
                throw new ReviewException(
                        ReviewException.Code.TOOL_FAILURE,
                        "临时取消决议等待异常",
                        error.getCause());
            }
        }
    }

    private static long budgetNanos(Duration duration) {
        try {
            return Math.min(duration.toNanos(), Long.MAX_VALUE / 4);
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE / 4;
        }
    }

    private Mono<ToolResultBlock> execute(
            String name, ToolCallParam param, TextSupplier operation) {
        ExecutionContext context;
        try {
            context = boundContext == null ? null : validateBoundCall(param);
        } catch (ReviewException error) {
            return Mono.just(failure(name, error.code(), error.getMessage(), false));
        }
        if (context != null) {
            auditEntered(context, name, param);
        }
        ExecutionContext executionContext = context;
        return Mono.fromCallable(
                        () -> {
                            ToolResultBlock result;
                            try {
                                result = success(name, operation.get());
                            } catch (ReviewException error) {
                                result = failure(
                                        name,
                                        error.code(),
                                        error.getMessage(),
                                        false);
                            } catch (RuntimeException error) {
                                result = failure(
                                        name,
                                        ReviewException.Code.TOOL_FAILURE,
                                        "业务查询失败",
                                        true);
                            }
                            return settle(executionContext, param, result);
                        })
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(timeout)
                .onErrorResume(
                        TimeoutException.class,
                        error -> {
                            ToolResultBlock result =
                                    failure(
                                            name,
                                            ReviewException.Code.TOOL_TIMEOUT,
                                            "业务工具执行超时",
                                            true);
                            return Mono.just(settle(executionContext, param, result));
                        });
    }

    private Mono<ToolResultBlock> executeWithContext(
            String name,
            ToolCallParam param,
            ExecutionContext context,
            TextSupplier operation) {
        return Mono.fromCallable(
                        () -> {
                            ToolResultBlock result;
                            try {
                                result = success(name, operation.get());
                            } catch (ReviewException error) {
                                result = failure(
                                        name,
                                        error.code(),
                                        error.getMessage(),
                                        false);
                            } catch (RuntimeException error) {
                                result = failure(
                                        name,
                                        ReviewException.Code.TOOL_FAILURE,
                                        "业务查询失败",
                                        true);
                            }
                            return settle(context, param, result);
                        })
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(timeout)
                .onErrorResume(
                        TimeoutException.class,
                        error -> {
                            ToolResultBlock result =
                                    failure(
                                            name,
                                            ReviewException.Code.TOOL_TIMEOUT,
                                            "业务工具执行超时",
                                            true);
                            return Mono.just(settle(context, param, result));
                        });
    }

    private ExecutionContext validateBoundCall(ToolCallParam param) {
        RuntimeContext runtime = param.getRuntimeContext();
        if (runtime == null) {
            throw new ReviewException(
                    ReviewException.Code.CORRUPT_DATA,
                    "工具调用缺少服务端 Durable 执行上下文");
        }
        if (!Objects.equals(runtime.getTurnId(), boundContext.turnId())
                || !Objects.equals(runtime.getRunId(), boundContext.runId())
                || runtime.getThreadId() == null
                || !"main".equals(runtime.getThreadId())
                || param.getToolUseBlock() == null
                || param.getToolUseBlock().getId() == null
                || param.getToolUseBlock().getId().isBlank()) {
            throw new ReviewException(
                    ReviewException.Code.CORRUPT_DATA,
                    "工具调用 Turn/Run/ToolCall 身份与服务端绑定不一致");
        }
        return boundContext;
    }

    private void recordEvidence(
            ExecutionContext context, ToolCallParam param, ToolResultBlock result) {
        String content =
                result.getOutput().stream()
                        .filter(TextBlock.class::isInstance)
                        .map(TextBlock.class::cast)
                        .map(TextBlock::getText)
                        .reduce("", String::concat);
        ReviewDeliveryValidator.ToolState state =
                switch (result.getState()) {
                    case SUCCESS -> ReviewDeliveryValidator.ToolState.SUCCESS;
                    case ERROR -> ReviewDeliveryValidator.ToolState.ERROR;
                    default -> ReviewDeliveryValidator.ToolState.NON_TERMINAL;
                };
        evidenceLedger.record(
                context.taskId(),
                new ReviewDeliveryValidator.ToolEvidence(
                        param.getToolUseBlock().getId(),
                        result.getName(),
                        state,
                        content,
                        context.inputRevision(),
                        context));
    }

    private ToolResultBlock settle(
            ExecutionContext context, ToolCallParam param, ToolResultBlock candidate) {
        if (context == null) {
            return candidate;
        }
        String key = context.taskId() + "\u0000" + param.getToolUseBlock().getId();
        TerminalSlot slot = terminalResults.computeIfAbsent(key, ignored -> new TerminalSlot());
        TerminalSlot.Settlement settlement =
                slot.settle(
                candidate,
                winner -> {
                    recordEvidence(context, param, winner);
                    if (winner.getState() == ToolResultState.SUCCESS) {
                        auditSuccess(context, winner.getName(), param);
                    }
                });
        if (!settlement.committed()) {
            executionAudit.record(
                    new ReviewExecutionAudit.Event(
                            ReviewExecutionAudit.Phase.TOOL_RESULT_IGNORED_AFTER_SETTLE,
                            Instant.now(),
                            Thread.currentThread().getName(),
                            context.taskId(),
                            context.turnId(),
                            context.runId(),
                            candidate.getName(),
                            param.getToolUseBlock().getId()));
        }
        return settlement.result();
    }

    private void auditEntered(
            ExecutionContext context, String toolName, ToolCallParam param) {
        if (context == null) {
            return;
        }
        executionAudit.record(
                new ReviewExecutionAudit.Event(
                        ReviewExecutionAudit.Phase.TOOL_ENTERED,
                        Instant.now(),
                        Thread.currentThread().getName(),
                        context.taskId(),
                        context.turnId(),
                        context.runId(),
                        toolName,
                        param.getToolUseBlock().getId()));
    }

    private void auditPhase(
            ExecutionContext context, ToolCallParam param, ReviewExecutionAudit.Phase phase) {
        executionAudit.record(
                new ReviewExecutionAudit.Event(
                        phase,
                        Instant.now(),
                        Thread.currentThread().getName(),
                        context.taskId(),
                        context.turnId(),
                        context.runId(),
                        CHECK_BATCH,
                        param.getToolUseBlock().getId()));
    }

    private void auditSuccess(
            ExecutionContext context, String toolName, ToolCallParam param) {
        executionAudit.record(
                new ReviewExecutionAudit.Event(
                        ReviewExecutionAudit.Phase.SUCCESS_COMMITTED,
                        Instant.now(),
                        Thread.currentThread().getName(),
                        context.taskId(),
                        context.turnId(),
                        context.runId(),
                        toolName,
                        param.getToolUseBlock().getId()));
    }

    private static final class TerminalSlot {
        private ToolResultBlock settled;

        private record Settlement(ToolResultBlock result, boolean committed) {}

        private synchronized Settlement settle(
                ToolResultBlock candidate, java.util.function.Consumer<ToolResultBlock> commit) {
            if (settled != null) {
                return new Settlement(settled, false);
            }
            commit.accept(candidate);
            settled = candidate;
            return new Settlement(settled, true);
        }
    }

    private ToolResultBlock thresholdNotCommitted(
            ConfirmationGateOutcome outcome,
            java.util.Optional<WaitKey> currentKey) {
        WaitKey key = currentKey.orElse(new WaitKey("", "", ""));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", "THRESHOLD_NOT_COMMITTED");
        body.put("taskId", boundContext.taskId());
        body.put("interactionId", key.interactionId());
        body.put("requestId", key.answerRequestId());
        body.put("effectCommitted", false);
        body.put("retryAfterMs", 100);
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put(ERROR_CODE, "THRESHOLD_NOT_COMMITTED");
        metadata.put(RETRIABLE, true);
        metadata.put("confirmationState", outcome.confirmationState().name());
        return ToolResultBlock.builder()
                .name(CHECK_BATCH)
                .output(TextBlock.builder().text(toJson(body)).build())
                .metadata(metadata)
                .state(ToolResultState.ERROR)
                .build();
    }

    private BatchScope requireTrustedScope() {
        BatchScope scope = trustedScope.get();
        if (scope == null) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT, "批次范围尚未授权冻结");
        }
        return scope;
    }

    private ReviewInput requireTrustedInput() {
        ReviewInput input = trustedInput.get();
        if (input == null) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT, "可信阈值尚未确认");
        }
        return input;
    }

    private static void requireOnlyFields(Map<String, Object> actual, Map<String, String> expected) {
        if (actual.keySet().equals(expected.keySet())) {
            boolean matches =
                    expected.entrySet().stream()
                            .allMatch(entry -> Objects.equals(actual.get(entry.getKey()), entry.getValue()));
            if (matches) {
                return;
            }
        }
        throw new ReviewException(
                ReviewException.Code.INVALID_INPUT,
                "模型不得替换或补充批次、版本或阈值参数");
    }

    private static ToolResultBlock success(String name, String content) {
        return ToolResultBlock.builder()
                .name(name)
                .output(TextBlock.builder().text(content).build())
                .state(ToolResultState.SUCCESS)
                .build();
    }

    private static ToolResultBlock failure(
            String name, ReviewException.Code code, String message, boolean retriable) {
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put(ERROR_CODE, code.name());
        metadata.put(RETRIABLE, retriable);
        return ToolResultBlock.builder()
                .name(name)
                .output(
                        TextBlock.builder()
                                .text("ERROR[" + code.name() + "]: " + message)
                                .build())
                .metadata(metadata)
                .state(ToolResultState.ERROR)
                .build();
    }

    private static Map<String, Object> lookupMap(
            BatchScope scope, BatchLookup batch, String inputRevision) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("batchId", batch.batchId());
        value.put("dataVersion", batch.dataVersion());
        value.put("inputRevision", inputRevision);
        value.put("totalCount", batch.totalCount());
        value.put("complete", batch.complete());
        value.put("issues", batch.issues());
        List<Map<String, Object>> records = new ArrayList<>();
        for (BatchRecord record : batch.records()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("recordId", record.recordId());
            item.put("actual", record.actual());
            item.put("expected", record.expected());
            records.add(item);
        }
        value.put("records", records);
        return value;
    }

    private static Map<String, Object> resultMap(ReviewInput input, ReviewResult result) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("batchId", result.batchId());
        value.put("dataVersion", result.dataVersion());
        value.put("inputRevision", input.inputRevision());
        value.put("threshold", result.threshold());
        value.put("scannedCount", result.scannedCount());
        value.put("anomalyCount", result.anomalyCount());
        value.put("withinThresholdCount", result.withinThresholdCount());
        List<Map<String, Object>> anomalies = new ArrayList<>();
        for (ReviewResult.Anomaly anomaly : result.anomalies()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("recordId", anomaly.recordId());
            item.put("actual", anomaly.actual());
            item.put("expected", anomaly.expected());
            item.put("difference", anomaly.difference());
            item.put("direction", anomaly.direction().name());
            anomalies.add(item);
        }
        value.put("anomalies", anomalies);
        value.put("evidenceRef", result.evidenceRef());
        return value;
    }

    private static String toJson(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof String text) {
            return "\"" + escape(text) + "\"";
        }
        if (value instanceof Number || value instanceof Boolean) {
            return value.toString();
        }
        if (value instanceof Map<?, ?> map) {
            StringBuilder output = new StringBuilder("{");
            boolean first = true;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!first) {
                    output.append(',');
                }
                first = false;
                output.append(toJson(String.valueOf(entry.getKey()))).append(':');
                output.append(toJson(entry.getValue()));
            }
            return output.append('}').toString();
        }
        if (value instanceof Iterable<?> iterable) {
            StringBuilder output = new StringBuilder("[");
            boolean first = true;
            for (Object item : iterable) {
                if (!first) {
                    output.append(',');
                }
                first = false;
                output.append(toJson(item));
            }
            return output.append(']').toString();
        }
        return toJson(value.toString());
    }

    private static String escape(String value) {
        StringBuilder output = new StringBuilder(value.length());
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            switch (current) {
                case '"' -> output.append("\\\"");
                case '\\' -> output.append("\\\\");
                case '\b' -> output.append("\\b");
                case '\f' -> output.append("\\f");
                case '\n' -> output.append("\\n");
                case '\r' -> output.append("\\r");
                case '\t' -> output.append("\\t");
                default -> {
                    if (current < 0x20) {
                        output.append(String.format("\\u%04x", (int) current));
                    } else {
                        output.append(current);
                    }
                }
            }
        }
        return output.toString();
    }

    @FunctionalInterface
    private interface TextSupplier {
        String get();
    }
}
