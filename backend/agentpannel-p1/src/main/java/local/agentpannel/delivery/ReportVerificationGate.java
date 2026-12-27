package local.agentpannel.delivery;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewResult;
import local.agentpannel.review.ReviewRule;
import local.agentpannel.review.ThresholdSource;

/**
 * Seven-condition trusted report gate (docs/03 section 8.1). All checks run before any formal report
 * byte is produced. Rejection reports the specific condition number and reason and never produces a
 * fake "zero anomaly" report.
 */
public final class ReportVerificationGate {
    public enum ArtifactPrecheck {
        OK,
        TARGET_CONFLICT_DIFFERENT,
        REGISTERED_MISSING,
        REGISTERED_CORRUPTED,
        DIGEST_MISMATCH
    }

    public static final class Context {
        private final String taskId;
        private final String turnId;
        private final String definitionVersion;
        private final String inputRevision;
        private final boolean turnSucceeded;
        private final boolean turnCancelled;
        private final boolean cancelFenceActive;
        private final ReviewInput reviewInput;
        private final ReviewInput frozenConfirmationInput;
        private final String expectedConfirmationRef;
        private final List<ReviewDeliveryValidator.ToolEvidence> evidence;
        private final Function<String, ReviewDeliveryValidator.ResolvedToolExecution> executionResolver;
        private final ReviewDataSource dataSource;
        private final boolean unknownReconciliationPending;
        private final ArtifactPrecheck artifactPrecheck;
        private final String narrativeExcerpt;
        private final boolean requireBoundIdentity;
        private final String rawThresholdSourceOverride;
        private final String rawConfirmationRefOverride;
        private final boolean rawConfirmationRefNullOverride;

        private Context(Builder b) {
            this.taskId = b.taskId;
            this.turnId = b.turnId;
            this.definitionVersion = b.definitionVersion;
            this.inputRevision = b.inputRevision;
            this.turnSucceeded = b.turnSucceeded;
            this.turnCancelled = b.turnCancelled;
            this.cancelFenceActive = b.cancelFenceActive;
            this.reviewInput = b.reviewInput;
            this.frozenConfirmationInput = b.frozenConfirmationInput;
            this.expectedConfirmationRef = b.expectedConfirmationRef;
            this.evidence = b.evidence == null ? null : List.copyOf(b.evidence);
            this.executionResolver = b.executionResolver;
            this.dataSource = b.dataSource;
            this.unknownReconciliationPending = b.unknownReconciliationPending;
            this.artifactPrecheck = b.artifactPrecheck;
            this.narrativeExcerpt = b.narrativeExcerpt;
            this.requireBoundIdentity = b.requireBoundIdentity;
            this.rawThresholdSourceOverride = b.rawThresholdSourceOverride;
            this.rawConfirmationRefOverride = b.rawConfirmationRefOverride;
            this.rawConfirmationRefNullOverride = b.rawConfirmationRefNullOverride;
        }
    }

    public static final class Builder {
        private final String taskId;
        private final String turnId;
        private String definitionVersion;
        private String inputRevision;
        private boolean turnSucceeded = true;
        private boolean turnCancelled = false;
        private boolean cancelFenceActive = false;
        private ReviewInput reviewInput;
        private ReviewInput frozenConfirmationInput;
        private String expectedConfirmationRef;
        private List<ReviewDeliveryValidator.ToolEvidence> evidence;
        private Function<String, ReviewDeliveryValidator.ResolvedToolExecution> executionResolver;
        private final ReviewDataSource dataSource;
        private boolean unknownReconciliationPending = false;
        private ArtifactPrecheck artifactPrecheck = ArtifactPrecheck.OK;
        private String narrativeExcerpt;
        private boolean requireBoundIdentity = false;
        private String rawThresholdSourceOverride;
        private String rawConfirmationRefOverride;
        private boolean rawConfirmationRefNullOverride = false;

        public Builder(String taskId, String turnId, ReviewDataSource dataSource) {
            this.taskId = taskId;
            this.turnId = turnId;
            this.dataSource = dataSource;
            ReviewInput defaultInput = ReviewInput.explicit(taskId, "ir-default", "def-default", "B01", "v1", 2);
            this.definitionVersion = defaultInput.definitionVersion();
            this.inputRevision = defaultInput.inputRevision();
            this.reviewInput = defaultInput;
            this.frozenConfirmationInput = defaultInput;
        }

        public Builder definitionVersion(String v) { this.definitionVersion = v; return this; }
        public Builder inputRevision(String v) { this.inputRevision = v; return this; }
        public Builder turnSucceeded(boolean v) { this.turnSucceeded = v; return this; }
        public Builder turnCancelled(boolean v) { this.turnCancelled = v; return this; }
        public Builder cancelFenceActive(boolean v) { this.cancelFenceActive = v; return this; }
        public Builder reviewInput(ReviewInput v) { this.reviewInput = v; return this; }
        public Builder frozenConfirmationInput(ReviewInput v) { this.frozenConfirmationInput = v; return this; }
        public Builder expectedConfirmationRef(String v) { this.expectedConfirmationRef = v; return this; }
        public Builder evidence(List<ReviewDeliveryValidator.ToolEvidence> v) { this.evidence = v; return this; }
        public Builder executionResolver(Function<String, ReviewDeliveryValidator.ResolvedToolExecution> v) {
            this.executionResolver = v;
            this.requireBoundIdentity = true;
            return this;
        }
        public Builder unknownReconciliationPending(boolean v) { this.unknownReconciliationPending = v; return this; }
        public Builder artifactPrecheck(ArtifactPrecheck v) { this.artifactPrecheck = v; return this; }
        public Builder narrativeExcerpt(String v) { this.narrativeExcerpt = v; return this; }
        /** Test hook to feed raw stored source/ref strings that bypass ReviewInput constructor checks. */
        public Builder rawThresholdSourceOverride(String v) { this.rawThresholdSourceOverride = v; return this; }
        public Builder rawConfirmationRefOverride(String v) { this.rawConfirmationRefOverride = v; return this; }
        public Builder rawConfirmationRefNullOverride(boolean v) { this.rawConfirmationRefNullOverride = v; return this; }

        public Context build() {
            if (reviewInput != null && frozenConfirmationInput == null
                    && reviewInput.thresholdSource() == ThresholdSource.CONFIRMED_INTERACTION) {
                frozenConfirmationInput = reviewInput;
            }
            if (expectedConfirmationRef == null && reviewInput != null
                    && reviewInput.thresholdSource() == ThresholdSource.CONFIRMED_INTERACTION) {
                expectedConfirmationRef = reviewInput.confirmationRef();
            }
            if (definitionVersion == null) definitionVersion = "";
            if (inputRevision == null) inputRevision = "";
            return new Context(this);
        }
    }

    public record GateDecision(
            boolean allowed,
            int failedCondition,
            String code,
            String reason,
            ReviewInput reviewInput,
            ReviewResult expected,
            BatchLookup batch,
            boolean planSynchronized) {
        public static GateDecision reject(int condition, String code, String reason) {
            return new GateDecision(false, condition, code, reason, null, null, null, false);
        }
    }

    private final CredentialLeakScanner leakScanner;

    public ReportVerificationGate(CredentialLeakScanner leakScanner) {
        this.leakScanner = Objects.requireNonNull(leakScanner);
    }

    public CredentialLeakScanner leakScanner() {
        return leakScanner;
    }

    public GateDecision evaluate(Context ctx) {
        Objects.requireNonNull(ctx);
        // Unclosed unknown external effect / native reconciliation is a hard pre-delivery blocker
        // regardless of turn terminal status or cancel state; surface explicit reason before
        // generic turn/trust failure (never produces report bytes).
        if (ctx.unknownReconciliationPending) {
            return GateDecision.reject(5, "UNKNOWN_RECONCILIATION_OPEN", "存在未闭环的 UNKNOWN 或原生工具核对");
        }
        // 1. Turn must be trusted SUCCEEDED, not cancelled/fenced, required tools present.
        boolean hasLookup = hasTool(ctx.evidence, "lookup_batch");
        boolean hasCheck = hasTool(ctx.evidence, "check_batch");
        if (!ctx.turnSucceeded || ctx.turnCancelled || ctx.cancelFenceActive) {
            return GateDecision.reject(1, "TURN_NOT_TRUSTED_SUCCEEDED",
                    "Turn 未形成可信成功终态或取消栅栏已生效");
        }
        if (!hasLookup || !hasCheck) {
            return GateDecision.reject(1, "REQUIRED_TOOL_MISSING",
                    "必需工具缺失 (lookup_batch=" + hasLookup + ", check_batch=" + hasCheck + ")");
        }

        // 2. Threshold source legality & consistency with frozen input / confirmation.
        ReviewInput input = ctx.reviewInput;
        String effectiveSource = ctx.rawThresholdSourceOverride != null
                ? ctx.rawThresholdSourceOverride
                : (input != null && input.thresholdSource() != null ? input.thresholdSource().name() : null);
        String effectiveRef = ctx.rawConfirmationRefNullOverride ? null
                : (ctx.rawConfirmationRefOverride != null ? ctx.rawConfirmationRefOverride
                : (input != null ? input.confirmationRef() : null));
        if (isBlank(ctx.definitionVersion) || isBlank(ctx.inputRevision)
                || input == null || isBlank(input.definitionVersion()) || isBlank(input.inputRevision())) {
            return GateDecision.reject(7, "VERSION_OR_REVISION_MISSING", "definitionVersion 或 inputRevision 缺失");
        }
        if (input == null || effectiveSource == null) {
            return GateDecision.reject(2, "THRESHOLD_SOURCE_MISSING", "阈值或阈值来源缺失");
        }
        if (!ThresholdSource.EXPLICIT_INPUT.name().equals(effectiveSource)
                && !ThresholdSource.CONFIRMED_INTERACTION.name().equals(effectiveSource)) {
            return GateDecision.reject(2, "THRESHOLD_SOURCE_UNTRUSTED", "阈值来源不是可信来源");
        }
        if (ThresholdSource.CONFIRMED_INTERACTION.name().equals(effectiveSource)) {
            if (effectiveRef == null || effectiveRef.isBlank()) {
                return GateDecision.reject(2, "CONFIRMATION_REF_MISSING", "确认交互阈值缺少 confirmationRef");
            }
            if (ctx.expectedConfirmationRef != null
                    && !ctx.expectedConfirmationRef.equals(input.confirmationRef())) {
                return GateDecision.reject(2, "CONFIRMATION_REF_MISMATCH", "confirmationRef 与冻结确认记录不一致");
            }
            if (ctx.frozenConfirmationInput != null
                    && (!ctx.frozenConfirmationInput.inputRevision().equals(input.inputRevision())
                            || ctx.frozenConfirmationInput.threshold() != input.threshold()
                            || !ctx.frozenConfirmationInput.batchId().equals(input.batchId())
                            || !ctx.frozenConfirmationInput.dataVersion().equals(input.dataVersion())
                            || ctx.frozenConfirmationInput.thresholdSource() != input.thresholdSource()
                            || !Objects.equals(ctx.frozenConfirmationInput.confirmationRef(), input.confirmationRef()))) {
                return GateDecision.reject(2, "CONFIRMATION_INPUT_MISMATCH", "阈值与冻结 review_input 不一致");
            }
        } else {
            if (input.confirmationRef() != null && !input.confirmationRef().isBlank()) {
                return GateDecision.reject(2, "EXPLICIT_INPUT_WITH_CONFIRMATION_REF", "显式阈值输入携带了非预期 confirmationRef");
            }
            if (ctx.expectedConfirmationRef != null
                    && !ctx.expectedConfirmationRef.isBlank()) {
                return GateDecision.reject(2, "THRESHOLD_SOURCE_CONFLICTS_FROZEN", "显式阈值与已冻结交互阈值来源冲突");
            }
        }
        if (input.inputRevision() == null || ctx.inputRevision == null
                || !input.inputRevision().equals(ctx.inputRevision)) {
            return GateDecision.reject(2, "INPUT_REVISION_MISMATCH", "阈值输入 inputRevision 与任务冻结输入不一致");
        }

        // 3. Query failure, incomplete data or incomplete tool evidence.
        BatchLookup batch;
        try {
            if (ctx.dataSource == null) {
                return GateDecision.reject(3, "DATA_SOURCE_MISSING", "数据源不可用");
            }
            batch = ctx.dataSource.lookup(input.batchId(), input.dataVersion());
        } catch (RuntimeException error) {
            return GateDecision.reject(3, "BATCH_LOOKUP_FAILED",
                    "批次查询失败: " + safeError(error));
        }
        if (batch == null || !batch.complete() || !batch.issues().isEmpty()
                || batch.records() == null || batch.records().isEmpty()
                || batch.totalCount() != batch.records().size()) {
            return GateDecision.reject(3, "BATCH_DATA_INCOMPLETE", "批次查询数据缺失或不完整，禁止生成零异常报告");
        }
        if (ctx.evidence == null || ctx.evidence.isEmpty() || hasUnsuccessfulEvidence(ctx.evidence)) {
            return GateDecision.reject(3, "TOOL_EVIDENCE_INCOMPLETE", "工具证据为空或存在非终态成功结果");
        }

        // 4. Duplicate/conflicting tool results or mismatch with server-side ReviewRule.evaluate.
        ReviewResult expected;
        try {
            ReviewRule.validateBatch(input.scope(), batch);
            expected = ReviewRule.evaluate(input, batch);
        } catch (RuntimeException error) {
            return GateDecision.reject(4, "RULE_RECOMPUTE_FAILED", "服务端规则复算失败: " + safeError(error));
        }
        ReviewDeliveryValidator.DeliveryAssessment assessment;
        try {
            if (ctx.requireBoundIdentity || ctx.executionResolver != null) {
                assessment = ReviewDeliveryValidator.assessBound(
                        input, batch, ctx.evidence, ctx.turnId, ctx.executionResolver);
            } else {
                assessment = ReviewDeliveryValidator.assess(input, batch, ctx.evidence);
            }
        } catch (RuntimeException error) {
            return GateDecision.reject(4, "EVIDENCE_ASSESSMENT_ERROR", "工具证据核验异常: " + safeError(error));
        }
        if (!assessment.businessDeliverable()) {
            return GateDecision.reject(4, "TOOL_EVIDENCE_CONFLICT_OR_MISMATCH",
                    "工具证据与服务端复算不一致: " + assessment.reason());
        }

        // 5. Unclosed UNKNOWN / NATIVE_TOOL_RECONCILIATION.
        if (ctx.unknownReconciliationPending) {
            return GateDecision.reject(5, "UNKNOWN_RECONCILIATION_OPEN", "存在未闭环的 UNKNOWN 或原生工具核对");
        }

        // 6. Target conflict / registered missing or corrupted / digest mismatch.
        if (ctx.artifactPrecheck != ArtifactPrecheck.OK) {
            return GateDecision.reject(6, "ARTIFACT_PRECONDITION_" + ctx.artifactPrecheck.name(),
                    "目标文件冲突或已登记产物缺失/损坏: " + ctx.artifactPrecheck.name());
        }

        // 7. Missing definitionVersion/inputRevision or secret leakage in narrative/payload.
        if (isBlank(ctx.definitionVersion) || isBlank(ctx.inputRevision)
                || isBlank(input.definitionVersion()) || isBlank(input.inputRevision())) {
            return GateDecision.reject(7, "VERSION_OR_REVISION_MISSING", "definitionVersion 或 inputRevision 缺失");
        }
        if (!input.definitionVersion().equals(ctx.definitionVersion)) {
            return GateDecision.reject(7, "DEFINITION_VERSION_MISMATCH", "definitionVersion 与冻结输入不一致");
        }
        if (ctx.narrativeExcerpt != null) {
            CredentialLeakScanner.ScanResult scan = leakScanner.scan(ctx.narrativeExcerpt);
            if (!scan.clean()) {
                return GateDecision.reject(7, "CREDENTIAL_LEAK_DETECTED",
                        "报告叙述摘录命中凭据泄露扫描: " + scan.summary());
            }
        }
        return new GateDecision(true, 0, "VERIFIED", "七项可信校验通过",
                input, expected, batch, assessment.planSynchronized());
    }

    /** Condition 7 post-build check for the exact Markdown bytes about to be published. */
    public GateDecision verifyReportText(String markdown, GateDecision priorDecision) {
        if (priorDecision == null || !priorDecision.allowed()) {
            return GateDecision.reject(7, "REPORT_TEXT_WITHOUT_PRIOR_VERIFICATION", "缺少前置可信校验结果");
        }
        if (isBlank(priorDecision.reviewInput().definitionVersion())
                || isBlank(priorDecision.reviewInput().inputRevision())) {
            return GateDecision.reject(7, "VERSION_OR_REVISION_MISSING", "definitionVersion 或 inputRevision 缺失");
        }
        CredentialLeakScanner.ScanResult scan = leakScanner.scan(markdown);
        if (!scan.clean()) {
            return GateDecision.reject(7, "CREDENTIAL_LEAK_DETECTED",
                    "报告正文命中凭据泄露扫描: " + scan.summary());
        }
        return priorDecision;
    }

    private static boolean hasTool(List<ReviewDeliveryValidator.ToolEvidence> evidence, String name) {
        return evidence != null && evidence.stream().anyMatch(e -> e != null && name.equals(e.name()));
    }

    private static boolean hasUnsuccessfulEvidence(List<ReviewDeliveryValidator.ToolEvidence> evidence) {
        for (ReviewDeliveryValidator.ToolEvidence e : evidence) {
            if (e == null || e.toolCallId() == null || e.toolCallId().isBlank()
                    || e.state() != ReviewDeliveryValidator.ToolState.SUCCESS
                    || e.content() == null || e.content().isBlank()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static String safeError(Throwable t) {
        String m = t.getMessage();
        return m == null || m.isBlank() ? t.getClass().getSimpleName() : m.replace('\r', ' ').replace('\n', ' ');
    }
}
