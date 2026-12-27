package local.agentpannel.delivery;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewResult;

/**
 * Deterministic UTF-8 + LF Markdown report builder. No volatile timestamps or random values are
 * embedded, so identical frozen input and evidence always rebuild to identical SHA-256 bytes.
 */
public final class DeterministicReportBuilder {
    public record EvidenceRef(String toolCallId, String name, String executionId, String runId) {}

    public record BuildContext(
            String taskId,
            String turnId,
            ReviewInput input,
            ReviewResult result,
            List<EvidenceRef> toolEvidenceRefs,
            boolean planSynchronized,
            String narrativeExcerpt) {
        public BuildContext {
            toolEvidenceRefs = toolEvidenceRefs == null ? List.of() : List.copyOf(toolEvidenceRefs);
        }
    }

    public byte[] build(BuildContext ctx) {
        String text = renderMarkdown(ctx);
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        // Normalize defensively: UTF-8 decoding + LF-only check must round-trip byte-identical.
        String roundTrip = new String(bytes, StandardCharsets.UTF_8);
        if (roundTrip.indexOf('\r') >= 0) {
            throw new IllegalStateException("deterministic report must never contain CR");
        }
        return bytes;
    }

    public String renderMarkdown(BuildContext ctx) {
        ReviewInput input = ctx.input();
        ReviewResult result = ctx.result();
        StringBuilder sb = new StringBuilder(2048);
        sb.append("# AgentPannel P1 核对报告\n\n");

        sb.append("## 元信息\n\n");
        sb.append("- taskId: ").append(oneLine(ctx.taskId())).append('\n');
        sb.append("- turnId: ").append(oneLine(ctx.turnId())).append('\n');
        sb.append("- batchId: ").append(oneLine(input.batchId())).append('\n');
        sb.append("- dataVersion: ").append(oneLine(input.dataVersion())).append('\n');
        sb.append("- definitionVersion: ").append(oneLine(input.definitionVersion())).append('\n');
        sb.append("- inputRevision: ").append(oneLine(input.inputRevision())).append('\n');
        sb.append("- threshold: ").append(input.threshold()).append('\n');
        sb.append("- thresholdSource: ").append(input.thresholdSource().name()).append('\n');
        sb.append("- confirmationRef: ").append(input.confirmationRef() == null ? "无" : oneLine(input.confirmationRef())).append("\n\n");

        sb.append("## 核对口径与统计\n\n");
        sb.append("- 核对规则: `abs(actual - expected) > threshold`\n");
        sb.append("- 扫描总数: ").append(result.scannedCount()).append(" 条\n");
        sb.append("- 异常总数: ").append(result.anomalyCount()).append(" 条\n");
        sb.append("- 结论: 扫描 ").append(result.scannedCount()).append(" 条，异常 ").append(result.anomalyCount()).append(" 条。\n");
        sb.append("- evidenceRef: ").append(oneLine(result.evidenceRef())).append("\n\n");

        sb.append("## 异常明细清单\n\n");
        if (result.anomalies().isEmpty()) {
            sb.append("扫描 ").append(result.scannedCount()).append(" 条，异常 0 条（无异常记录）。\n\n");
        } else {
            sb.append("| 记录 ID | 计划数量 | 实际数量 | 绝对偏差 | 方向 |\n");
            sb.append("|---|---|---|---|---|\n");
            // Strict base record order from ReviewRule.evaluate; never reordered by narrative.
            for (ReviewResult.Anomaly a : result.anomalies()) {
                String direction = a.direction() == ReviewResult.Direction.HIGHER ? "偏高" : "偏低";
                sb.append("| ").append(oneLine(a.recordId()))
                        .append(" | ").append(a.expected())
                        .append(" | ").append(a.actual())
                        .append(" | ").append(Math.abs(a.difference()))
                        .append(" | ").append(direction)
                        .append(" |\n");
            }
            sb.append('\n');
        }

        sb.append("## 工具证据引用\n\n");
        boolean hasNativeExecutionId = ctx.toolEvidenceRefs().stream()
                .anyMatch(ref -> ref.executionId() != null && ref.executionId().startsWith("native:"));
        if (hasNativeExecutionId) {
            sb.append("说明：原生只读工具在框架未返回独立 `executionId` 时，采用平台唯一执行标识 `native:<runId>:<toolCallId>`。\n\n");
        }
        for (EvidenceRef ref : ctx.toolEvidenceRefs()) {
            sb.append("- 工具: ").append(oneLine(ref.name()))
                    .append(", toolCallId: ").append(oneLine(ref.toolCallId()))
                    .append(", executionId: ").append(oneLine(ref.executionId()))
                    .append(", runId: ").append(oneLine(ref.runId()))
                    .append('\n');
        }
        sb.append('\n');

        sb.append("## 计划同步说明\n\n");
        if (!ctx.planSynchronized()) {
            sb.append("任务已完成，计划状态未同步。\n\n");
        } else {
            sb.append("计划状态已同步。\n\n");
        }

        sb.append("## 模型叙述摘录（仅供参考）\n\n");
        String narrative = ctx.narrativeExcerpt() == null ? "" : ctx.narrativeExcerpt().trim();
        sb.append(narrative.isEmpty() ? "无" : oneLine(narrative)).append('\n');
        return sb.toString();
    }

    public static List<EvidenceRef> evidenceRefsFrom(List<ReviewDeliveryValidator.ToolEvidence> evidence) {
        if (evidence == null) {
            return List.of();
        }
        return evidence.stream()
                .filter(e -> e != null && ("lookup_batch".equals(e.name()) || "check_batch".equals(e.name())))
                .sorted(java.util.Comparator.comparing(e -> e.name() + "|" + e.toolCallId()))
                .map(e -> new EvidenceRef(
                        e.toolCallId(),
                        e.name(),
                        "native:" + (e.executionContext() != null ? e.executionContext().runId() : "run-unbound")
                                + ":" + e.toolCallId(),
                        e.executionContext() != null ? e.executionContext().runId() : "run-unbound"))
                .toList();
    }

    public static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    }

    private static String oneLine(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\r", " ").replace("\n", " ").replace("|", "\\|").trim();
    }
}
