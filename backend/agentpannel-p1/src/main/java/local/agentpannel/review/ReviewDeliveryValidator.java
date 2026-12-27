package local.agentpannel.review;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class ReviewDeliveryValidator {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Pattern TODO_LINE = Pattern.compile("^- \\[([ x~])\\] (.+)$");
    private static final Pattern TODO_HEADER = Pattern.compile("^(\\d+) open todo\\(s\\):$");

    private ReviewDeliveryValidator() {}

    public enum ToolState {
        SUCCESS,
        ERROR,
        NON_TERMINAL
    }

    public record ToolEvidence(
            String toolCallId,
            String name,
            ToolState state,
            String content,
            String inputRevision,
            ExecutionContext executionContext) {
        public ToolEvidence(
                String toolCallId,
                String name,
                ToolState state,
                String content,
                String inputRevision) {
            this(toolCallId, name, state, content, inputRevision, null);
        }
    }

    public record DeliveryAssessment(
            boolean businessDeliverable,
            String reason,
            boolean planSynchronized) {}

    public record ResolvedToolExecution(String turnId, String runId, String appliedRunId) {
        public ResolvedToolExecution(String turnId, String runId) {
            this(turnId, runId, null);
        }

        public ResolvedToolExecution {
            if (turnId == null
                    || turnId.isBlank()
                    || runId == null
                    || runId.isBlank()) {
                throw new IllegalArgumentException(
                        "resolved tool execution identity is incomplete");
            }
        }

        public boolean matchesRunId(String candidate) {
            return candidate != null && (runId.equals(candidate) || (appliedRunId != null && appliedRunId.equals(candidate)));
        }
    }

    public static DeliveryAssessment assess(
            ReviewInput input, BatchLookup batch, List<ToolEvidence> evidence) {
        boolean hasBoundEvidence =
                evidence != null
                        && evidence.stream()
                                .anyMatch(
                                        item ->
                                                item != null
                                                        && item.executionContext() != null);
        if (hasBoundEvidence) {
            return assessInternal(input, batch, evidence, null);
        }
        return assessInternal(input, batch, evidence, false, null);
    }

    public static DeliveryAssessment assessBound(
            ReviewInput input,
            BatchLookup batch,
            List<ToolEvidence> evidence,
            String expectedTurnId) {
        return assessBound(input, batch, evidence, expectedTurnId, null);
    }

    public static DeliveryAssessment assessBound(
            ReviewInput input,
            BatchLookup batch,
            List<ToolEvidence> evidence,
            String expectedTurnId,
            java.util.function.Function<String, ResolvedToolExecution> executionResolver) {
        if (input == null || expectedTurnId == null || expectedTurnId.isBlank()) {
            return new DeliveryAssessment(false, "服务端执行身份不完整", false);
        }
        return assessInternal(
                input, batch, evidence, true, expectedTurnId, executionResolver);
    }

    private static DeliveryAssessment assessInternal(
            ReviewInput input,
            BatchLookup batch,
            List<ToolEvidence> evidence,
            String expectedTurnId) {
        return assessInternal(input, batch, evidence, true, expectedTurnId);
    }

    private static DeliveryAssessment assessInternal(
            ReviewInput input,
            BatchLookup batch,
            List<ToolEvidence> evidence,
            boolean requireBoundIdentity,
            String expectedTurnId) {
        return assessInternal(input, batch, evidence, requireBoundIdentity, expectedTurnId, null);
    }

    private static DeliveryAssessment assessInternal(
            ReviewInput input,
            BatchLookup batch,
            List<ToolEvidence> evidence,
            boolean requireBoundIdentity,
            String expectedTurnId,
            java.util.function.Function<String, ResolvedToolExecution> executionResolver) {
        if (input == null) {
            return new DeliveryAssessment(false, "可信输入为空", false);
        }
        ReviewResult expected;
        try {
            expected = ReviewRule.evaluate(input, batch);
        } catch (ReviewException error) {
            return new DeliveryAssessment(false, error.getMessage(), false);
        }
        if (evidence == null) {
            return new DeliveryAssessment(false, "工具证据列表为空", false);
        }
        Set<String> callIds = new HashSet<>();
        for (ToolEvidence item : evidence) {
            if (item == null
                    || item.toolCallId() == null
                    || item.toolCallId().isBlank()
                    || item.name() == null
                    || item.name().isBlank()
                    || !callIds.add(item.toolCallId())) {
                return new DeliveryAssessment(false, "工具调用身份缺失或重复", false);
            }
            if (requireBoundIdentity
                    && !matchesBoundIdentity(
                            input, item, expectedTurnId, executionResolver)) {
                return new DeliveryAssessment(false, "工具证据未绑定服务端执行身份", false);
            }
        }

        String failure =
                validateToolFamily(
                        evidence,
                        input,
                        "lookup_batch",
                        node -> validateLookup(node, input, batch));
        if (failure == null) {
            failure =
                    validateToolFamily(
                            evidence,
                            input,
                            "check_batch",
                            node -> validateCheck(node, input, expected));
        }
        if (failure != null) {
            return new DeliveryAssessment(false, failure, planSynchronized(evidence));
        }
        return new DeliveryAssessment(true, "业务证据齐全", planSynchronized(evidence));
    }

    public static String inputRevisionFromContent(String content) {
        try {
            JsonNode root = parseObject(content);
            JsonNode revision = root.get("inputRevision");
            return revision != null && revision.isTextual() ? revision.textValue() : null;
        } catch (ReviewException error) {
            return null;
        }
    }

    private static String validateToolFamily(
            List<ToolEvidence> evidence,
            ReviewInput input,
            String toolName,
            java.util.function.Consumer<JsonNode> validator) {
        boolean found = false;
        for (ToolEvidence item : evidence) {
            if (!toolName.equals(item.name())) {
                continue;
            }
            found = true;
            if (item.state() != ToolState.SUCCESS) {
                return toolName + " 未处于终态成功";
            }
            try {
                JsonNode node = parseObject(item.content());
                String contentRevision = requiredText(node, "inputRevision");
                if (item.inputRevision() == null || !item.inputRevision().equals(contentRevision)) {
                    return toolName + " 的 inputRevision 与绑定证据不一致";
                }
                if (!item.inputRevision().equals(input.inputRevision())) {
                    return toolName + " 的 inputRevision 与服务端输入不一致";
                }
                validator.accept(node);
            } catch (ReviewException error) {
                return error.getMessage();
            }
        }
        return found ? null : "缺少 " + toolName + " 证据";
    }

    private static boolean matchesBoundIdentity(
            ReviewInput input,
            ToolEvidence evidence,
            String expectedTurnId,
            java.util.function.Function<String, ResolvedToolExecution> executionResolver) {
        ExecutionContext context = evidence.executionContext();
        if (context == null
                || context.runId() == null
                || context.runId().isBlank()) {
            return false;
        }
        boolean identityMatches =
                input.taskId().equals(context.taskId())
                && input.inputRevision().equals(context.inputRevision())
                && input.definitionVersion().equals(context.definitionVersion())
                && input.inputRevision().equals(evidence.inputRevision())
                && (expectedTurnId == null || expectedTurnId.equals(context.turnId()))
                && !context.runId().isBlank();
        if (!identityMatches) {
            return false;
        }
        if (executionResolver == null) {
            return expectedTurnId == null;
        }
        ResolvedToolExecution resolved;
        try {
            resolved = executionResolver.apply(evidence.toolCallId());
        } catch (RuntimeException error) {
            return false;
        }
        return resolved != null
                && context.turnId().equals(resolved.turnId())
                && resolved.matchesRunId(context.runId());
    }

    private static void validateLookup(
            JsonNode node, ReviewInput input, BatchLookup batch) {
        requireExactFields(
                node,
                Set.of(
                        "batchId",
                        "dataVersion",
                        "inputRevision",
                        "totalCount",
                        "complete",
                        "issues",
                        "records"));
        requireText(node, "batchId", input.batchId());
        requireText(node, "dataVersion", input.dataVersion());
        requireText(node, "inputRevision", input.inputRevision());
        requireLong(node, "totalCount", batch.records().size());
        requireBoolean(node, "complete", true);
        JsonNode issues = node.get("issues");
        if (issues == null || !issues.isArray() || !issues.isEmpty()) {
            reject("lookup_batch.issues 必须为空数组");
        }
        JsonNode records = node.get("records");
        if (records == null || !records.isArray()) {
            reject("lookup_batch.records 必须是数组");
        }
        if (records.size() != batch.records().size()) {
            reject("lookup_batch.records 数量不一致");
        }
        Set<String> ids = new HashSet<>();
        for (int index = 0; index < records.size(); index++) {
            validateRecord(records.get(index), batch.records().get(index), ids);
        }
    }

    private static void validateCheck(
            JsonNode node, ReviewInput input, ReviewResult expected) {
        requireExactFields(
                node,
                Set.of(
                        "batchId",
                        "dataVersion",
                        "inputRevision",
                        "threshold",
                        "scannedCount",
                        "anomalyCount",
                        "withinThresholdCount",
                        "anomalies",
                        "evidenceRef"));
        requireText(node, "batchId", expected.batchId());
        requireText(node, "dataVersion", expected.dataVersion());
        requireText(node, "inputRevision", input.inputRevision());
        requireLong(node, "threshold", expected.threshold());
        requireLong(node, "scannedCount", expected.scannedCount());
        requireLong(node, "anomalyCount", expected.anomalyCount());
        requireLong(node, "withinThresholdCount", expected.withinThresholdCount());
        requireText(node, "evidenceRef", expected.evidenceRef());
        JsonNode anomalies = node.get("anomalies");
        if (anomalies == null || !anomalies.isArray()) {
            reject("check_batch.anomalies 必须是数组");
        }
        if (anomalies.size() != expected.anomalies().size()) {
            reject("check_batch.anomalies 数量不一致");
        }
        for (int index = 0; index < anomalies.size(); index++) {
            JsonNode actual = anomalies.get(index);
            ReviewResult.Anomaly expectedAnomaly = expected.anomalies().get(index);
            requireExactFields(
                    actual,
                    Set.of("recordId", "actual", "expected", "difference", "direction"));
            requireText(actual, "recordId", expectedAnomaly.recordId());
            requireLong(actual, "actual", expectedAnomaly.actual());
            requireLong(actual, "expected", expectedAnomaly.expected());
            requireLong(actual, "difference", expectedAnomaly.difference());
            requireText(actual, "direction", expectedAnomaly.direction().name());
        }
    }

    private static void validateRecord(
            JsonNode actual, BatchRecord expected, Set<String> ids) {
        requireExactFields(actual, Set.of("recordId", "actual", "expected"));
        requireText(actual, "recordId", expected.recordId());
        requireLong(actual, "actual", expected.actual());
        requireLong(actual, "expected", expected.expected());
        if (!ids.add(expected.recordId())) {
            reject("lookup_batch.records 包含重复 recordId");
        }
    }

    private static boolean planSynchronized(List<ToolEvidence> evidence) {
        ToolEvidence latest = null;
        for (ToolEvidence item : evidence) {
            if ("todo_write".equals(item.name()) && item.state() == ToolState.SUCCESS) {
                latest = item;
            }
        }
        if (latest == null || latest.content() == null) {
            return false;
        }
        String output = latest.content().stripTrailing();
        if ("Todo list cleared (0 items).".equals(output)) {
            return false;
        }
        String[] lines = output.split("\\R", -1);
        if (lines.length < 2 || !TODO_HEADER.matcher(lines[0]).matches()) {
            return false;
        }
        int open = Integer.parseInt(TODO_HEADER.matcher(lines[0]).replaceFirst("$1"));
        int observedOpen = 0;
        for (int index = 1; index < lines.length; index++) {
            Matcher line = TODO_LINE.matcher(lines[index]);
            if (!line.matches() || line.group(2).isBlank()) {
                return false;
            }
            if (!"x".equals(line.group(1))) {
                observedOpen++;
            }
        }
        return observedOpen == open && open == 0;
    }

    private static JsonNode parseObject(String content) {
        if (content == null || content.isBlank()) {
            reject("工具证据内容为空");
        }
        try {
            JsonNode node = MAPPER.readTree(content);
            if (node == null || !node.isObject()) {
                reject("工具证据必须是 JSON 对象");
            }
            return node;
        } catch (JsonProcessingException error) {
            throw new ReviewException(
                    ReviewException.Code.CORRUPT_DATA, "工具证据不是严格 JSON");
        }
    }

    private static void requireExactFields(JsonNode node, Set<String> expected) {
        if (!node.isObject()) {
            reject("工具证据节点必须是 JSON 对象");
        }
        Set<String> actual = new HashSet<>();
        node.fieldNames().forEachRemaining(actual::add);
        if (!actual.equals(expected)) {
            reject("工具证据字段集合不一致");
        }
    }

    private static String requiredText(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual() || value.textValue().isBlank()) {
            reject("工具证据字段缺失或类型错误: " + field);
        }
        return value.textValue();
    }

    private static void requireText(JsonNode node, String field, String expected) {
        if (!expected.equals(requiredText(node, field))) {
            reject("工具证据字段不一致: " + field);
        }
    }

    private static void requireLong(JsonNode node, String field, long expected) {
        JsonNode value = node.get(field);
        if (value == null
                || !value.isIntegralNumber()
                || !value.canConvertToLong()
                || value.longValue() != expected) {
            reject("工具证据字段不一致: " + field);
        }
    }

    private static void requireBoolean(JsonNode node, String field, boolean expected) {
        JsonNode value = node.get(field);
        if (value == null || !value.isBoolean() || value.booleanValue() != expected) {
            reject("工具证据字段不一致: " + field);
        }
    }

    private static void reject(String message) {
        throw new ReviewException(ReviewException.Code.CORRUPT_DATA, message);
    }
}
