package local.agentpannel.runtime.agentscope;

import io.agentscope.core.message.ContentBlock;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.ChatUsage;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ModelUtils;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.core.util.JsonCodec;
import io.agentscope.core.util.JsonUtils;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import reactor.core.publisher.Flux;

public final class FixtureChatModel implements Model {
    private static final Pattern BATCH_ID = Pattern.compile("\\bB\\d{2}\\b");

    private final boolean includeUsage;
    private final boolean thresholdRequired;

    public FixtureChatModel() {
        this(true, false);
    }

    public FixtureChatModel(boolean includeUsage) {
        this(includeUsage, false);
    }

    private FixtureChatModel(boolean includeUsage, boolean thresholdRequired) {
        this.includeUsage = includeUsage;
        this.thresholdRequired = thresholdRequired;
    }

    public static FixtureChatModel requiringThreshold() {
        return new FixtureChatModel(true, true);
    }

    public static FixtureChatModel requiringThreshold(boolean includeUsage) {
        return new FixtureChatModel(includeUsage, true);
    }

    @Override
    public String getModelName() {
        return thresholdRequired
                ? "agentpannel-fixture-threshold-required-v1"
                : "agentpannel-fixture-explicit-v1";
    }

    @Override
    public boolean observesProviderAttempts() {
        return true;
    }

    @Override
    public Flux<ChatResponse> stream(
            List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
        List<ToolSchema> toolList = tools == null ? List.of() : List.copyOf(tools);
        List<Msg> messageList = List.copyOf(messages);
        return ModelUtils.applyTimeoutAndRetry(
                decide(messageList, toolList),
                options,
                GenerateOptions.builder().build(),
                getModelName(),
                "fixture");
    }

    private Flux<ChatResponse> decide(List<Msg> messageList, List<ToolSchema> toolList) {
        int taskStart = findTaskStart(messageList);
        String prompt = messageList.get(taskStart).getTextContent();
        if (prompt == null) {
            prompt = "";
        }
        List<ToolResultBlock> results =
                messageList.subList(taskStart, messageList.size()).stream()
                        .flatMap(
                                message ->
                                        message.getContentBlocks(ToolResultBlock.class).stream())
                        .toList();
        List<String> toolNames = toolList.stream().map(ToolSchema::getName).toList();
        ToolResultBlock ask = latest(results, "ask_user");
        ToolResultBlock lookup = latest(results, ReviewToolNames.LOOKUP_BATCH);
        ToolResultBlock check = latest(results, ReviewToolNames.CHECK_BATCH);

        if (thresholdRequired && ask == null) {
            if (!toolNames.contains(ReviewToolNames.ASK_USER)) {
                return text("无法交付：工具清单缺少 ask_user。");
            }
            return one(toolCall(ReviewToolNames.ASK_USER, Map.of("field", "threshold")));
        }
        if (lookup == null) {
            String batchId = batchId(prompt);
            if (batchId == null) {
                return text("无法交付：用户任务未提供批次号。");
            }
            if (!toolNames.contains(ReviewToolNames.LOOKUP_BATCH)) {
                return text("无法交付：工具清单缺少 lookup_batch。");
            }
            return one(
                    toolCall(ReviewToolNames.LOOKUP_BATCH, Map.of("batchId", batchId)));
        }
        if (lookup.getState() == ToolResultState.ERROR) {
            return text("无法交付：" + outputText(lookup));
        }
        if (check == null) {
            if (!toolNames.contains(ReviewToolNames.CHECK_BATCH)) {
                return text("无法交付：工具清单缺少 check_batch。");
            }
            return one(toolCall(ReviewToolNames.CHECK_BATCH, Map.of()));
        }
        if (check.getState() == ToolResultState.ERROR) {
            return text("无法交付：" + outputText(check));
        }
        if (hasAscendingDeviationSupplement(messageList, taskStart)) {
            String sortedNarrative = buildAscendingDeviationNarrative(outputText(check));
            if (sortedNarrative != null) {
                return text(sortedNarrative);
            }
        }
        return text("核对完成：" + outputText(check));
    }

    private ChatResponse toolCall(String name, Map<String, Object> arguments) {
        String content = codec().toJson(arguments);
        ToolUseBlock call =
                ToolUseBlock.builder()
                        .id(UUID.randomUUID().toString())
                        .name(name)
                        .input(arguments)
                        .content(content)
                        .build();
        return response(List.of(call), "tool_calls");
    }

    private Flux<ChatResponse> one(ChatResponse response) {
        return Flux.just(response);
    }

    private Flux<ChatResponse> text(String value) {
        return Flux.just(response(List.of(TextBlock.builder().text(value).build()), "stop"));
    }

    private ChatResponse response(List<ContentBlock> blocks, String finishReason) {
        ChatResponse.Builder builder =
                ChatResponse.builder()
                        .id(UUID.randomUUID().toString())
                        .content(blocks)
                        .finishReason(finishReason);
        if (includeUsage) {
            builder.usage(
                    ChatUsage.builder()
                            .inputTokens(12)
                            .outputTokens(3)
                            .time(0.001)
                            .build());
        }
        return builder.build();
    }

    private static int findTaskStart(List<Msg> messages) {
        int lastUser = 0;
        for (int index = messages.size() - 1; index >= 0; index--) {
            Msg message = messages.get(index);
            String text = message.getTextContent();
            if (message.getRole() != MsgRole.USER) {
                continue;
            }
            lastUser = index;
            if (text != null && BATCH_ID.matcher(text).find()) {
                return index;
            }
        }
        return lastUser;
    }

    private static ToolResultBlock latest(List<ToolResultBlock> results, String name) {
        ToolResultBlock found = null;
        for (ToolResultBlock result : results) {
            if (name.equals(result.getName())) {
                found = result;
            }
        }
        return found;
    }

    private static String outputText(ToolResultBlock result) {
        return result.getOutput().stream()
                .filter(TextBlock.class::isInstance)
                .map(TextBlock.class::cast)
                .map(TextBlock::getText)
                .collect(Collectors.joining());
    }

    private static String batchId(String prompt) {
        Matcher matcher = BATCH_ID.matcher(prompt);
        return matcher.find() ? matcher.group() : null;
    }

    private static JsonCodec codec() {
        return JsonUtils.getJsonCodec();
    }

    private static final class ReviewToolNames {
        private static final String LOOKUP_BATCH = "lookup_batch";
        private static final String CHECK_BATCH = "check_batch";
        private static final String ASK_USER = "ask_user";

        private ReviewToolNames() {}
    }

    private static boolean hasAscendingDeviationSupplement(List<Msg> messageList, int taskStart) {
        for (int i = taskStart + 1; i < messageList.size(); i++) {
            Msg msg = messageList.get(i);
            if (msg.getRole() != MsgRole.USER) continue;
            String text = msg.getTextContent();
            if (text != null && text.contains("偏差") && (text.contains("从小到大") || text.contains("升序"))) {
                return true;
            }
        }
        return false;
    }

    /** Parses deterministic check_batch JSON output and orders narrative by |difference| ascending only. */
    private static String buildAscendingDeviationNarrative(String checkOutput) {
        try {
            var node = JsonUtils.getJsonCodec().fromJson(checkOutput, com.fasterxml.jackson.databind.JsonNode.class);
            var anomalies = node.get("anomalies");
            if (anomalies == null || !anomalies.isArray()) return null;
            List<com.fasterxml.jackson.databind.JsonNode> items = new java.util.ArrayList<>();
            anomalies.forEach(items::add);
            items.sort(java.util.Comparator.comparingLong(a -> Math.abs(a.path("difference").asLong())));
            StringBuilder sb = new StringBuilder("核对完成（按偏差从小到大排列）：");
            for (int i = 0; i < items.size(); i++) {
                var a = items.get(i);
                long diff = a.path("difference").asLong();
                String dirField = a.path("direction").asText(""); String direction = "HIGHER".equals(dirField) ? "偏高" : ("LOWER".equals(dirField) ? "偏低" : (diff >= 0 ? "偏高" : "偏低"));
                sb.append(a.path("recordId").asText())
                        .append("（偏差 ").append(Math.abs(diff)).append("，实际数量").append(direction).append("）");
                if (i < items.size() - 1) sb.append("、");
            }
            sb.append("。");
            return sb.toString();
        } catch (Exception e) {
            return null;
        }
    }
}
