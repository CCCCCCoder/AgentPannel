package local.agentpannel.e1;

import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.ChatUsage;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import reactor.core.publisher.Flux;

/**
 * Deterministic test-only model for the E1 Router / read-only Worker experiment. Records every
 * stream(...) call with a unique modelCallId, role, timestamp, background-notice markers and
 * deterministic ChatUsage (or explicit missing-usage marker for the supplier-missing check).
 */
public final class E1RecordingScriptModel implements Model {
    public record Call(
            String modelCallId,
            String role,
            long startedAtEpochMilli,
            String startedAtUtc,
            int turnCallIndex,
            boolean containsBackgroundNotice,
            List<String> backgroundMessageIds,
            String lastUserText,
            boolean toolResultPresent,
            String toolResultName,
            String emittedAction,
            int inputTokens,
            int outputTokens,
            boolean usageMissing) {
        public Map<String, Object> toMap() {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("modelCallId", modelCallId);
            map.put("role", role);
            map.put("startedAtEpochMilli", startedAtEpochMilli);
            map.put("startedAtUtc", startedAtUtc);
            map.put("turnCallIndex", turnCallIndex);
            map.put("containsBackgroundNotice", containsBackgroundNotice);
            map.put("backgroundMessageIds", backgroundMessageIds);
            map.put("lastUserText", lastUserText);
            map.put("toolResultPresent", toolResultPresent);
            map.put("toolResultName", toolResultName);
            map.put("emittedAction", emittedAction);
            map.put("inputTokens", usageMissing ? null : inputTokens);
            map.put("outputTokens", usageMissing ? null : outputTokens);
            map.put("usageMissing", usageMissing);
            return map;
        }
    }

    private final String role;
    private final String modelName;
    private final Function<List<Msg>, ChatResponse> planner;
    private final boolean omitUsageOnFirstCall;
    private final List<Call> calls = new CopyOnWriteArrayList<>();
    private volatile Path persistPath;

    public void persistTo(Path path) {
        this.persistPath = path;
        flushToDisk();
    }

    private void flushToDisk() {
        Path target = persistPath;
        if (target == null) return;
        try {
            Files.createDirectories(target.getParent());
            com.fasterxml.jackson.databind.ObjectMapper mapper =
                    new com.fasterxml.jackson.databind.ObjectMapper();
            List<Map<String, Object>> rows = new ArrayList<>();
            for (Call c : calls) rows.add(c.toMap());
            byte[] bytes = mapper.writerWithDefaultPrettyPrinter().writeValueAsBytes(rows);
            try (var channel =
                    java.nio.channels.FileChannel.open(
                            target,
                            StandardOpenOption.CREATE,
                            StandardOpenOption.TRUNCATE_EXISTING,
                            StandardOpenOption.WRITE)) {
                channel.write(java.nio.ByteBuffer.wrap(bytes));
                channel.force(true);
            }
        } catch (Exception ignored) {
            // best effort diagnostic persistence
        }
    }

    public E1RecordingScriptModel(
            String role, String modelName, Function<List<Msg>, ChatResponse> planner) {
        this(role, modelName, planner, false);
    }

    public E1RecordingScriptModel(
            String role,
            String modelName,
            Function<List<Msg>, ChatResponse> planner,
            boolean omitUsageOnFirstCall) {
        this.role = role;
        this.modelName = modelName;
        this.planner = planner;
        this.omitUsageOnFirstCall = omitUsageOnFirstCall;
    }

    public String role() {
        return role;
    }

    public List<Call> calls() {
        return List.copyOf(calls);
    }

    public List<Call> callsAfter(int indexExclusive) {
        List<Call> snapshot = calls();
        return indexExclusive >= snapshot.size()
                ? List.of()
                : snapshot.subList(indexExclusive, snapshot.size());
    }

    public int backgroundNoticeModelCalls() {
        return (int) calls.stream().filter(Call::containsBackgroundNotice).count();
    }

    @Override
    public String getModelName() {
        return modelName;
    }

    @Override
    public Flux<ChatResponse> stream(
            List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
        List<Msg> input = messages == null ? List.of() : List.copyOf(messages);
        String modelCallId = role + "-mc-" + UUID.randomUUID().toString().substring(0, 12);
        List<String> backgroundIds = new ArrayList<>();
        String lastUser = "";
        for (Msg message : input) {
            if ((message.getMetadata() != null
                            && message.getMetadata().containsKey("backgroundCompletion"))
                    || (message.getId() != null && message.getId().startsWith("background:"))) {
                backgroundIds.add(message.getId());
            }
            if (message.getRole() != null && message.getRole().name().equals("USER")) {
                String text = message.getTextContent();
                if (text != null && !text.isBlank()) lastUser = text;
            }
        }
        final String lastUserFinal = lastUser;
        List<ToolResultBlock> results =
                input.stream()
                        .flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream())
                        .toList();
        ToolResultBlock lastResult = results.isEmpty() ? null : results.get(results.size() - 1);
        ChatResponse planned = planner.apply(input);
        String action = describeAction(planned);
        boolean missing = omitUsageOnFirstCall && calls.isEmpty();
        int inputTokens = Math.max(8, estimateTokens(input));
        int outputTokens = Math.max(4, planned.getContent().size() * 12);
        ChatUsage usage = missing ? null : new ChatUsage(inputTokens, outputTokens, 0.01);
        Call call =
                new Call(
                        modelCallId,
                        role,
                        System.currentTimeMillis(),
                        Instant.now().toString(),
                        (int) calls.stream().filter(c -> c.lastUserText().equals(lastUserFinal)).count(),
                        !backgroundIds.isEmpty(),
                        List.copyOf(backgroundIds),
                        abbreviate(lastUser, 300),
                        !results.isEmpty(),
                        lastResult == null ? null : lastResult.getName(),
                        action,
                        inputTokens,
                        outputTokens,
                        missing);
        calls.add(call);
        flushToDisk();
        ChatResponse response =
                ChatResponse.builder()
                        .id(modelCallId)
                        .content(planned.getContent())
                        .finishReason(planned.getFinishReason())
                        .usage(usage)
                        .build();
        return Flux.just(response);
    }

    private static int estimateTokens(List<Msg> input) {
        int chars = 0;
        for (Msg m : input) {
            String text = m.getTextContent();
            if (text != null) chars += text.length();
        }
        return chars / 4 + 16;
    }

    private static String abbreviate(String text, int max) {
        if (text == null) return "";
        return text.length() <= max ? text : text.substring(0, max);
    }

    private static String describeAction(ChatResponse response) {
        List<ToolUseBlock> uses =
                response.getContent().stream()
                        .filter(ToolUseBlock.class::isInstance)
                        .map(ToolUseBlock.class::cast)
                        .toList();
        if (!uses.isEmpty()) return "tool:" + uses.get(0).getName();
        String text = response.getContent().stream()
                .filter(TextBlock.class::isInstance)
                .map(TextBlock.class::cast)
                .map(TextBlock::getText)
                .reduce("", (a, b) -> a + b);
        return "text:" + abbreviate(text, 80);
    }

    public static ChatResponse toolCall(String id, String name, Map<String, Object> args) {
        return ChatResponse.builder()
                .id(id)
                .finishReason("tool_calls")
                .content(List.of(ToolUseBlock.builder().id(id).name(name).input(args).build()))
                .build();
    }

    public static ChatResponse text(String value) {
        return ChatResponse.builder()
                .id("txt-" + UUID.randomUUID().toString().substring(0, 8))
                .finishReason("stop")
                .content(List.of(TextBlock.builder().text(value).build()))
                .build();
    }
}
