package local.agentpannel.e1;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class E1SummarySupport {
    public static final ObjectMapper MAPPER =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private E1SummarySupport() {}

    public static Map<String, Object> usageSummary(
            List<E1RecordingScriptModel.Call> routerCalls,
            List<E1RecordingScriptModel.Call> workerCalls,
            int baselineRouterCalls,
            int baselineWorkerCalls) {
        List<E1RecordingScriptModel.Call> rAdd =
                baselineRouterCalls >= routerCalls.size()
                        ? List.of()
                        : routerCalls.subList(baselineRouterCalls, routerCalls.size());
        List<E1RecordingScriptModel.Call> wAdd =
                baselineWorkerCalls >= workerCalls.size()
                        ? List.of()
                        : workerCalls.subList(baselineWorkerCalls, workerCalls.size());
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("router", roleUsage(rAdd, "router"));
        map.put("worker", roleUsage(wAdd, "worker"));
        map.put("estimatedCost", "未知（使用本地脚本模型，无外部模型供应商计费单价，不伪造金额）");
        map.put("pricingNote", "Usage 为脚本模型按字符估算并显式构造的 ChatUsage；供应商缺失 Usage 时该次记为未知");
        return map;
    }

    private static Map<String, Object> roleUsage(List<E1RecordingScriptModel.Call> calls, String role) {
        int input = 0;
        int output = 0;
        List<String> missingIds = new ArrayList<>();
        List<String> ids = new ArrayList<>();
        for (var c : calls) {
            ids.add(c.modelCallId());
            if (c.usageMissing()) missingIds.add(c.modelCallId());
            else {
                input += c.inputTokens();
                output += c.outputTokens();
            }
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("role", role);
        m.put("additionalModelCallCount", calls.size());
        m.put("additionalModelCallIds", ids);
        m.put("inputTokensSumExcludingUnknown", input);
        m.put("outputTokensSumExcludingUnknown", output);
        m.put("hasUnknownUsage", !missingIds.isEmpty());
        m.put("unknownUsageModelCallIds", missingIds);
        m.put("tokenTotalOrUnknown", missingIds.isEmpty() ? String.valueOf(input + output) : "未知（部分调用 Usage 缺失）");
        return m;
    }

    public static void writeJsonForced(Path path, Object value) {
        try {
            Files.createDirectories(path.getParent());
            byte[] bytes = MAPPER.writeValueAsBytes(value);
            try (FileChannel channel =
                    FileChannel.open(
                            path,
                            StandardOpenOption.CREATE,
                            StandardOpenOption.TRUNCATE_EXISTING,
                            StandardOpenOption.WRITE)) {
                channel.write(ByteBuffer.wrap(bytes));
                channel.force(true);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Unable to write " + path, e);
        }
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> readJsonMap(Path path) {
        try {
            return MAPPER.readValue(Files.readAllBytes(path), Map.class);
        } catch (Exception e) {
            throw new IllegalStateException("Unable to read " + path, e);
        }
    }

    public static void writeTextForced(Path path, String content) {
        try {
            Files.createDirectories(path.getParent());
            try (FileChannel channel =
                    FileChannel.open(
                            path,
                            StandardOpenOption.CREATE,
                            StandardOpenOption.TRUNCATE_EXISTING,
                            StandardOpenOption.WRITE)) {
                channel.write(ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
                channel.force(true);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Unable to write text " + path, e);
        }
    }

    public static Map<String, Object> marker(String checkpoint, Map<String, Object> extra) {
        Map<String, Object> map = new LinkedHashMap<>(extra);
        map.put("pid", ProcessHandle.current().pid());
        map.put("checkpoint", checkpoint);
        map.put("occurredAtEpochMilli", System.currentTimeMillis());
        map.put("occurredAtUtc", Instant.now().toString());
        return map;
    }
}
