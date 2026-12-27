package local.agentpannel.fault;

import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.core.util.JsonUtils;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Flux;

/** Deterministic script model for T13: first call triggers write, optional second call probes retry. */
public final class T13ScriptModel implements Model {
    private final boolean attemptSecondWriteAfterError;
    private final AtomicInteger modelInvocations = new AtomicInteger();

    public T13ScriptModel(boolean attemptSecondWriteAfterError) {
        this.attemptSecondWriteAfterError = attemptSecondWriteAfterError;
    }

    public int modelInvocations() {
        return modelInvocations.get();
    }

    @Override
    public String getModelName() {
        return "t13-script-model";
    }

    @Override
    public boolean observesProviderAttempts() {
        return false;
    }

    @Override
    public Flux<ChatResponse> stream(List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
        int callIndex = modelInvocations.incrementAndGet();
        List<ToolResultBlock> results = messages.stream()
                .flatMap(m -> m.getContentBlocks(ToolResultBlock.class).stream())
                .toList();
        long writeResults = results.stream()
                .filter(r -> T13FakeWriteTool.TOOL_NAME.equals(r.getName()))
                .count();

        if (writeResults == 0) {
            return Flux.just(toolCall("t13-write-key-1", "t13-payload"));
        }
        if (writeResults < 2 && attemptSecondWriteAfterError) {
            // Simulate model trying a second write after receiving an ERROR tool result.
            return Flux.just(toolCall("t13-write-key-1", "t13-payload-retry-attempt"));
        }
        return Flux.just(ChatResponse.builder()
                .id(UUID.randomUUID().toString())
                .finishReason("stop")
                .content(List.of(TextBlock.builder()
                        .text("脚本模型收到工具响应结束标记 (invocation=" + callIndex + ")")
                        .build()))
                .build());
    }

    private static ChatResponse toolCall(String key, String payload) {
        Map<String, Object> input = Map.of("requestKey", key, "payload", payload);
        ToolUseBlock block = ToolUseBlock.builder()
                .id("call-" + UUID.randomUUID())
                .name(T13FakeWriteTool.TOOL_NAME)
                .input(input)
                .content(JsonUtils.getJsonCodec().toJson(input))
                .build();
        return ChatResponse.builder()
                .id(UUID.randomUUID().toString())
                .finishReason("tool_calls")
                .content(List.of(block))
                .build();
    }
}
