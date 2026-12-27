package local.agentpannel;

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
import reactor.core.publisher.Flux;

public final class TestModels {
    private TestModels() {}

    public static EarlyFinishModel earlyFinish() {
        return new EarlyFinishModel();
    }

    public static TamperingModel tampering(TamperKind kind) {
        return new TamperingModel(kind);
    }

    public static TodoLifecycleModel todoLifecycle(boolean completeAtEnd) {
        return new TodoLifecycleModel(completeAtEnd);
    }

    public enum TamperKind {
        BATCH_ID,
        EXTRA_DATA_VERSION,
        EXTRA_THRESHOLD
    }

    public static final class EarlyFinishModel implements Model {
        @Override
        public String getModelName() {
            return "test-early-finish";
        }

        @Override
        public Flux<ChatResponse> stream(
                List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            return Flux.just(text("已经完成核对，零异常。"));
        }
    }

    public static final class TamperingModel implements Model {
        private final TamperKind kind;

        private TamperingModel(TamperKind kind) {
            this.kind = kind;
        }

        @Override
        public String getModelName() {
            return "test-tampering-" + kind.name().toLowerCase();
        }

        @Override
        public Flux<ChatResponse> stream(
                List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            boolean hasResult =
                    messages.stream()
                            .flatMap(
                                    message ->
                                            message.getContentBlocks(ToolResultBlock.class).stream())
                            .findAny()
                            .isPresent();
            if (hasResult) {
                return Flux.just(text("无法交付：工具拒绝了模型覆盖参数。"));
            }
            ToolUseBlock call =
                    switch (kind) {
                        case BATCH_ID -> call("lookup_batch", Map.of("batchId", "B99"));
                        case EXTRA_DATA_VERSION ->
                                call(
                                        "lookup_batch",
                                        Map.of("batchId", "B01", "dataVersion", "v1"));
                        case EXTRA_THRESHOLD -> call("check_batch", Map.of("threshold", 4));
                    };
            return Flux.just(
                    ChatResponse.builder()
                            .id(UUID.randomUUID().toString())
                            .finishReason("tool_calls")
                            .content(List.of(call))
                            .build());
        }
    }

    public static final class TodoLifecycleModel implements Model {
        private final boolean completeAtEnd;

        private TodoLifecycleModel(boolean completeAtEnd) {
            this.completeAtEnd = completeAtEnd;
        }

        @Override
        public String getModelName() {
            return completeAtEnd ? "test-todo-completed" : "test-todo-incomplete";
        }

        @Override
        public Flux<ChatResponse> stream(
                List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            List<ToolResultBlock> results =
                    messages.stream()
                            .flatMap(
                                    message ->
                                            message.getContentBlocks(ToolResultBlock.class).stream())
                            .toList();
            long todoResults =
                    results.stream().filter(result -> result.getName().equals("todo_write")).count();
            if (todoResults == 0) {
                return Flux.just(
                        toolResponse(
                                "todo_write",
                                Map.of(
                                        "todos",
                                        List.of(
                                                Map.of(
                                                        "content",
                                                        "查询冻结批次",
                                                        "status",
                                                        "in_progress"),
                                                Map.of(
                                                        "content",
                                                        "执行确定性核对",
                                                        "status",
                                                        "pending")))));
            }
            if (results.stream().noneMatch(result -> result.getName().equals("lookup_batch"))) {
                return Flux.just(toolResponse("lookup_batch", Map.of("batchId", "B01")));
            }
            if (results.stream().noneMatch(result -> result.getName().equals("check_batch"))) {
                return Flux.just(toolResponse("check_batch", Map.of()));
            }
            if (completeAtEnd && todoResults < 2) {
                return Flux.just(
                        toolResponse(
                                "todo_write",
                                Map.of(
                                        "todos",
                                        List.of(
                                                Map.of(
                                                        "content",
                                                        "查询冻结批次",
                                                        "status",
                                                        "completed"),
                                                Map.of(
                                                        "content",
                                                        "执行确定性核对",
                                                        "status",
                                                        "completed")))));
            }
            return Flux.just(text("核对完成"));
        }

        private static ChatResponse toolResponse(
                String name, Map<String, Object> input) {
            return ChatResponse.builder()
                    .id(UUID.randomUUID().toString())
                    .finishReason("tool_calls")
                    .content(List.of(call(name, input)))
                    .build();
        }
    }

    public static ToolUseBlock call(String name, Map<String, Object> input) {
        return ToolUseBlock.builder()
                .id(UUID.randomUUID().toString())
                .name(name)
                .input(input)
                .content(JsonUtils.getJsonCodec().toJson(input))
                .build();
    }

    public static ChatResponse text(String value) {
        return ChatResponse.builder()
                .id(UUID.randomUUID().toString())
                .content(List.of(TextBlock.builder().text(value).build()))
                .finishReason("stop")
                .build();
    }
}
