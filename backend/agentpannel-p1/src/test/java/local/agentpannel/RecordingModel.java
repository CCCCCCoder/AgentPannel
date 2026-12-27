package local.agentpannel;

import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.runtime.agentscope.FixtureChatModel;
import local.agentpannel.runtime.agentscope.SchemaEvidence;
import reactor.core.publisher.Flux;

public final class RecordingModel implements Model {
    private final Model delegate;
    private final CopyOnWriteArrayList<Invocation> invocations = new CopyOnWriteArrayList<>();

    public RecordingModel(Model delegate) {
        this.delegate = delegate;
    }

    public static RecordingModel fixture() {
        return new RecordingModel(new FixtureChatModel());
    }

    public static RecordingModel fixture(boolean includeUsage) {
        return new RecordingModel(new FixtureChatModel(includeUsage));
    }

    public static RecordingModel thresholdRequired() {
        return new RecordingModel(FixtureChatModel.requiringThreshold());
    }

    @Override
    public String getModelName() {
        return delegate.getModelName();
    }

    @Override
    public boolean observesProviderAttempts() {
        return delegate.observesProviderAttempts();
    }

    @Override
    public Flux<ChatResponse> stream(
            List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
        List<Msg> messageList = messages == null ? List.of() : List.copyOf(messages);
        List<ToolSchema> toolList = tools == null ? List.of() : List.copyOf(tools);
        invocations.add(
                new Invocation(messageList, toolList, SchemaEvidence.from(toolList)));
        return delegate.stream(messages, tools, options);
    }

    public List<Invocation> invocations() {
        return List.copyOf(invocations);
    }

    public SchemaEvidence.Captured firstSchemas() {
        return invocations.isEmpty()
                ? SchemaEvidence.from(List.of())
                : invocations.get(0).schemas();
    }

    public record ToolResultObservation(
            String id, String name, ToolResultState state, String output, Map<String, Object> metadata) {}

    public record ToolUseObservation(String id, String name, Map<String, Object> input) {}

    public static final class Invocation {
        private final List<Msg> messages;
        private final List<ToolSchema> tools;
        private final SchemaEvidence.Captured schemas;

        private Invocation(
                List<Msg> messages, List<ToolSchema> tools, SchemaEvidence.Captured schemas) {
            this.messages = List.copyOf(messages);
            this.tools = List.copyOf(tools);
            this.schemas = schemas;
        }

        public List<Msg> messages() {
            return messages;
        }

        public List<ToolSchema> tools() {
            return tools;
        }

        public SchemaEvidence.Captured schemas() {
            return schemas;
        }

        public List<ToolUseObservation> toolUses() {
            return messages.stream()
                    .flatMap(message -> message.getContentBlocks(ToolUseBlock.class).stream())
                    .map(
                            call ->
                                    new ToolUseObservation(
                                            call.getId(), call.getName(), call.getInput()))
                    .toList();
        }

        public List<ToolResultObservation> toolResults() {
            return messages.stream()
                    .flatMap(message -> message.getContentBlocks(ToolResultBlock.class).stream())
                    .map(
                            result ->
                                    new ToolResultObservation(
                                            result.getId(),
                                            result.getName(),
                                            result.getState(),
                                            result.getOutput().stream()
                                                    .filter(TextBlock.class::isInstance)
                                                    .map(TextBlock.class::cast)
                                                    .map(TextBlock::getText)
                                                    .collect(Collectors.joining()),
                                            result.getMetadata()))
                    .toList();
        }

        public List<ReviewDeliveryValidator.ToolEvidence> toolEvidence() {
            return toolResults().stream()
                    .map(
                            result -> {
                                ReviewDeliveryValidator.ToolState state =
                                        result.state() == ToolResultState.SUCCESS
                                                ? ReviewDeliveryValidator.ToolState.SUCCESS
                                                : result.state() == ToolResultState.ERROR
                                                        ? ReviewDeliveryValidator.ToolState.ERROR
                                                        : ReviewDeliveryValidator.ToolState
                                                                .NON_TERMINAL;
                                return new ReviewDeliveryValidator.ToolEvidence(
                                        result.id(),
                                        result.name(),
                                        state,
                                        result.output(),
                                        ReviewDeliveryValidator.inputRevisionFromContent(
                                                result.output()));
                            })
                    .toList();
        }

        public Map<String, Object> summary() {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("toolNames", schemas.names());
            value.put("schemaSha256", schemas.sha256());
            value.put("toolUses", toolUses());
            value.put("toolResults", toolResults());
            return value;
        }
    }
}
