package local.agentpannel.runtime.agentscope;

import io.agentscope.core.message.Msg;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import java.util.List;
import reactor.core.publisher.Flux;

/** Controlled fixture model: asks threshold only when tool surface exposes ask_user. */
public final class TaskSurfaceModel implements Model {
    private final FixtureChatModel explicitModel = new FixtureChatModel(true);
    private final FixtureChatModel askModel = FixtureChatModel.requiringThreshold(true);

    @Override
    public String getModelName() {
        return "agentpannel-fixture-surface-v1";
    }

    @Override
    public boolean observesProviderAttempts() {
        return true;
    }

    @Override
    public Flux<ChatResponse> stream(
            List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
        boolean hasAskTool = tools != null && tools.stream().anyMatch(t -> "ask_user".equals(t.getName()));
        return (hasAskTool ? askModel : explicitModel).stream(messages, tools, options);
    }
}