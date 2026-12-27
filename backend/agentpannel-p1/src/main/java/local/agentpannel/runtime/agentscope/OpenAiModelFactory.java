package local.agentpannel.runtime.agentscope;

import io.agentscope.core.model.Model;
import io.agentscope.extensions.model.openai.OpenAIChatModel;

public final class OpenAiModelFactory {
    private OpenAiModelFactory() {}

    public static Model create(ModelRuntimeConfig config) {
        return OpenAIChatModel.builder()
                .apiKey(config.requireApiKey())
                .baseUrl(config.requireBaseUrl())
                .modelName(config.requireModelId())
                .stream(true)
                .build();
    }
}
