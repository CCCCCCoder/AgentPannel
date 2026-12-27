package local.agentpannel;

import io.agentscope.core.model.Model;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.FixtureChatModel;
import local.agentpannel.runtime.agentscope.ModelRuntimeConfig;
import local.agentpannel.runtime.agentscope.OpenAiModelFactory;

public final class M1Demo {
    private M1Demo() {}

    public static void main(String[] args) {
        ModelRuntimeConfig config = ModelRuntimeConfig.fromEnvironment();
        try {
            Model model;
            if (config.mode() == ModelRuntimeConfig.Mode.FIXTURE) {
                model = new FixtureChatModel();
            } else {
                model = OpenAiModelFactory.create(config);
            }
            ReviewInput input =
                    ReviewInput.explicit(BatchDataset.B01_ID, BatchDataset.B01_VERSION, 2);
            ReviewTools tools = ReviewTools.forInput(input, BatchDataset.b01V1());
            try (var agent =
                    AgentDefinition.standalone(
                            model, tools, config.dataDir().resolve("workspace"))) {
                var result = agent.call("核对 B01，显式阈值 2。").block();
                String output = result == null ? "无输出" : result.getTextContent();
                System.out.println(config.redact(output));
            }
        } catch (RuntimeException error) {
            String message =
                    error.getMessage() == null ? error.getClass().getName() : error.getMessage();
            System.err.println("真实外部模型待测：" + config.redact(message));
        }
    }
}
