package local.agentpannel.runtime.agentscope;

import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.core.state.InMemoryAgentStateStore;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.harness.agent.HarnessAgent;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.review.ReviewTools;

public final class AgentDefinition {
    public static final String AGENT_ID = "agentpannel-review";
    public static final String AGENT_NAME = "AgentPannel Review";
    public static final String DEFINITION_VERSION = "m2-1-review-v1";
    public static final String SYSTEM_PROMPT =
            """
            你是 AgentPannel 的只读核对助手。必须先用 lookup_batch 查询冻结批次，再用 check_batch
            执行核对；不得自行计算或编造异常、阈值、差值和证据引用。批次或数据不可用时明确说明无法交付，
            绝不能把失败或缺失数据解释为零异常。阈值缺失时只调用 ask_user 询问 threshold，不提供答案。
            模型无权替换 batchId、dataVersion 或 threshold；工具拒绝时如实报告。
            """;

    private AgentDefinition() {}

    public static HarnessAgent standalone(
            Model model, ReviewTools tools, Path workspace) {
        return hardenedBuilder(model, toolkit(tools, false), workspace)
                .journalEnabled(false)
                .stateStore(new InMemoryAgentStateStore())
                .build();
    }

    public static HarnessAgent.Builder durableBuilder(
            Model model,
            ReviewTools tools,
            boolean includeAskUser,
            boolean enableTaskList,
            Path workspace) {
        return durableBuilder(
                model,
                toolkit(tools, includeAskUser),
                enableTaskList,
                workspace);
    }

    public static HarnessAgent.Builder durableBuilder(
            Model model,
            Toolkit toolkit,
            boolean enableTaskList,
            Path workspace) {
        HarnessAgent.Builder builder =
                hardenedBuilder(model, toolkit, workspace);
        if (enableTaskList) {
            builder.enableTaskList();
        }
        return builder;
    }

    public static Toolkit toolkit(ReviewTools tools, boolean includeAskUser) {
        return toolkit(tools, includeAskUser, List.of());
    }

    public static Toolkit toolkit(ReviewTools tools, boolean includeAskUser,
            List<io.agentscope.core.tool.ToolCallInterceptor> interceptors) {
        io.agentscope.core.tool.ToolkitConfig config = io.agentscope.core.tool.ToolkitConfig.builder()
                .interceptors(interceptors != null ? interceptors : List.of())
                .build();
        Toolkit toolkit = new Toolkit(config);
        for (var tool : tools.tools()) {
            toolkit.registerAgentTool(tool);
        }
        if (includeAskUser) {
            toolkit.registerSchema(
                    ToolSchema.builder()
                            .name("ask_user")
                            .description(
                                    "请求确认缺失的核对阈值；用户答案由平台交互边界提供。")
                            .parameters(askUserParameters())
                            .strict(true)
                            .build());
        }
        return toolkit;
    }

    public static Map<String, Object> askUserParameters() {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put(
                "field",
                Map.of(
                        "type", "string",
                        "const", "threshold",
                        "description", "只表达需要确认的字段，不包含答案"));
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "object");
        schema.put("properties", properties);
        schema.put("required", List.of("field"));
        schema.put("additionalProperties", false);
        return schema;
    }

    private static HarnessAgent.Builder hardenedBuilder(
            Model model, Toolkit toolkit, Path workspace) {
        return HarnessAgent.builder()
                .name(AGENT_NAME)
                .agentId(AGENT_ID)
                .model(model)
                .sysPrompt(SYSTEM_PROMPT)
                .workspace(workspace.toAbsolutePath().normalize())
                .toolkit(toolkit)
                .maxIters(8)
                .executionHostHandlesAsyncWork()
                .disableShellTool()
                .disableFilesystemTools()
                .disableWebTools()
                .disableSubagents()
                .disableDynamicSubagents()
                .disableDynamicSkills()
                .disableDefaultWorkspaceSkills()
                .disableMemoryTools()
                .disableMemoryHooks()
                .disableToolsConfig()
                .disableWorkspaceContext()
                .disableAtPathExpansion()
                .disableCompaction()
                .disableToolResultEviction()
                .disableRepeatedFailureGuard()
                .enableMetaTool(false);
    }
}
