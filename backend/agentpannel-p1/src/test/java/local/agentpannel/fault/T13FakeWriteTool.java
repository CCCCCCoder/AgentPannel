package local.agentpannel.fault;

import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.TransactionalSessionBackend;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/** Test-only AgentTool exposing T13FakeIrreversibleWriteService as external_commit_write. */
public final class T13FakeWriteTool implements AgentTool {
    public static final String TOOL_NAME = "external_commit_write";

    private final T13FakeIrreversibleWriteService service;
    private final Map<String, String> taskByTurnId = new ConcurrentHashMap<>();

    public T13FakeWriteTool(T13FakeIrreversibleWriteService service) {
        this.service = service;
    }

    public void bindTask(String taskId, String turnId) {
        taskByTurnId.put(turnId, taskId);
    }

    @Override
    public String getName() {
        return TOOL_NAME;
    }

    @Override
    public String getDescription() {
        return "T13 test-only irreversible external commit write (non-idempotent, non-queryable).";
    }

    @Override
    public Map<String, Object> getParameters() {
        return Map.of(
                "type", "object",
                "properties", Map.of(
                        "requestKey", Map.of("type", "string"),
                        "payload", Map.of("type", "string")),
                "required", List.of("requestKey"),
                "additionalProperties", false);
    }

    @Override
    public boolean isReadOnly() {
        return false;
    }

    @Override
    public boolean isEvictable() {
        return false;
    }

    @Override
    public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
        return Mono.fromCallable(() -> {
            RuntimeContext rc = param.getRuntimeContext();
            String turnId = rc != null ? rc.getTurnId() : "unknown-turn";
            String runId = rc != null ? rc.getRunId() : "unknown-run";
            String taskId = taskByTurnId.getOrDefault(turnId, "unknown-task");
            String toolCallId = param.getToolUseBlock() != null
                    ? param.getToolUseBlock().getId()
                    : "call-missing-" + System.nanoTime();
            String threadId = rc != null && rc.getThreadId() != null ? rc.getThreadId() : "main";
            SessionKey sessionKey = new SessionKey(
                    rc != null && rc.getUserId() != null ? rc.getUserId() : "unknown-ns",
                    rc != null && rc.getSessionId() != null ? rc.getSessionId() : "unknown-session");
            String executionId = TransactionalSessionBackend.executionId(
                    new ThreadKey(sessionKey, threadId), turnId, toolCallId);
            Object keyObj = param.getInput().get("requestKey");
            String requestKey = keyObj != null ? String.valueOf(keyObj) : "default-key";
            Object payloadObj = param.getInput().get("payload");
            String payload = payloadObj != null ? String.valueOf(payloadObj) : requestKey;

            T13FakeIrreversibleWriteService.WriteOutcome outcome =
                    service.commitAndFailResponse(taskId, turnId, runId, toolCallId, executionId, payload);
            return ToolResultBlock.text("T13_WRITE_RETURNED recordId=" + outcome.sidecarRecordId());
        }).subscribeOn(Schedulers.boundedElastic());
    }
}
