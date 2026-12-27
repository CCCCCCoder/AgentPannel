package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.RunView;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchScope;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class DurableToolFailureBoundaryTest {
    private static final String PROBE = "probe_readonly";

    @Test
    void ordinaryReadonlyToolErrorIsAControlledToolResultAndNotAnAskInteraction() {
        ProbeRun result =
                runProbe("ordinary-tool-error", ProbeBehavior.RETURN_ERROR, false);
        assertEquals(TurnStatus.SUCCEEDED, result.terminal().status());
        assertTrue(result.pending().isEmpty());
        RecordingModel.ToolResultObservation toolResult = result.toolResult();
        assertEquals(ToolResultState.ERROR, toolResult.state());
        assertTrue(toolResult.output().contains("explicit business ERROR"));
        EvidenceSupport.writeJson("m1-b/tool-abnormal/01-explicit-error.json", result.evidence());
    }

    @Test
    void uncaughtRuntimeExceptionFromOrdinaryReadonlyToolIsObservedWithoutBecomingAskUser() {
        ProbeRun result =
                runProbe("ordinary-tool-throw", ProbeBehavior.THROW, false);
        assertTrue(result.pending().isEmpty());
        assertFalse(result.terminal().status() == TurnStatus.WAITING);
        assertTrue(
                result.terminal().status() == TurnStatus.FAILED
                        || result.terminal().status() == TurnStatus.SUCCEEDED);
        if (result.terminal().status() == TurnStatus.SUCCEEDED) {
            assertNotNull(result.toolResult());
            assertEquals(ToolResultState.ERROR, result.toolResult().state());
        } else {
            assertNotNull(result.terminal().error());
            assertFalse(result.terminal().error().contains("ask_user"));
        }
        EvidenceSupport.writeJson("m1-b/tool-abnormal/02-runtime-exception.json", result.evidence());
    }

    @Test
    void blockedOrdinaryReadonlyToolIsDistinctFromSchemaOnlyAskUser() {
        ProbeRun blocked =
                runProbe("ordinary-tool-hang", ProbeBehavior.HANG, true);
        AskRun ask = runAskReference("schema-ask-reference");

        assertEquals("external_execution", ask.pending().kind());
        assertFalse(ask.pending().automatic());
        assertEquals("ask_user", ask.pending().call().path("name").asText());
        assertEquals(TurnStatus.WAITING, ask.status().status());
        assertNotNull(ask.status().waiting());
        assertFalse(ask.status().waiting().key().isBlank());
        assertEquals("pending", ask.pending().status());
        assertEquals("main", ask.pending().threadId());

        assertEquals(TurnStatus.RUNNING, blocked.beforeCancel().status());
        assertNull(blocked.beforeCancel().waiting());
        assertTrue(blocked.pending().isEmpty());
        assertEquals(TurnStatus.CANCELLING, blocked.terminal().status());
        assertNotNull(blocked.cancelReceipt());
        assertEquals("accepted", blocked.cancelReceipt().status());
        assertFalse(
                blocked.pending().stream()
                        .anyMatch(
                                interaction ->
                                        "ask_user"
                                                .equals(interaction.call().path("name").asText())));

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("blockedOrdinaryTool", blocked.evidence());
        evidence.put("schemaOnlyAskUser", ask.evidence());
        evidence.put(
                "comparison",
                Map.of(
                        "ordinaryToolObservedAsExternalExecutionAsk",
                        blocked.pending().stream()
                                .anyMatch(
                                        interaction ->
                                                "ask_user"
                                                        .equals(
                                                                interaction
                                                                        .call()
                                                                        .path("name")
                                                                        .asText())),
                        "askUserObservedAsExternalExecution",
                        true,
                        "blockedOrdinaryPendingCount", blocked.pending().size(),
                        "askUserPendingCount", ask.pendingCount()));
        EvidenceSupport.writeJson("m1-b/tool-abnormal/03-hang-vs-ask.json", evidence);
    }

    private ProbeRun runProbe(String label, ProbeBehavior behavior, boolean cancel) {
        Path backendDir =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/backend");
        Path workspace =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/agent-workspace");
        RecordingModel model = new RecordingModel(new ProbeModel());
        Toolkit toolkit = new Toolkit();
        toolkit.registerAgentTool(new ProbeTool(behavior));
        AgentScopeAdapter adapter =
                DurableTestSupport.toolkitHarnessAdapter(
                        model, toolkit, false, workspace, false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, adapter)) {
            var session =
                    runtime.createSession(
                            DurableTestSupport.newSessionKey(label), AgentDefinition.AGENT_ID);
            var turn = session.submit(label + "-submit", "执行只读工具边界实验。");
            runtime.start();
            if (!cancel) {
                var terminal =
                        turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
                List<Interaction> pending = turn.pendingInteractions();
                return new ProbeRun(
                        terminal,
                        terminal,
                        pending,
                        firstToolResult(model),
                        turn.listRuns(null, 20).items(),
                        turn.listEvents(null, 256).events().stream()
                                .map(event -> event.type())
                                .toList(),
                        null);
            }
            DurableTestSupport.sleep(1_200);
            var beforeCancel = turn.status();
            List<Interaction> pending = turn.pendingInteractions();
            var cancelReceipt = turn.cancel(label + "-cancel");
            DurableTestSupport.sleep(250);
            var afterCancel = turn.status();
            return new ProbeRun(
                    beforeCancel,
                    afterCancel,
                    pending,
                    firstToolResult(model),
                    turn.listRuns(null, 20).items(),
                    turn.listEvents(null, 256).events().stream()
                            .map(event -> event.type())
                            .toList(),
                    cancelReceipt);
        }
    }

    private AskRun runAskReference(String label) {
        Path backendDir =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/backend");
        Path workspace =
                EvidenceSupport.resetDirectory("m1-b-workspaces/" + label + "/agent-workspace");
        BatchScope scope =
                new BatchScope(BatchDataset.B01_ID, BatchDataset.B01_VERSION);
        AtomicReference<ReviewInput> trusted = new AtomicReference<>();
        RecordingModel model = RecordingModel.thresholdRequired();
        AgentScopeAdapter adapter =
                DurableTestSupport.scopedHarnessAdapter(
                        model,
                        () -> scope,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        workspace,
                        false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, adapter)) {
            var session =
                    runtime.createSession(
                            DurableTestSupport.newSessionKey(label), AgentDefinition.AGENT_ID);
            var turn = session.submit(label + "-submit", "核对 B01，生成异常清单");
            runtime.start();
            DurableTestSupport.awaitPending(session, turn);
            DurableTestSupport.await(
                    () -> turn.status().status() == TurnStatus.WAITING,
                    "schema-only ask turn to reach WAITING");
            var status = turn.status();
            List<Interaction> pending = turn.pendingInteractions();
            turn.cancel(label + "-cancel");
            turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
            return new AskRun(status, pending);
        }
    }

    private static RecordingModel.ToolResultObservation firstToolResult(RecordingModel model) {
        return model.invocations().stream()
                .flatMap(invocation -> invocation.toolResults().stream())
                .findFirst()
                .orElse(null);
    }

    private enum ProbeBehavior {
        RETURN_ERROR,
        THROW,
        HANG
    }

    private static final class ProbeTool implements AgentTool {
        private final ProbeBehavior behavior;

        private ProbeTool(ProbeBehavior behavior) {
            this.behavior = behavior;
        }

        @Override
        public String getName() {
            return PROBE;
        }

        @Override
        public String getDescription() {
            return "Abnormal readonly probe used only by the durable boundary experiment.";
        }

        @Override
        public Map<String, Object> getParameters() {
            return Map.of(
                    "type", "object",
                    "properties", Map.of(),
                    "required", List.of(),
                    "additionalProperties", false);
        }

        @Override
        public boolean isReadOnly() {
            return true;
        }

        @Override
        public boolean isEvictable() {
            return false;
        }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            return switch (behavior) {
                case RETURN_ERROR ->
                        Mono.just(
                                ToolResultBlock.builder()
                                        .name(PROBE)
                                        .output(
                                                TextBlock.builder()
                                                        .text("explicit business ERROR")
                                                        .build())
                                        .state(ToolResultState.ERROR)
                                        .build());
                case THROW ->
                        Mono.fromCallable(
                                () -> {
                                    throw new IllegalStateException("uncaught probe exception");
                                });
                case HANG -> Mono.never();
            };
        }
    }

    private static final class ProbeModel implements Model {
        @Override
        public String getModelName() {
            return "test-probe-model";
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
                return Flux.just(TestModels.text("边界实验完成"));
            }
            return Flux.just(
                    ChatResponse.builder()
                            .id(java.util.UUID.randomUUID().toString())
                            .finishReason("tool_calls")
                            .content(List.of(TestModels.call(PROBE, Map.of())))
                            .build());
        }
    }

    private record ProbeRun(
            io.agentscope.durable.DurableTypes.TurnView beforeCancel,
            io.agentscope.durable.DurableTypes.TurnView terminal,
            List<Interaction> pending,
            RecordingModel.ToolResultObservation toolResult,
            List<RunView> runs,
            List<String> eventTypes,
            io.agentscope.durable.DurableTypes.CommandReceipt cancelReceipt) {
        private Map<String, Object> evidence() {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("beforeCancel", beforeCancel);
            value.put("turnStatus", terminal.status());
            value.put("waiting", terminal.waiting());
            value.put("pendingInteractions", pending);
            value.put("toolResult", toolResult);
            value.put("runs", runs);
            value.put("events", eventTypes);
            value.put("cancelReceipt", cancelReceipt);
            return value;
        }
    }

    private record AskRun(
            io.agentscope.durable.DurableTypes.TurnView status,
            List<Interaction> pendingInteractions) {
        private Interaction pending() {
            return pendingInteractions.get(0);
        }

        private int pendingCount() {
            return pendingInteractions.size();
        }

        private Map<String, Object> evidence() {
            return Map.of(
                    "turnStatus", status.status(),
                    "waiting", status.waiting(),
                    "pendingInteractions", pendingInteractions);
        }
    }
}
