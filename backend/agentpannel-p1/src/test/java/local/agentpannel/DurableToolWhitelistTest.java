package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchScope;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.SchemaEvidence;
import org.junit.jupiter.api.Test;

class DurableToolWhitelistTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Set<String> ALWAYS_FORBIDDEN =
            Set.of(
                    "read_file",
                    "write_file",
                    "edit_file",
                    "grep_files",
                    "glob_files",
                    "list_files",
                    "execute",
                    "web_fetch",
                    "web_search",
                    "agent_spawn",
                    "agent_send",
                    "agent_release",
                    "agent_list",
                    "task_output",
                    "task_cancel",
                    "task_list",
                    "wait_async_results",
                    "thread_search",
                    "thread_history",
                    "thread_list",
                    "memory_search",
                    "memory_get");

    @Test
    void scenarioAExplicitThresholdSeesOnlyReviewToolsOnEveryInvocation() {
        RecordingModel model = RecordingModel.fixture();
        Captured scenario =
                runExplicit(
                        "whitelist-a-explicit",
                        model,
                        false,
                        BatchDataset.b01V1(),
                        EvidenceSupport.resetDirectory("workspaces/whitelist-a-explicit"));
        Set<String> expected = Set.of("lookup_batch", "check_batch");
        assertEveryInvocationSchemas(model, expected);
        assertNoForbidden(model.firstSchemas().names());

        Map<String, Object> evidence = schemaEvidence(model);
        evidence.put("businessDeliverable", true);
        EvidenceSupport.writeJson("m1-b/tool-schemas/scenario-a.json", evidence);
        assertArchivedSchemaDigest(
                EvidenceSupport.evidenceRoot().resolve("m1-b/tool-schemas/scenario-a.json"));
        assertEquals(expected, Set.copyOf(scenario.model().firstSchemas().names()));
    }

    @Test
    void scenarioBAskAnswerResumeKeepsOnlyQuestioningToolsOnEveryInvocation() {
        String label = "whitelist-b-question";
        Path backendDir =
                EvidenceSupport.resetDirectory("runtime-workspaces/" + label);
        Path workspace =
                EvidenceSupport.resetDirectory("workspaces/" + label);
        BatchScope scope =
                new BatchScope(BatchDataset.B01_ID, BatchDataset.B01_VERSION);
        AtomicReference<ReviewInput> trusted = new AtomicReference<>();
        SessionKey key = DurableTestSupport.newSessionKey(label);
        RecordingModel firstModel = RecordingModel.thresholdRequired();
        AgentScopeAdapter firstAdapter =
                DurableTestSupport.scopedHarnessAdapter(
                        firstModel,
                        () -> scope,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        workspace,
                        false);
        String turnId;
        String interactionId;
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, firstAdapter)) {
            var session = runtime.createSession(key, AgentDefinition.AGENT_ID);
            var turn = session.submit("whitelist-b-submit", "核对 B01，生成异常清单");
            runtime.start();
            DurableTestSupport.awaitPending(session, turn);
            turnId = turn.turnId();
            interactionId = turn.pendingInteractions().get(0).id();
            assertEquals("ask_user", turn.pendingInteractions().get(0).call().path("name").asText());
        }

        RecordingModel resumedModel = RecordingModel.thresholdRequired();
        AgentScopeAdapter resumedAdapter =
                DurableTestSupport.scopedHarnessAdapter(
                        resumedModel,
                        () -> scope,
                        trusted::get,
                        BatchDataset.b01V1(),
                        true,
                        false,
                        workspace,
                        false);
        try (var backend = LocalBackend.open(backendDir);
                var runtime = DurableTestSupport.runtime(backend, resumedAdapter)) {
            var session = runtime.getSession(key);
            var turn = session.getTurn(turnId);
            turn.respond(
                    "whitelist-b-respond",
                    interactionId,
                    DurableJson.value(Map.of("threshold", 2)));
            runtime.start();
            var terminal =
                    turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
            assertEquals(TurnStatus.SUCCEEDED, terminal.status());
            assertFalse(turn.listRuns(null, 20).items().isEmpty());
            assertTrue(
                    turn.listRuns(null, 20).items().stream()
                            .anyMatch(run -> run.previousRunId() != null));
        }

        Set<String> expected = Set.of("lookup_batch", "check_batch", "ask_user");
        assertEveryInvocationSchemas(firstModel, expected);
        assertEveryInvocationSchemas(resumedModel, expected);
        assertNoForbidden(firstModel.firstSchemas().names());
        var askSchema =
                firstModel.invocations().get(0).tools().stream()
                        .filter(schema -> schema.getName().equals("ask_user"))
                        .findFirst()
                        .orElseThrow();
        @SuppressWarnings("unchecked")
        Map<String, Object> parameters = askSchema.getParameters();
        assertEquals("object", parameters.get("type"));
        assertEquals(false, parameters.get("additionalProperties"));
        assertEquals(List.of("field"), parameters.get("required"));
        @SuppressWarnings("unchecked")
        Map<String, Object> properties =
                (Map<String, Object>) parameters.get("properties");
        assertEquals(Set.of("field"), properties.keySet());
        @SuppressWarnings("unchecked")
        Map<String, Object> field = (Map<String, Object>) properties.get("field");
        assertEquals("threshold", field.get("const"));
        assertFalse(properties.containsKey("threshold"));
        assertFalse(properties.containsKey("answer"));

        Map<String, Object> evidence = schemaEvidence(firstModel);
        evidence.put("resumedRunInvocations", invocationSchemas(resumedModel));
        evidence.put(
                "resumedAskToolResult",
                resumedModel.invocations().stream()
                        .flatMap(invocation -> invocation.toolResults().stream())
                        .filter(result -> result.name().equals("ask_user"))
                        .findFirst()
                        .map(
                                result ->
                                        Map.of(
                                                "state", result.state().name(),
                                                "output", result.output()))
                        .orElseThrow());
        EvidenceSupport.writeJson("m1-b/tool-schemas/scenario-b.json", evidence);
        assertArchivedSchemaDigest(
                EvidenceSupport.evidenceRoot().resolve("m1-b/tool-schemas/scenario-b.json"));
    }

    @Test
    void scenarioCRealTodoStatesDrivePlanSynchronization() {
        Set<String> expected =
                Set.of("lookup_batch", "check_batch", "ask_user", "todo_write");
        StateEvidence missing =
                runTodoScenario(
                        "whitelist-c-no-todo",
                        RecordingModel.fixture(),
                        expected);
        StateEvidence incomplete =
                runTodoScenario(
                        "whitelist-c-incomplete-todo",
                        new RecordingModel(TestModels.todoLifecycle(false)),
                        expected);
        StateEvidence completed =
                runTodoScenario(
                        "whitelist-c-completed-todo",
                        new RecordingModel(TestModels.todoLifecycle(true)),
                        expected);

        assertFalse(missing.assessment().planSynchronized());
        assertFalse(incomplete.assessment().planSynchronized());
        assertTrue(completed.assessment().planSynchronized());
        assertTrue(missing.assessment().businessDeliverable());
        assertTrue(incomplete.assessment().businessDeliverable());
        assertTrue(completed.assessment().businessDeliverable());
        assertFalse(missing.todoCalls());
        assertTrue(incomplete.todoCalls());
        assertTrue(completed.todoCalls());

        Map<String, Object> evidence = schemaEvidence(completed.model());
        evidence.put("businessDeliverable", completed.assessment().businessDeliverable());
        evidence.put("planSynchronized", completed.assessment().planSynchronized());
        evidence.put("todoWriteObserved", completed.todoCalls());
        Map<String, Object> states = new LinkedHashMap<>();
        states.put("missingTodo", missing.toMap());
        states.put("incompleteTodo", incomplete.toMap());
        states.put("completedTodo", completed.toMap());
        evidence.put("states", states);
        EvidenceSupport.writeJson("m1-b/tool-schemas/scenario-c.json", evidence);
        assertArchivedSchemaDigest(
                EvidenceSupport.evidenceRoot().resolve("m1-b/tool-schemas/scenario-c.json"));
    }

    @Test
    void workspaceToolsJsonCannotInjectOrFilterToolsWhenConfigIsDisabled() throws Exception {
        String toolsJson =
                """
                {
                  "deny": ["check_batch"],
                  "mcpServers": {
                    "injected-custom": {
                      "transport": "http",
                      "url": "http://127.0.0.1:9/mcp",
                      "enableTools": ["injected_echo"],
                      "required": false
                    }
                  }
                }
                """;
        Path workspace =
                EvidenceSupport.resetDirectory("workspaces/whitelist-tools-json");
        Files.writeString(workspace.resolve("tools.json"), toolsJson, StandardCharsets.UTF_8);
        RecordingModel model = RecordingModel.fixture();
        runExplicit(
                "whitelist-tools-json",
                model,
                false,
                BatchDataset.b01V1(),
                workspace);

        assertEquals(
                Set.of("lookup_batch", "check_batch"),
                Set.copyOf(model.firstSchemas().names()));
        assertEveryInvocationSchemas(model, Set.of("lookup_batch", "check_batch"));
        assertFalse(
                model.invocations().stream()
                        .flatMap(invocation -> invocation.schemas().names().stream())
                        .anyMatch(name -> name.equals("injected_echo")));
        EvidenceSupport.writeJson(
                "m1-b/tool-schemas/tools-json-isolation.json",
                Map.of(
                        "workspaceFile", workspace.resolve("tools.json").toString(),
                        "workspaceFileSha256", sha256(toolsJson),
                        "observedToolNames", model.firstSchemas().names(),
                        "configIgnored", true,
                        "injectedToolObserved", false));
    }

    private StateEvidence runTodoScenario(
            String label, RecordingModel model, Set<String> expected) {
        Captured scenario =
                runExplicit(
                        label,
                        model,
                        true,
                        BatchDataset.b01V1(),
                        EvidenceSupport.resetDirectory("workspaces/" + label));
        assertEveryInvocationSchemas(model, expected);
        assertNoForbidden(model.firstSchemas().names());
        List<ReviewDeliveryValidator.ToolEvidence> evidence = distinctEvidence(model);
        ReviewDeliveryValidator.DeliveryAssessment assessment =
                ReviewDeliveryValidator.assess(
                        scenario.input(),
                        BatchDataset.b01V1().lookup("B01", "v1"),
                        evidence);
        boolean todoCalls =
                model.invocations().stream()
                        .flatMap(invocation -> invocation.toolUses().stream())
                        .anyMatch(call -> call.name().equals("todo_write"));
        return new StateEvidence(model, assessment, todoCalls);
    }

    private Captured runExplicit(
            String label,
            RecordingModel model,
            boolean includeAskAndTodo,
            BatchDataset dataset,
            Path workspace) {
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        AgentScopeAdapter adapter =
                DurableTestSupport.harnessAdapter(
                        model,
                        () -> input,
                        dataset,
                        includeAskAndTodo,
                        includeAskAndTodo,
                        workspace,
                        false);
        try (var backend =
                        LocalBackend.open(
                                EvidenceSupport.resetDirectory(
                                        "runtime-workspaces/" + label));
                var runtime = DurableTestSupport.runtime(backend, adapter)) {
            var session = runtime.createSession(
                    DurableTestSupport.newSessionKey(label), AgentDefinition.AGENT_ID);
            var turn =
                    session.submit(
                            label + "-request",
                            "核对 B01，显式阈值 2，生成异常清单");
            runtime.start();
            turn.await(DurableTestSupport.TIMEOUT).toCompletableFuture().join();
        }
        return new Captured(model, input);
    }

    private static Map<String, Object> schemaEvidence(RecordingModel model) {
        SchemaEvidence.Captured captured = model.firstSchemas();
        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("toolNames", captured.names());
        evidence.put("schemaSha256", captured.sha256());
        evidence.put("schemas", captured.schemas());
        evidence.put("everyInvocationSchemas", invocationSchemas(model));
        return evidence;
    }

    private static List<Map<String, Object>> invocationSchemas(RecordingModel model) {
        return model.invocations().stream()
                .map(
                        invocation -> {
                            Map<String, Object> value = new LinkedHashMap<>();
                            value.put("toolNames", invocation.schemas().names());
                            value.put("schemaSha256", invocation.schemas().sha256());
                            return value;
                        })
                .toList();
    }

    private static void assertEveryInvocationSchemas(
            RecordingModel model, Set<String> expected) {
        assertFalse(model.invocations().isEmpty());
        for (RecordingModel.Invocation invocation : model.invocations()) {
            assertEquals(expected, Set.copyOf(invocation.schemas().names()));
            assertEquals(
                    invocation.schemas().sha256(),
                    sha256(SchemaEvidence.canonicalJson(invocation.schemas().schemas())));
        }
    }

    private static List<ReviewDeliveryValidator.ToolEvidence> distinctEvidence(
            RecordingModel model) {
        Map<String, ReviewDeliveryValidator.ToolEvidence> byCall = new LinkedHashMap<>();
        for (RecordingModel.Invocation invocation : model.invocations()) {
            for (ReviewDeliveryValidator.ToolEvidence item : invocation.toolEvidence()) {
                byCall.putIfAbsent(item.toolCallId(), item);
            }
        }
        return List.copyOf(byCall.values());
    }

    private static void assertArchivedSchemaDigest(Path file) {
        try {
            JsonNode archived = MAPPER.readTree(file.toFile());
            assertEquals(
                    archived.path("schemaSha256").asText(),
                    sha256(SchemaEvidence.canonicalJson(archived.get("schemas"))));
            assertSchemaFields(archived.get("schemas"));
        } catch (Exception error) {
            throw new AssertionError("Unable to verify archived schemas: " + file, error);
        }
    }

    private static void assertSchemaFields(JsonNode schemas) {
        assertTrue(schemas.isArray());
        for (JsonNode schema : schemas) {
            Set<String> fields = new java.util.HashSet<>();
            schema.fieldNames().forEachRemaining(fields::add);
            assertEquals(
                    Set.of("name", "description", "parameters", "strict", "deferLoading"),
                    fields);
        }
    }

    private static void assertNoForbidden(List<String> names) {
        assertTrue(
                names.stream().noneMatch(ALWAYS_FORBIDDEN::contains),
                "Forbidden tool exposed: " + names);
        assertTrue(
                names.stream().noneMatch(name -> name.startsWith("agent_")),
                "Dynamic subagent tool exposed: " + names);
    }

    private static String sha256(String value) {
        try {
            return HexFormat.of()
                    .formatHex(
                            MessageDigest.getInstance("SHA-256")
                                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception error) {
            throw new IllegalStateException(error);
        }
    }

    private record Captured(RecordingModel model, ReviewInput input) {}

    private record StateEvidence(
            RecordingModel model,
            ReviewDeliveryValidator.DeliveryAssessment assessment,
            boolean todoCalls) {
        private Map<String, Object> toMap() {
            Map<String, Object> value = schemaEvidence(model);
            value.put("businessDeliverable", assessment.businessDeliverable());
            value.put("planSynchronized", assessment.planSynchronized());
            value.put("reason", assessment.reason());
            value.put("todoWriteObserved", todoCalls);
            value.put("collectedEvidence", distinctEvidence(model));
            return value;
        }
    }
}
