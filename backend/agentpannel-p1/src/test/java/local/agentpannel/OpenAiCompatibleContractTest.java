package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.AgentResultEvent;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.Model;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.ModelRuntimeConfig;
import local.agentpannel.runtime.agentscope.OpenAiModelFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OpenAiCompatibleContractTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String SENTINEL_KEY = "sk-m1-sentinel-never-log-7f31";

    @Test
    void plainReplyReportsUsageAndRedactsKey() throws Exception {
        try (var server =
                LocalOpenAiServer.start(
                        response(
                                200,
                                "text/event-stream",
                                sseText("普通回复-ok", true)))) {
            ModelRuntimeConfig config = config(server.baseUrl());
            Model model = OpenAiModelFactory.create(config);
            List<ChatResponse> responses =
                    model.stream(
                                    List.of(userMessage("请普通回复")),
                                    List.of(),
                                    null)
                            .collectList()
                            .block();
            String output =
                    responses.stream()
                            .flatMap(response -> response.getContent().stream())
                            .filter(TextBlock.class::isInstance)
                            .map(TextBlock.class::cast)
                            .map(TextBlock::getText)
                            .collect(java.util.stream.Collectors.joining());

            assertEquals("普通回复-ok", output);
            ChatResponse usageResponse =
                    responses.stream()
                            .filter(response -> response.getUsage() != null)
                            .findFirst()
                            .orElseThrow();
            assertEquals(11, usageResponse.getUsage().getInputTokens());
            assertEquals(7, usageResponse.getUsage().getOutputTokens());
            assertEveryAuthorizationMatched(server);
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("config", config.safeSummary());
            evidence.put("output", output);
            evidence.put(
                    "usage", Map.of("inputTokens", 11, "outputTokens", 7, "complete", true));
            evidence.put("requestCount", server.requestBodies().size());
            evidence.put("authorizationMatchedByRequest", server.authorizationMatches());
            String serialized =
                    config.toString() + config.safeSummary() + evidence + new ObjectMapper().writeValueAsString(config);
            assertFalse(serialized.contains(SENTINEL_KEY));
            EvidenceSupport.writeJson(
                    "m1-a/live-local-contract/plain-usage.json", evidence);
        }
    }

    @Test
    void streamedToolArgumentsAndToolResultAreParsedFromSecondRequest() throws Exception {
        String toolResponse =
                sseToolArguments()
                        + "data: {\"id\":\"chatcmpl-tool\",\"object\":\"chat.completion.chunk\","
                        + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}],"
                        + "\"usage\":{\"prompt_tokens\":21,\"completion_tokens\":9,\"total_tokens\":30}}\n\n"
                        + "data: [DONE]\n\n";
        try (var server =
                LocalOpenAiServer.start(
                        response(200, "text/event-stream", toolResponse),
                        response(200, "text/event-stream", sseText("工具结果已回传", false)))) {
            Model model = OpenAiModelFactory.create(config(server.baseUrl()));
            ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
            String output;
            List<AgentEvent> events = new ArrayList<>();
            try (var agent =
                    AgentDefinition.standalone(
                            model,
                            ReviewTools.forInput(input, BatchDataset.b01V1()),
                            EvidenceSupport.resetDirectory(
                                    "workspaces/live-tool-return"))) {
                agent.streamEvents("核对 B01，显式阈值 2。")
                        .doOnNext(events::add)
                        .blockLast();
                output =
                        events.stream()
                                .filter(AgentResultEvent.class::isInstance)
                                .map(AgentResultEvent.class::cast)
                                .map(AgentResultEvent::getResult)
                                .map(Msg::getTextContent)
                                .findFirst()
                                .orElseThrow(
                                        () ->
                                                new AssertionError(
                                                        "No final result after "
                                                                + server.requestBodies().size()
                                                                + " requests; event types="
                                                                + events.stream()
                                                                        .map(
                                                                                event ->
                                                                                        event
                                                                                                .getType()
                                                                                                .name())
                                                                        .toList()));
            }

            assertEquals("工具结果已回传", output);
            assertEquals(2, server.requestBodies().size());
            assertEveryAuthorizationMatched(server);
            JsonNode firstRequest = MAPPER.readTree(server.requestBodies().get(0));
            assertTrue(
                    firstRequest.path("tools").toString().contains("\"lookup_batch\""));
            JsonNode secondRequest = MAPPER.readTree(server.requestBodies().get(1));
            JsonNode assistantCall = null;
            JsonNode toolMessage = null;
            for (JsonNode message : secondRequest.path("messages")) {
                if ("assistant".equals(message.path("role").asText())) {
                    for (JsonNode call : message.path("tool_calls")) {
                        if ("call_lookup_1".equals(call.path("id").asText())) {
                            assistantCall = call;
                        }
                    }
                }
                if ("tool".equals(message.path("role").asText())
                        && "call_lookup_1".equals(message.path("tool_call_id").asText())) {
                    toolMessage = message;
                }
            }
            assertTrue(assistantCall != null, "assistant tool_call was not persisted");
            JsonNode arguments = MAPPER.readTree(assistantCall.path("function").path("arguments").asText());
            assertEquals("B01", arguments.path("batchId").asText());
            assertEquals(1, arguments.size());

            assertTrue(toolMessage != null, "tool result message was not returned");
            JsonNode toolResult = MAPPER.readTree(toolMessage.path("content").asText());
            assertEquals("B01", toolResult.path("batchId").asText());
            assertEquals("v1", toolResult.path("dataVersion").asText());
            assertTrue(toolResult.path("complete").asBoolean());
            assertEquals(4, toolResult.path("totalCount").asInt());
            assertEquals(4, toolResult.path("records").size());

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("output", output);
            evidence.put("requestCount", server.requestBodies().size());
            evidence.put("authorizationMatchedByRequest", server.authorizationMatches());
            evidence.put(
                    "assistantToolCallArguments",
                    MAPPER.convertValue(arguments, Map.class));
            evidence.put(
                    "toolResultFields",
                    Map.of(
                            "batchId", toolResult.path("batchId").asText(),
                            "dataVersion", toolResult.path("dataVersion").asText(),
                            "complete", toolResult.path("complete").asBoolean(),
                            "totalCount", toolResult.path("totalCount").asInt(),
                            "recordCount", toolResult.path("records").size()));
            String serialized = evidence.toString();
            assertFalse(serialized.contains(SENTINEL_KEY));
            EvidenceSupport.writeJson(
                    "m1-a/live-local-contract/tool-return.json", evidence);
        }
    }

    @Test
    void missingUsageRemainsUnknownWithoutFailingTheCall() throws Exception {
        try (var server =
                LocalOpenAiServer.start(
                        response(200, "text/event-stream", sseText("无 Usage 仍可完成", false)))) {
            Model model = OpenAiModelFactory.create(config(server.baseUrl()));
            List<ChatResponse> responses =
                    model.stream(List.of(userMessage("回复但不带 Usage")), List.of(), null)
                            .collectList()
                            .block();
            String output =
                    responses.stream()
                            .flatMap(response -> response.getContent().stream())
                            .filter(TextBlock.class::isInstance)
                            .map(TextBlock.class::cast)
                            .map(TextBlock::getText)
                            .collect(java.util.stream.Collectors.joining());
            boolean complete =
                    responses.stream().anyMatch(response -> response.getUsage() != null);

            assertEquals("无 Usage 仍可完成", output);
            assertFalse(complete);
            assertTrue(responses.stream().allMatch(response -> response.getUsage() == null));
            assertEveryAuthorizationMatched(server);
            EvidenceSupport.writeJson(
                    "m1-a/live-local-contract/missing-usage.json",
                    Map.of(
                            "output", output,
                            "inputTokens", "unknown",
                            "outputTokens", "unknown",
                            "usageComplete", false,
                            "authorizationMatchedByRequest",
                                    server.authorizationMatches()));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403, 500})
    void httpFailuresEchoingKeyNeverLeakOrLogTheSentinel(int status) throws Exception {
        List<Response> failures = new ArrayList<>();
        for (int index = 0; index < 5; index++) {
            failures.add(
                    response(
                            status,
                            "application/json",
                            "{\"error\":\"echo " + SENTINEL_KEY + "\"}"));
        }
        try (var server =
                LocalOpenAiServer.start(failures.toArray(Response[]::new))) {
            ModelRuntimeConfig config = config(server.baseUrl());
            Throwable error =
                    assertThrows(
                            RuntimeException.class,
                            () ->
                                    OpenAiModelFactory.create(config)
                                            .stream(
                                                    List.of(userMessage("触发服务端错误")),
                                                    List.of(),
                                                    null)
                                            .collectList()
                                            .block());
            String sanitized = config.redact(error.toString());
            assertSafe(sanitized);
            assertEveryAuthorizationMatched(server);
            EvidenceSupport.writeJson(
                    "m1-a/live-local-contract/http-error-" + status + ".json",
                    Map.of(
                            "httpStatus", status,
                            "sentinelLeaked", false,
                            "sanitizedError",
                                    sanitized.substring(
                                            0, Math.min(sanitized.length(), 800)),
                            "authorizationMatchedByRequest",
                                    server.authorizationMatches()));
        }
    }

    @Test
    void timeoutAndConnectionFailureAreDiagnosticallyRecordedAndRedacted() throws Exception {
        String timeoutSanitized;
        try (var server =
                LocalOpenAiServer.start(
                        new Response(200, "text/event-stream", "", 800))) {
            ModelRuntimeConfig config = config(server.baseUrl());
            Throwable timeout =
                    assertThrows(
                            RuntimeException.class,
                            () ->
                                    OpenAiModelFactory.create(config)
                                            .stream(
                                                    List.of(userMessage("触发超时")),
                                                    List.of(),
                                                    null)
                                            .timeout(Duration.ofMillis(80))
                                            .collectList()
                                            .block());
            timeoutSanitized = config.redact(timeout.toString());
            assertSafe(timeoutSanitized);
            assertEveryAuthorizationMatched(server);
        }

        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        ModelRuntimeConfig connectionConfig =
                config("http://" + "user:pass@" + "127.0.0.1:" + closedPort + "/v1?token=secret");
        Throwable connection =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                OpenAiModelFactory.create(connectionConfig)
                                        .stream(
                                                List.of(userMessage("触发连接失败")),
                                                List.of(),
                                                null)
                                        .timeout(Duration.ofSeconds(2))
                                        .collectList()
                                        .block());
        String connectionSanitized = connectionConfig.redact(connection.toString());
        assertSafe(connectionSanitized);
        assertFalse(connectionSanitized.contains("user:pass"));
        assertFalse(connectionSanitized.contains("token=secret"));

        EvidenceSupport.writeJson(
                "m1-a/live-local-contract/transport-failures.json",
                Map.of(
                        "timeoutSanitized", timeoutSanitized,
                        "connectionSanitized", connectionSanitized,
                        "sentinelLeaked", false,
                        "urlUserinfoLeaked", false));
    }

    @Test
    void serializedConfigAndSafeSummaryNeverContainApiKeyOrUrlSecrets() throws Exception {
        ModelRuntimeConfig live =
                ModelRuntimeConfig.fromValues(
                        "live",
                        "https://user:pass@example.com:8443/v1?api_key=" + SENTINEL_KEY,
                        "model-a",
                        EvidenceSupport.evidenceRoot().toString(),
                        SENTINEL_KEY);
        ModelRuntimeConfig fixture =
                ModelRuntimeConfig.fromValues(
                        "fixture",
                        "https://user:pass@example.com/v1?token=secret",
                        "model-a",
                        EvidenceSupport.evidenceRoot().toString(),
                        SENTINEL_KEY);
        String liveJson = new ObjectMapper().writeValueAsString(live);
        String fixtureJson = new ObjectMapper().writeValueAsString(fixture);

        assertFalse(liveJson.contains(SENTINEL_KEY));
        assertFalse(liveJson.contains("apiKey"));
        assertFalse(fixtureJson.contains(SENTINEL_KEY));
        assertFalse(live.safeSummary().toString().contains("user:pass"));
        assertFalse(live.safeSummary().toString().contains("api_key"));
        assertEquals("https://example.com:8443/v1", live.safeSummary().get("baseUrl"));
        assertEquals("unset", fixture.safeSummary().get("apiKey"));
        EvidenceSupport.writeJson(
                "m1-a/live-local-contract/config-serialization.json",
                Map.of(
                        "liveSerialized", liveJson,
                        "fixtureSerialized", fixtureJson,
                        "liveSummary", live.safeSummary(),
                        "fixtureSummary", fixture.safeSummary(),
                        "sentinelLeaked", false));
    }

    private static ModelRuntimeConfig config(String baseUrl) {
        return ModelRuntimeConfig.fromValues(
                "live",
                baseUrl,
                "local-openai-contract",
                EvidenceSupport.evidenceRoot().toString(),
                SENTINEL_KEY);
    }

    private static void assertEveryAuthorizationMatched(LocalOpenAiServer server) {
        assertEquals(server.requestBodies().size(), server.authorizationMatches().size());
        assertTrue(server.authorizationMatches().stream().allMatch(Boolean::booleanValue));
    }

    private static void assertSafe(String value) {
        assertFalse(value.contains(SENTINEL_KEY));
        assertFalse(value.toLowerCase().contains("bearer " + SENTINEL_KEY.toLowerCase()));
        assertFalse(value.contains("user:pass@"));
    }

    private static Msg userMessage(String text) {
        return Msg.builder()
                .role(MsgRole.USER)
                .content(List.of(TextBlock.builder().text(text).build()))
                .build();
    }

    private static String sseText(String text, boolean includeUsage) {
        String usage =
                includeUsage
                        ? ",\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":7,\"total_tokens\":18}"
                        : "";
        return "data: {\"id\":\"chatcmpl-text\",\"object\":\"chat.completion.chunk\","
                + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\""
                + text
                + "\"},\"finish_reason\":null}]}\n\n"
                + "data: {\"id\":\"chatcmpl-text\",\"object\":\"chat.completion.chunk\","
                + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]"
                + usage
                + "}\n\n"
                + "data: [DONE]\n\n";
    }

    private static String sseToolArguments() {
        return "data: {\"id\":\"chatcmpl-tool\",\"object\":\"chat.completion.chunk\","
                + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\","
                + "\"tool_calls\":[{\"index\":0,\"id\":\"call_lookup_1\",\"type\":\"function\","
                + "\"function\":{\"name\":\"lookup_batch\",\"arguments\":\"{\\\"batch\"}}]},"
                + "\"finish_reason\":null}]}\n\n"
                + "data: {\"id\":\"chatcmpl-tool\",\"object\":\"chat.completion.chunk\","
                + "\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,"
                + "\"function\":{\"arguments\":\"Id\\\":\\\"B01\\\"}\"}}]},"
                + "\"finish_reason\":null}]}\n\n";
    }

    private static Response response(int status, String contentType, String body) {
        return new Response(status, contentType, body, 0);
    }

    private record Response(int status, String contentType, String body, long delayMillis) {}

    private static final class LocalOpenAiServer implements AutoCloseable {
        private final HttpServer server;
        private final ConcurrentLinkedQueue<Response> responses = new ConcurrentLinkedQueue<>();
        private final CopyOnWriteArrayList<String> requestBodies = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<Boolean> authorizationMatches =
                new CopyOnWriteArrayList<>();

        private LocalOpenAiServer(HttpServer server, List<Response> initial) {
            this.server = server;
            responses.addAll(initial);
            server.createContext("/", this::handle);
            server.start();
        }

        static LocalOpenAiServer start(Response... initial) throws IOException {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            return new LocalOpenAiServer(server, List.of(initial));
        }

        String baseUrl() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        List<String> requestBodies() {
            return new ArrayList<>(requestBodies);
        }

        List<Boolean> authorizationMatches() {
            return List.copyOf(authorizationMatches);
        }

        private void handle(HttpExchange exchange) throws IOException {
            String body =
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            requestBodies.add(body);
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            authorizationMatches.add(("Bearer " + SENTINEL_KEY).equals(authorization));
            Response next = responses.poll();
            if (next == null) {
                next = response(500, "text/plain", "no response");
            }
            if (next.delayMillis() > 0) {
                try {
                    Thread.sleep(next.delayMillis());
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
            try {
                byte[] bytes = next.body().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", next.contentType());
                exchange.sendResponseHeaders(next.status(), bytes.length);
                exchange.getResponseBody().write(bytes);
            } catch (IOException ignored) {
                // A timed-out client may close the connection before the delayed response.
            } finally {
                exchange.close();
            }
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
