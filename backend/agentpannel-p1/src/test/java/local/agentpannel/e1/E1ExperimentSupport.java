package local.agentpannel.e1;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.model.Model;
import io.agentscope.core.permission.PermissionContextState;
import io.agentscope.core.permission.PermissionMode;
import io.agentscope.core.state.InMemoryAgentStateStore;
import io.agentscope.core.tool.AgentTool;
import io.agentscope.core.tool.ToolCallParam;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableRuntime;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.EventFilter;
import io.agentscope.durable.DurableTypes.JobView;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ThreadBinding;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.SessionBackend;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.durable.agentscope.DurableSubagentTools;
import io.agentscope.durable.http.DurableHttp;
import io.agentscope.durable.http.DurableHttpApi;
import io.agentscope.durable.http.DurableHttpResponse;
import io.agentscope.durable.http.RemoteSubagentAdapter;
import io.agentscope.durable.http.RemoteSubagentWebhookHandler;
import io.agentscope.extensions.durable.jdbc.JdbcRecordStore;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import io.agentscope.harness.agent.HarnessAgent;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import reactor.core.publisher.Mono;

/** Shared test-only assembly for E1 scenarios (never packaged in src/main). */
public final class E1ExperimentSupport {
    public static final String ENDPOINT_ID = "e1-worker-deployment";
    public static final String WORKER_DEFINITION = "e1-readonly-worker";
    public static final String WORKER_NAMESPACE = "e1-remote";
    public static final String PROXY_HARNESS = "e1-remote-proxy";
    public static final String ROUTER_HARNESS = "e1-router";
    public static final String VERSION = "v1";
    public static final String JOBS_ROUTE = "e1-jobs";
    public static final byte[] WEBHOOK_SECRET =
            "e1-webhook-secret-0123456789abcdef-test-only".getBytes(StandardCharsets.UTF_8);

    private E1ExperimentSupport() {}

    public static SessionKey routerSessionKey(String label) {
        return new SessionKey(
                "e1-tenant",
                "e1-" + label + "-" + UUID.randomUUID().toString().substring(0, 8));
    }

    public static final class ToolSurfaceAudit {
        public volatile int readOnlyToolCount;
        public volatile int nonReadOnlyToolCount;
    }

    public interface ToolGate {
        void awaitRelease(String toolName);
    }

    public static final class LatchToolGate implements ToolGate {
        private final Map<String, CountDownLatch> latches = new java.util.concurrent.ConcurrentHashMap<>();
        public void register(String toolName, CountDownLatch latch) { latches.put(toolName, latch); }
        @Override public void awaitRelease(String toolName) {
            CountDownLatch l = latches.get(toolName);
            if (l != null) {
                try { l.await(60, java.util.concurrent.TimeUnit.SECONDS); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
        }
    }

    public static final class FileToolGate implements ToolGate {
        private final String toolName;
        private final Path enteredFile;
        private final Path releaseFile;
        public FileToolGate(String toolName, Path enteredFile, Path releaseFile) {
            this.toolName = toolName; this.enteredFile = enteredFile; this.releaseFile = releaseFile;
        }
        @Override public void awaitRelease(String name) {
            if (!toolName.equals(name)) return;
            try {
                Files.createDirectories(enteredFile.getParent());
                Files.writeString(enteredFile, "{\"pid\":" + ProcessHandle.current().pid()
                        + ",\"enteredAtEpochMilli\":" + System.currentTimeMillis() + "}\n",
                        StandardCharsets.UTF_8, java.nio.file.StandardOpenOption.CREATE,
                        java.nio.file.StandardOpenOption.TRUNCATE_EXISTING);
                long deadline = System.currentTimeMillis() + 90_000L;
                while (!Files.exists(releaseFile) && System.currentTimeMillis() < deadline) {
                    Thread.sleep(20L);
                }
            } catch (Exception e) { throw new RuntimeException(e); }
        }
    }

    public static AgentScopeAdapter readOnlyWorkerAdapter(
            Model model, Path workspace, ToolSurfaceAudit audit) {
        return readOnlyWorkerAdapter(model, workspace, audit, null);
    }

    public static AgentScopeAdapter readOnlyWorkerAdapter(
            Model model, Path workspace, ToolSurfaceAudit audit, ToolGate gate) {
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        ReviewTools reviewTools = ReviewTools.forInput(input, BatchDataset.b01V1());
        Toolkit toolkit = new Toolkit();
        for (AgentTool tool : reviewTools.tools()) {
            if ("lookup_batch".equals(tool.getName())) {
                toolkit.registerAgentTool(gate == null ? tool : new GatedReadOnlyTool(tool, gate));
            }
        }
        int readOnly = 0;
        int nonReadOnly = 0;
        for (String toolName : toolkit.getToolNames()) {
            AgentTool tool = toolkit.getTool(toolName);
            if (tool != null && tool.isReadOnly()) readOnly++;
            else nonReadOnly++;
        }
        audit.readOnlyToolCount = readOnly;
        audit.nonReadOnlyToolCount = nonReadOnly;
        return AgentScopeAdapter.forHarness(
                binding ->
                        baseHarness(
                                        "e1-readonly-worker",
                                        model,
                                        workspace.resolve("worker-agent"))
                                .toolkit(toolkit),
                Map.of());
    }

    public static HarnessAgent.Builder baseHarness(String name, Model model, Path workspace) {
        return HarnessAgent.builder()
                .name(name)
                .model(model)
                .workspace(workspace.toAbsolutePath().normalize())
                .stateStore(new InMemoryAgentStateStore())
                .permissionContext(
                        PermissionContextState.builder().mode(PermissionMode.BYPASS).build())
                .maxIters(8)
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

    public static final class WorkerHost implements AutoCloseable {
        public final Path storeDir;
        public final SessionBackend backend;
        public final DurableRuntime runtime;
        public final HttpServer httpServer;
        public final URI apiUri;
        public final ToolSurfaceAudit audit;

        private WorkerHost(
                Path storeDir,
                SessionBackend backend,
                DurableRuntime runtime,
                HttpServer httpServer,
                URI apiUri,
                ToolSurfaceAudit audit) {
            this.storeDir = storeDir;
            this.backend = backend;
            this.runtime = runtime;
            this.httpServer = httpServer;
            this.apiUri = apiUri;
            this.audit = audit;
        }

        public DurableSession findWorkerSession() {
            var page = runtime.listSessions(WORKER_NAMESPACE, null, 20);
            if (page.items().isEmpty()) return null;
            return runtime.getSession(page.items().get(0).key());
        }

        public DurableTurn firstWorkerTurn() {
            DurableSession session = findWorkerSession();
            if (session == null) return null;
            String primaryId = session.view().primaryThreadId();
            var turns = session.getThread(primaryId).listTurns(null, 20).items();
            if (turns.isEmpty()) return null;
            return session.getThread(primaryId).getTurn(turns.get(0).turnId());
        }

        public List<PublicEvent> workerEvents() {
            DurableSession session = findWorkerSession();
            if (session == null) return List.of();
            return new ArrayList<>(backend.events(session.key(), null, 200).events());
        }

        @Override
        public void close() {
            httpServer.stop(0);
            runtime.close();
            backend.close();
        }
    }

    public static WorkerHost startWorkerHost(
            Path storeDir, Model workerModel, Consumer<JsonNode> controlHook) throws Exception {
        return startWorkerHost(storeDir, workerModel, controlHook, null);
    }

    public static WorkerHost startWorkerHost(
            Path storeDir, Model workerModel, Consumer<JsonNode> controlHook, ToolGate gate)
            throws Exception {
        Files.createDirectories(storeDir);
        Files.createDirectories(storeDir.resolve("workspaces").resolve("worker-agent"));
        SessionBackend backend = LocalBackend.open(storeDir);
        ToolSurfaceAudit audit = new ToolSurfaceAudit();
        AgentScopeAdapter workerAdapter =
                readOnlyWorkerAdapter(workerModel, storeDir.resolve("workspaces"), audit, gate);
        DurableRuntime runtime =
                DurableRuntime.builder()
                        .backend(backend)
                        .harness(WORKER_DEFINITION, VERSION, workerAdapter)
                        .leaseDuration(Duration.ofSeconds(2))
                        .pollInterval(Duration.ofMillis(100))
                        .releaseDelay(Duration.ZERO)
                        .build();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api", exchange -> handleWorkerApi(exchange, runtime, controlHook));
        server.start();
        runtime.start();
        return new WorkerHost(
                storeDir,
                backend,
                runtime,
                server,
                URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/api"),
                audit);
    }

    private static void handleWorkerApi(
            HttpExchange exchange, DurableRuntime runtime, Consumer<JsonNode> controlHook) {
        try {
            byte[] body = exchange.getRequestBody().readAllBytes();
            JsonNode envelope = DurableJson.parse(new String(body, StandardCharsets.UTF_8));
            if (controlHook != null) controlHook.accept(envelope);
            Object result =
                    DurableHttpApi.invoke(runtime, exchange, (req, op, ns, session) -> {}, envelope);
            writeReply(exchange, DurableHttpResponse.result(result));
        } catch (Throwable failure) {
            try { writeReply(exchange, DurableHttpResponse.error(failure)); } catch (IOException ignored) {}
        } finally {
            exchange.close();
        }
    }

    private static void writeReply(HttpExchange exchange, DurableHttpResponse reply)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(reply.status(), reply.body().length);
        exchange.getResponseBody().write(reply.body());
    }

    public static final class RouterHost implements AutoCloseable {
        public final Path storeDir;
        public final JdbcRecordStore webhookStore;
        public final SessionBackend backend;
        public final DurableRuntime remoteClient;
        public final DurableRuntime runtime;
        public final RemoteSubagentWebhookHandler webhookHandler;
        public final HttpServer webhookServer;
        public final DurableHttp remoteHttp;
        public final URI webhookUri;
        public final List<String> receivedWebhookIds;

        private RouterHost(
                Path storeDir,
                JdbcRecordStore webhookStore,
                SessionBackend backend,
                DurableRuntime remoteClient,
                DurableRuntime runtime,
                RemoteSubagentWebhookHandler webhookHandler,
                HttpServer webhookServer,
                DurableHttp remoteHttp,
                List<String> receivedIds) {
            this.storeDir = storeDir;
            this.webhookStore = webhookStore;
            this.backend = backend;
            this.remoteClient = remoteClient;
            this.runtime = runtime;
            this.webhookHandler = webhookHandler;
            this.webhookServer = webhookServer;
            this.remoteHttp = remoteHttp;
            this.receivedWebhookIds = receivedIds;
            this.webhookUri =
                    URI.create(
                            "http://127.0.0.1:"
                                    + webhookServer.getAddress().getPort()
                                    + "/webhook");
        }

        @Override
        public void close() {
            webhookServer.stop(0);
            runtime.close();
            remoteClient.close();
            backend.close();
            webhookStore.close();
        }
    }

    public static RouterHost startRouterHost(
            Path storeDir,
            Model routerModel,
            boolean allowCompletionWakeups,
            URI workerApiUri)
            throws Exception {
        return openRouter(
                storeDir,
                routerModel,
                allowCompletionWakeups,
                workerApiUri,
                WORKER_DEFINITION,
                Duration.ofMillis(150),
                Duration.ofSeconds(2),
                true);
    }

    public static RouterHost openRouter(
            Path storeDir,
            Model routerModel,
            boolean allowCompletionWakeups,
            URI workerApiUri,
            String workerDefinitionName,
            Duration pollInterval,
            Duration leaseDuration,
            boolean startAutomatically)
            throws Exception {
        Files.createDirectories(storeDir);
        Files.createDirectories(storeDir.resolve("router-workspace"));
        SessionBackend backend = LocalBackend.open(storeDir.resolve("local-backend"));
        JdbcRecordStore webhookStore =
                JdbcRecordStore.sqlite(storeDir.resolve("webhook-routes.db"));
        DurableHttp http =
                new DurableHttp(
                        workerApiUri,
                        HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build(),
                        Duration.ofSeconds(5),
                        request -> {});
        DurableRuntime remoteClient = DurableRuntime.builder().transport(http).build();
        AgentScopeAdapter.Deployment deployment =
                new AgentScopeAdapter.Deployment(
                        definition ->
                                new RemoteSubagentAdapter(
                                        remoteClient,
                                        ENDPOINT_ID,
                                        WORKER_NAMESPACE,
                                        definition,
                                        pollInterval,
                                        webhookStore));

        Toolkit routerToolkit = new Toolkit();
        routerToolkit.registerAgentTool(new RouterHoldTool());
        HarnessAgent.Definition rootDefinition =
                HarnessAgent.definition(
                                ROUTER_HARNESS,
                                VERSION,
                                () ->
                                        baseHarness(
                                                        ROUTER_HARNESS,
                                                        routerModel,
                                                        storeDir.resolve("router-workspace"))
                                                .toolkit(routerToolkit))
                        .subagents(
                                List.of(
                                        io.agentscope.harness.agent.subagent.SubagentDeclaration
                                                .async(
                                                        "research",
                                                        "严格只读 Worker，查询 B01 v1 批次记录",
                                                        deployment.agent(workerDefinitionName))
                                                .includeParentContext(false)
                                                .wakeOnCompletion(true)));
        io.agentscope.durable.DurableRuntime.HarnessModule module =
                AgentScopeAdapter.forHarness(rootDefinition);

        DurableRuntime runtime =
                DurableRuntime.builder()
                        .backend(backend)
                        .harness(module)
                        .allowCompletionWakeups(allowCompletionWakeups)
                        .leaseDuration(leaseDuration)
                        .pollInterval(Duration.ofMillis(100))
                        .releaseDelay(Duration.ZERO)
                        .build();

        RemoteSubagentWebhookHandler webhookHandler =
                new RemoteSubagentWebhookHandler(
                        runtime, ENDPOINT_ID, WEBHOOK_SECRET, webhookStore);
        HttpServer webhookServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        List<String> receivedIds = new CopyOnWriteArrayList<>();
        webhookServer.createContext(
                "/webhook",
                exchange -> {
                    try {
                        byte[] body = exchange.getRequestBody().readAllBytes();
                        String id = exchange.getRequestHeaders().getFirst("webhook-id");
                        String ts = exchange.getRequestHeaders().getFirst("webhook-timestamp");
                        String sig = exchange.getRequestHeaders().getFirst("webhook-signature");
                        webhookHandler.receive(id, ts, sig, body);
                        if (id != null) receivedIds.add(id);
                        exchange.sendResponseHeaders(200, 0);
                    } catch (Exception failure) {
                        byte[] msg = String.valueOf(failure).getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(403, msg.length);
                        exchange.getResponseBody().write(msg);
                    } finally {
                        exchange.close();
                    }
                });
        webhookServer.start();
        RouterHost host =
                new RouterHost(
                        storeDir,
                        webhookStore,
                        backend,
                        remoteClient,
                        runtime,
                        webhookHandler,
                        webhookServer,
                        http,
                        receivedIds);
        if (startAutomatically) runtime.start();
        return host;
    }
    public static volatile CountDownLatch routerHoldLatch;

    private static final class RouterHoldTool implements AgentTool {
        @Override
        public String getName() {
            return "router_hold_step";
        }

        @Override
        public String getDescription() {
            return "测试内 Router 本地只读占位步骤，用于保持当前 Turn 运行。";
        }

        @Override
        public Map<String, Object> getParameters() {
            return Map.of("type", "object", "properties", Map.of(), "additionalProperties", false);
        }

        @Override
        public boolean isReadOnly() {
            return true;
        }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            CountDownLatch latch = routerHoldLatch;
            if (latch != null) {
                return Mono.fromCallable(() -> {
                    try { latch.await(60, java.util.concurrent.TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    return okResult();
                });
            }
            return Mono.just(
                    ToolResultBlock.builder()
                            .output(List.of(TextBlock.builder().text("router local read-only step ok").build()))
                            .build());
        }
    }

    public static List<DurableTurn> mainTurns(DurableSession session) {
        List<DurableTurn> result = new ArrayList<>();
        String mainId = session.mainThread().key().threadId();
        for (var summary : session.getThread(mainId).listTurns(null, 50).items()) {
            result.add(session.getThread(mainId).getTurn(summary.turnId()));
        }
        return result;
    }

    public static DurableTurn localChildTurn(
            SessionBackend backend, ThreadKey mainThread, DurableSession session) {
        var jobs = backend.jobs(mainThread, null, null, 10).items();
        if (jobs.isEmpty()) return null;
        var job = jobs.get(0);
        return session.getThread(job.child().thread().threadId()).getTurn(job.child().turnId());
    }

    public static JobView localJob(SessionBackend backend, ThreadKey mainThread) {
        var jobs = backend.jobs(mainThread, null, null, 10).items();
        return jobs.isEmpty() ? null : jobs.get(0);
    }

    public static void await(BooleanSupplier condition, String description) {
        await(Duration.ofSeconds(30), condition, description);
    }

    public static void await(Duration timeout, BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Throwable lastError = null;
        while (System.nanoTime() < deadline) {
            try {
                if (condition.getAsBoolean()) return;
            } catch (Throwable error) {
                lastError = error;
            }
            try {
                Thread.sleep(30);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted waiting for " + description, e);
            }
        }
        throw new AssertionError(
                "Timed out waiting for "
                        + description
                        + (lastError == null ? "" : " lastError=" + lastError));
    }

    public static String turnText(DurableTurn turn) {
        JsonNode output = turn.status().output();
        if (output == null || output.isNull()) return "";
        if (output.isTextual()) return output.asText();
        StringBuilder sb = new StringBuilder();
        for (JsonNode node : output.path("content")) {
            sb.append(node.path("text").asText(""));
        }
        return sb.toString();
    }

    public static PublicEvent findSucceededEvent(List<PublicEvent> events) {
        return events.stream()
                .filter(e -> "turn.succeeded".equals(e.type()))
                .reduce((first, second) -> second)
                .orElseThrow(() -> new IllegalStateException("No turn.succeeded event in worker"));
    }

    public static void assertNoFailure(DurableRuntime runtime, ThreadKey key) {
        Throwable failure = runtime.lastFailure(key);
        if (failure != null) {
            throw new AssertionError("Durable lastFailure on " + key + ": " + failure, failure);
        }
    }

    public static void tickUntil(DurableRuntime runtime, ThreadKey key, BooleanSupplier done) {
        await(
                () -> {
                    if (done.getAsBoolean()) return true;
                    runtime.tick(key);
                    assertNoFailure(runtime, key);
                    return done.getAsBoolean();
                },
                "tick " + key);
    }

    public static int turnCount(DurableSession session) {
        return mainTurns(session).size();
    }

    public static TurnStatus statusOf(DurableTurn turn) {
        return turn.status().status();
    }

    public static String codeOf(RuntimeException e) {
        return e instanceof DurableException de ? de.code().name() : e.getClass().getSimpleName();
    }

    private static ToolResultBlock okResult() {
        return ToolResultBlock.builder()
                .output(List.of(TextBlock.builder().text("router local read-only step ok").build()))
                .build();
    }

    private static final class GatedReadOnlyTool implements AgentTool {
        private final AgentTool delegate;
        private final ToolGate gate;

        GatedReadOnlyTool(AgentTool delegate, ToolGate gate) {
            this.delegate = delegate;
            this.gate = gate;
        }

        @Override public String getName() { return delegate.getName(); }
        @Override public String getDescription() { return delegate.getDescription(); }
        @Override public Map<String, Object> getParameters() { return delegate.getParameters(); }
        @Override public boolean isReadOnly() { return true; }

        @Override
        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
            return Mono.fromCallable(() -> {
                gate.awaitRelease(delegate.getName());
                return delegate.callAsync(param).block(Duration.ofSeconds(10));
            });
        }
    }
}
