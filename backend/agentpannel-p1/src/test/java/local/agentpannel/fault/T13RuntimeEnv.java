package local.agentpannel.fault;

import io.agentscope.core.tool.ToolCallInterceptor;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.core.tool.ToolkitConfig;
import io.agentscope.durable.DurableRuntime;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ToolExecutionView;
import io.agentscope.durable.SessionBackend;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CommandDispatcher;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.application.StartupRecoveryCoordinator;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.delivery.CredentialLeakScanner;
import local.agentpannel.delivery.ReportService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewException;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.ConfirmationLifecycleObserver;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.TaskToolSurface;

/**
 * Test-only composition root (strictly in src/test). Runs a real DurableRuntime + LocalBackend whose
 * test Toolkit explicitly registers T13FakeWriteTool alongside read-only review tools, and attaches
 * platform TaskService / TaskControlService / StartupRecoveryCoordinator / ReportService via
 * AgentScopeBridge bound to the exact same original turnId.
 */
public final class T13RuntimeEnv implements AutoCloseable {
    public static final Duration LEASE_DURATION = Duration.ofSeconds(2);

    public static final BusinessBatchValidator VALIDATOR = new BusinessBatchValidator() {
        @Override
        public String resolveDataVersion(String batchId, String requestedDataVersion) {
            if (!BatchDataset.B01_ID.equals(batchId)) {
                throw new ReviewException(ReviewException.Code.NOT_FOUND, "batch not found");
            }
            return BatchDataset.B01_VERSION;
        }
    };

    public final Path workspace;
    public final Path externalDir;
    public final ExternalToolAuditSidecar sidecar;
    public final T13FakeIrreversibleWriteService fakeService;
    public final WorkspaceLock lock;
    public final BusinessDatabase db;
    public final AgentScopeBridge bridge;
    public final TaskService tasks;
    public final TaskControlService control;
    public final ReportService reports;
    public final T13PlatformWritePolicy policy;
    public final DurableRuntime runtime;
    public final SessionBackend harnessBackend;
    public final T13ScriptModel scriptModel;
    public final T13FakeWriteTool writeTool;

    public String taskId;
    public String turnId;
    public String sessionId;
    public String requestId;

    private T13RuntimeEnv(
            Path workspace, Path externalDir, String caseLabel, T13FakeIrreversibleWriteService.FaultMode mode,
            T13ScriptModel model, boolean persistUnknown, boolean blockOnUnknown, boolean openDriverRuntime)
            throws Exception {
        this(workspace, externalDir, externalDir.resolve(caseLabel + "-sidecar.jsonl"), caseLabel, mode,
                model, persistUnknown, blockOnUnknown, openDriverRuntime);
    }

    private T13RuntimeEnv(
            Path workspace, Path externalDir, Path sidecarPath, String caseLabel,
            T13FakeIrreversibleWriteService.FaultMode mode,
            T13ScriptModel model, boolean persistUnknown, boolean blockOnUnknown, boolean openDriverRuntime)
            throws Exception {
        this.workspace = workspace.toAbsolutePath().normalize();
        this.externalDir = externalDir.toAbsolutePath().normalize();
        Files.createDirectories(this.externalDir);
        Files.createDirectories(sidecarPath.getParent());
        this.sidecar = new ExternalToolAuditSidecar(sidecarPath.getParent().resolve("sidecar.jsonl"));
        this.fakeService = new T13FakeIrreversibleWriteService(
                this.externalDir.resolve("fake-write-ledger.jsonl"), sidecar, mode,
                this.externalDir.resolve("markers"));
        this.lock = WorkspaceLock.acquire(this.workspace);
        this.db = BusinessDatabase.open(this.workspace);
        this.db.migrate();
        this.scriptModel = model;
        this.policy = new T13PlatformWritePolicy(db, fakeService, sidecar, persistUnknown, blockOnUnknown);

        AgentScopeBridgeConfig bridgeCfg = new AgentScopeBridgeConfig(
                this.workspace.resolve("durable"), this.workspace.resolve("agent-workspace"),
                this.workspace.resolve("app"), Duration.ofSeconds(5), 100, 1, false, LEASE_DURATION);
        List<ToolCallInterceptor> bridgeInterceptors = new ArrayList<>();
        bridgeInterceptors.add(policy);
        this.bridge = AgentScopeBridge.openSqlite(
                db, bridgeCfg, model, BatchDataset.b01V1(), ConfirmationLifecycleObserver.NOOP, bridgeInterceptors);
        this.bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        this.tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR);
        this.control = new TaskControlService(db, bridge, new CommandDispatcher(8));
        this.tasks.attachProjectionAndControl(tasks.platformProjection(), control);
        this.reports = new ReportService(db, () -> bridge, BatchDataset.b01V1(), tasks,
                CredentialLeakScanner.createDefault(), false);

        this.writeTool = new T13FakeWriteTool(fakeService);
        if (openDriverRuntime) {
            this.harnessBackend = LocalBackend.open(this.workspace.resolve("durable"));
            this.runtime = buildDriverRuntime(this.harnessBackend, model, writeTool, policy, this.workspace);
        } else {
            this.harnessBackend = null;
            this.runtime = null;
        }
        bindExistingMappingsToBridge();
    }

    public static T13RuntimeEnv open(
            Path workspace, Path externalDir, String caseLabel, T13FakeIrreversibleWriteService.FaultMode mode,
            T13ScriptModel model, boolean persistUnknown, boolean blockOnUnknown, boolean openDriverRuntime)
            throws Exception {
        return new T13RuntimeEnv(workspace, externalDir, caseLabel, mode, model, persistUnknown, blockOnUnknown,
                openDriverRuntime);
    }

    public static T13RuntimeEnv openWithSidecar(
            Path workspace, Path externalDir, Path sidecarPath, String caseLabel,
            T13FakeIrreversibleWriteService.FaultMode mode,
            T13ScriptModel model, boolean persistUnknown, boolean blockOnUnknown, boolean openDriverRuntime)
            throws Exception {
        return new T13RuntimeEnv(workspace, externalDir, sidecarPath, caseLabel, mode, model, persistUnknown,
                blockOnUnknown, openDriverRuntime);
    }

    private static DurableRuntime buildDriverRuntime(
            SessionBackend backend, T13ScriptModel model, T13FakeWriteTool writeTool,
            T13PlatformWritePolicy policy, Path workspace) {
        ReviewTools reviewTools = ReviewTools.scoped(
                () -> new local.agentpannel.review.BatchScope(BatchDataset.B01_ID, BatchDataset.B01_VERSION),
                () -> ReviewInput.explicit("t13-binding", "ir-t13", AgentDefinition.DEFINITION_VERSION,
                        "B01", "v1", 2),
                BatchDataset.b01V1());
        AgentScopeAdapter adapter = AgentScopeAdapter.forHarness(binding -> {
            Toolkit toolkit = new Toolkit(ToolkitConfig.builder()
                    .interceptors(List.of(policy))
                    .build());
            for (var t : reviewTools.tools()) toolkit.registerAgentTool(t);
            toolkit.registerAgentTool(writeTool);
            return AgentDefinition.durableBuilder(
                    model, toolkit, false, workspace.resolve("agent-workspace"));
        }, Map.of());
        return DurableRuntime.builder()
                .backend(backend)
                .harness(AgentDefinition.AGENT_ID, AgentDefinition.DEFINITION_VERSION, adapter)
                .parallelism(1)
                .observerParallelism(2)
                .leaseDuration(LEASE_DURATION)
                .pollInterval(Duration.ofMillis(100))
                .build();
    }

    private void bindExistingMappingsToBridge() {
        for (TaskRecord t : tasks.listAllTasks()) {
            if (t.turnId() != null) {
                FormalTaskSpec spec = new FormalTaskSpec(
                        t.taskId(), new SessionKey(t.sessionNamespace(), t.sessionId()),
                        t.taskId(), t.goal(), t.inputRevision(), t.definitionVersion(),
                        t.batchId(), t.dataVersion(), TaskToolSurface.valueOf(t.toolSurface()), t.explicitThreshold());
                bridge.registerTaskTurnBindingForControl(spec, t.turnId());
                writeTool.bindTask(t.taskId(), t.turnId());
                if (taskId == null) {
                    taskId = t.taskId();
                    turnId = t.turnId();
                    sessionId = t.sessionId();
                    db.readExecutor().query(c -> {
                        try (var ps = c.prepareStatement("SELECT request_id FROM command WHERE task_id=? AND kind='CREATE_TASK' LIMIT 1")) {
                            ps.setString(1, t.taskId());
                            try (var rs = ps.executeQuery()) {
                                if (rs.next()) requestId = rs.getString(1);
                            }
                        } catch (java.sql.SQLException ignored) {
                        }
                        return null;
                    });
                }
            }
        }
    }

    /** Creates business T1 row without submitting on bridge, then submits exactly once on driver runtime. */
    public void createBusinessTaskAndSubmitOnce(CreateTaskCommand cmd) throws Exception {
        tasks.prepareCreate(cmd);
        String boundTaskId = tasks.getCommand(cmd.ownerId(), cmd.requestId()).orElseThrow().taskId();
        TaskRecord row = tasks.getTask(boundTaskId).orElseThrow();
        this.taskId = row.taskId();
        this.requestId = cmd.requestId();
        this.sessionId = row.sessionId();
        SessionKey sessionKey = new SessionKey(row.sessionNamespace(), row.sessionId());
        DurableSession session = runtime.createSession(sessionKey, AgentDefinition.AGENT_ID);
        DurableTurn turn = session.submit(cmd.requestId(), cmd.goal());
        this.turnId = turn.turnId();
        writeTool.bindTask(taskId, turnId);
        bindRowToTurn(row, turn.turnId());
        runtime.start();
    }

    private void bindRowToTurn(TaskRecord row, String boundTurnId) {
        db.writer().submitInternal("t13-bind-turn", row.taskId(), c -> {
            new TaskCommandRepository().bindAcceptedTurn(
                    c, row.ownerId(), requestId, boundTurnId, "main", "0", "QUEUED");
            return null;
        });
        FormalTaskSpec spec = new FormalTaskSpec(
                row.taskId(), new SessionKey(row.sessionNamespace(), row.sessionId()),
                requestId, row.goal(), row.inputRevision(), row.definitionVersion(),
                row.batchId(), row.dataVersion(), TaskToolSurface.REVIEW_ONLY, row.explicitThreshold());
        bridge.registerTaskTurnBindingForControl(spec, boundTurnId);
        tasks.platformProjection().syncFrameworkEvents(row.taskId());
    }

    public DurableTurn driverTurn() {
        SessionKey key = new SessionKey(
                tasks.getTask(taskId).orElseThrow().sessionNamespace(), sessionId);
        return runtime.getSession(key).getTurn(turnId);
    }

    public DurableTurn observedTurn() {
        if (runtime != null) return driverTurn();
        return bridge.turn(taskId);
    }

    public Map<String, Object> frameworkFacts() {
        DurableTurn turn = bridge.turn(taskId);
        Map<String, Object> m = new LinkedHashMap<>();
        var view = turn.status();
        m.put("turnId", view.turnId());
        m.put("threadId", view.thread() != null ? view.thread().threadId() : null);
        m.put("turnStatus", view.status().name());
        m.put("cancellationRequested", view.cancellationRequested());
        m.put("waitingKey", view.waiting() != null ? view.waiting().key() : null);
        m.put("waitingTargets", view.waiting() != null ? view.waiting().targets() : List.of());
        m.put("turnError", view.error());
        List<String> blockers = new ArrayList<>();
        try {
            for (var b : turn.progress().blockers()) {
                blockers.add(b.kind().name());
            }
        } catch (RuntimeException ignored) {
        }
        m.put("blockers", blockers);

        List<Map<String, Object>> writeCalls = new ArrayList<>();
        for (var tc : allToolCallViews(turn)) {
            if (T13FakeWriteTool.TOOL_NAME.equals(tc.name()) || "check_batch".equals(tc.name())) {
                Map<String, Object> cm = new LinkedHashMap<>();
                cm.put("callId", tc.callId());
                cm.put("executionId", tc.executionId());
                cm.put("name", tc.name());
                cm.put("status", tc.status().name());
                cm.put("applied", tc.applied());
                cm.put("reason", tc.reason());
                cm.put("originRunId", tc.origin() != null ? tc.origin().runId() : null);
                writeCalls.add(cm);
            }
        }
        m.put("toolExecutions", writeCalls);
        String runId = null;
        for (var tc : writeCalls) {
            if (T13FakeWriteTool.TOOL_NAME.equals(tc.get("name")) && tc.get("originRunId") != null) {
                runId = String.valueOf(tc.get("originRunId"));
                m.put("writeToolCallId", tc.get("callId"));
                m.put("writeExecutionId", tc.get("executionId"));
                m.put("writeToolStatus", tc.get("status"));
            }
        }
        m.put("runId", runId);
        return m;
    }

    private static List<ToolExecutionView> allToolCallViews(DurableTurn turn) {
        Map<String, ToolExecutionView> byId = new LinkedHashMap<>();
        try {
            String cursor = null;
            for (int p = 0; p < 10; p++) {
                var page = turn.listEvents(cursor, 200);
                for (var ev : page.events()) {
                    if ("tool.call.updated".equals(ev.type()) && ev.data() != null) {
                        String cid = ev.data().path("callId").asText("");
                        if (!cid.isEmpty()) {
                            var existing = turn.getToolCall(cid);
                            if (existing != null) byId.put(cid, existing);
                        }
                    }
                }
                cursor = page.cursor();
                if (cursor == null) break;
            }
        } catch (RuntimeException ignored) {
        }
        if (byId.isEmpty()) {
            try {
                var proj = turn.snapshot().projection();
                if (proj != null && proj.has("tools") && proj.get("tools").isArray()) {
                    for (var n : proj.get("tools")) {
                        String cid = n.path("callId").asText(n.path("id").asText(""));
                        if (!cid.isEmpty()) {
                            var v = turn.getToolCall(cid);
                            if (v != null) byId.put(cid, v);
                        }
                    }
                }
            } catch (RuntimeException ignored) {
            }
        }
        return new ArrayList<>(byId.values());
    }

    public List<Map<String, Object>> frameworkToolCallMaps() {
        Object te = frameworkFacts().get("toolExecutions");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> list = (List<Map<String, Object>>) te;
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> m : list) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("callId", m.get("callId"));
            row.put("name", m.get("name"));
            row.put("status", m.get("status"));
            row.put("executionId", m.get("executionId"));
            out.add(row);
        }
        return out;
    }

    public Map<String, Object> reconcileThreeWay() {
        return sidecar.reconcile(taskId, frameworkToolCallMaps(), bridge.evidenceLedger().evidence(taskId));
    }

    public TaskControlService.TaskDisplayInfo syncDisplay() {
        return control.syncAndGetDisplay(taskId);
    }

    public void startBridgeRuntimeForPlatform() {
        bridge.start();
    }

    public StartupRecoveryCoordinator.RecoverySummary runStartupRecovery(boolean attachHook) {
        StartupRecoveryCoordinator recovery = new StartupRecoveryCoordinator(
                db, () -> bridge, tasks, control);
        if (attachHook) {
            recovery.attachArtifactRecoveryHook(reports::recoverPendingOnStartup);
        }
        var summary = recovery.recoverAll(true, db.schemaVersion());
        bindExistingMappingsToBridge();
        return summary;
    }

    public static void await(BooleanSupplier cond, String label, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (!cond.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + label);
            try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }

    @Override
    public void close() {
        try { if (runtime != null) runtime.close(); } catch (RuntimeException ignored) {}
        try { if (harnessBackend != null) harnessBackend.close(); } catch (RuntimeException ignored) {}
        try { if (control != null) control.close(); } catch (RuntimeException ignored) {}
        try { if (tasks != null) tasks.close(); } catch (RuntimeException ignored) {}
        try { if (bridge != null) bridge.close(); } catch (RuntimeException ignored) {}
        try { if (db != null) db.close(); } catch (RuntimeException ignored) {}
        try { if (lock != null) lock.close(); } catch (RuntimeException ignored) {}
    }
}
