package local.agentpannel.fault;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.tool.ToolCallInterceptor;
import io.agentscope.durable.DurableTypes.ToolExecutionView;
import io.agentscope.durable.DurableTypes.TurnStatus;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CommandDispatcher;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.application.StartupRecoveryCoordinator;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.delivery.ArtifactFilePublisher;
import local.agentpannel.delivery.CredentialLeakScanner;
import local.agentpannel.delivery.DeterministicReportBuilder;
import local.agentpannel.delivery.ReportService;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewException;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.ConfirmationLifecycleObserver;
import local.agentpannel.runtime.agentscope.TaskSurfaceModel;
import local.agentpannel.task.TaskToolSurface;

/**
 * Test-only child JVM entry point. Never calls Runtime.halt or System.exit on fault scenarios: it
 * writes a forced checkpoint marker and blocks until the external controller kills the OS process.
 */
public final class ExternalCrashChildMain {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    private static final BusinessBatchValidator VALIDATOR = new BusinessBatchValidator() {
        @Override
        public String resolveDataVersion(String batchId, String requestedDataVersion) {
            if (!BatchDataset.B01_ID.equals(batchId)) {
                throw new ReviewException(ReviewException.Code.NOT_FOUND, "batch not found");
            }
            return BatchDataset.B01_VERSION;
        }
    };

    private static final class Env implements AutoCloseable {
        final Path workspace;
        final WorkspaceLock lock;
        final BusinessDatabase db;
        AgentScopeBridge bridge;
        TaskService tasks;
        TaskControlService control;
        ReportService reports;

        Env(Path ws, WorkspaceLock lock, BusinessDatabase db) {
            this.workspace = ws;
            this.lock = lock;
            this.db = db;
        }

        void openRuntime(ReviewDataSource source, List<ToolCallInterceptor> interceptors, boolean openReports) {
            AgentScopeBridgeConfig cfg = new AgentScopeBridgeConfig(
                    workspace.resolve("durable"), workspace.resolve("agent-workspace"), workspace.resolve("app"),
                    Duration.ofSeconds(5), 100, 2, false, Duration.ofSeconds(2));
            bridge = AgentScopeBridge.openSqlite(db, cfg, new TaskSurfaceModel(),
                    source != null ? source : BatchDataset.b01V1(), ConfirmationLifecycleObserver.NOOP, interceptors);
            bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
            tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR);
            control = new TaskControlService(db, bridge, new CommandDispatcher(8));
            tasks.attachProjectionAndControl(tasks.platformProjection(), control);
            tasks.restoreMappedTasksFromDatabase();
            if (openReports) {
                reports = new ReportService(db, () -> bridge, BatchDataset.b01V1(), tasks,
                        CredentialLeakScanner.createDefault(), false);
            }
        }

        void awaitAllTurnsSucceeded() throws Exception {
            for (TaskRecord t : tasks.listAllTasks()) {
                if (t.turnId() == null) continue;
                var turn = bridge.turn(t.taskId());
                if (turn.status().status() != TurnStatus.SUCCEEDED) {
                    turn.await(Duration.ofSeconds(30)).toCompletableFuture().get(35, TimeUnit.SECONDS);
                }
            }
        }

        void startupRecover(boolean attachArtifactHook) {
            bridge.start();
            StartupRecoveryCoordinator recovery = new StartupRecoveryCoordinator(db, () -> bridge, tasks, control);
            if (attachArtifactHook && reports != null) {
                recovery.attachArtifactRecoveryHook(reports::recoverPendingOnStartup);
            }
            recovery.recoverAll(true, db.schemaVersion());
        }

        @Override
        public void close() {
            try { if (tasks != null) tasks.close(); } catch (RuntimeException ignored) {}
            try { if (control != null) control.close(); } catch (RuntimeException ignored) {}
            try { if (bridge != null) bridge.close(); } catch (RuntimeException ignored) {}
            try { db.close(); } catch (RuntimeException ignored) {}
            try { lock.close(); } catch (RuntimeException ignored) {}
        }
    }

    public static void main(String[] args) throws Exception {
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> {
            e.printStackTrace(System.err);
            System.err.flush();
            Runtime.getRuntime().halt(120);
        });
        Path workspace = Path.of(args[0]);
        String mode = args[1];
        Path marker = Path.of(args[args.length - 1]);
        String arg3 = args.length > 3 ? args[2] : "";
        String arg4 = args.length > 4 ? args[3] : "";

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                Files.writeString(workspace.resolve(ExternalCrashController.SHUTDOWN_HOOK_SENTINEL),
                        "graceful-shutdown-hook ran at " + Instant.now()
                                + " pid=" + ProcessHandle.current().pid() + "\n",
                        StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (Throwable ignored) {
            }
        }, "test-shutdown-hook-sentinel"));

        switch (mode) {
            case "t05-crash" -> runT05Crash(workspace, marker);
            case "t05-recover" -> runT05Recover(workspace, arg3);
            case "db08-crash" -> runDb08Crash(workspace, marker);
            case "db08-verify" -> runDb08Verify(workspace, arg3);
            case "t10-crash" -> runT10Crash(workspace, marker, arg3, arg4);
            case "t10-recover" -> runT10Recover(workspace, arg3, arg4);
            case "t10d-recover" -> runT10dRecover(workspace, arg3);
            case "t11-prepare" -> runT11Prepare(workspace);
            case "t11-crash" -> runT11WindowCrash(workspace, marker, arg3, arg4);
            case "t11-recover" -> runT11Recover(workspace, arg3, arg4);
            case "t11g-corrupt" -> runT11gCorrupt(workspace);
            case "t11h-step" -> runT11hStep(workspace);
            default -> throw new IllegalArgumentException("unknown child mode: " + mode);
        }
    }

    private static void runT05Crash(Path ws, Path marker) throws Exception {
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), false);
            CreateTaskCommand cmd = new CreateTaskCommand("owner-crash", "t05-external-crash-req",
                    "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", TaskToolSurface.REVIEW_ONLY);
            env.tasks.prepareCreate(cmd);
            var outcome = env.tasks.dispatchPrepared(cmd);
            String taskId = env.tasks.getCommand("owner-crash", cmd.requestId()).orElseThrow().taskId();
            writeMarker(marker, "T05_AFTER_FRAMEWORK_ADMIT_BEFORE_T2", ws, taskId, outcome.turnId(),
                    Map.of("requestId", cmd.requestId(), "admittedTurnId", outcome.turnId()));
            blockForever();
        }
    }

    private static void runT05Recover(Path ws, String expectedTurnId) throws Exception {
        Map<String, Object> out = new LinkedHashMap<>();
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            env.startupRecover(true);
            TaskService.RecoveryReport report = env.tasks.recoverUnfinishedCreations();
            var after = env.tasks.getCommand("owner-crash", "t05-external-crash-req").orElseThrow();
            String taskId = after.taskId();
            int turnCount = env.bridge.session(taskId).listTurns(null, 100).items().size();
            var turn = env.bridge.turn(taskId);
            if (turn.status().status() != TurnStatus.SUCCEEDED) {
                turn.await(Duration.ofSeconds(25)).toCompletableFuture().get(30, TimeUnit.SECONDS);
            }
            out.put("startupRecoveredCount", report.recoveredCount());
            out.put("recoveredTurnId", after.turnId());
            out.put("expectedTurnId", expectedTurnId);
            out.put("durableTurnCount", turnCount);
            out.put("turnStatus", turn.status().status().name());
            out.put("modelCallCount", listModelCallCount(turn));
            env.reports.recoverPendingOnStartup();
            var outcome = env.reports.deliver(taskId);
            out.put("deliveryState", env.tasks.getTask(taskId).orElseThrow().deliveryState());
            out.put("delivered", outcome.delivered());
            out.put("artifactId", outcome.artifactId());
            out.put("artifactPhysicalName", outcome.physicalName());
            out.put("artifactSha256", outcome.digest());
            writeJson(ws.resolve("t05-recovery-result.json"), out);
        }
        System.out.println("T05_RECOVER_DONE");
        System.out.flush();
    }

    private static void runDb08Crash(Path ws, Path marker) throws Exception {
        Files.createDirectories(ws.resolve("durable"));
        try (WorkspaceLock lock = WorkspaceLock.acquire(ws);
             BusinessDatabase db = BusinessDatabase.open(ws)) {
            db.migrate();
            try (Connection c = db.openWriteConnection()) {
                c.setAutoCommit(false);
                try (Statement st = c.createStatement()) {
                    st.executeUpdate("CREATE TABLE db08_committed_probe (id TEXT PRIMARY KEY, payload TEXT NOT NULL)");
                    st.executeUpdate("CREATE TABLE db08_uncommitted_probe (id TEXT PRIMARY KEY, payload TEXT NOT NULL)");
                    st.executeUpdate("CREATE TABLE db08_big_uncommitted (n INTEGER PRIMARY KEY, payload TEXT)");
                    st.executeUpdate("INSERT INTO db08_committed_probe(id, payload) VALUES ('committed-A', 'tx-A-durable-payload')");
                    st.executeUpdate("INSERT INTO db08_committed_probe(id, payload) VALUES ('committed-A2', 'tx-A-second-row')");
                }
                c.commit();
            }
            try (Connection c = db.openWriteConnection()) {
                c.setAutoCommit(false);
                try (Statement st = c.createStatement()) {
                    st.executeUpdate("PRAGMA cache_size = -2048");
                    String big = "b".repeat(8192);
                    for (int i = 0; i < 8000; i++) {
                        st.executeUpdate("INSERT INTO db08_big_uncommitted(n, payload) VALUES (" + i + ", '" + big + "')");
                    }
                    st.executeUpdate("INSERT INTO db08_uncommitted_probe(id, payload) VALUES ('uncommitted-B', 'must-not-survive')");
                }
                Path wal = ws.resolve("app/business.db-wal");
                Path shm = ws.resolve("app/business.db-shm");
                Map<String, Object> extra = new LinkedHashMap<>();
                extra.put("walExists", Files.exists(wal));
                extra.put("walSize", Files.exists(wal) ? Files.size(wal) : 0L);
                extra.put("shmExists", Files.exists(shm));
                extra.put("shmSize", Files.exists(shm) ? Files.size(shm) : 0L);
                writeMarker(marker, "DB08_UNCOMMITTED_TX_B_OPEN", ws, "db08-task", "db08-turn", extra);
                blockForever();
            }
        }
    }

    private static void runDb08Verify(Path ws, String crashedSnapshotPath) throws Exception {
        Map<String, Object> out = new LinkedHashMap<>();
        int committedA;
        int committedA2;
        int uncommittedProbe;
        int bigRows;
        String integrity;
        try (WorkspaceLock lock = WorkspaceLock.acquire(ws);
             BusinessDatabase db = BusinessDatabase.open(ws)) {
            db.migrate();
            committedA = scalar(db, "SELECT count(*) FROM db08_committed_probe WHERE id='committed-A' AND payload='tx-A-durable-payload'");
            committedA2 = scalar(db, "SELECT count(*) FROM db08_committed_probe WHERE id='committed-A2'");
            uncommittedProbe = scalar(db, "SELECT count(*) FROM db08_uncommitted_probe");
            bigRows = scalar(db, "SELECT count(*) FROM db08_big_uncommitted");
            integrity = db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery("PRAGMA integrity_check")) {
                    rs.next();
                    return rs.getString(1);
                }
            });
        }
        Path crashedApp = Path.of(crashedSnapshotPath).resolve("app");
        Path crashedDurable = Path.of(crashedSnapshotPath).resolve("durable");
        out.put("crashedDurableDirExists", Files.isDirectory(crashedDurable));
        if (Files.isDirectory(crashedDurable)) {
            try (var stream = Files.list(crashedDurable)) {
                out.put("crashedDurableFileCount", stream.count());
            }
        }
        out.put("committedA", committedA);
        out.put("committedA2", committedA2);
        out.put("uncommittedProbeRows", uncommittedProbe);
        out.put("bigUncommittedRows", bigRows);
        out.put("integrityCheck", integrity);
        out.put("crashedBusinessDbExists", Files.exists(crashedApp.resolve("business.db")));
        out.put("crashedWalExists", Files.exists(crashedApp.resolve("business.db-wal")));
        out.put("crashedWalSize", Files.exists(crashedApp.resolve("business.db-wal"))
                ? Files.size(crashedApp.resolve("business.db-wal")) : 0L);
        out.put("crashedShmExists", Files.exists(crashedApp.resolve("business.db-shm")));
        writeJson(ws.resolve("db08-verify-result.json"), out);
        System.out.println("DB08_VERIFY_DONE");
        System.out.flush();
    }

    private static int scalar(BusinessDatabase db, String sql) {
        Integer n = db.readExecutor().query(c -> {
            try (var rs = c.createStatement().executeQuery(sql)) {
                rs.next();
                return rs.getInt(1);
            }
        });
        return n == null ? 0 : n;
    }

    private static void runT10Crash(Path ws, Path marker, String subcase, String sidecarPathStr) throws Exception {
        ExternalToolAuditSidecar sidecar = new ExternalToolAuditSidecar(Path.of(sidecarPathStr));
        String targetTool = "t10-a".equals(subcase) ? ReviewTools.LOOKUP_BATCH : ReviewTools.CHECK_BATCH;
        final String[] taskIdHolder = new String[1];

        ToolCallInterceptor interceptor = (invocation, next) -> {
            if (!invocation.toolName().equals(targetTool)) {
                return next.apply(invocation);
            }
            String turnId = invocation.runtimeContext() != null ? invocation.runtimeContext().getTurnId() : null;
            String runId = invocation.runtimeContext() != null ? invocation.runtimeContext().getRunId() : null;
            String callId = null;
            Object ctxObj = invocation.runtimeContext() != null ? invocation.runtimeContext().get(ToolUseBlock.class) : null;
            if (ctxObj instanceof ToolUseBlock tub) {
                callId = tub.getId();
            }
            if (callId == null && invocation.runtimeContext() != null) {
                Object byKey = invocation.runtimeContext().get("tool.call_context");
                if (byKey instanceof ToolUseBlock tub2) callId = tub2.getId();
            }
            if (callId == null && invocation.runtimeContext() != null) {
                Object recorder = invocation.runtimeContext().get("agentscope.journal.recorder");
                if (recorder != null) {
                    try {
                        var f = recorder.getClass().getDeclaredField("actionIds");
                        f.setAccessible(true);
                        Object mapObj = f.get(recorder);
                        if (mapObj instanceof Map<?, ?> m) {
                            for (Object k : m.keySet()) {
                                String candidate = String.valueOf(k);
                                if (candidate != null && !candidate.isBlank()) {
                                    callId = candidate;
                                    break;
                                }
                            }
                        }
                    } catch (Exception ignored) {
                    }
                }
            }
            String resolvedCallId = callId != null ? callId : "call-" + System.nanoTime();
            Object execObj = invocation.runtimeContext() != null ? invocation.runtimeContext().get("durable.executionId") : null;
            String executionId = execObj != null ? String.valueOf(execObj) : ("native-" + resolvedCallId);
            boolean simulatedExternalEffect = "t10-b".equals(subcase);
            Map<String, Object> entered = sidecar.enter(
                    taskIdHolder[0], turnId, runId, resolvedCallId, executionId, 1, simulatedExternalEffect);
            String recordId = (String) entered.get("recordId");
            try {
                if ("t10-a".equals(subcase)) {
                    writeMarker(marker, "T10_A_ENTERED_BEFORE_EFFECT", ws, taskIdHolder[0], turnId,
                            toolExtra(invocation.toolName(), resolvedCallId, executionId, recordId, subcase));
                    blockForever();
                }
                var result = next.apply(invocation).block(Duration.ofSeconds(15));
                if (result == null) {
                    throw new IllegalStateException("tool returned null result");
                }
                sidecar.effectCommitted(recordId, simulatedExternalEffect);
                if ("t10-b".equals(subcase)) {
                    writeMarker(marker, "T10_B_EFFECT_COMMITTED_BEFORE_RETURN", ws, taskIdHolder[0], turnId,
                            toolExtra(invocation.toolName(), resolvedCallId, executionId, recordId, subcase));
                    blockForever();
                }
                sidecar.returned(recordId, simulatedExternalEffect);
                if ("t10-c".equals(subcase)) {
                    writeMarker(marker, "T10_C_TOOL_RETURNED_BEFORE_FRAMEWORK_COMMIT", ws, taskIdHolder[0], turnId,
                            toolExtra(invocation.toolName(), resolvedCallId, executionId, recordId, subcase));
                    blockForever();
                }
                return reactor.core.publisher.Mono.just(result);
            } catch (RuntimeException e) {
                return reactor.core.publisher.Mono.error(e);
            }
        };

        try (Env env = newEnv(ws)) {
            env.openRuntime(BatchDataset.b01V1(), List.of(interceptor), false);
            CreateTaskCommand cmd = new CreateTaskCommand("owner-1", "t10-" + subcase + "-create",
                    "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", TaskToolSurface.REVIEW_ONLY);
            String taskId = env.tasks.prepareCreate(cmd).taskId();
            taskIdHolder[0] = taskId;
            env.tasks.dispatchPrepared(cmd);
            // Start the deferred Durable runtime explicitly without writing T2 turnId to business DB
            // so T10 tool windows execute while business projection remains gated/observed.
            env.bridge.start();
            if ("t10-d".equals(subcase)) {
                long deadline = System.currentTimeMillis() + 60_000;
                while (System.currentTimeMillis() < deadline) {
                    try {
                        var turn = env.bridge.turn(taskId);
                        TurnStatus st = turn.status().status();
                        int businessProjectionRows = scalar(env.db,
                                "SELECT count(*) FROM execution_record WHERE task_id='" + taskId + "'");
                        int artifacts = scalar(env.db,
                                "SELECT count(*) FROM artifact WHERE task_id='" + taskId + "'");
                        if (st == TurnStatus.SUCCEEDED) {
                            int modelCalls = listModelCallCount(turn);
                            Map<String, Object> extra = new LinkedHashMap<>();
                            extra.put("frameworkTurnStatus", st.name());
                            extra.put("frameworkModelCallCountBeforeCrash", modelCalls);
                            extra.put("businessExecutionRecordRowsBeforeCrash", businessProjectionRows);
                            extra.put("artifactRowsBeforeCrash", artifacts);
                            writeMarker(marker, "T10_D_FRAMEWORK_COMMITTED_TURN_SUCCEEDED_BEFORE_BUSINESS_PROJECTION",
                                    ws, taskId, turn.turnId(), extra);
                            blockForever();
                        }
                    } catch (RuntimeException ignored) {
                    }
                    Thread.sleep(20);
                }
                throw new IllegalStateException("Timed out waiting for T10-D Turn SUCCEEDED");
            }
            blockForever();
        }
    }

    private static Map<String, Object> toolExtra(String name, String callId, String execId, String recordId, String subcase) {
        Map<String, Object> extra = new LinkedHashMap<>();
        extra.put("toolName", name);
        extra.put("toolCallId", callId);
        extra.put("executionId", execId);
        extra.put("sidecarRecordId", recordId);
        extra.put("subcase", subcase);
        return extra;
    }

    private static void runT10Recover(Path ws, String subcase, String sidecarPathStr) throws Exception {
        ExternalToolAuditSidecar sidecar = new ExternalToolAuditSidecar(Path.of(sidecarPathStr));
        Map<String, Object> summary = new LinkedHashMap<>();
        int sideCountBefore = sidecar.currentStates().size();
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            env.startupRecover(true);
            String taskId = env.tasks.listAllTasks().get(0).taskId();
            Thread.sleep(1500);
            TaskControlService.TaskDisplayInfo display = env.control.syncAndGetDisplay(taskId);
            List<Map<String, Object>> frameworkTools = frameworkToolCallsForTask(env.bridge, taskId);
            List<ReviewDeliveryValidator.ToolEvidence> ledger = env.bridge.evidenceLedger().evidence(taskId);
            Map<String, Object> threeWay = sidecar.reconcile(taskId, frameworkTools, ledger);
            summary.put("subcase", subcase);
            summary.put("taskId", taskId);
            summary.put("turnId", display.turnId());
            summary.put("turnStatus", env.bridge.turn(taskId).status().status().name());
            summary.put("turnWaitingKey", env.bridge.turn(taskId).status().waiting() != null
                    ? String.valueOf(env.bridge.turn(taskId).status().waiting().key()) : null);
            summary.put("progressBlockers", env.bridge.turn(taskId).progress().blockers().stream()
                    .map(b -> String.valueOf(b.kind())).toList());
            summary.put("displayStatus", display.displayStatus().name());
            summary.put("blockReason", display.blockReason() != null ? display.blockReason().name() : "NONE");
            summary.put("deliveryState", display.deliveryState().name());
            summary.put("allowedActions", display.allowedActions());
            summary.put("threeWayReconciliation", threeWay);
            summary.put("sidecarStateDeltaDuringRecovery", sidecar.currentStates().size() - sideCountBefore);
        }
        writeJson(ws.resolve("t10-recovery-summary.json"), summary);
        System.out.println("T10_RECOVER_DONE " + subcase);
        System.out.flush();
    }

    private static void runT10dRecover(Path ws, String sidecarPathStr) throws Exception {
        ExternalToolAuditSidecar sidecar = new ExternalToolAuditSidecar(Path.of(sidecarPathStr));
        int sideStateCountBefore = sidecar.currentStates().size();
        Map<String, Object> summary = new LinkedHashMap<>();
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            String taskId = env.tasks.listAllTasks().get(0).taskId();
            var projected = env.tasks.platformProjection().syncFrameworkEvents(taskId);
            env.tasks.recoverUnfinishedCreations();
            env.bridge.start();
            env.reports.recoverPendingOnStartup();
            var outcome = env.reports.deliver(taskId);
            TaskControlService.TaskDisplayInfo display = env.control.syncAndGetDisplay(taskId);
            List<Map<String, Object>> frameworkTools = frameworkToolCallsForTask(env.bridge, taskId);
            var turn = env.bridge.turn(taskId);
            summary.put("subcase", "t10-d");
            summary.put("taskId", taskId);
            summary.put("turnStatus", turn.status().status().name());
            summary.put("frameworkModelCallCountAfterRecover", listModelCallCount(turn));
            summary.put("projectedResult", projected.toString());
            summary.put("businessExecutionRecordRowsAfter", scalar(env.db,
                    "SELECT count(*) FROM execution_record WHERE task_id='" + taskId + "'"));
            summary.put("delivered", outcome.delivered());
            summary.put("deliveryState", display.deliveryState().name());
            summary.put("artifactId", outcome.artifactId());
            summary.put("artifactSha256", outcome.digest());
            summary.put("sidecarCallsDeltaAfterRestart", sidecar.currentStates().size() - sideStateCountBefore);
            summary.put("threeWayReconciliation", sidecar.reconcile(taskId, frameworkTools, env.bridge.evidenceLedger().evidence(taskId)));
        }
        writeJson(ws.resolve("t10-recovery-summary.json"), summary);
        System.out.println("T10_D_RECOVER_DONE");
        System.out.flush();
    }

    private static List<Map<String, Object>> frameworkToolCallsForTask(AgentScopeBridge bridge, String taskId) {
        List<Map<String, Object>> out = new ArrayList<>();
        try {
            var turn = bridge.turn(taskId);
            var events = turn.listEvents(null, 2000).events();
            Map<String, Map<String, Object>> byCall = new LinkedHashMap<>();
            for (var ev : events) {
                if ("tool.call.updated".equals(ev.type()) && ev.data() != null) {
                    String callId = ev.data().path("callId").asText(ev.data().path("toolCallId").asText(null));
                    if (callId != null && !callId.isBlank() && !"null".equals(callId)) {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("callId", callId);
                        m.put("status", ev.data().path("status").asText());
                        byCall.put(callId, m);
                    }
                }
            }
            for (var entry : byCall.entrySet()) {
                try {
                    ToolExecutionView view = turn.getToolCall(entry.getKey());
                    if (view != null) {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("callId", view.callId());
                        m.put("executionId", view.executionId());
                        m.put("name", view.name());
                        m.put("status", view.status().name());
                        m.put("applied", view.applied());
                        out.add(m);
                        continue;
                    }
                } catch (RuntimeException ignored) {
                }
                out.add(entry.getValue());
            }
        } catch (RuntimeException ignored) {
        }
        return out;
    }

    private static Env newEnv(Path ws) throws Exception {
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        return new Env(ws, lock, db);
    }

    private static void writeMarker(Path marker, String checkpoint, Path ws, String taskId, String turnId, Map<String, Object> extra)
            {
        try {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("pid", ProcessHandle.current().pid());
            data.put("checkpoint", checkpoint);
            data.put("taskId", taskId != null ? taskId : "unknown");
            data.put("turnId", turnId != null ? turnId : "pending");
            data.put("occurredAt", Instant.now().toString());
            data.put("workspace", ws.toString());
            data.put("extra", extra);
            ExternalCrashController.writeJsonForced(marker, data);
        } catch (Exception e) {
            throw new IllegalStateException("unable to write checkpoint marker", e);
        }
    }

    private static void blockForever() {
        try {
            System.out.println("BLOCKING_AT_CHECKPOINT_PID=" + ProcessHandle.current().pid());
            System.out.flush();
            new CountDownLatch(1).await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void writeJson(Path path, Object value) throws Exception {
        ExternalCrashController.writeJsonForced(path, value);
    }

    private static void runT11Prepare(Path ws) throws Exception {
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            CreateTaskCommand cmd = new CreateTaskCommand("owner-1", "t11-seed-" + System.nanoTime(),
                    "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", TaskToolSurface.REVIEW_ONLY);
            String taskId = env.tasks.createTask(cmd).taskId();
            var turn = env.bridge.turn(taskId);
            turn.await(Duration.ofSeconds(25)).toCompletableFuture().get(30, TimeUnit.SECONDS);
            var initial = env.reports.deliver(taskId);
            if (!initial.delivered()) {
                throw new AssertionError("Seed report delivery failed: " + initial);
            }
            byte[] canonicalBytes = Files.readAllBytes(env.reports.publisher().targetFileFor(initial.physicalName()));
            Files.write(ws.resolve("t11-canonical-report.md"), canonicalBytes);
            String canonicalSha = DeterministicReportBuilder.sha256Hex(canonicalBytes);
            env.db.writer().submitInternal("t11-reset-registration", taskId, c -> {
                c.createStatement().executeUpdate("DELETE FROM artifact WHERE task_id='" + taskId + "'");
                c.createStatement().executeUpdate("DELETE FROM delivery_intent WHERE task_id='" + taskId + "'");
                c.createStatement().executeUpdate("DELETE FROM artifact_audit WHERE task_id='" + taskId + "'");
                c.createStatement().executeUpdate("UPDATE task SET delivery_state='PREPARING', block_reason='NONE' WHERE task_id='" + taskId + "'");
                return null;
            });
            try (var s = Files.list(ws.resolve("artifacts"))) {
                for (Path f : s.toList()) {
                    Files.deleteIfExists(f);
                }
            }
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("taskId", taskId);
            m.put("turnId", turn.turnId());
            m.put("canonicalSha256", canonicalSha);
            m.put("canonicalSize", canonicalBytes.length);
            writeJson(ws.resolve("t11-seed.json"), m);
        }
        System.out.println("T11_PREPARED");
        System.out.flush();
    }

    private static void runT11WindowCrash(Path ws, Path marker, String subcase, String sidecarPathStr) throws Exception {
        new ExternalToolAuditSidecar(Path.of(sidecarPathStr));
        Map<String, Object> seed = MAPPER.readValue(ws.resolve("t11-seed.json").toFile(), Map.class);
        String taskId = String.valueOf(seed.get("taskId"));
        String turnId = String.valueOf(seed.get("turnId"));
        byte[] canonical = Files.readAllBytes(ws.resolve("t11-canonical-report.md"));
        String canonicalSha = DeterministicReportBuilder.sha256Hex(canonical);

        if ("T11-G".equals(subcase)) {
            try (Env env = newEnv(ws)) {
                env.openRuntime(null, List.of(), true);
                env.awaitAllTurnsSucceeded();
                var out = env.reports.deliver(taskId);
                if (!out.delivered()) {
                    throw new IllegalStateException("T11-G seed redeliver failed: " + out.code() + " " + out.reason());
                }
                Path target = env.reports.publisher().targetFileFor(out.physicalName());
                Files.move(target, ws.resolve("moved-away-original-" + target.getFileName()));
                writeMarker(marker, "T11_G_MISSING_AFTER_MOVE", ws, taskId, turnId,
                        Map.of("originalPhysical", out.physicalName(), "expectedSha256", out.digest()));
                blockForever();
            }
            return;
        }

        if ("T11-F".equals(subcase)) {
            runT11fConcurrentCandidates(ws, marker, taskId, turnId, canonical);
            return;
        }

        ReportService.Stage targetStage = switch (subcase) {
            case "T11-A" -> ReportService.Stage.INTENT_RECORDED;
            case "T11-B" -> ReportService.Stage.TEMP_WRITE_STARTED;
            case "T11-C" -> ReportService.Stage.TEMP_VERIFIED;
            case "T11-D" -> ReportService.Stage.TARGET_LINKED;
            case "T11-E" -> ReportService.Stage.REGISTRATION_COMMITTED;
            default -> throw new IllegalArgumentException("unsupported t11 subcase " + subcase);
        };

        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            env.awaitAllTurnsSucceeded();
            String rev = env.tasks.getTask(taskId).orElseThrow().inputRevision();
            env.reports.setStageObserver(ctx -> {
                if (ctx.stage() != targetStage) return;
                try {
                    Map<String, Object> extra = new LinkedHashMap<>();
                    extra.put("intentId", ctx.intentId());
                    extra.put("tempPhysicalName", ctx.tempPhysicalName());
                    extra.put("targetPhysicalName", ctx.targetPhysicalName());
                    extra.put("canonicalSha256", canonicalSha);
                    if (subcase.equals("T11-B")) {
                        Path temp = env.reports.publisher().tempFileFor(ctx.tempPhysicalName());
                        byte[] half = java.util.Arrays.copyOf(ctx.candidateBytes(), Math.max(16, ctx.candidateBytes().length / 3));
                        try (FileChannel ch = FileChannel.open(temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                            ch.write(ByteBuffer.wrap(half));
                            ch.force(true);
                        }
                        extra.put("halfSize", half.length);
                        extra.put("fullSize", ctx.candidateBytes().length);
                    } else if (subcase.equals("T11-E")) {
                        var art = env.reports.findArtifact(taskId, ReportService.KIND_REPORT, rev);
                        extra.put("artifactId", art != null ? art.artifactId() : null);
                        extra.put("registeredSha256", art != null ? art.digest() : canonicalSha);
                    } else if (subcase.equals("T11-C") || subcase.equals("T11-D")) {
                        Path checkFile = Files.exists(env.reports.publisher().tempFileFor(ctx.tempPhysicalName()))
                                ? env.reports.publisher().tempFileFor(ctx.tempPhysicalName())
                                : env.reports.publisher().targetFileFor(ctx.targetPhysicalName());
                        extra.put("mtimeAtCheckpoint", Files.getLastModifiedTime(checkFile).toMillis());
                    }
                    writeMarker(marker, subcase + "_CHECKPOINT", ws, taskId, turnId, extra);
                    blockForever();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            env.reports.publishCandidateBytes(taskId, rev, canonical, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
        }
    }

    private static void runT11fConcurrentCandidates(Path ws, Path marker, String taskId, String turnId, byte[] canonicalA) throws Exception {
        byte[] canonicalB = (new String(canonicalA, StandardCharsets.UTF_8)
                + "\n<!-- concurrent-conflicting-candidate-b -->\n").getBytes(StandardCharsets.UTF_8);
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            String rev = env.tasks.getTask(taskId).orElseThrow().inputRevision();
            ReportService svcA = new ReportService(env.db, () -> env.bridge, BatchDataset.b01V1(), env.tasks,
                    CredentialLeakScanner.createDefault(), false);
            ReportService svcB = new ReportService(env.db, () -> env.bridge, BatchDataset.b01V1(), env.tasks,
                    CredentialLeakScanner.createDefault(), false);
            CyclicBarrier barrier = new CyclicBarrier(2);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            ReportService.ReportOutcome ra;
            ReportService.ReportOutcome rb;
            try {
                var fa = pool.submit(() -> {
                    try { barrier.await(10, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
                    return svcA.publishCandidateBytes(taskId, rev, canonicalA, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
                });
                var fb = pool.submit(() -> {
                    try { barrier.await(10, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
                    return svcB.publishCandidateBytes(taskId, rev, canonicalB, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
                });
                ra = fa.get(20, TimeUnit.SECONDS);
                rb = fb.get(20, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }
            var registered = env.reports.findArtifact(taskId, ReportService.KIND_REPORT, rev);
            Map<String, Object> extra = new LinkedHashMap<>();
            extra.put("outcomeACode", ra.code());
            extra.put("outcomeBCode", rb.code());
            extra.put("outcomeADelivered", ra.delivered());
            extra.put("outcomeBDelivered", rb.delivered());
            extra.put("registeredSha256", registered != null ? registered.digest() : "none");
            extra.put("registeredPhysicalName", registered != null ? registered.physicalName() : "none");
            extra.put("expectedASha256", DeterministicReportBuilder.sha256Hex(canonicalA));
            extra.put("expectedBSha256", DeterministicReportBuilder.sha256Hex(canonicalB));
            writeMarker(marker, "T11_F_CONCURRENT_PUBLISH_RESOLVED", ws, taskId, turnId, extra);
            blockForever();
        }
    }

    private static void runT11gCorrupt(Path ws) throws Exception {
        Map<String, Object> seed = MAPPER.readValue(ws.resolve("t11-seed.json").toFile(), Map.class);
        String taskId = String.valueOf(seed.get("taskId"));
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            var out = env.reports.deliver(taskId);
            Path target = env.reports.publisher().targetFileFor(out.physicalName());
            byte[] tampered = "T11-G-TAMPERED-BYTES-DO-NOT-OVERWRITE".getBytes(StandardCharsets.UTF_8);
            Files.write(target, tampered, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            writeJson(ws.resolve("t11g-tamper-info.json"), Map.of(
                    "tamperedSha256", DeterministicReportBuilder.sha256Hex(tampered),
                    "physicalName", out.physicalName(),
                    "artifactId", out.artifactId()));
        }
        System.out.println("T11G_CORRUPTED");
        System.out.flush();
    }

    private static void runT11Recover(Path ws, String subcase, String sidecarPathStr) throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        new ExternalToolAuditSidecar(Path.of(sidecarPathStr));
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            env.awaitAllTurnsSucceeded();
            int modelBefore = countModelUsage(env.db);
            Map<String, Object> seed = MAPPER.readValue(ws.resolve("t11-seed.json").toFile(), Map.class);
            String taskId = String.valueOf(seed.get("taskId"));
            int evidenceBefore = env.bridge.evidenceLedger().evidence(taskId).size();
            String rev = env.tasks.getTask(taskId).orElseThrow().inputRevision();

            if ("T11-F".equals(subcase)) {
                var rec = env.reports.recoverPendingOnStartup();
                var art = env.reports.findArtifact(taskId, ReportService.KIND_REPORT, rev);
                result.put("artifactCount", countArtifactRows(env.db, taskId));
                result.put("registeredDigest", art != null ? art.digest() : null);
                result.put("registeredPhysicalName", art != null ? art.physicalName() : null);
                result.put("recoverCode", rec.get(taskId) != null ? rec.get(taskId).code() : null);
            } else if ("T11-G".equals(subcase)) {
                env.reports.recoverPendingOnStartup();
                var direct = env.reports.deliver(taskId);
                TaskRecord row = env.tasks.getTask(taskId).orElseThrow();
                TaskControlService.TaskDisplayInfo disp = env.control.syncAndGetDisplay(taskId);
                Path oldFile = env.reports.publisher().artifactsDir().resolve(direct.physicalName());
                result.put("code", direct.code());
                result.put("matrixCase", direct.matrixCase());
                result.put("deliveryState", row.deliveryState());
                result.put("blockReason", row.blockReason());
                result.put("displayStatus", disp.displayStatus().name());
                result.put("originalPathExists", Files.exists(oldFile));
                result.put("originalPathReadableByDownloader", direct.delivered());
            } else {
                Path expectedTarget = env.reports.publisher().targetFileFor(
                        env.reports.publisher().targetPhysicalName(taskId, ReportService.KIND_REPORT, rev));
                long mtimeBefore = Files.exists(expectedTarget) ? Files.getLastModifiedTime(expectedTarget).toMillis() : 0;
                var rec = env.reports.recoverPendingOnStartup();
                var first = env.reports.deliver(taskId);
                var second = env.reports.deliver(taskId);
                result.put("firstMatrixCase", first.matrixCase());
                result.put("secondMatrixCase", second.matrixCase());
                result.put("recoveredMatrixCase", rec.get(taskId) != null ? rec.get(taskId).matrixCase() : null);
                result.put("delivered", first.delivered() && second.delivered());
                result.put("artifactCount", countArtifactRows(env.db, taskId));
                result.put("physicalName", first.physicalName());
                result.put("digest", first.digest());
                result.put("firstCode", first.code());
                result.put("firstReason", first.reason());
                Path file = env.reports.publisher().targetFileFor(first.physicalName());
                result.put("shaMatchesFile", first.digest().equals(DeterministicReportBuilder.sha256Hex(Files.readAllBytes(file))));
                result.put("samePhysicalAcrossRepeats", first.physicalName().equals(second.physicalName()));
                if (subcase.equals("T11-D")) {
                    result.put("targetMtimeUnchanged", mtimeBefore == Files.getLastModifiedTime(file).toMillis());
                }
                try (var s = Files.list(env.reports.publisher().artifactsDir())) {
                    result.put("remainingDotTempFiles", s.filter(p -> p.getFileName().toString().startsWith(".")).count());
                }
            }
            int modelAfter = countModelUsage(env.db);
            int evidenceAfter = env.bridge.evidenceLedger().evidence(taskId).size();
            result.put("modelCallsDelta", modelAfter - modelBefore);
            result.put("toolCallsDelta", evidenceAfter - evidenceBefore);
            result.put("taskId", taskId);
            result.put("turnId", seed.get("turnId"));
            writeJson(ws.resolve("t11-recovery-result.json"), result);
        }
        System.out.println("T11_RECOVER_DONE " + subcase);
        System.out.flush();
    }

    private static int countModelUsage(BusinessDatabase db) {
        return scalar(db, "SELECT count(*) FROM model_usage_record");
    }

    private static int listModelCallCount(io.agentscope.durable.DurableTurn turn) {
        int total = 0;
        try {
            for (var run : turn.listRuns(null, 100).items()) {
                total += turn.listModelCalls(run.runId(), null, null, 100).items().size();
            }
        } catch (RuntimeException ignored) {
        }
        return total;
    }

    private static int countArtifactRows(BusinessDatabase db, String taskId) {
        return scalar(db, "SELECT count(*) FROM artifact WHERE task_id='" + taskId + "'");
    }

    private static void runT11hStep(Path ws) throws Exception {
        Map<String, Object> summary = new LinkedHashMap<>();
        try (Env env = newEnv(ws)) {
            env.openRuntime(null, List.of(), true);
            env.awaitAllTurnsSucceeded();
            Map<String, Object> seed = MAPPER.readValue(ws.resolve("t11-seed.json").toFile(), Map.class);
            String taskId = String.valueOf(seed.get("taskId"));
            int modelBefore = listModelCallCount(env.bridge.turn(taskId));
            int evidenceBefore = env.bridge.evidenceLedger().evidence(taskId).size();
            env.tasks.platformProjection().syncFrameworkEvents(taskId);
            TaskControlService.TaskDisplayInfo before = env.control.syncAndGetDisplay(taskId);
            summary.put("beforeStatus", before.displayStatus().name());
            summary.put("beforeDeliveryState", before.deliveryState().name());
            // Trigger physical verification (same as download/read path) so R6 marks DELIVERY_FAILED
            // before controlled retryDelivery on first pass.
            var probe = env.reports.deliver(taskId);
            TaskRecord freshRow = env.tasks.getTask(taskId).orElseThrow();
            summary.put("probeDelivered", probe.delivered());
            summary.put("deliveryStateAfterPhysicalProbe", freshRow.deliveryState());
            if (DeliveryState.DELIVERY_FAILED.name().equals(freshRow.deliveryState())) {
                var retry = env.reports.retryDelivery(taskId);
                summary.put("actionTaken", "physicalProbeThenRetryDelivery");
                summary.put("delivered", retry.delivered());
                summary.put("physicalName", retry.physicalName());
                summary.put("digest", retry.digest());
            } else {
                var outcome = env.reports.deliver(taskId);
                summary.put("actionTaken", "deliver");
                summary.put("delivered", outcome.delivered());
                summary.put("physicalName", outcome.physicalName());
                summary.put("digest", outcome.digest());
            }
            var readAgain = env.reports.deliver(taskId);
            summary.put("repeatSamePhysical", summary.get("physicalName").equals(readAgain.physicalName()));
            summary.put("repeatSameDigest", summary.get("digest").equals(readAgain.digest()));
            summary.put("artifactCount", countArtifactRows(env.db, taskId));
            summary.put("modelCallsDelta", listModelCallCount(env.bridge.turn(taskId)) - modelBefore);
            summary.put("toolCallsDelta", env.bridge.evidenceLedger().evidence(taskId).size() - evidenceBefore);
            writeJson(ws.resolve("t11h-step-result.json"), summary);
        }
        System.out.println("T11H_STEP_DONE");
        System.out.flush();
    }
}
