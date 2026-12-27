package local.agentpannel;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CommandDispatcher;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.delivery.CredentialLeakScanner;
import local.agentpannel.delivery.ReportService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewException;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.TaskSurfaceModel;

final class M25ReportTestSupport {
    static final BusinessBatchValidator VALIDATOR = new BusinessBatchValidator() {
        @Override
        public String resolveDataVersion(String batchId, String requestedDataVersion) {
            if (!BatchDataset.B01_ID.equals(batchId)) {
                throw new ReviewException(ReviewException.Code.NOT_FOUND, "batch not found");
            }
            return BatchDataset.B01_VERSION;
        }
    };

    private M25ReportTestSupport() {}

    static final class Env implements AutoCloseable {
        final Path workspace;
        WorkspaceLock lock;
        BusinessDatabase db;
        AgentScopeBridge bridge;
        TaskService tasks;
        TaskControlService control;
        ReportService reports;

        Env(Path workspace, WorkspaceLock lock, BusinessDatabase db, AgentScopeBridge bridge,
            TaskService tasks, TaskControlService control, ReportService reports) {
            this.workspace = workspace;
            this.lock = lock;
            this.db = db;
            this.bridge = bridge;
            this.tasks = tasks;
            this.control = control;
            this.reports = reports;
        }

        @Override
        public void close() {
            if (tasks != null) tasks.close();
            if (bridge != null) bridge.close();
            if (db != null) db.close();
            if (lock != null) lock.close();
        }

        Env reopen(boolean hardLinksDisabled) {
            close();
            lock = WorkspaceLock.acquire(workspace);
            db = BusinessDatabase.open(workspace);
            db.migrate();
            bridge = openBridge(db, workspace, new TaskSurfaceModel());
            tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR);
            control = new TaskControlService(db, bridge, new CommandDispatcher(8));
            tasks.attachProjectionAndControl(tasks.platformProjection(), control);
            reports = new ReportService(db, () -> bridge, BatchDataset.b01V1(), tasks,
                    CredentialLeakScanner.createDefault(), hardLinksDisabled);
            return this;
        }
    }

    private static AgentScopeBridge openBridge(BusinessDatabase db, Path ws, io.agentscope.core.model.Model model) {
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, bridgeConfig(ws), model, BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
        return bridge;
    }

    static AgentScopeBridgeConfig bridgeConfig(Path ws) {
        return new AgentScopeBridgeConfig(
                ws.resolve("durable"), ws.resolve("agent-workspace"), ws.resolve("app"),
                Duration.ofSeconds(5), 100, 2, false);
    }

    static Env openFresh(String name, io.agentscope.core.model.Model model) {
        Path ws = EvidenceSupport.ensureDirectory("m2-5a-workspaces/" + name + "-" + System.nanoTime());
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = openBridge(db, ws, model);
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR);
        TaskControlService control = new TaskControlService(db, bridge, new CommandDispatcher(8));
        tasks.attachProjectionAndControl(tasks.platformProjection(), control);
        ReportService reports = new ReportService(db, () -> bridge, BatchDataset.b01V1(), tasks,
                CredentialLeakScanner.createDefault(), false);
        return new Env(ws, lock, db, bridge, tasks, control, reports);
    }

    static String createExplicitTask(Env env, String requestId, int threshold) {
        return env.tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                "owner-1", requestId, "B01", "v1", threshold, "请核对 B01 v1，显式阈值 " + threshold,
                local.agentpannel.task.TaskToolSurface.REVIEW_ONLY)).taskId();
    }

    static void await(java.util.function.BooleanSupplier cond, String label, long timeoutMs) {
        long deadline = System.nanoTime() + Duration.ofMillis(timeoutMs).toNanos();
        while (!cond.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + label);
            try {
                Thread.sleep(40);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
