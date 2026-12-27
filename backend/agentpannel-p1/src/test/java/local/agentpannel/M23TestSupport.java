package local.agentpannel;

import io.agentscope.core.model.Model;
import java.nio.file.Path;
import java.time.Duration;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewException;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.task.TaskToolSurface;

final class M23TestSupport {
    static final BusinessBatchValidator VALIDATOR = new BusinessBatchValidator() {
        @Override
        public String resolveDataVersion(String batchId, String requestedDataVersion) {
            if (!BatchDataset.B01_ID.equals(batchId)) {
                throw new ReviewException(ReviewException.Code.NOT_FOUND, "batch not found: " + batchId);
            }
            return BatchDataset.B01_VERSION;
        }
    };

    private M23TestSupport() {}

    static AgentScopeBridgeConfig bridgeConfig(Path ws) {
        return new AgentScopeBridgeConfig(
                ws.resolve("durable"), ws.resolve("agent-workspace"), ws.resolve("app"),
                Duration.ofSeconds(5), 100, 2, false);
    }

    static final class Env implements AutoCloseable {
        final WorkspaceLock lock;
        final BusinessDatabase db;
        final AgentScopeBridge bridge;
        final TaskService tasks;
        final TaskControlService control;

        Env(WorkspaceLock lock, BusinessDatabase db, AgentScopeBridge bridge, TaskService tasks, TaskControlService control) {
            this.lock = lock;
            this.db = db;
            this.bridge = bridge;
            this.tasks = tasks;
            this.control = control;
        }

        @Override
        public void close() {
            tasks.close();
            bridge.close();
            db.close();
            lock.close();
        }

        Env reopenWithModel(Model model) {
            Path ws = db.workspace();
            close();
            WorkspaceLock l2 = WorkspaceLock.acquire(ws);
            BusinessDatabase db2 = BusinessDatabase.open(ws);
            db2.migrate();
            AgentScopeBridge b2 = AgentScopeBridge.openSqlite(db2, bridgeConfig(ws), model, BatchDataset.b01V1());
            b2.setAvailableDefinitionVersions(java.util.Set.of(AgentDefinition.DEFINITION_VERSION));
            TaskService ts2 = new TaskService(db2, b2, BatchDataset.b01V1(), VALIDATOR);
            TaskControlService cs2 = new TaskControlService(db2, b2, new local.agentpannel.application.CommandDispatcher(8));
            return new Env(l2, db2, b2, ts2, cs2);
        }

        Env reopenWith(Model model, local.agentpannel.review.ReviewDataSource dataSource) {
            Path ws = db.workspace();
            close();
            WorkspaceLock l2 = WorkspaceLock.acquire(ws);
            BusinessDatabase db2 = BusinessDatabase.open(ws);
            db2.migrate();
            AgentScopeBridge b2 = AgentScopeBridge.openSqlite(db2, bridgeConfig(ws), model, dataSource);
            b2.setAvailableDefinitionVersions(java.util.Set.of(AgentDefinition.DEFINITION_VERSION));
            TaskService ts2 = new TaskService(db2, b2, dataSource, VALIDATOR);
            TaskControlService cs2 = new TaskControlService(db2, b2, new local.agentpannel.application.CommandDispatcher(8));
            return new Env(l2, db2, b2, ts2, cs2);
        }
    }

    static Env openFresh(String name, Model model) {
        Path ws = EvidenceSupport.ensureDirectory("m2-3-workspaces/" + name + "-" + System.nanoTime());
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, bridgeConfig(ws), model, BatchDataset.b01V1());
        bridge.setAvailableDefinitionVersions(java.util.Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR);
        TaskControlService control = new TaskControlService(db, bridge, new local.agentpannel.application.CommandDispatcher(8));
        return new Env(lock, db, bridge, tasks, control);
    }

    static Env openFreshWithSource(String name, Model model, local.agentpannel.review.ReviewDataSource source) {
        Path ws = EvidenceSupport.ensureDirectory("m2-3-workspaces/" + name + "-" + System.nanoTime());
        WorkspaceLock lock = WorkspaceLock.acquire(ws);
        BusinessDatabase db = BusinessDatabase.open(ws);
        db.migrate();
        AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, bridgeConfig(ws), model, source);
        bridge.setAvailableDefinitionVersions(java.util.Set.of(AgentDefinition.DEFINITION_VERSION));
        TaskService tasks = new TaskService(db, bridge, source, VALIDATOR);
        TaskControlService control = new TaskControlService(db, bridge, new local.agentpannel.application.CommandDispatcher(8));
        return new Env(lock, db, bridge, tasks, control);
    }

    static String createExplicitTask(Env env, String requestId, int threshold) {
        return env.tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                "owner-1", requestId, "B01", "v1", threshold, "请核对 B01 v1，显式阈值 " + threshold + "。",
                TaskToolSurface.REVIEW_ONLY)).taskId();
    }

    static String createAskTask(Env env, String requestId) {
        return env.tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                "owner-1", requestId, "B01", "v1", null, "请核对 B01 v1，但缺阈值时需要询问用户。",
                TaskToolSurface.ASK_THRESHOLD)).taskId();
    }

    static void awaitUntil(java.util.function.BooleanSupplier cond, String label) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!cond.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + label);
            try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }
}