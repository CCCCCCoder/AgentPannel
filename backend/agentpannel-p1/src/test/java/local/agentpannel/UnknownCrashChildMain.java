package local.agentpannel;

import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import local.agentpannel.application.TaskService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.task.TaskToolSurface;
import reactor.core.publisher.Flux;

/** Test-only child JVM that halts mid-tool-execution inside lookup_batch. */
public final class UnknownCrashChildMain {
    public static void main(String[] args) throws Exception {
        Path ws = Path.of(args[0]);
        Model model = new local.agentpannel.runtime.agentscope.FixtureChatModel();
        ReviewDataSource crashingSource = (batchId, dataVersion) -> {
            System.out.println("TOOL_EXECUTION_STARTED_HALTING_NOW");
            System.out.flush();
            Runtime.getRuntime().halt(99);
            return BatchDataset.b01V1().lookup(batchId, dataVersion);
        };
        try (WorkspaceLock lock = WorkspaceLock.acquire(ws);
             BusinessDatabase db = BusinessDatabase.open(ws)) {
            db.migrate();
            AgentScopeBridge bridge = AgentScopeBridge.openSqlite(db, M23TestSupport.bridgeConfig(ws), model, crashingSource);
            bridge.setAvailableDefinitionVersions(java.util.Set.of(local.agentpannel.runtime.agentscope.AgentDefinition.DEFINITION_VERSION));
            TaskService tasks = new TaskService(db, bridge, crashingSource, M23TestSupport.VALIDATOR);
            try {
                tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                        "owner-1", "unknown-crash-create", "B01", "v1", 2, "请核对 B01 v1，显式阈值 2。", TaskToolSurface.REVIEW_ONLY));
                // Keep alive until lookup_batch halts JVM
                Thread.sleep(60_000);
            } finally {
                tasks.close();
                bridge.close();
            }
        }
    }
}