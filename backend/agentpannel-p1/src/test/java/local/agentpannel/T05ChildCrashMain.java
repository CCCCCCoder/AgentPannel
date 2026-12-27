package local.agentpannel;

import java.nio.file.Path;
import java.time.Duration;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.application.TaskService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewException;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.task.TaskToolSurface;

/**
 * Test-only child JVM entry point (never packaged in main JAR). Runs real T1 + real Durable submit,
 * then halts the process with Runtime.halt before T2 writes turnId back to business.db.
 */
public final class T05ChildCrashMain {
    public static void main(String[] args) throws Exception {
        Path workspace = Path.of(args[0]);
        String mode = args.length > 1 ? args[1] : "before-t2";
        BusinessBatchValidator validator = new BusinessBatchValidator() {
            @Override
            public String resolveDataVersion(String batchId, String requestedDataVersion) {
                if (!BatchDataset.B01_ID.equals(batchId)) {
                    throw new ReviewException(ReviewException.Code.NOT_FOUND, "batch not found");
                }
                return BatchDataset.B01_VERSION;
            }
        };
        try (WorkspaceLock lock = WorkspaceLock.acquire(workspace);
             BusinessDatabase db = BusinessDatabase.open(workspace)) {
            db.migrate();
            AgentScopeBridgeConfig config = new AgentScopeBridgeConfig(
                    workspace.resolve("durable"),
                    workspace.resolve("agent-workspace"),
                    workspace.resolve("app"),
                    Duration.ofSeconds(5),
                    100,
                    2,
                    true);
            try (AgentScopeBridge bridge = AgentScopeBridge.openSqlite(
                    db, config, RecordingModel.fixture(), BatchDataset.b01V1());
                 TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), validator)) {
                String requestId = "t05-crash-request-01";
                CreateTaskCommand command = new CreateTaskCommand(
                        "owner-crash",
                        requestId,
                        "B01",
                        "v1",
                        2,
                        "请核对 B01 v1，显式阈值 2。",
                        TaskToolSurface.REVIEW_ONLY);
                if ("no-admission".equals(mode)) {
                    // Simulate T1 persisted and process halted BEFORE Durable submit was ever called.
                    tasks.prepareCreate(command);
                    System.out.println("CRASHED_AFTER_T1_BEFORE_SUBMIT");
                    System.out.flush();
                    Runtime.getRuntime().halt(96);
                    return;
                }
                tasks.prepareCreate(command);
                TaskService.DispatchOutcome outcome = tasks.dispatchPrepared(command);
                System.out.println("FRAMEWORK_ADMITTED_TURN=" + outcome.turnId() + " TASK_ID=" + tasks.getCommand("owner-crash", requestId).orElseThrow().taskId());
                System.out.flush();
                Runtime.getRuntime().halt(97);
            }
        }
    }
}