package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;
import local.agentpannel.task.TaskExecutionPermission;
import org.junit.jupiter.api.Test;

class TaskExecutionPermissionDefaultTest {
    @Test
    void defaultAwaitTemporaryCancelResolutionReturnsPermittedTrueAndCancelledFalse() throws Exception {
        TaskExecutionPermission permitted =
                new TaskExecutionPermission() {
                    @Override
                    public boolean tryAcquireRuleExecution(String t, String turn, String run, String call) {
                        return true;
                    }

                    @Override
                    public boolean isExecutionPermitted(String taskId) {
                        return true;
                    }
                };
        TaskExecutionPermission cancelled =
                new TaskExecutionPermission() {
                    @Override
                    public boolean tryAcquireRuleExecution(String t, String turn, String run, String call) {
                        return false;
                    }

                    @Override
                    public boolean isExecutionPermitted(String taskId) {
                        return false;
                    }
                };

        assertTrue(permitted.awaitTemporaryCancelResolution("t1").get(1, TimeUnit.SECONDS));
        assertFalse(cancelled.awaitTemporaryCancelResolution("t2").get(1, TimeUnit.SECONDS));
        assertTrue(permitted.awaitTemporaryCancelResolution("t1").isDone());
        EvidenceSupport.writeJson(
                "g05/task-execution-permission-default.json",
                java.util.Map.of(
                        "permittedReturns", true,
                        "irreversibleCancelledReturns", false,
                        "status", "passed"));
    }
}