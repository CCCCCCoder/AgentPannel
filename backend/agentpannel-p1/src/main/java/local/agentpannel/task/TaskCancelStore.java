package local.agentpannel.task;

import java.util.List;
import java.util.Optional;

public interface TaskCancelStore {
    Optional<TaskCancelRecord> find(String taskId);

    List<TaskCancelRecord> list();

    default TaskCancelRecord save(String taskId, TaskCancelStatus status, String requestId) {
        long nextVersion = find(taskId).map(record -> record.version() + 1).orElse(1L);
        return save(taskId, status, requestId, nextVersion);
    }

    TaskCancelRecord save(
            String taskId, TaskCancelStatus status, String requestId, long version);
}
