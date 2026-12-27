package local.agentpannel.e1;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Test-side verification of the P1 product minimum expectation for independent completion notices:
 * exact-once display, read-only link to the original task, cancelled task never reopened, and the
 * explicit label "独立完成通知".
 */
public final class E1ProductNotificationProjector {
    public static final String LABEL = "独立完成通知";

    public record Notice(
            String dedupKey,
            String jobId,
            String workerTurnId,
            String outcomeStatus,
            String notificationLabel,
            String readOnlyTaskLink,
            String sourceDeliveryId,
            boolean taskCancelledAtProjection,
            String projectedAtUtc) {}

    public record TaskListItem(String taskId, String status, boolean reopenedByNotification) {}

    private final String routerTaskId;
    private final Set<String> seenKeys = ConcurrentHashMap.newKeySet();
    private final List<Notice> notices = new ArrayList<>();
    private final Map<String, TaskListItem> taskList = new LinkedHashMap<>();
    private int rawDeliveries;
    private boolean cancelled;

    public E1ProductNotificationProjector(String routerTaskId) {
        this.routerTaskId = routerTaskId;
        taskList.put(routerTaskId, new TaskListItem(routerTaskId, "RUNNING", false));
    }

    public synchronized void markRouterTaskTerminal(String status) {
        taskList.put(routerTaskId, new TaskListItem(routerTaskId, status, false));
    }

    public synchronized void cancelRouterTask() {
        cancelled = true;
        taskList.put(routerTaskId, new TaskListItem(routerTaskId, "CANCELLED", false));
    }

    public synchronized boolean isCancelled() {
        return cancelled;
    }

    public synchronized Map<String, Object> deliver(
            String jobId, String workerTurnId, String outcomeStatus, String sourceDeliveryId) {
        rawDeliveries++;
        String dedupKey = jobId + "|" + workerTurnId + "|" + outcomeStatus;
        boolean inserted = seenKeys.add(dedupKey);
        boolean taskWasCancelled = cancelled;
        if (inserted) {
            notices.add(
                    new Notice(
                            dedupKey,
                            jobId,
                            workerTurnId,
                            outcomeStatus,
                            LABEL,
                            routerTaskId,
                            sourceDeliveryId,
                            taskWasCancelled,
                            java.time.Instant.now().toString()));
        }
        if (cancelled) {
            taskList.put(routerTaskId, new TaskListItem(routerTaskId, "CANCELLED", false));
        }
        TaskListItem current = taskList.get(routerTaskId);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("dedupKey", dedupKey);
        result.put("inserted", inserted);
        result.put("displayedNoticeCount", notices.size());
        result.put("taskListSize", taskList.size());
        result.put("taskStatus", current.status());
        result.put("taskReopenedByNotification", current.reopenedByNotification());
        return result;
    }

    public synchronized Map<String, Object> snapshot() {
        TaskListItem item = taskList.get(routerTaskId);
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("routerTaskId", routerTaskId);
        map.put("rawDeliveryCount", rawDeliveries);
        map.put("displayedNoticeCount", notices.size());
        map.put("allLabelsAreIndependentNotice",
                notices.stream().allMatch(n -> LABEL.equals(n.notificationLabel())));
        map.put("allReadOnlyLinkedToOriginalTask",
                notices.stream().allMatch(n -> routerTaskId.equals(n.readOnlyTaskLink())));
        map.put("taskListSize", taskList.size());
        map.put("taskListStatus", item.status());
        map.put("taskReopenedByNotification", item.reopenedByNotification());
        map.put("cancelledFenceActive", cancelled);
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Notice n : notices) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("dedupKey", n.dedupKey());
            row.put("jobId", n.jobId());
            row.put("workerTurnId", n.workerTurnId());
            row.put("outcomeStatus", n.outcomeStatus());
            row.put("notificationLabel", n.notificationLabel());
            row.put("readOnlyTaskLink", n.readOnlyTaskLink());
            row.put("sourceDeliveryId", n.sourceDeliveryId());
            row.put("taskCancelledAtProjection", n.taskCancelledAtProjection());
            row.put("projectedAtUtc", n.projectedAtUtc());
            rows.add(row);
        }
        map.put("notices", rows);
        return map;
    }
}
