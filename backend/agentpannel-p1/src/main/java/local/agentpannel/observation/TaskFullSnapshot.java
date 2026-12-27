package local.agentpannel.observation;

import com.fasterxml.jackson.annotation.JsonValue;
import java.util.List;
import java.util.Map;

/** Browser GET /api/tasks/{id} snapshot. Never carries frameworkCursor. */
public record TaskFullSnapshot(
        String taskId,
        String ownerId,
        String batchId,
        String dataVersion,
        String definitionVersion,
        String inputRevision,
        long revision,
        String turnId,
        String executionState,
        String blockReason,
        String deliveryState,
        String displayStatus,
        String displayLabel,
        List<String> allowedActions,
        String clientCursor,
        Map<String, Object> pendingInteraction,
        Integer confirmedThreshold,
        boolean planSynchronized,
        String planSyncWarning,
        List<Map<String, Object>> supplements,
        List<Map<String, Object>> messages,
        List<Map<String, Object>> toolEvidences,
        UsageSummary usageSummary,
        List<Map<String, Object>> artifacts,
        long updatedAt) {

    @JsonValue
    public Map<String, Object> toWireMap() {
        Map<String, Object> map = new java.util.LinkedHashMap<>();
        map.put("taskId", taskId);
        map.put("ownerId", ownerId);
        map.put("batchId", batchId);
        map.put("dataVersion", dataVersion);
        map.put("definitionVersion", definitionVersion);
        map.put("inputRevision", inputRevision);
        map.put("revision", revision);
        map.put("turnId", turnId);
        map.put("executionState", executionState);
        map.put("blockReason", blockReason);
        map.put("deliveryState", deliveryState);
        map.put("status", displayStatus);
        map.put("displayStatus", displayStatus);
        map.put("displayLabel", displayLabel);
        map.put("allowedActions", allowedActions);
        map.put("clientCursor", clientCursor);
        map.put("interaction", pendingInteraction);
        map.put("pendingInteraction", pendingInteraction);
        map.put("confirmedThreshold", confirmedThreshold);
        map.put("planSynchronized", planSynchronized);
        map.put("planSyncWarning", planSyncWarning);
        map.put("supplements", supplements);
        map.put("messages", messages);
        map.put("toolEvidences", toolEvidences);
        map.put("usageSummary", usageSummary);
        map.put("artifacts", artifacts);
        map.put("updatedAt", updatedAt);
        return map;
    }
}
