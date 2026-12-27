package local.agentpannel.observation;

import java.util.Map;

public record ClientEventRecord(
        long seq,
        String eventId,
        String taskId,
        String ownerId,
        String sourceEventId,
        String eventType,
        String logicalMessageId,
        Integer messageVersion,
        String payloadJson,
        long occurredAt) {

    public String clientCursor() {
        return OpaqueClientCursor.encode(ownerId, taskId, seq);
    }

    /** Safe public wire view (includes opaque clientCursor and eventId, never framework cursors). */
    public Map<String, Object> toWireMap() {
        Map<String, Object> map = new java.util.LinkedHashMap<>();
        map.put("eventId", eventId);
        map.put("seq", seq);
        map.put("clientCursor", clientCursor());
        map.put("taskId", taskId);
        map.put("eventType", eventType);
        map.put("logicalMessageId", logicalMessageId);
        map.put("messageVersion", messageVersion);
        map.put("occurredAt", occurredAt);
        Object payload;
        try {
            payload = new com.fasterxml.jackson.databind.ObjectMapper().readValue(payloadJson, Object.class);
        } catch (Exception error) {
            payload = Map.of();
        }
        map.put("payload", payload);
        return map;
    }
}
