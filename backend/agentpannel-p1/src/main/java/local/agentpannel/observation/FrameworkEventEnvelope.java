package local.agentpannel.observation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentscope.durable.DurableTypes.PublicEvent;
import java.util.Map;
import local.agentpannel.runtime.agentscope.DiagnosticSanitizer;

/** Sanitized input envelope for projecting one public framework event. */
public record FrameworkEventEnvelope(
        String sourceEventId,
        String runId,
        String stepId,
        String eventType,
        long occurredAt,
        Long durationMs,
        String modelCallId,
        String modelName,
        Long inputTokens,
        Long outputTokens,
        boolean usageKnown,
        String detailsJson,
        String summary,
        Map<String, Object> publicPayload) {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static FrameworkEventEnvelope fromPublicEvent(PublicEvent event, String secret) {
        JsonNode data = event.data();
        String modelCallId = null;
        String modelName = null;
        Long inputTokens = null;
        Long outputTokens = null;
        boolean usageKnown = false;
        String detailsJson = null;
        if (data != null && data.hasNonNull("modelCallId")) {
            modelCallId = data.get("modelCallId").asText();
        }
        if (data != null && data.hasNonNull("model")) {
            modelName = data.get("model").asText();
        }
        if (data != null && data.has("usage") && data.get("usage").isObject()) {
            JsonNode usage = data.get("usage");
            if (usage.hasNonNull("inputTokens") || usage.hasNonNull("outputTokens")) {
                inputTokens = usage.hasNonNull("inputTokens") ? usage.get("inputTokens").asLong() : null;
                outputTokens = usage.hasNonNull("outputTokens") ? usage.get("outputTokens").asLong() : null;
                usageKnown = true;
            }
            detailsJson = usage.toString();
        }
        Map<String, Object> payload = data == null ? Map.of() : MAPPER.convertValue(data, Map.class);
        return new FrameworkEventEnvelope(
                event.eventId(),
                event.runId(),
                event.stepId(),
                event.type(),
                event.occurredAt(),
                null,
                modelCallId,
                modelName,
                inputTokens,
                outputTokens,
                usageKnown,
                detailsJson,
                DiagnosticSanitizer.redact(String.valueOf(data), secret),
                payload);
    }

    public static FrameworkEventEnvelope usageCall(
            String sourceEventId,
            String modelCallId,
            String modelName,
            Long inputTokens,
            Long outputTokens,
            boolean usageKnown,
            long occurredAt) {
        return new FrameworkEventEnvelope(
                sourceEventId, null, null, "model.call.ended", occurredAt, null,
                modelCallId, modelName, inputTokens, outputTokens, usageKnown,
                null, null, Map.of("modelCallId", modelCallId));
    }
}
