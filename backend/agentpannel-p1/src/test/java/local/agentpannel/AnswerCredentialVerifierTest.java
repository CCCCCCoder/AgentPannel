package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.HistoryPage;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import java.util.ArrayList;
import java.util.List;
import local.agentpannel.runtime.agentscope.ConfirmationCredentialVerifier;
import org.junit.jupiter.api.Test;

class AnswerCredentialVerifierTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final SessionKey SESSION = new SessionKey("p1-m1", "credential-unit");
    private static final String TURN = "turn-1";
    private static final String INTERACTION = "interaction-1";
    private static final String INTERACTION_REQUEST = "framework-interaction-request-1";
    private static final String ANSWER_REQUEST = "platform-answer-request-1";

    @Test
    void acceptsExactSingleStructuredCredential() {
        ConfirmationCredentialVerifier.VerificationOutcome verified =
                verify(baseHistory(), baseEvents());
        assertEquals(ConfirmationCredentialVerifier.Status.VERIFIED, verified.status());
        assertEquals(2, verified.answer().threshold());
        assertEquals(ANSWER_REQUEST, verified.answer().answerRequestId());
        assertEquals(INTERACTION_REQUEST, verified.answer().interactionRequestId());
    }

    @Test
    void rejectsInteractionIdMismatch() {
        ObjectNode history = baseHistory();
        ((ObjectNode) history.get("items").get(0)).put("interactionId", "other");
        assertEquals(
                ConfirmationCredentialVerifier.Status.CONFLICT,
                verify(history, baseEvents()).status());
    }

    @Test
    void rejectsTurnMismatch() {
        ObjectNode history = baseHistory();
        ((ObjectNode) history.get("items").get(0)).put("turnId", "other-turn");
        assertEquals(
                ConfirmationCredentialVerifier.Status.CONFLICT,
                verify(history, baseEvents()).status());
    }

    @Test
    void rejectsAnswerRequestIdMismatch() {
        ObjectNode history = baseHistory();
        ((ObjectNode) history.get("items").get(0)).put("requestId", "other-answer");
        assertEquals(
                ConfirmationCredentialVerifier.Status.CONFLICT,
                verify(history, baseEvents()).status());
    }

    @Test
    void rejectsInvalidAnswerJson() {
        ObjectNode history = baseHistory();
        ObjectNode item = (ObjectNode) history.get("items").get(0);
        item.put("text", "not-json");
        ((ObjectNode) item.get("message").get("content").get(0)).put("text", "not-json");
        assertEquals(
                ConfirmationCredentialVerifier.Status.INVALID,
                verify(history, baseEvents()).status());
    }

    @Test
    void rejectsMissingResolvedEvent() {
        ObjectNode history = baseHistory();
        ArrayNode events = baseEventArray();
        events.remove(1);
        assertEquals(
                ConfirmationCredentialVerifier.Status.NOT_YET_AVAILABLE,
                verify(history, events).status());
    }

    @Test
    void rejectsTwoConflictingAnswers() {
        ObjectNode history = baseHistory();
        ObjectNode duplicate = history.get("items").get(0).deepCopy();
        duplicate.put("messageId", "input:second");
        duplicate.put("text", "{\"threshold\":3}");
        ((ObjectNode) duplicate.get("message")).put("messageId", "input:second");
        ((ObjectNode) duplicate.get("message").get("content").get(0))
                .put("text", "{\"threshold\":3}");
        ((ArrayNode) history.get("items")).add(duplicate);
        assertEquals(
                ConfirmationCredentialVerifier.Status.CONFLICT,
                verify(history, baseEvents()).status());
    }

    private static ConfirmationCredentialVerifier.VerificationOutcome verify(
            ObjectNode history, ArrayNode events) {
        return new ConfirmationCredentialVerifier()
                .verifyCollected(
                page(history).items(),
                page(events).events(),
                SESSION,
                TURN,
                INTERACTION,
                INTERACTION_REQUEST,
                ANSWER_REQUEST);
    }

    private static HistoryPage page(ObjectNode history) {
        List<JsonNode> items = new ArrayList<>();
        history.get("items").forEach(items::add);
        return new HistoryPage(items, null);
    }

    private static EventPage page(ArrayNode events) {
        List<PublicEvent> values = new ArrayList<>();
        for (JsonNode data : events) {
            values.add(
                    new PublicEvent(
                            "1",
                            data.path("eventId").asText(),
                            SESSION,
                            "main",
                            TURN,
                            null,
                            null,
                            data.path("sequence").asText(),
                            data.path("cursor").asText(),
                            1,
                            data.path("type").asText(),
                            data.get("data")));
        }
        return new EventPage(values, null, null, null, null);
    }

    private static ObjectNode baseHistory() {
        ObjectNode root = MAPPER.createObjectNode();
        ArrayNode items = root.putArray("items");
        ObjectNode item = items.addObject();
        item.put("messageId", "input:answer");
        item.put("threadId", "main");
        item.put("turnId", TURN);
        item.put("inputKind", "respond");
        item.put("interactionId", INTERACTION);
        item.put("requestId", ANSWER_REQUEST);
        item.put("text", "{\"threshold\":2}");
        ObjectNode message = item.putObject("message");
        message.put("messageId", "input:answer");
        message.put("role", "user");
        ObjectNode content = message.putArray("content").addObject();
        content.put("type", "text");
        content.put("text", "{\"threshold\":2}");
        return root;
    }

    private static ArrayNode baseEventArray() {
        ArrayNode events = MAPPER.createArrayNode();
        ObjectNode completed = events.addObject();
        completed.put("eventId", "event-message");
        completed.put("type", "message.completed");
        completed.put("sequence", "1");
        completed.put("cursor", "cursor-1");
        ObjectNode completedData = completed.putObject("data");
        completedData.put("messageId", "input:answer");
        completedData.put("inputKind", "respond");
        completedData.put("interactionId", INTERACTION);
        completedData.put("requestId", ANSWER_REQUEST);
        completedData.put("text", "{\"threshold\":2}");

        ObjectNode resolved = events.addObject();
        resolved.put("eventId", "event-resolved");
        resolved.put("type", "interaction.resolved");
        resolved.put("sequence", "2");
        resolved.put("cursor", "cursor-2");
        ObjectNode resolvedData = resolved.putObject("data");
        resolvedData.put("id", INTERACTION);
        resolvedData.put("requestId", INTERACTION_REQUEST);
        resolvedData.put("turnId", TURN);
        resolvedData.put("status", "resolved");
        return events;
    }

    private static ArrayNode baseEvents() {
        return baseEventArray();
    }
}
