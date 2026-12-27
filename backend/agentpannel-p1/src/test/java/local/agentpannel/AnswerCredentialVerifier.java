package local.agentpannel;

import com.fasterxml.jackson.databind.JsonNode;
import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.HistoryPage;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import java.util.ArrayList;
import java.util.List;
import local.agentpannel.runtime.agentscope.ThresholdAnswerJson;

public final class AnswerCredentialVerifier {
    private static final String MAIN_THREAD = "main";

    private AnswerCredentialVerifier() {}

    public record VerifiedAnswer(
            SessionKey sessionKey,
            String turnId,
            String interactionId,
            String interactionRequestId,
            String answerRequestId,
            int threshold,
            String messageId,
            String resolvedEventId) {}

    public static VerifiedAnswer verify(
            HistoryPage history,
            EventPage events,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedInteractionRequestId,
            String expectedAnswerRequestId,
            int expectedThreshold) {
        VerifiedAnswer verified =
                verify(
                        history,
                        events,
                        expectedSession,
                        expectedTurnId,
                        expectedInteractionId,
                        expectedInteractionRequestId,
                        expectedAnswerRequestId);
        if (verified.threshold() != expectedThreshold) {
            throw new AssertionError(
                    "Verified threshold "
                            + verified.threshold()
                            + " does not match "
                            + expectedThreshold);
        }
        return verified;
    }

    public static VerifiedAnswer verify(
            HistoryPage history,
            EventPage events,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedInteractionRequestId,
            String expectedAnswerRequestId) {
        if (history == null || events == null || expectedSession == null) {
            throw new AssertionError("Credential inputs must not be null");
        }
        List<HistoryAnswer> historyAnswers = new ArrayList<>();
        for (JsonNode item : history.items()) {
            if (matchesAnswerIdentity(
                    item,
                    expectedTurnId,
                    expectedInteractionId,
                    expectedAnswerRequestId)) {
                String messageId = requiredText(item, "messageId");
                String text = requiredText(item, "text");
                JsonNode message = requiredObject(item, "message");
                if (!"user".equals(requiredText(message, "role"))) {
                    throw new AssertionError("Respond input message role must be user");
                }
                JsonNode content = message.path("content");
                if (!content.isArray()
                        || content.size() != 1
                        || !"text".equals(content.get(0).path("type").asText())
                        || !text.equals(content.get(0).path("text").asText())) {
                    throw new AssertionError("Respond input message content is inconsistent");
                }
                historyAnswers.add(
                        new HistoryAnswer(messageId, ThresholdAnswerJson.parse(text)));
            }
        }
        if (historyAnswers.size() != 1) {
            throw new AssertionError(
                    "Expected exactly one response record, found " + historyAnswers.size());
        }
        HistoryAnswer historyAnswer = historyAnswers.get(0);

        List<PublicEvent> messages = new ArrayList<>();
        for (PublicEvent event : events.events()) {
            if ("message.completed".equals(event.type())
                    && event.data().path("messageId").asText().equals(historyAnswer.messageId())) {
                messages.add(event);
            }
        }
        if (messages.size() != 1) {
            throw new AssertionError(
                    "Expected exactly one matching message.completed event, found "
                            + messages.size());
        }
        PublicEvent messageEvent = messages.get(0);
        requireEventEnvelope(messageEvent, expectedSession, expectedTurnId);
        if (!MAIN_THREAD.equals(messageEvent.threadId())
                || !"respond".equals(requiredText(messageEvent.data(), "inputKind"))
                || !expectedInteractionId.equals(
                        requiredText(messageEvent.data(), "interactionId"))
                || !expectedAnswerRequestId.equals(
                        requiredText(messageEvent.data(), "requestId"))) {
            throw new AssertionError("message.completed response identity mismatch");
        }
        String eventText = requiredText(messageEvent.data(), "text");
        int eventThreshold = ThresholdAnswerJson.parse(eventText);
        if (eventThreshold != historyAnswer.threshold()) {
            throw new AssertionError("History and message event answers disagree");
        }

        List<PublicEvent> resolved = new ArrayList<>();
        for (PublicEvent event : events.events()) {
            if ("interaction.resolved".equals(event.type())
                    && expectedInteractionId.equals(event.data().path("id").asText())) {
                resolved.add(event);
            }
        }
        if (resolved.size() != 1) {
            throw new AssertionError(
                    "Expected exactly one interaction.resolved event, found " + resolved.size());
        }
        PublicEvent resolvedEvent = resolved.get(0);
        requireEventEnvelope(resolvedEvent, expectedSession, expectedTurnId);
        if (!MAIN_THREAD.equals(resolvedEvent.threadId())
                || !expectedInteractionId.equals(requiredText(resolvedEvent.data(), "id"))
                || !expectedInteractionRequestId.equals(
                        requiredText(resolvedEvent.data(), "requestId"))
                || !"resolved".equals(requiredText(resolvedEvent.data(), "status"))
                || !expectedTurnId.equals(requiredText(resolvedEvent.data(), "turnId"))) {
            throw new AssertionError("interaction.resolved credential identity mismatch");
        }
        return new VerifiedAnswer(
                expectedSession,
                expectedTurnId,
                expectedInteractionId,
                expectedInteractionRequestId,
                expectedAnswerRequestId,
                historyAnswer.threshold(),
                historyAnswer.messageId(),
                resolvedEvent.eventId());
    }

    private static boolean matchesAnswerIdentity(
            JsonNode item,
            String turnId,
            String interactionId,
            String answerRequestId) {
        return MAIN_THREAD.equals(item.path("threadId").asText())
                && turnId.equals(item.path("turnId").asText())
                && "respond".equals(item.path("inputKind").asText())
                && interactionId.equals(item.path("interactionId").asText())
                && answerRequestId.equals(item.path("requestId").asText());
    }

    private static void requireEventEnvelope(
            PublicEvent event, SessionKey session, String turnId) {
        if (!session.equals(event.session())
                || !MAIN_THREAD.equals(event.threadId())
                || !turnId.equals(event.turnId())) {
            throw new AssertionError("Public event envelope mismatch");
        }
    }

    private static String requiredText(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isTextual() || value.textValue().isBlank()) {
            throw new AssertionError("Missing textual field: " + field);
        }
        return value.textValue();
    }

    private static JsonNode requiredObject(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isObject()) {
            throw new AssertionError("Missing object field: " + field);
        }
        return value;
    }

    private record HistoryAnswer(String messageId, int threshold) {}
}
