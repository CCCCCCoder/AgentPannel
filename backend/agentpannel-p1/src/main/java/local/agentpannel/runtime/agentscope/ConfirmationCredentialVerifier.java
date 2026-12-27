package local.agentpannel.runtime.agentscope;

import com.fasterxml.jackson.databind.JsonNode;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.HistoryPage;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import local.agentpannel.review.ReviewException;
import local.agentpannel.task.VerifiedAnswer;

public class ConfirmationCredentialVerifier {
    public static final int DEFAULT_PAGE_SIZE = 100;
    private static final int MAX_READ_PAGES = 256;
    private static final int MAX_READ_ITEMS = 10_000;
    private static final String MAIN_THREAD = "main";

    @FunctionalInterface
    interface HistoryReader {
        HistoryPage read(String cursor, int limit);
    }

    @FunctionalInterface
    interface EventReader {
        EventPage read(String cursor, int limit);
    }

    public enum Status {
        VERIFIED,
        NOT_YET_AVAILABLE,
        CONFLICT,
        INVALID
    }

    public record VerificationOutcome(
            Status status, VerifiedAnswer answer, String reason) {
        public VerificationOutcome {
            if (status == null) {
                throw new IllegalArgumentException("verification status is required");
            }
            if (status == Status.VERIFIED && answer == null) {
                throw new IllegalArgumentException("verified outcome requires an answer");
            }
        }

        public static VerificationOutcome verified(VerifiedAnswer answer) {
            return new VerificationOutcome(Status.VERIFIED, answer, null);
        }

        public static VerificationOutcome notYetAvailable(String reason) {
            return new VerificationOutcome(Status.NOT_YET_AVAILABLE, null, reason);
        }

        public static VerificationOutcome conflict(String reason) {
            return new VerificationOutcome(Status.CONFLICT, null, reason);
        }

        public static VerificationOutcome invalid(String reason) {
            return new VerificationOutcome(Status.INVALID, null, reason);
        }

        public boolean verified() {
            return status == Status.VERIFIED;
        }
    }

    public VerificationOutcome verify(
            DurableSession session,
            DurableTurn turn,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedInteractionRequestId,
            String expectedAnswerRequestId) {
        return verify(
                session,
                turn,
                expectedSession,
                expectedTurnId,
                expectedInteractionId,
                expectedInteractionRequestId,
                expectedAnswerRequestId,
                DEFAULT_PAGE_SIZE);
    }

    public VerificationOutcome verify(
            DurableSession session,
            DurableTurn turn,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedInteractionRequestId,
            String expectedAnswerRequestId,
            int pageSize) {
        if (session == null
                || turn == null
                || expectedSession == null
                || blank(expectedTurnId)
                || blank(expectedInteractionId)
                || blank(expectedInteractionRequestId)
                || blank(expectedAnswerRequestId)
                || pageSize <= 0) {
            return VerificationOutcome.invalid("credential verification inputs are invalid");
        }
        if (session.key() == null
                || turn.turnId() == null
                || !expectedSession.equals(session.key())
                || !expectedTurnId.equals(turn.turnId())) {
            return VerificationOutcome.conflict(
                    "Durable session or turn does not match the expected identity");
        }
        return verifyPages(
                (cursor, limit) -> session.history(cursor, limit),
                (cursor, limit) -> turn.listEvents(cursor, limit),
                pageSize,
                expectedSession,
                expectedTurnId,
                expectedInteractionId,
                expectedInteractionRequestId,
                expectedAnswerRequestId);
    }

    public VerificationOutcome verify(
            HistoryPage history,
            EventPage events,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedInteractionRequestId,
            String expectedAnswerRequestId) {
        if (history == null
                || events == null
                || expectedSession == null
                || blank(expectedTurnId)
                || blank(expectedInteractionId)
                || blank(expectedInteractionRequestId)
                || blank(expectedAnswerRequestId)) {
            return VerificationOutcome.invalid(
                    "history, event page, and credential identity are required");
        }
        if (!blank(history.cursor())) {
            return VerificationOutcome.invalid(
                    "history page is not complete; an unread cursor remains");
        }
        PageRead<Long> scanned = parseSequence(events.scannedSequence(), "scannedSequence");
        if (scanned.failure() != null) {
            return scanned.failure();
        }
        PageRead<Long> high =
                parseSequence(events.highWatermarkSequence(), "highWatermarkSequence");
        if (high.failure() != null) {
            return high.failure();
        }
        if (scanned.value() < high.value()) {
            return VerificationOutcome.invalid(
                    "event page is not complete; scanned sequence has not reached the high watermark");
        }
        return verifyCollected(
                history.items(),
                events.events(),
                expectedSession,
                expectedTurnId,
                expectedInteractionId,
                expectedInteractionRequestId,
                expectedAnswerRequestId);
    }

    static VerificationOutcome verifyPages(
            HistoryReader historyReader,
            EventReader eventReader,
            int pageSize,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedInteractionRequestId,
            String expectedAnswerRequestId) {
        if (historyReader == null
                || eventReader == null
                || expectedSession == null
                || blank(expectedTurnId)
                || blank(expectedInteractionId)
                || blank(expectedInteractionRequestId)
                || blank(expectedAnswerRequestId)
                || pageSize <= 0) {
            return VerificationOutcome.invalid("credential pagination inputs are invalid");
        }
        PageRead<List<JsonNode>> history = readAllHistory(historyReader, pageSize);
        if (history.failure() != null) {
            return history.failure();
        }
        PageRead<List<PublicEvent>> events = readAllEvents(eventReader, pageSize);
        if (events.failure() != null) {
            return events.failure();
        }
        return new ConfirmationCredentialVerifier()
                .verifyCollected(
                        history.value(),
                        events.value(),
                        expectedSession,
                        expectedTurnId,
                        expectedInteractionId,
                        expectedInteractionRequestId,
                        expectedAnswerRequestId);
    }

    public VerificationOutcome verifyCollected(
            List<JsonNode> historyItems,
            List<PublicEvent> publicEvents,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedInteractionRequestId,
            String expectedAnswerRequestId) {
        if (historyItems == null
                || publicEvents == null
                || expectedSession == null
                || blank(expectedTurnId)
                || blank(expectedInteractionId)
                || blank(expectedInteractionRequestId)
                || blank(expectedAnswerRequestId)) {
            return VerificationOutcome.invalid("credential identity is incomplete");
        }

        Map<String, HistoryAnswer> answersByMessage = new LinkedHashMap<>();
        Map<String, String> answerTextByMessage = new LinkedHashMap<>();
        for (JsonNode item : historyItems) {
            if (item == null || !item.isObject() || !isRelevantHistory(item, expectedTurnId, expectedInteractionId, expectedAnswerRequestId)) {
                continue;
            }
            VerificationOutcome identityFailure =
                    validateHistoryIdentity(
                            item,
                            expectedSession,
                            expectedTurnId,
                            expectedInteractionId,
                            expectedAnswerRequestId);
            if (identityFailure != null) {
                return identityFailure;
            }
            String messageId = requiredText(item, "messageId");
            String text = requiredText(item, "text");
            if (messageId == null || text == null) {
                return VerificationOutcome.invalid(
                        "respond history messageId or text is missing");
            }
            JsonNode message = item.get("message");
            if (message == null || !message.isObject()) {
                return VerificationOutcome.invalid("respond history message object is missing");
            }
            if (!"user".equals(textValue(message, "role"))) {
                return VerificationOutcome.invalid("respond history role must be user");
            }
            JsonNode content = message.path("content");
            if (!content.isArray()
                    || content.size() != 1
                    || !"text".equals(content.get(0).path("type").asText())
                    || !text.equals(content.get(0).path("text").asText())) {
                return VerificationOutcome.invalid(
                        "respond history message content is inconsistent");
            }
            int threshold;
            try {
                threshold = ThresholdAnswerJson.parse(text);
            } catch (ReviewException error) {
                return VerificationOutcome.invalid(
                        "respond history answer is not a valid threshold: " + error.getMessage());
            }
            HistoryAnswer previous = answersByMessage.get(messageId);
            if (previous != null) {
                if (previous.threshold() != threshold) {
                    return VerificationOutcome.conflict(
                            "duplicate respond messageId carries conflicting thresholds");
                }
                continue;
            }
            answersByMessage.put(messageId, new HistoryAnswer(messageId, threshold));
            answerTextByMessage.put(messageId, text);
        }

        if (answersByMessage.isEmpty()) {
            return VerificationOutcome.notYetAvailable(
                    "matching committed respond history is not yet available");
        }
        if (answersByMessage.size() != 1) {
            return VerificationOutcome.conflict(
                    "expected exactly one valid respond history record, found "
                            + answersByMessage.size());
        }
        HistoryAnswer historyAnswer =
                answersByMessage.values().iterator().next();

        Map<String, PublicEvent> uniqueEvents = new LinkedHashMap<>();
        for (PublicEvent event : publicEvents) {
            if (event == null) {
                return VerificationOutcome.invalid("public event list contains null");
            }
            if (blank(event.eventId())) {
                if (isRelevantEvent(
                        event,
                        expectedTurnId,
                        expectedInteractionId,
                        expectedAnswerRequestId,
                        historyAnswer.messageId())) {
                    return VerificationOutcome.invalid(
                            "relevant public event has no eventId");
                }
                continue;
            }
            PublicEvent previous = uniqueEvents.putIfAbsent(event.eventId(), event);
            if (previous != null && !previous.equals(event)) {
                return VerificationOutcome.conflict(
                        "duplicate public eventId carries different event data");
            }
        }

        List<PublicEvent> completed = new ArrayList<>();
        for (PublicEvent event : uniqueEvents.values()) {
            if ("message.completed".equals(event.type())
                    && isRelevantEvent(
                            event,
                            expectedTurnId,
                            expectedInteractionId,
                            expectedAnswerRequestId,
                            historyAnswer.messageId())) {
                completed.add(event);
            }
        }
        if (completed.isEmpty()) {
            return VerificationOutcome.notYetAvailable(
                    "message.completed credential event is not yet available");
        }
        if (completed.size() != 1) {
            return VerificationOutcome.conflict(
                    "expected exactly one message.completed response event, found "
                            + completed.size());
        }
        PublicEvent messageEvent = completed.get(0);
        VerificationOutcome envelopeFailure =
                validateEnvelope(
                        messageEvent,
                        expectedSession,
                        expectedTurnId,
                        "message.completed");
        if (envelopeFailure != null) {
            return envelopeFailure;
        }
        JsonNode messageData = messageEvent.data();
        VerificationOutcome eventIdentityFailure =
                validateRespondEventIdentity(
                        messageData,
                        expectedInteractionId,
                        expectedAnswerRequestId,
                        historyAnswer.messageId());
        if (eventIdentityFailure != null) {
            return eventIdentityFailure;
        }
        String eventText = textValue(messageData, "text");
        if (blank(eventText)) {
            return VerificationOutcome.invalid(
                    "message.completed response event has no text");
        }
        int eventThreshold;
        try {
            eventThreshold = ThresholdAnswerJson.parse(eventText);
        } catch (ReviewException error) {
            return VerificationOutcome.invalid(
                    "message.completed answer is not a valid threshold: "
                            + error.getMessage());
        }
        if (eventThreshold != historyAnswer.threshold()) {
            return VerificationOutcome.conflict(
                    "history and message.completed answers disagree");
        }

        List<PublicEvent> resolved = new ArrayList<>();
        for (PublicEvent event : uniqueEvents.values()) {
            if ("interaction.resolved".equals(event.type())
                    && (expectedInteractionId.equals(
                                    textValue(event.data(), "id"))
                            || expectedInteractionRequestId.equals(
                                    textValue(event.data(), "requestId")))) {
                resolved.add(event);
            }
        }
        if (resolved.isEmpty()) {
            return VerificationOutcome.notYetAvailable(
                    "interaction.resolved credential event is not yet available");
        }
        if (resolved.size() != 1) {
            return VerificationOutcome.conflict(
                    "expected exactly one interaction.resolved event, found "
                            + resolved.size());
        }
        PublicEvent resolvedEvent = resolved.get(0);
        envelopeFailure =
                validateEnvelope(
                        resolvedEvent,
                        expectedSession,
                        expectedTurnId,
                        "interaction.resolved");
        if (envelopeFailure != null) {
            return envelopeFailure;
        }
        JsonNode resolvedData = resolvedEvent.data();
        if (!expectedInteractionId.equals(textValue(resolvedData, "id"))
                || !expectedInteractionRequestId.equals(
                        textValue(resolvedData, "requestId"))
                || !"resolved".equals(textValue(resolvedData, "status"))
                || !expectedTurnId.equals(textValue(resolvedData, "turnId"))) {
            return VerificationOutcome.conflict(
                    "interaction.resolved credential identity or status mismatch");
        }
        if (resolvedData.has("threadId")
                && !MAIN_THREAD.equals(textValue(resolvedData, "threadId"))) {
            return VerificationOutcome.conflict(
                    "interaction.resolved threadId is not main");
        }

        return VerificationOutcome.verified(
                new VerifiedAnswer(
                        expectedSession.namespace(),
                        expectedSession.sessionId(),
                        MAIN_THREAD,
                        expectedTurnId,
                        expectedInteractionId,
                        expectedInteractionRequestId,
                        expectedAnswerRequestId,
                        historyAnswer.threshold(),
                        historyAnswer.messageId(),
                        resolvedEvent.eventId()));
    }

    private static PageRead<List<JsonNode>> readAllHistory(
            HistoryReader reader, int pageSize) {
        List<JsonNode> items = new ArrayList<>();
        Set<String> cursors = new HashSet<>();
        String cursor = null;
        for (int pageNumber = 0; pageNumber < MAX_READ_PAGES; pageNumber++) {
            HistoryPage page;
            try {
                page = reader.read(cursor, pageSize);
            } catch (RuntimeException error) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "history pagination failed safely: " + safeMessage(error)));
            }
            if (page == null || page.items() == null) {
                return PageRead.failed(
                        VerificationOutcome.invalid("history page is missing"));
            }
            if (page.items().size() > pageSize) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "history page exceeded the requested page size"));
            }
            if (items.size() + (long) page.items().size() > MAX_READ_ITEMS) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "history read exceeded the safety item budget"));
            }
            items.addAll(page.items());
            String next = page.cursor();
            if (blank(next)) {
                return PageRead.success(List.copyOf(items));
            }
            if (Objects.equals(next, cursor) || !cursors.add(next)) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "history pagination cursor did not advance or repeated"));
            }
            cursor = next;
        }
        return PageRead.failed(
                VerificationOutcome.invalid(
                        "history read exceeded the safety page budget"));
    }

    private static PageRead<List<PublicEvent>> readAllEvents(
            EventReader reader, int pageSize) {
        List<PublicEvent> events = new ArrayList<>();
        Set<String> cursors = new HashSet<>();
        String cursor = null;
        Long highWatermark = null;
        Long previousScanned = null;
        for (int pageNumber = 0; pageNumber < MAX_READ_PAGES; pageNumber++) {
            EventPage page;
            try {
                page = reader.read(cursor, pageSize);
            } catch (RuntimeException error) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event pagination failed safely: " + safeMessage(error)));
            }
            if (page == null || page.events() == null) {
                return PageRead.failed(
                        VerificationOutcome.invalid("event page is missing"));
            }
            if (page.events().size() > pageSize) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event page exceeded the requested page size"));
            }
            PageRead<Long> scanned =
                    parseSequence(page.scannedSequence(), "scannedSequence");
            if (scanned.failure() != null) {
                return PageRead.failed(scanned.failure());
            }
            PageRead<Long> pageHigh =
                    parseSequence(page.highWatermarkSequence(), "highWatermarkSequence");
            if (pageHigh.failure() != null) {
                return PageRead.failed(pageHigh.failure());
            }
            if (scanned.value() > pageHigh.value()) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event scanned sequence is beyond its high watermark"));
            }
            if (previousScanned != null && scanned.value() < previousScanned) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event pagination scanned sequence moved backwards"));
            }
            if (highWatermark == null) {
                highWatermark = pageHigh.value();
            } else if (pageHigh.value() < highWatermark) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event pagination high watermark moved backwards"));
            }
            previousScanned = scanned.value();
            if (events.size() + (long) page.events().size() > MAX_READ_ITEMS) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event read exceeded the safety item budget"));
            }
            events.addAll(page.events());
            if (scanned.value() >= highWatermark) {
                return PageRead.success(List.copyOf(events));
            }
            String next = page.cursor();
            if (blank(next)) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event page ended before reaching its high watermark"));
            }
            if (Objects.equals(next, cursor) || !cursors.add(next)) {
                return PageRead.failed(
                        VerificationOutcome.invalid(
                                "event pagination cursor did not advance or repeated"));
            }
            cursor = next;
        }
        return PageRead.failed(
                VerificationOutcome.invalid(
                        "event read exceeded the safety page budget"));
    }

    private static PageRead<Long> parseSequence(String value, String field) {
        if (blank(value)) {
            return PageRead.failed(
                    VerificationOutcome.invalid(field + " is missing"));
        }
        try {
            long parsed = Long.parseLong(value);
            if (parsed < 0) {
                return PageRead.failed(
                        VerificationOutcome.invalid(field + " must not be negative"));
            }
            return PageRead.success(parsed);
        } catch (NumberFormatException error) {
            return PageRead.failed(
                    VerificationOutcome.invalid(field + " is not a sequence number"));
        }
    }

    private static String safeMessage(RuntimeException error) {
        String message = error.getMessage();
        return message == null || message.isBlank()
                ? error.getClass().getSimpleName()
                : message;
    }

    private static VerificationOutcome validateHistoryIdentity(
            JsonNode item,
            SessionKey expectedSession,
            String expectedTurnId,
            String expectedInteractionId,
            String expectedAnswerRequestId) {
        JsonNode explicitSession = item.get("session");
        if (explicitSession != null) {
            if (!explicitSession.isObject()
                    || !expectedSession.namespace()
                            .equals(textValue(explicitSession, "namespace"))
                    || !expectedSession.sessionId()
                            .equals(textValue(explicitSession, "sessionId"))) {
                return VerificationOutcome.conflict(
                        "respond history sessionKey mismatch");
            }
        }
        if (!MAIN_THREAD.equals(textValue(item, "threadId"))
                || !expectedTurnId.equals(textValue(item, "turnId"))
                || !"respond".equals(textValue(item, "inputKind"))
                || !expectedInteractionId.equals(textValue(item, "interactionId"))
                || !expectedAnswerRequestId.equals(textValue(item, "requestId"))) {
            return VerificationOutcome.conflict(
                    "respond history identity does not match the confirmation");
        }
        return null;
    }

    private static VerificationOutcome validateRespondEventIdentity(
            JsonNode data,
            String expectedInteractionId,
            String expectedAnswerRequestId,
            String expectedMessageId) {
        if (data == null || !data.isObject()) {
            return VerificationOutcome.invalid("message.completed data must be an object");
        }
        if (!"respond".equals(textValue(data, "inputKind"))
                || !expectedInteractionId.equals(textValue(data, "interactionId"))
                || !expectedAnswerRequestId.equals(textValue(data, "requestId"))
                || !expectedMessageId.equals(textValue(data, "messageId"))) {
            return VerificationOutcome.conflict(
                    "message.completed response identity does not match history");
        }
        return null;
    }

    private static VerificationOutcome validateEnvelope(
            PublicEvent event,
            SessionKey expectedSession,
            String expectedTurnId,
            String label) {
        if (!expectedSession.equals(event.session())
                || !MAIN_THREAD.equals(event.threadId())
                || !expectedTurnId.equals(event.turnId())) {
            return VerificationOutcome.conflict(
                    label + " envelope session, thread, or turn mismatch");
        }
        return null;
    }

    private static boolean isRelevantHistory(
            JsonNode item,
            String turnId,
            String interactionId,
            String answerRequestId) {
        return interactionId.equals(textValue(item, "interactionId"))
                || answerRequestId.equals(textValue(item, "requestId"))
                || "respond".equals(textValue(item, "inputKind"))
                        && turnId.equals(textValue(item, "turnId"));
    }

    private static boolean isRelevantEvent(
            PublicEvent event,
            String turnId,
            String interactionId,
            String answerRequestId,
            String messageId) {
        return turnId.equals(event.turnId())
                && ("message.completed".equals(event.type())
                                && (messageId.equals(textValue(event.data(), "messageId"))
                                        || interactionId.equals(
                                                textValue(event.data(), "interactionId"))
                                        || answerRequestId.equals(
                                                textValue(event.data(), "requestId"))
                                        || "respond".equals(
                                                textValue(event.data(), "inputKind")))
                        || "interaction.resolved".equals(event.type())
                                && (interactionId.equals(
                                                textValue(event.data(), "id"))
                                        || interactionId.equals(
                                                textValue(
                                                        event.data(),
                                                        "interactionId"))));
    }

    private static String requiredText(JsonNode node, String field) {
        String value = textValue(node, field);
        return blank(value) ? null : value;
    }

    private static String textValue(JsonNode node, String field) {
        if (node == null) {
            return null;
        }
        JsonNode value = node.get(field);
        return value != null && value.isTextual() ? value.textValue() : null;
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    private record HistoryAnswer(String messageId, int threshold) {}

    private record PageRead<T>(T value, VerificationOutcome failure) {
        private static <T> PageRead<T> success(T value) {
            return new PageRead<>(value, null);
        }

        private static <T> PageRead<T> failed(VerificationOutcome failure) {
            return new PageRead<>(null, failure);
        }
    }
}
