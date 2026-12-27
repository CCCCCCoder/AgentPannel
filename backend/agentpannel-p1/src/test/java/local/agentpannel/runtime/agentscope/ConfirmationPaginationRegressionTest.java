package local.agentpannel.runtime.agentscope;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.agentscope.durable.DurableTypes.EventPage;
import io.agentscope.durable.DurableTypes.HistoryPage;
import io.agentscope.durable.DurableTypes.PublicEvent;
import io.agentscope.durable.DurableTypes.SessionKey;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

final class ConfirmationPaginationRegressionTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final SessionKey SESSION = new SessionKey("p1-m2-1", "pg-session");
    private static final String TURN = "turn-pg";
    private static final String INTERACTION = "interaction-pg";
    private static final String INTERACTION_REQUEST = "interaction-request-pg";
    private static final String ANSWER_REQUEST = "answer-pg";

    @Test
    void pg01TwoHistoryPagesWithAnswersTwoAndFourConflict() {
        HistoryPage first = new HistoryPage(List.of(history("message-2", 2)), "page-2");
        HistoryPage second = new HistoryPage(List.of(history("message-4", 4)), null);
        ConfirmationCredentialVerifier.VerificationOutcome outcome =
                ConfirmationCredentialVerifier.verifyPages(
                        (cursor, limit) -> cursor == null ? first : second,
                        (cursor, limit) -> completeEvents(2),
                        10,
                        SESSION,
                        TURN,
                        INTERACTION,
                        INTERACTION_REQUEST,
                        ANSWER_REQUEST);
        assertEquals(ConfirmationCredentialVerifier.Status.CONFLICT, outcome.status());
        EvidenceSupport.writeJson("pg/pg01-cross-page-conflict.json", outcome);
    }

    @Test
    void pg02UnchangedTailCursorAtHighWatermarkCompletesNormally() {
        AtomicInteger calls = new AtomicInteger();
        ConfirmationCredentialVerifier.VerificationOutcome outcome =
                ConfirmationCredentialVerifier.verifyPages(
                        (cursor, limit) ->
                                new HistoryPage(List.of(history("message-2", 2)), null),
                        (cursor, limit) -> {
                            int call = calls.getAndIncrement();
                            if (call == 0) {
                                return new EventPage(
                                        List.of(messageCompleted()),
                                        "tail-cursor",
                                        "high",
                                        "1",
                                        "2");
                            }
                            return new EventPage(
                                    List.of(interactionResolved()),
                                    "tail-cursor",
                                    "high",
                                    "2",
                                    "2");
                        },
                        10,
                        SESSION,
                        TURN,
                        INTERACTION,
                        INTERACTION_REQUEST,
                        ANSWER_REQUEST);
        assertEquals(ConfirmationCredentialVerifier.Status.VERIFIED, outcome.status());
        assertEquals(2, calls.get());
        EvidenceSupport.writeJson(
                "pg/pg02-tail-high-watermark.json",
                java.util.Map.of("outcome", outcome, "pageCalls", calls.get()));
    }

    @Test
    void pg03CursorStallBeforeHighWatermarkRejectsIncompleteCredentials() {
        AtomicInteger calls = new AtomicInteger();
        EventPage incomplete =
                new EventPage(
                        List.of(messageCompleted()),
                        "stalled",
                        "high",
                        "1",
                        "2");
        ConfirmationCredentialVerifier.VerificationOutcome outcome =
                ConfirmationCredentialVerifier.verifyPages(
                        (cursor, limit) ->
                                new HistoryPage(List.of(history("message-2", 2)), null),
                        (cursor, limit) -> {
                            calls.incrementAndGet();
                            return incomplete;
                        },
                        10,
                        SESSION,
                        TURN,
                        INTERACTION,
                        INTERACTION_REQUEST,
                        ANSWER_REQUEST);
        assertEquals(ConfirmationCredentialVerifier.Status.INVALID, outcome.status());
        assertEquals(2, calls.get());

        ConfirmationCredentialVerifier.VerificationOutcome singlePage =
                new ConfirmationCredentialVerifier()
                        .verify(
                                new HistoryPage(
                                        List.of(history("message-2", 2)), "unread"),
                                completeEvents(2),
                                SESSION,
                                TURN,
                                INTERACTION,
                                INTERACTION_REQUEST,
                                ANSWER_REQUEST);
        assertEquals(ConfirmationCredentialVerifier.Status.INVALID, singlePage.status());
        ConfirmationCredentialVerifier.VerificationOutcome incompleteEvents =
                new ConfirmationCredentialVerifier()
                        .verify(
                                new HistoryPage(
                                        List.of(history("message-2", 2)), null),
                                incomplete,
                                SESSION,
                                TURN,
                                INTERACTION,
                                INTERACTION_REQUEST,
                                ANSWER_REQUEST);
        assertEquals(
                ConfirmationCredentialVerifier.Status.INVALID,
                incompleteEvents.status());
        EvidenceSupport.writeJson(
                "pg/pg03-stalled-cursor.json",
                java.util.Map.of(
                        "outcome", outcome,
                        "singlePage", singlePage,
                        "incompleteEvents", incompleteEvents));
    }

    @Test
    void pg04CursorCycleAToBToAExitsBoundedAndRejectsConfirmation() {
        AtomicInteger calls = new AtomicInteger();
        ConfirmationCredentialVerifier.VerificationOutcome outcome =
                ConfirmationCredentialVerifier.verifyPages(
                        (cursor, limit) ->
                                new HistoryPage(List.of(history("message-2", 2)), null),
                        (cursor, limit) -> {
                            calls.incrementAndGet();
                            String next =
                                    cursor == null
                                            ? "A"
                                            : cursor.equals("A") ? "B" : "A";
                            return new EventPage(
                                    List.of(),
                                    next,
                                    "high",
                                    "1",
                                    "3");
                        },
                        10,
                        SESSION,
                        TURN,
                        INTERACTION,
                        INTERACTION_REQUEST,
                        ANSWER_REQUEST);
        assertEquals(ConfirmationCredentialVerifier.Status.INVALID, outcome.status());
        assertEquals(3, calls.get());
        EvidenceSupport.writeJson(
                "pg/pg04-cursor-cycle.json",
                java.util.Map.of("outcome", outcome, "pageCalls", calls.get()));
    }

    @Test
    void pg05ContinuousNewCursorsExhaustSafetyBudgetAndReject() {
        AtomicInteger calls = new AtomicInteger();
        ConfirmationCredentialVerifier.VerificationOutcome outcome =
                ConfirmationCredentialVerifier.verifyPages(
                        (cursor, limit) ->
                                new HistoryPage(List.of(history("message-2", 2)), null),
                        (cursor, limit) -> {
                            int page = calls.incrementAndGet();
                            return new EventPage(
                                    List.of(),
                                    "cursor-" + page,
                                    "high",
                                    "1",
                                    "9999");
                        },
                        10,
                        SESSION,
                        TURN,
                        INTERACTION,
                        INTERACTION_REQUEST,
                        ANSWER_REQUEST);
        assertEquals(ConfirmationCredentialVerifier.Status.INVALID, outcome.status());
        assertTrue(calls.get() <= 256, "pagination must be bounded");
        assertEquals(256, calls.get());
        EvidenceSupport.writeJson(
                "pg/pg05-page-budget.json",
                java.util.Map.of("outcome", outcome, "pageCalls", calls.get()));
    }

    private static JsonNode history(String messageId, int threshold) {
        String text = "{\"threshold\":" + threshold + "}";
        ObjectNode item = MAPPER.createObjectNode();
        item.put("messageId", messageId);
        item.put("threadId", "main");
        item.put("turnId", TURN);
        item.put("inputKind", "respond");
        item.put("interactionId", INTERACTION);
        item.put("requestId", ANSWER_REQUEST);
        item.put("text", text);
        ObjectNode message = item.putObject("message");
        message.put("messageId", messageId);
        message.put("role", "user");
        ObjectNode content = message.putArray("content").addObject();
        content.put("type", "text");
        content.put("text", text);
        return item;
    }

    private static EventPage completeEvents(int threshold) {
        return new EventPage(
                List.of(messageCompleted(), interactionResolved()),
                "tail-cursor",
                "high",
                "2",
                "2");
    }

    private static PublicEvent messageCompleted() {
        String text = "{\"threshold\":2}";
        ObjectNode data = MAPPER.createObjectNode();
        data.put("messageId", "message-2");
        data.put("inputKind", "respond");
        data.put("interactionId", INTERACTION);
        data.put("requestId", ANSWER_REQUEST);
        data.put("text", text);
        return event("event-message", "message.completed", "1", "cursor-message", data);
    }

    private static PublicEvent interactionResolved() {
        ObjectNode data = MAPPER.createObjectNode();
        data.put("id", INTERACTION);
        data.put("requestId", INTERACTION_REQUEST);
        data.put("turnId", TURN);
        data.put("status", "resolved");
        return event("event-resolved", "interaction.resolved", "2", "tail-cursor", data);
    }

    private static PublicEvent event(
            String eventId,
            String type,
            String sequence,
            String cursor,
            ObjectNode data) {
        return new PublicEvent(
                "1",
                eventId,
                SESSION,
                "main",
                TURN,
                null,
                null,
                sequence,
                cursor,
                1L,
                type,
                data);
    }
}
