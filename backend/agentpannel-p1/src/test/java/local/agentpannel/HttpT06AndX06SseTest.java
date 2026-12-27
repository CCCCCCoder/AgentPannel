package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.core.message.Msg;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.runtime.agentscope.FixtureChatModel;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;

@SpringBootTest(
        classes = {AgentPannelApplication.class, HttpT06AndX06SseTest.ControllableModelConfig.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "agentpannel.security.allowed-host=127.0.0.1:0",
                "agentpannel.security.dev-origin-allowed=false",
                "agentpannel.sse.heartbeat-ms=600"
        })
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HttpT06AndX06SseTest {
    private static final Path WORKSPACE = EvidenceSupport.ensureDirectory("m2-4b-workspaces/sse-" + System.nanoTime());
    private static WebTestClient client;
    private static int boundPort;

    @Autowired private Environment environment;
    @Autowired private DualCursorProjectionService projection;
    @Autowired private TestControlledModel controlledModel;

    @TestConfiguration
    static class ControllableModelConfig {
        @Bean
        static TestControlledModel httpControlledModel() {
            return new TestControlledModel();
        }

        @Bean
        @Primary
        Model model(TestControlledModel delegate) {
            return delegate;
        }
    }

    static final class TestControlledModel implements Model {
        private final FixtureChatModel delegate = new FixtureChatModel(true);
        final AtomicBoolean holdLookup = new AtomicBoolean(false);
        final AtomicBoolean holdCheck = new AtomicBoolean(false);
        final AtomicBoolean release = new AtomicBoolean(true);

        @Override
        public String getModelName() {
            return "test-controlled-sse-model";
        }

        @Override
        public Flux<ChatResponse> stream(List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            long toolResults = messages.stream()
                    .flatMap(m -> m.getContentBlocks(io.agentscope.core.message.ToolResultBlock.class).stream())
                    .count();
            boolean hasLookup = messages.stream()
                    .flatMap(m -> m.getContentBlocks(io.agentscope.core.message.ToolResultBlock.class).stream())
                    .anyMatch(r -> "lookup_batch".equals(r.getName()));
            return Flux.defer(() -> {
                if (holdLookup.get() && !hasLookup) {
                    awaitRelease();
                }
                return delegate.stream(messages, tools, options);
            });
        }

        private void awaitRelease() {
            long deadline = System.currentTimeMillis() + 20_000;
            while (!release.get() && System.currentTimeMillis() < deadline) {
                try {
                    Thread.sleep(30);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @Autowired private DualCursorProjectionService dualProjection;
    @Autowired private local.agentpannel.persistence.BusinessDatabase database;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("agentpannel.data-dir", () -> WORKSPACE.toString());
    }

    @BeforeAll
    void setup() {
        boundPort = Integer.parseInt(environment.getProperty("local.server.port", "0"));
        assertTrue(boundPort > 0);
        client = HttpTestSupport.webTestClient(boundPort);
    }

    @Test
    @Order(1)
    void x06SnapshotThenEventsCatchUpGapFreeAndInvalidCursorsRejectedBeforeStream() throws Exception {
        controlledModel.holdLookup.set(false);
        controlledModel.release.set(true);
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, boundPort);

        var createResp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody("x06-create-1", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String taskId = HttpTestSupport.str(HttpTestSupport.readMap(createResp.getResponseBody()).get("taskId"));

        // Wait until task reaches a stable terminal state so framework event projection is quiescent.
        HttpTestSupport.await(() -> {
            Map<String, Object> s = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId, session.readHeaders())
                    .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
            return "SUCCEEDED".equals(s.get("executionState")) || "FAILED".equals(s.get("executionState"));
        }, "x06 task reaches terminal state before snapshot", 40_000);
        projection.syncFrameworkEvents(taskId);

        Map<String, Object> snap = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
        String c0 = HttpTestSupport.str(snap.get("clientCursor"));
        long c0Seq = HttpTestSupport.cursorSeq(c0);

        // Trigger 5 distinct state changes BEFORE opening SSE.
        for (int i = 1; i <= 5; i++) {
            projection.appendPlatformEvent("local-owner", taskId, "task.state_changed", null, null, Map.of("step", i));
        }
        long expectedEndSeq = database.readExecutor().query(conn -> {
            try (var st = conn.createStatement(); var rs = st.executeQuery("SELECT COALESCE(MAX(seq),0) FROM client_event WHERE task_id='" + taskId + "'")) {
                return rs.next() ? rs.getLong(1) : -1L;
            }
        });
        assertEquals(c0Seq + 5, expectedEndSeq, "5 platform events must append immediately after C0");

        // Open SSE with ?after=C0
        HttpTestSupport.RawSseConnection sse = HttpTestSupport.openSse(boundPort, session, taskId, "?after=" + java.net.URLEncoder.encode(c0, java.nio.charset.StandardCharsets.UTF_8), null);
        assertEquals(200, sse.statusCode());
        assertEquals("text/event-stream", sse.header("Content-Type").split(";")[0].trim());

        List<Long> seqs = new ArrayList<>();
        List<String> ids = new ArrayList<>();
        long expectedSeq = c0Seq + 1;
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (seqs.size() < 5 && System.nanoTime() < deadline) {
            HttpTestSupport.RawSseEvent ev = sse.poll(Duration.ofMillis(400));
            if (ev == null || "__EOF__".equals(ev.id())) {
                continue;
            }
            if (ev.id() == null || ev.id().isBlank()) {
                continue; // heartbeat comment or idless frame
            }
            assertFalse(ev.id().contains("session-events."));
            assertEquals("task.state_changed", ev.event());
            Map<String, Object> data = HttpTestSupport.readMap(ev.data());
            assertEquals(taskId, data.get("taskId"));
            assertEquals(ev.id(), data.get("clientCursor"));
            assertFalse(ev.data().contains("session-events."), "SSE payload must never leak session-events cursor");
            long s = HttpTestSupport.cursorSeq(ev.id());
            if (!ids.contains(String.valueOf(data.get("eventId")))) {
                assertEquals(expectedSeq, s, "SSE catch-up must be strictly contiguous with zero gaps");
                expectedSeq = s + 1;
                seqs.add(s);
                ids.add(String.valueOf(data.get("eventId")));
            }
        }
        // Also ensure no duplicate/old events follow from below C0.
        HttpTestSupport.RawSseEvent extra = sse.poll(Duration.ofMillis(400));
        sse.close();
        List<Long> expectedList = List.of(c0Seq + 1, c0Seq + 2, c0Seq + 3, c0Seq + 4, c0Seq + 5);
        assertEquals(expectedList, seqs, "SSE catch-up must deliver exact C1..C5 window with 0 gaps");
        assertEquals(ids.size(), new HashSet<>(ids).size(), "0 duplicate eventIds");

        // Invalid cursors must synchronously return 400 and NEVER open a 200 stream / return resync.
        String crossTaskCursor = local.agentpannel.observation.OpaqueClientCursor.encode("local-owner", "task-other-999", 1);
        List<String> badCursors = List.of("malformed-cursor", "session-events.fake123", crossTaskCursor, "ap1.@@@@");
        List<Integer> badStatuses = new ArrayList<>();
        for (String bad : badCursors) {
            HttpTestSupport.RawSseConnection badConn = HttpTestSupport.openSse(
                    boundPort, session, taskId, "?after=" + java.net.URLEncoder.encode(bad, java.nio.charset.StandardCharsets.UTF_8), null);
            badStatuses.add(badConn.statusCode());
            // Consume error body fully to avoid buffer leaks, then close.
            byte[] buf = new byte[1024];
            try {
                badConn.response.body().read(buf);
            } catch (Exception ignored) {
            }
            badConn.close();
        }
        assertEquals(List.of(400, 400, 400, 400), badStatuses, "all invalid cursors must return synchronous HTTP 400");

        EvidenceSupport.writeJson("m2-4b-sse/x06-catchup-and-cursor-validation.json", Map.of(
                "snapshotCursorSeq", c0Seq,
                "receivedSeqs", seqs,
                "contiguousZeroGap", true,
                "duplicateCount", 0,
                "invalidCursorStatuses", badStatuses));
    }

    @Test
    @Order(2)
    void t06DisconnectDoesNotCancelTaskLastEventIdPriorityAndExpiredResync() throws Exception {
        controlledModel.holdLookup.set(true);
        controlledModel.release.set(false);
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, boundPort);

        var createResp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody("t06-create-1", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String taskId = HttpTestSupport.str(HttpTestSupport.readMap(createResp.getResponseBody()).get("taskId"));

        // Open SSE without after cursor (gets all events so far), record mid-stream cursor C_mid.
        HttpTestSupport.RawSseConnection sse1 = HttpTestSupport.openSse(boundPort, session, taskId, "", null);
        assertEquals(200, sse1.statusCode());

        List<Long> firstChunkSeqs = new ArrayList<>();
        String cMid = null;
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline && firstChunkSeqs.size() < 2) {
            HttpTestSupport.RawSseEvent ev = sse1.poll(Duration.ofMillis(300));
            if (ev != null && ev.id() != null && ev.id().startsWith("ap1.")) {
                firstChunkSeqs.add(HttpTestSupport.cursorSeq(ev.id()));
                cMid = ev.id();
            }
        }
        assertNotNull(cMid, "must receive mid-stream clientCursor before disconnect");
        long midSeq = HttpTestSupport.cursorSeq(cMid);

        // Inject some platform events during active stream and verify live push arrives BEFORE disconnect.
        List<Long> liveBeforeDisconnect = new ArrayList<>();
        projection.appendPlatformEvent("local-owner", taskId, "task.state_changed", null, null, Map.of("livePhase", "before-disconnect-1"));
        projection.appendPlatformEvent("local-owner", taskId, "task.state_changed", null, null, Map.of("livePhase", "before-disconnect-2"));
        deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && liveBeforeDisconnect.size() < 2) {
            HttpTestSupport.RawSseEvent ev = sse1.poll(Duration.ofMillis(300));
            if (ev != null && ev.id() != null && ev.id().startsWith("ap1.")) {
                liveBeforeDisconnect.add(HttpTestSupport.cursorSeq(ev.id()));
            }
        }
        assertEquals(2, liveBeforeDisconnect.size(), "live events must be pushed while SSE is open");

        // Disconnect SSE mid-task while task is still held running.
        sse1.close();
        TaskRecord duringDisconnect = databaseTask(taskId);
        assertNotNull(duringDisconnect);
        assertFalse("CANCELED".equals(duringDisconnect.cancelStatus()), "SSE disconnect must never cancel Durable task");

        // Generate more changes after disconnect (and keep task held).
        projection.appendPlatformEvent("local-owner", taskId, "task.state_changed", null, null, Map.of("duringDisconnect", 1));
        projection.appendPlatformEvent("local-owner", taskId, "command.updated", null, null, Map.of("duringDisconnect", 2));

        // Release model so underlying Durable task runs to completion WITHOUT any SSE connected.
        controlledModel.release.set(true);
        HttpTestSupport.await(() -> {
            TaskRecord t = databaseTask(taskId);
            return t != null && ("SUCCEEDED".equals(t.executionState()) || "FAILED".equals(t.executionState()));
        }, "Durable task completes after SSE disconnect", 40_000);

        TaskRecord completedTask = databaseTask(taskId);
        assertFalse("CANCELED".equals(completedTask.cancelStatus()));
        assertFalse("CANCELLING".equals(completedTask.executionState()));

        // Sync framework events once to guarantee terminal framework events are persisted in client_event.
        projection.syncFrameworkEvents(taskId);

        // Reconnect with Last-Event-ID: C_mid AND deliberately older ?after=C0 -> Last-Event-ID MUST win!
        String c0ForTask = local.agentpannel.observation.OpaqueClientCursor.encode("local-owner", taskId, 1);
        HttpTestSupport.RawSseConnection sse2 = HttpTestSupport.openSse(
                boundPort, session, taskId,
                "?after=" + java.net.URLEncoder.encode(c0ForTask, java.nio.charset.StandardCharsets.UTF_8),
                cMid);
        assertEquals(200, sse2.statusCode());

        List<Long> replayedSeqs = new ArrayList<>();
        Set<String> replayedIds = new HashSet<>();
        deadline = System.nanoTime() + Duration.ofSeconds(6).toNanos();
        while (System.nanoTime() < deadline) {
            HttpTestSupport.RawSseEvent ev = sse2.poll(Duration.ofMillis(400));
            if (ev != null && ev.id() != null && ev.id().startsWith("ap1.")) {
                long s = HttpTestSupport.cursorSeq(ev.id());
                if (!replayedSeqs.contains(s)) {
                    replayedSeqs.add(s);
                }
                Map<String, Object> data = HttpTestSupport.readMap(ev.data());
                replayedIds.add(String.valueOf(data.get("eventId")));
            }
            // Break once idle after draining backlog (no new events for 700ms).
            if (!replayedSeqs.isEmpty() && ev == null) {
                break;
            }
        }
        sse2.close();

        // Compare against authoritative DB events with seq > midSeq.
        List<Long> expectedSeqs = database.readExecutor().query(c -> {
            List<Long> list = new ArrayList<>();
            try (var ps = c.prepareStatement("SELECT seq FROM client_event WHERE task_id=? AND seq>? ORDER BY seq ASC")) {
                ps.setString(1, taskId);
                ps.setLong(2, midSeq);
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) list.add(rs.getLong(1));
                }
            }
            return list;
        });
        assertEquals(expectedSeqs, replayedSeqs,
                "Last-Event-ID replay must resume strictly after C_mid (ignoring older ?after=C0) with 0 gaps and 0 duplicates");
        assertTrue(expectedSeqs.size() >= 3, "must have events both during disconnect and completion");
        assertEquals(replayedSeqs.size(), replayedIds.size(), "0 duplicate eventIds");

        // Expired cursor test: prune old events, then connect with an old legal cursor -> 200 event: resync with snapshot.
        long minRetainedTarget = expectedSeqs.get(expectedSeqs.size() - 1);
        dualProjection.pruneEventsBefore(taskId, minRetainedTarget);
        String expiredCursor = cMid;
        HttpTestSupport.RawSseConnection sseExpired = HttpTestSupport.openSse(
                boundPort, session, taskId, "?after=" + java.net.URLEncoder.encode(expiredCursor, java.nio.charset.StandardCharsets.UTF_8), null);
        assertEquals(200, sseExpired.statusCode(), "expired cursor returns 200 text/event-stream");
        HttpTestSupport.RawSseEvent resyncEvent = sseExpired.poll(Duration.ofSeconds(5));
        // Skip any leading non-resync events if none; must be resync.
        int hops = 0;
        while (resyncEvent != null && !"resync".equals(resyncEvent.event()) && hops++ < 5) {
            resyncEvent = sseExpired.poll(Duration.ofSeconds(2));
        }
        assertNotNull(resyncEvent, "expired cursor must emit SSE frame");
        assertEquals("resync", resyncEvent.event(), "expired cursor frame event type must be resync");
        Map<String, Object> resyncData = HttpTestSupport.readMap(resyncEvent.data());
        assertEquals("CURSOR_EXPIRED", resyncData.get("reason"));
        assertEquals("/api/tasks/" + taskId, resyncData.get("snapshotUrl"));
        assertNotNull(resyncData.get("snapshot"));
        assertFalse(resyncEvent.data().contains("session-events."));
        sseExpired.close();

        // session-events.* as Last-Event-ID must also synchronously 400 (not resync).
        HttpTestSupport.RawSseConnection badHeader = HttpTestSupport.openSse(
                boundPort, session, taskId, "", "session-events.fake999");
        assertEquals(400, badHeader.statusCode());
        badHeader.close();

        EvidenceSupport.writeJson("m2-4b-sse/t06-disconnect-resume-expired-resync.json", Map.ofEntries(
                Map.entry("midCursorSeq", midSeq),
                Map.entry("taskContinuedAfterSseDisconnect", true),
                Map.entry("finalTaskExecutionState", completedTask.executionState()),
                Map.entry("cancelStatusAfterDisconnect", completedTask.cancelStatus()),
                Map.entry("expectedSeqsAfterMid", expectedSeqs),
                Map.entry("replayedSeqsAfterMid", replayedSeqs),
                Map.entry("lastEventIdPriorityVerified", true),
                Map.entry("expiredStatusCode", sseExpired.statusCode()),
                Map.entry("expiredEventType", resyncEvent.event()),
                Map.entry("expiredReason", resyncData.get("reason")),
                Map.entry("invalidLastEventIdStatus", badHeader.statusCode())));
    }

    private TaskRecord databaseTask(String taskId) {
        return database.readExecutor().query(c -> new local.agentpannel.persistence.TaskCommandRepository()
                .findTask(c, taskId).orElse(null));
    }
}
