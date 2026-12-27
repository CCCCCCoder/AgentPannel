package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import local.agentpannel.application.TaskService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.BusinessWriter;
import local.agentpannel.persistence.CommandRecord;
import local.agentpannel.persistence.TaskRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(
        classes = AgentPannelApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "agentpannel.security.allowed-host=127.0.0.1:0",
                "agentpannel.security.dev-origin-allowed=false"
        })
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HttpT02AndT04Test {
    private static final Path WORKSPACE = EvidenceSupport.ensureDirectory("m2-4b-workspaces/t02-t04-" + System.nanoTime());
    private static WebTestClient client;
    private static int boundPort;

    @Autowired private BusinessDatabase database;
    @Autowired private Environment environment;
    @Autowired private TaskService tasks;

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
    void t02aInvalidBatchRejectedAtEntryWithoutTaskCommandOrDurableSession() throws Exception {
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, boundPort);

        var response = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                        HttpTestSupport.createBody("t02a-b99-create", "B99", "核对不存在的 B99 批次", 2))
                .expectStatus().isEqualTo(422)
                .expectBody(byte[].class).returnResult();
        Map<String, Object> body = HttpTestSupport.readMap(response.getResponseBody());
        assertEquals("BATCH_NOT_FOUND", body.get("code"));
        assertEquals("ENTRY_VALIDATION", body.get("stage"));
        assertFalse(HttpTestSupport.bodyText(response).contains("session-events."));

        Integer taskRows = database.readExecutor().query(c -> {
            try (var st = c.createStatement(); var rs = st.executeQuery("SELECT count(*) FROM task")) {
                return rs.next() ? rs.getInt(1) : -1;
            }
        });
        Integer cmdRows = database.readExecutor().query(c -> {
            try (var st = c.createStatement(); var rs = st.executeQuery("SELECT count(*) FROM command WHERE request_id='t02a-b99-create'")) {
                return rs.next() ? rs.getInt(1) : -1;
            }
        });
        assertEquals(0, taskRows, "T02-A must create 0 task rows");
        assertEquals(0, cmdRows, "T02-A must create 0 command rows");

        // Verify Durable LocalBackend durable.db has no sessions/records for this requestId.
        Path durableDb = WORKSPACE.resolve("durable").resolve("durable.db");
        int durableSessionHits = 0;
        if (java.nio.file.Files.exists(durableDb)) {
            try (var conn = DriverManager.getConnection("jdbc:sqlite:" + durableDb);
                    var ps = conn.prepareStatement("SELECT count(*) FROM durable_records WHERE record_key LIKE ?")) {
                ps.setString(1, "%t02a-b99-create%");
                try (var rs = ps.executeQuery()) {
                    durableSessionHits = rs.next() ? rs.getInt(1) : 0;
                }
            }
        }
        assertEquals(0, durableSessionHits, "T02-A must create 0 Durable Session/admission records");

        EvidenceSupport.writeJson("m2-4b-t02-t04/t02a-entry-validation.json", Map.of(
                "statusCode", 422,
                "code", body.get("code"),
                "stage", body.get("stage"),
                "taskRows", taskRows,
                "commandRows", cmdRows,
                "durableSessionHits", durableSessionHits));
    }

    @Test
    void t04IdempotentCreateConflictAndCommandQueryAndWriteQueueFull503() throws Exception {
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, boundPort);

        Map<String, Object> createBody = HttpTestSupport.createBody(
                "t04-create-req-1", "B01", "请核对 B01 v1，显式阈值 2。", 2);
        var first = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(), createBody)
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        Map<String, Object> firstMap = HttpTestSupport.readMap(first.getResponseBody());
        String taskId = HttpTestSupport.str(firstMap.get("taskId"));
        assertNotNull(taskId);
        assertEquals("t04-create-req-1", firstMap.get("requestId"));
        assertFalse(HttpTestSupport.bodyText(first).contains("session-events."));

        // Same requestId + same params -> 202 replayed with identical taskId and Durable Turn count == 1.
        var replay = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(), createBody)
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        Map<String, Object> replayMap = HttpTestSupport.readMap(replay.getResponseBody());
        assertEquals(Boolean.TRUE, replayMap.get("replayed"));
        assertEquals(taskId, replayMap.get("taskId"));

        HttpTestSupport.await(() -> tasks.frameworkTurnCount(taskId) >= 1, "Durable turn bound", 30_000);
        HttpTestSupport.await(() -> tasks.frameworkTurnCount(taskId) == 1, "Durable turn count stable at 1", 10_000);
        assertEquals(1, tasks.frameworkTurnCount(taskId), "T04 replay must not create a second Turn");

        // Same requestId + changed batchId or threshold -> 409.
        Map<String, Object> changedBatch = HttpTestSupport.createBody(
                "t04-create-req-1", "B02", "请核对 B01 v1，显式阈值 2。", 2);
        HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(), changedBatch)
                .expectStatus().isEqualTo(409)
                .expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));

        Map<String, Object> changedThreshold = HttpTestSupport.createBody(
                "t04-create-req-1", "B01", "请核对 B01 v1，显式阈值 2。", 4);
        HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(), changedThreshold)
                .expectStatus().isEqualTo(409)
                .expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));

        // GET /api/commands/{requestId}
        var cmdResp = HttpTestSupport.getWithHeaders(client, "/api/commands/t04-create-req-1", session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        Map<String, Object> cmdMap = HttpTestSupport.readMap(cmdResp.getResponseBody());
        assertEquals("t04-create-req-1", cmdMap.get("requestId"));
        assertEquals(taskId, cmdMap.get("taskId"));
        assertEquals("CREATE_TASK", cmdMap.get("kind"));
        assertNotNull(cmdMap.get("state"));
        assertEquals("/api/tasks/" + taskId, cmdMap.get("snapshotUrl"));

        // GET unknown command -> 404 with exact uniform body.
        var notFoundCmd = HttpTestSupport.getWithHeaders(client, "/api/commands/never-existed-req", session.readHeaders())
                .expectStatus().isNotFound().expectBody(byte[].class).returnResult();
        assertEquals("{\"code\":\"NOT_FOUND\",\"error\":\"resource not found\"}", HttpTestSupport.bodyText(notFoundCmd));

        // Simulate write public queue saturation against real BusinessWriter queue.
        int queueFullCount = fillPublicQueueForTest();
        int statusCode;
        String retryAfter;
        String jsonBody;
        try {
            var fullResp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                            HttpTestSupport.createBody("t04-queue-full-req", "B01", "队列满测试任务", 2))
                    .expectStatus().isEqualTo(503)
                    .expectBody(byte[].class).returnResult();
            statusCode = fullResp.getStatus().value();
            retryAfter = fullResp.getResponseHeaders().getFirst("Retry-After");
            jsonBody = HttpTestSupport.bodyText(fullResp);
        } finally {
            drainSyntheticPublicQueue(queueFullCount);
        }
        Map<String, Object> fullMap = HttpTestSupport.readMap(jsonBody);
        assertEquals(503, statusCode);
        assertEquals("1", retryAfter);
        assertEquals("WRITE_QUEUE_FULL", fullMap.get("code"));
        assertEquals("t04-queue-full-req", fullMap.get("requestId"));
        assertEquals("/api/commands/t04-queue-full-req", fullMap.get("commandQueryUrl"));
        assertEquals(Boolean.TRUE, fullMap.get("retriable"));

        EvidenceSupport.writeJson("m2-4b-t02-t04/t04-and-queue-full.json", Map.ofEntries(
                Map.entry("t04CreateStatus", 202),
                Map.entry("t04ReplayStatus", 202),
                Map.entry("replayed", true),
                Map.entry("sameTaskId", taskId),
                Map.entry("durableTurnCount", 1),
                Map.entry("conflictBatchStatus", 409),
                Map.entry("conflictThresholdStatus", 409),
                Map.entry("commandQueryState", cmdMap.get("state")),
                Map.entry("queueFullHttpStatus", statusCode),
                Map.entry("queueFullRetryAfter", retryAfter),
                Map.entry("queueFullBodyCode", fullMap.get("code")),
                Map.entry("queueFullCommandQueryUrl", fullMap.get("commandQueryUrl"))));
    }

    private int fillPublicQueueForTest() throws Exception {
        BusinessWriter writer = database.writer();
        Field queueField = BusinessWriter.class.getDeclaredField("publicQueue");
        queueField.setAccessible(true);
        Object queueObj = queueField.get(writer);
        @SuppressWarnings("unchecked")
        java.util.ArrayDeque<Object> queue = (java.util.ArrayDeque<Object>) queueObj;

        Field lockField = BusinessWriter.class.getDeclaredField("queueLock");
        lockField.setAccessible(true);
        ReentrantLock lock = (ReentrantLock) lockField.get(writer);

        Class<?> itemClass = Class.forName("local.agentpannel.persistence.BusinessWriter$WorkItem");
        Constructor<?> ctor = itemClass.getDeclaredConstructor(
                String.class, String.class, String.class, boolean.class, long.class,
                Class.forName("local.agentpannel.persistence.BusinessDatabase$TransactionWork"),
                java.util.concurrent.CompletableFuture.class);
        ctor.setAccessible(true);

        // Hold writer thread inside a long transaction so no placeholder items are consumed.
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        Thread holder = new Thread(() -> {
            writer.submitInternal("queue-full-hold-test", "hold-test", c -> {
                started.countDown();
                release.await(10, java.util.concurrent.TimeUnit.SECONDS);
                return null;
            });
        }, "queue-full-holder");
        holder.setDaemon(true);
        holder.start();
        assertTrue(started.await(5, java.util.concurrent.TimeUnit.SECONDS));

        int syntheticCount = 0;
        lock.lock();
        try {
            int capacity = writer.publicQueueCapacity();
            while (queue.size() < capacity) {
                syntheticCount++;
                queue.addLast(ctor.newInstance(
                        "synthetic-test-fill", "synthetic-" + syntheticCount, "synthetic-" + syntheticCount,
                        false, System.nanoTime(), (local.agentpannel.persistence.BusinessDatabase.TransactionWork<Object>) c -> null,
                        new java.util.concurrent.CompletableFuture<>()));
            }
        } finally {
            lock.unlock();
        }
        lastQueueHolder = new Object[]{queue, release, holder, syntheticCount};
        return syntheticCount;
    }

    private Object[] lastQueueHolder;

    private void drainSyntheticPublicQueue(int expectedCount) {
        if (lastQueueHolder == null) {
            return;
        }
        Object[] refs = lastQueueHolder;
        try {
            @SuppressWarnings("unchecked")
            java.util.ArrayDeque<Object> queue = (java.util.ArrayDeque<Object>) refs[0];
            java.util.concurrent.CountDownLatch release = (java.util.concurrent.CountDownLatch) refs[1];
            queue.clear();
            release.countDown();
            Thread.sleep(300);
        } catch (Exception ignored) {
        } finally {
            lastQueueHolder = null;
        }
    }
}