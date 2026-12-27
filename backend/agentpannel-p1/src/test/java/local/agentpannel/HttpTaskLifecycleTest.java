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
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
        classes = {AgentPannelApplication.class, HttpTaskLifecycleTest.LifecycleModelConfig.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "agentpannel.security.allowed-host=127.0.0.1:0",
                "agentpannel.security.dev-origin-allowed=false"
        })
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HttpTaskLifecycleTest {
    private static final Path WORKSPACE = EvidenceSupport.ensureDirectory("m2-4b-workspaces/lifecycle-" + System.nanoTime());
    private static WebTestClient client;
    private static int boundPort;

    @Autowired private Environment environment;
    @Autowired private local.agentpannel.runtime.agentscope.AgentScopeBridge bridge;

    @TestConfiguration
    static class LifecycleModelConfig {
        @Bean
        static LifecycleGateModel lifecycleGateModel() {
            return new LifecycleGateModel();
        }

        @Bean
        @Primary
        Model model(LifecycleGateModel delegate) {
            return delegate;
        }
    }

    static final class LifecycleGateModel implements Model {
        private final local.agentpannel.runtime.agentscope.TaskSurfaceModel delegate = new local.agentpannel.runtime.agentscope.TaskSurfaceModel();
        final AtomicBoolean gateEnabled = new AtomicBoolean(false);
        final CountDownLatch firstCallEntered = new CountDownLatch(1);
        final AtomicBoolean releaseGate = new AtomicBoolean(false);
        private final AtomicBoolean firstConsumed = new AtomicBoolean(false);

        @Override
        public String getModelName() {
            return "lifecycle-gate-model";
        }

        @Override
        public Flux<ChatResponse> stream(List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            return Flux.defer(() -> {
                if (gateEnabled.get() && firstConsumed.compareAndSet(false, true)) {
                    firstCallEntered.countDown();
                    long deadline = System.currentTimeMillis() + 25_000;
                    while (!releaseGate.get() && System.currentTimeMillis() < deadline) {
                        try {
                            Thread.sleep(30);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                }
                return delegate.stream(messages, tools, options);
            });
        }

        void resetGate() {
            firstConsumed.set(false);
            releaseGate.set(false);
            gateEnabled.set(true);
        }
    }

    @Autowired private LifecycleGateModel gateModel;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("agentpannel.data-dir", () -> WORKSPACE.toString());
    }

    @BeforeAll
    void setup() {
        boundPort = Integer.parseInt(environment.getProperty("local.server.port", "0"));
        client = HttpTestSupport.webTestClient(boundPort);
    }

    @Test
    @Order(1)
    void missingThresholdFullInteractionHttpLifecycleWithErrorsReplayAndArtifactDownload() throws Exception {
        gateModel.gateEnabled.set(false);
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, boundPort);
        String prefix = "life-a-" + System.nanoTime();

        var createResp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-create", "B01", "请核对 B01 v1，缺阈值时请询问用户。", null))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String taskId = HttpTestSupport.str(HttpTestSupport.readMap(createResp.getResponseBody()).get("taskId"));

        HttpTestSupport.await(() -> "WAITING_INPUT".equals(fetchSnapshot(session, taskId).get("displayStatus")),
                "task reaches WAITING_INPUT", 40_000);
        Map<String, Object> waitingSnap = fetchSnapshot(session, taskId);
        String turnId = HttpTestSupport.str(waitingSnap.get("turnId"));
        Map<String, Object> interaction = HttpTestSupport.mapOf(waitingSnap.get("interaction"));
        assertNotNull(interaction);
        String iid = HttpTestSupport.str(interaction.get("id"));
        long rev = HttpTestSupport.lng(waitingSnap.get("revision"));
        String answersPath = "/api/tasks/" + taskId + "/interactions/" + iid + "/answers";

        HttpTestSupport.postJson(client, answersPath, session.writeHeaders(),
                        answerBody(prefix + "-bad-neg", rev, turnId, Map.of("threshold", -1)))
                .expectStatus().isEqualTo(422)
                .expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));
        assertEquals("WAITING_INPUT", fetchSnapshot(session, taskId).get("displayStatus"));

        HttpTestSupport.postJson(client, answersPath, session.writeHeaders(),
                        answerBody(prefix + "-bad-extra", rev, turnId, Map.of("threshold", 2, "extra", "x")))
                .expectStatus().isEqualTo(422)
                .expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));
        assertEquals("WAITING_INPUT", fetchSnapshot(session, taskId).get("displayStatus"));

        Map<String, Object> noRev = answerBody(prefix + "-no-rev", null, turnId, Map.of("threshold", 2));
        HttpTestSupport.postJson(client, answersPath, session.writeHeaders(), noRev)
                .expectStatus().isBadRequest()
                .expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));

        var staleResp = HttpTestSupport.postJson(client, answersPath, session.writeHeaders(),
                        answerBody(prefix + "-stale", rev + 999L, turnId, Map.of("threshold", 2)))
                .expectStatus().isEqualTo(409).expectBody(byte[].class).returnResult();
        Map<String, Object> staleBody = HttpTestSupport.readMap(staleResp.getResponseBody());
        assertEquals("REVISION_CONFLICT", staleBody.get("code"));
        assertEquals("/api/tasks/" + taskId, staleBody.get("snapshotUrl"));
        assertNotNull(staleBody.get("currentRevision"));

        var goodResp = HttpTestSupport.postJson(client, answersPath, session.writeHeaders(),
                        answerBody(prefix + "-good", rev, turnId, Map.of("threshold", 2)))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).returnResult();
        assertEquals(taskId, HttpTestSupport.readMap(goodResp.getResponseBody()).get("taskId"));

        Map<String, Object> snapAfterAnswer = fetchSnapshot(session, taskId);
        long advancedRev = HttpTestSupport.lng(snapAfterAnswer.get("revision"));
        var replayResp = HttpTestSupport.postJson(client, answersPath, session.writeHeaders(),
                        answerBody(prefix + "-good", advancedRev + 50L, turnId, Map.of("threshold", 2)))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).returnResult();
        Map<String, Object> replayMap = HttpTestSupport.readMap(replayResp.getResponseBody());
        assertEquals(taskId, replayMap.get("taskId"));
        assertEquals(Boolean.TRUE, replayMap.get("replayed"));

        HttpTestSupport.await(() -> "DELIVERED".equals(fetchSnapshot(session, taskId).get("deliveryState")),
                "delivery verified DELIVERED", 40_000);
        Map<String, Object> finalSnap = fetchSnapshot(session, taskId);
        assertEquals(taskId, finalSnap.get("taskId"));
        assertEquals(turnId, finalSnap.get("turnId"), "answer must stay on original Turn");
        assertEquals(2, ((Number) finalSnap.get("confirmedThreshold")).intValue());

        HttpTestSupport.await(() -> !HttpTestSupport.listOf(fetchSnapshot(session, taskId).get("artifacts")).isEmpty(),
                "artifact registered", 20_000);
        List<Object> artList = HttpTestSupport.listOf(fetchSnapshot(session, taskId).get("artifacts"));
        Map<String, Object> art = HttpTestSupport.mapOf(artList.get(0));
        String aid = HttpTestSupport.str(art.get("artifactId"));
        var artResp = HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId + "/artifacts/" + aid, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        assertEquals("text/markdown; charset=UTF-8", artResp.getResponseHeaders().getFirst("Content-Type"));
        String disposition = artResp.getResponseHeaders().getFirst("Content-Disposition");
        assertNotNull(disposition);
        assertTrue(disposition.startsWith("attachment; filename=\""));
        String expectedDigest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(artResp.getResponseBody()));
        assertEquals(expectedDigest, artResp.getResponseHeaders().getFirst("X-Content-SHA256"));

        HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId + "/artifacts/no-such-artifact", session.readHeaders())
                .expectStatus().isNotFound().expectBody(byte[].class).consumeWith(r ->
                        assertEquals("{\"code\":\"NOT_FOUND\",\"error\":\"resource not found\"}", HttpTestSupport.bodyText(r)));

        EvidenceSupport.writeJson("m2-4b-lifecycle/http-interaction-and-artifact.json", Map.ofEntries(
                Map.entry("taskId", taskId),
                Map.entry("originalTurnId", turnId),
                Map.entry("waitingFormPreservedAfter422", true),
                Map.entry("missingObservedRevisionStatus", 400),
                Map.entry("staleObservedRevisionStatus", 409),
                Map.entry("validAnswerStatus", 202),
                Map.entry("replayAfterAdvanceStatus", 202),
                Map.entry("replayFlag", replayMap.get("replayed")),
                Map.entry("finalDeliveryState", finalSnap.get("deliveryState")),
                Map.entry("confirmedThreshold", finalSnap.get("confirmedThreshold")),
                Map.entry("artifactDownloadVerified", true)));
    }

    @Test
    @Order(2)
    void listPrioritizesWaitingInputAndPauseResumeSupplementCancelOverHttp() throws Exception {
        gateModel.gateEnabled.set(false);
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, boundPort);
        String prefix = "ctrl-" + System.nanoTime();

        // Task 1: completes quickly (explicit threshold, created first).
        var t1Resp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-explicit", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String explicitTaskId = HttpTestSupport.str(HttpTestSupport.readMap(t1Resp.getResponseBody()).get("taskId"));
        HttpTestSupport.await(() -> "DELIVERED".equals(fetchSnapshot(session, explicitTaskId).get("deliveryState")),
                "explicit task delivered", 40_000);

        // Task 2: missing threshold -> WAITING_INPUT (created later).
        var t2Resp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-ask", "B01", "请核对 B01 v1，询问阈值。", null))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String askTaskId = HttpTestSupport.str(HttpTestSupport.readMap(t2Resp.getResponseBody()).get("taskId"));
        HttpTestSupport.await(() -> "WAITING_INPUT".equals(fetchSnapshot(session, askTaskId).get("displayStatus")),
                "ask task WAITING_INPUT", 40_000);

        // GET /api/tasks prioritizes WAITING_INPUT at the top.
        var listResp = HttpTestSupport.getWithHeaders(client, "/api/tasks?limit=50", session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        List<Object> items = HttpTestSupport.listOf(HttpTestSupport.readMap(listResp.getResponseBody()).get("items"));
        assertFalse(items.isEmpty());
        Map<String, Object> firstItem = HttpTestSupport.mapOf(items.get(0));
        assertEquals("WAITING_INPUT", firstItem.get("displayStatus"));
        assertEquals(askTaskId, firstItem.get("taskId"));

        // Forbidden supplement trying to modify batchId -> 422.
        Map<String, Object> askSnap = fetchSnapshot(session, askTaskId);
        HttpTestSupport.postJson(client, "/api/tasks/" + askTaskId + "/inputs", session.writeHeaders(),
                        Map.of("requestId", prefix + "-input-bad", "observedRevision", HttpTestSupport.lng(askSnap.get("revision")),
                                "text", "请修改 batchId 为 B02"))
                .expectStatus().isEqualTo(422)
                .expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));

        // Resume while WAITING_INPUT is forbidden by M2.3 protocol (must answer instead) -> 409.
        HttpTestSupport.postJson(client, "/api/tasks/" + askTaskId + "/actions", session.writeHeaders(),
                        Map.of("requestId", prefix + "-bad-resume", "observedRevision", HttpTestSupport.lng(fetchSnapshot(session, askTaskId).get("revision")), "action", "resume"))
                .expectStatus().isEqualTo(409).expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));

        // Cancel WAITING_INPUT task over HTTP -> 202 and transitions to CANCELED.
        Map<String, Object> askBeforeCancel = fetchSnapshot(session, askTaskId);
        HttpTestSupport.postJson(client, "/api/tasks/" + askTaskId + "/actions", session.writeHeaders(),
                        Map.of("requestId", prefix + "-cancel-ask", "observedRevision", HttpTestSupport.lng(askBeforeCancel.get("revision")), "action", "cancel"))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));
        HttpTestSupport.await(() -> "CANCELED".equals(fetchSnapshot(session, askTaskId).get("executionState")),
                "ask task canceled", 30_000);

        // Now deterministic RUNNING pause/resume on explicit task held in first model call.
        gateModel.resetGate();
        var runResp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-running", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String runTaskId = HttpTestSupport.str(HttpTestSupport.readMap(runResp.getResponseBody()).get("taskId"));
        assertTrue(gateModel.firstCallEntered.await(20, TimeUnit.SECONDS), "model first call entered");
        Thread.sleep(200);
        Map<String, Object> runningSnap = fetchSnapshot(session, runTaskId);

        Thread pauseReleaser = new Thread(() -> {
            long deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline) {
                boolean requested = bridge.turn(runTaskId).listEvents(null, 200).events().stream()
                        .anyMatch(ev -> "turn.pause_requested".equals(ev.type()));
                if (requested) {
                    break;
                }
                try { Thread.sleep(30); } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            gateModel.releaseGate.set(true);
        }, "lifecycle-pause-releaser");
        pauseReleaser.setDaemon(true);
        pauseReleaser.start();
        HttpTestSupport.postJson(client, "/api/tasks/" + runTaskId + "/actions", session.writeHeaders(),
                        Map.of("requestId", prefix + "-pause", "observedRevision", HttpTestSupport.lng(runningSnap.get("revision")), "action", "pause"))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));
        pauseReleaser.join(10_000);
        gateModel.releaseGate.set(true);

        HttpTestSupport.await(() -> {
            Map<String, Object> s = fetchSnapshot(session, runTaskId);
            return "PAUSED".equals(s.get("executionState"));
        }, "task PAUSED", 20_000);

        Map<String, Object> pausedSnap = fetchSnapshot(session, runTaskId);
        gateModel.releaseGate.set(true);
        HttpTestSupport.postJson(client, "/api/tasks/" + runTaskId + "/actions", session.writeHeaders(),
                        Map.of("requestId", prefix + "-resume", "observedRevision", HttpTestSupport.lng(pausedSnap.get("revision")), "action", "resume"))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).consumeWith(r -> HttpTestSupport.bodyText(r));
        gateModel.gateEnabled.set(false);

        HttpTestSupport.await(() -> "DELIVERED".equals(fetchSnapshot(session, runTaskId).get("deliveryState")),
                "resumed task completes and delivers", 40_000);

        // Supplement on RUNNING task: append non-modifying text on a fresh gated task to verify 202 appendInput path.
        gateModel.resetGate();
        var sTaskResp = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-supp-task", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String suppTaskId = HttpTestSupport.str(HttpTestSupport.readMap(sTaskResp.getResponseBody()).get("taskId"));
        assertTrue(gateModel.firstCallEntered.await(20, TimeUnit.SECONDS));
        Map<String, Object> suppRunningSnap = fetchSnapshot(session, suppTaskId);
        var inputResp = HttpTestSupport.postJson(client, "/api/tasks/" + suppTaskId + "/inputs", session.writeHeaders(),
                        Map.of("requestId", prefix + "-input-ok", "observedRevision", HttpTestSupport.lng(suppRunningSnap.get("revision")),
                                "text", "请核对时注意说明偏差方向。"))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).returnResult();
        assertEquals("APPEND_INPUT", HttpTestSupport.readMap(inputResp.getResponseBody()).get("kind"));
        gateModel.releaseGate.set(true);
        gateModel.gateEnabled.set(false);

        EvidenceSupport.writeJson("m2-4b-lifecycle/http-control-actions-and-list-order.json", Map.ofEntries(
                Map.entry("listFirstDisplayStatus", firstItem.get("displayStatus")),
                Map.entry("listPrioritizesWaitingInput", true),
                Map.entry("resumeWhileWaitingInputStatus", 409),
                Map.entry("cancelHttpStatus", 202),
                Map.entry("cancelFinalExecutionState", fetchSnapshot(session, askTaskId).get("executionState")),
                Map.entry("pauseHttpStatus", 202),
                Map.entry("resumeHttpStatus", 202),
                Map.entry("resumedTaskDelivered", true),
                Map.entry("appendInputHttpStatus", 202),
                Map.entry("forbiddenSupplementStatus", 422)));
    }

    private Map<String, Object> fetchSnapshot(HttpTestSupport.ClientSession session, String taskId) {
        var resp = HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        return HttpTestSupport.readMap(resp.getResponseBody());
    }

    private static Map<String, Object> answerBody(String requestId, Long observedRevision, String turnId, Map<String, Object> answer) {
        Map<String, Object> body = new java.util.HashMap<>();
        body.put("requestId", requestId);
        if (observedRevision != null) {
            body.put("observedRevision", observedRevision);
        }
        body.put("turnId", turnId);
        body.put("answer", answer);
        return body;
    }

}
