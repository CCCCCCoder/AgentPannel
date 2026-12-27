package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.security.PrincipalProvider;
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
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(
        classes = {AgentPannelApplication.class, HttpT12CrossPrincipalTest.SwitchablePrincipalTestConfig.class},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "agentpannel.security.allowed-host=127.0.0.1:0",
                "agentpannel.security.dev-origin-allowed=false"
        })
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class HttpT12CrossPrincipalTest {
    private static final Path WORKSPACE = EvidenceSupport.ensureDirectory("m2-4b-workspaces/t12-" + System.nanoTime());
    private static WebTestClient client;
    private static int boundPort;

    @Autowired private Environment environment;
    @Autowired private SwitchableTestPrincipalProvider principals;
    @Autowired private local.agentpannel.persistence.BusinessDatabase database;

    /** Test-only principal provider. Lives strictly in src/test and never enters production JAR. */
    public static final class SwitchableTestPrincipalProvider implements PrincipalProvider {
        private final AtomicReference<String> current = new AtomicReference<>("principal-A");

        void use(String ownerId) {
            current.set(ownerId);
        }

        @Override
        public String currentOwnerId() {
            return current.get();
        }
    }

    @TestConfiguration
    static class SwitchablePrincipalTestConfig {
        @Bean
        static SwitchableTestPrincipalProvider switchableTestPrincipalProvider() {
            return new SwitchableTestPrincipalProvider();
        }

        @Bean
        @Primary
        PrincipalProvider testPrimaryPrincipalProvider(SwitchableTestPrincipalProvider delegate) {
            return delegate;
        }
    }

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
    void t12CrossPrincipalIsolationUniformByteIdentical404AndT12E1ToE4() throws Exception {
        // Principal A bootstraps with legal Host/Origin/CSRF.
        principals.use("principal-A");
        HttpTestSupport.ClientSession sessionA = HttpTestSupport.bootstrap(client, boundPort);
        assertEquals("principal-A", principals.currentOwnerId());
        // Verify formal security principal for requests belongs to principal-A; session cookie alone is not principal.
        String prefix = "t12-" + System.nanoTime();

        // A creates a missing-threshold task so it has a persisted pending interaction + A's create requestId.
        var createAResp = HttpTestSupport.postJson(client, "/api/tasks", sessionA.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-req-A-create", "B01", "请核对 B01 v1，询问阈值。", null))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).returnResult();
        String taskIdA = HttpTestSupport.str(HttpTestSupport.readMap(createAResp.getResponseBody()).get("taskId"));
        String reqA = prefix + "-req-A-create";

        HttpTestSupport.await(() -> {
            try {
                Map<String, Object> s = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskIdA, sessionA.readHeaders())
                        .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
                return "WAITING_INPUT".equals(s.get("displayStatus")) && s.get("interaction") != null;
            } catch (RuntimeException e) {
                return false;
            }
        }, "A task reaches WAITING_INPUT with form", 40_000);

        Map<String, Object> snapA = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskIdA, sessionA.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
        String iidA = HttpTestSupport.str(HttpTestSupport.mapOf(snapA.get("interaction")).get("id"));
        long revA = HttpTestSupport.lng(snapA.get("revision"));
        String turnA = HttpTestSupport.str(snapA.get("turnId"));
        String answersUrlA = "/api/tasks/" + taskIdA + "/interactions/" + iidA + "/answers";

        // Ensure A also has a registered artifact (seed via controlled artifact registration for a completed task by A).
        // Create and complete an explicit task by A to get a real artifactId owned by A.
        var explicitAResp = HttpTestSupport.postJson(client, "/api/tasks", sessionA.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-req-A-explicit", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).returnResult();
        String explicitTaskIdA = HttpTestSupport.str(HttpTestSupport.readMap(explicitAResp.getResponseBody()).get("taskId"));
        HttpTestSupport.await(() -> {
            Map<String, Object> s = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(client, "/api/tasks/" + explicitTaskIdA, sessionA.readHeaders())
                    .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
            return !HttpTestSupport.listOf(s.get("artifacts")).isEmpty();
        }, "A explicit task has registered artifact", 40_000);
        Map<String, Object> artSnapA = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(client, "/api/tasks/" + explicitTaskIdA, sessionA.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
        String aidA = HttpTestSupport.str(HttpTestSupport.mapOf(HttpTestSupport.listOf(artSnapA.get("artifacts")).get(0)).get("artifactId"));

        // Switch to principal B and complete B's own legal bootstrap (cookie + CSRF + Host + Origin).
        principals.use("principal-B");
        HttpTestSupport.ClientSession sessionB = HttpTestSupport.bootstrap(client, boundPort);
        assertEquals("principal-B", principals.currentOwnerId());

        // B creates B's own task so B has its own existing requestId (for T12-E1).
        var createBResp = HttpTestSupport.postJson(client, "/api/tasks", sessionB.writeHeaders(),
                HttpTestSupport.createBody(prefix + "-req-B-existing", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isEqualTo(202).expectBody(byte[].class).returnResult();
        String taskIdB = HttpTestSupport.str(HttpTestSupport.readMap(createBResp.getResponseBody()).get("taskId"));
        assertNotNull(taskIdB);
        String reqBExisting = prefix + "-req-B-existing";

        // B's list must NOT contain any of A's taskIds.
        var listB = HttpTestSupport.getWithHeaders(client, "/api/tasks", sessionB.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        String listBJson = HttpTestSupport.bodyText(listB);
        assertFalse(listBJson.contains(taskIdA), "B list must not leak A's taskId");
        assertFalse(listBJson.contains(explicitTaskIdA), "B list must not leak A's explicit taskId");
        assertTrue(listBJson.contains(taskIdB), "B list contains B's own task");

        Map<String, List<UniformCase>> cases = new java.util.LinkedHashMap<>();
        // 1. GET /api/tasks/{idA}
        cases.put("snapshot", List.of(fetchCase("GET", "/api/tasks/" + taskIdA, null, sessionB)));
        // 2. GET /api/commands/{reqA}
        cases.put("command", List.of(fetchCase("GET", "/api/commands/" + reqA, null, sessionB)));
        // 3. GET /api/tasks/{idA}/events (SSE must return 404, never open stream)
        HttpTestSupport.RawSseConnection sseB = HttpTestSupport.openSse(boundPort, sessionB, taskIdA, "", null);
        assertEquals(404, sseB.statusCode(), "cross-owner SSE must synchronously 404");
        String sseBody = new String(sseB.response.body().readAllBytes(), StandardCharsets.UTF_8);
        sseB.close();

        // 4. POST /api/tasks/{idA}/inputs
        cases.put("inputs", List.of(fetchCase("POST", "/api/tasks/" + taskIdA + "/inputs",
                Map.of("requestId", prefix + "-b-input-A", "observedRevision", revA, "text", "B 尝试补充"), sessionB)));
        // 5. POST /api/tasks/{idA}/actions
        cases.put("actions", List.of(fetchCase("POST", "/api/tasks/" + taskIdA + "/actions",
                Map.of("requestId", prefix + "-b-action-A", "observedRevision", revA, "action", "cancel"), sessionB)));
        // 6. GET /api/tasks/{idA}/artifacts/{aidA} (also test against explicitTaskIdA)
        cases.put("artifact", List.of(
                fetchCase("GET", "/api/tasks/" + explicitTaskIdA + "/artifacts/" + aidA, null, sessionB),
                fetchCase("GET", "/api/tasks/" + taskIdA + "/artifacts/" + aidA, null, sessionB)));

        // T12-E1: B uses B's OWN existing requestId on A's task -> 404 (NEVER 409!)
        cases.put("T12-E1", List.of(fetchCase("POST", "/api/tasks/" + taskIdA + "/actions",
                Map.of("requestId", reqBExisting, "observedRevision", revA, "action", "cancel"), sessionB)));
        // Also test T12-E1 on answers endpoint:
        cases.put("T12-E1-answer", List.of(fetchCase("POST", answersUrlA,
                Map.of("requestId", reqBExisting, "observedRevision", revA, "turnId", turnA, "answer", Map.of("threshold", 2)), sessionB)));

        // T12-E2: B uses fresh new requestId on A's task -> 404.
        cases.put("T12-E2", List.of(fetchCase("POST", "/api/tasks/" + taskIdA + "/actions",
                Map.of("requestId", prefix + "-req-B-new", "observedRevision", revA, "action", "cancel"), sessionB)));

        // T12-E3: B uses old/existing requestId on NONEXISTENT task -> 404 (NEVER 409!).
        cases.put("T12-E3", List.of(fetchCase("POST", "/api/tasks/task-does-not-exist-000/actions",
                Map.of("requestId", reqBExisting, "observedRevision", 1, "action", "cancel"), sessionB)));
        cases.put("T12-E3-inputs", List.of(fetchCase("POST", "/api/tasks/task-does-not-exist-000/inputs",
                Map.of("requestId", reqBExisting, "observedRevision", 1, "text", "不存在任务"), sessionB)));

        // T12-E4: B uses valid structure but out-of-range threshold -5 on A's interaction -> 404 (NEVER 422!).
        cases.put("T12-E4", List.of(fetchCase("POST", answersUrlA,
                Map.of("requestId", prefix + "-req-B-e4", "observedRevision", revA, "turnId", turnA,
                        "answer", Map.of("threshold", -5)), sessionB)));

        // 14. Cross-principal retryDelivery control path must also be an indistinguishable 404.
        cases.put("retryDelivery", List.of(fetchCase("POST", "/api/tasks/" + taskIdA + "/actions",
                Map.of("requestId", prefix + "-b-retrydelivery", "observedRevision", revA, "action", "retryDelivery"), sessionB)));

        // Collect every 404 response body byte array and assert all are byte-for-byte identical.
        List<byte[]> bodies = new ArrayList<>();
        Map<String, Object> summary = new java.util.LinkedHashMap<>();
        bodies.add(sseBody.getBytes(StandardCharsets.UTF_8));
        summary.put("eventsStatus", 404);
        for (Map.Entry<String, List<UniformCase>> entry : cases.entrySet()) {
            List<UniformCase> list = entry.getValue();
            List<Integer> statuses = new ArrayList<>();
            for (UniformCase uc : list) {
                assertEquals(404, uc.status, entry.getKey() + " must be 404");
                statuses.add(uc.status);
                assertFalse(uc.bodyText.contains(taskIdA), "404 body must not contain A taskId");
                assertFalse(uc.bodyText.contains("principal"), "404 body must not mention principals");
                bodies.add(uc.bytes);
            }
            summary.put(entry.getKey(), statuses);
        }
        byte[] reference = bodies.get(0);
        for (byte[] b : bodies) {
            assertArrayEquals(reference, b, "every cross-owner 404 response body must be byte-for-byte identical");
        }
        assertEquals("{\"code\":\"NOT_FOUND\",\"error\":\"resource not found\"}", new String(reference, StandardCharsets.UTF_8));
        assertEquals(14, bodies.size(), "T12 must verify all 14 cross-owner read/write/SSE/download paths");

        String bodySha256 = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(reference));
        summary.put("allResponsesByteIdentical", true);
        summary.put("uniformBody", new String(reference, StandardCharsets.UTF_8));
        summary.put("uniformBodySha256", bodySha256);
        summary.put("checked404Count", bodies.size());
        summary.put("principalBViewListLeakedA", false);

        EvidenceSupport.writeJson("m2-4b-t12/http-cross-principal-t12.json", summary);

        // Restore principal A in case context shared.
        principals.use("principal-A");
    }

    private record UniformCase(int status, byte[] bytes, String bodyText) {}

    private UniformCase fetchCase(String method, String path, Object body, HttpTestSupport.ClientSession session) {
        var headers = method.equals("GET") ? session.readHeaders() : session.writeHeaders();
        if (method.equals("GET")) {
            EntityExchangeResult<byte[]> r = HttpTestSupport.getWithHeaders(client, path, headers)
                    .expectBody(byte[].class).returnResult();
            byte[] b = r.getResponseBody() != null ? r.getResponseBody() : new byte[0];
            return new UniformCase(r.getStatus().value(), b, new String(b, StandardCharsets.UTF_8));
        } else {
            EntityExchangeResult<byte[]> r = HttpTestSupport.postJson(client, path, headers, body)
                    .expectBody(byte[].class).returnResult();
            byte[] b = r.getResponseBody() != null ? r.getResponseBody() : new byte[0];
            return new UniformCase(r.getStatus().value(), b, new String(b, StandardCharsets.UTF_8));
        }
    }
}
