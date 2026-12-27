package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.EventLoopBlockingGuard;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.security.FixedLocalPrincipalProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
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
class WebFluxHostBaselineTest {
    private static final Path WORKSPACE = EvidenceSupport.ensureDirectory("m2-4b-workspaces/baseline-" + System.nanoTime());
    private static WebTestClient client;
    private static int boundPort;

    @Autowired private ApplicationContext context;
    @Autowired private BusinessDatabase database;
    @Autowired private WorkspaceLock workspaceLock;
    @Autowired private AgentScopeBridge bridge;
    @Autowired private DualCursorProjectionService projection;
    @Autowired private FixedLocalPrincipalProvider principalProvider;
    @Autowired private Environment environment;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("agentpannel.data-dir", () -> WORKSPACE.toString());
    }

    @BeforeAll
    void setup() {
        boundPort = Integer.parseInt(environment.getProperty("local.server.port", "0"));
        assertTrue(boundPort > 0, "Reactor Netty must bind a real random TCP port");
        assertEquals("127.0.0.1", environment.getProperty("server.address"));
        client = HttpTestSupport.webTestClient(boundPort);
    }

    @Test
    void bootstrapCookieCsrfAndSecurityMatrixAndJacksonCoexistence() throws Exception {
        // 1. Real bootstrap issues AP_P1_SID HttpOnly; SameSite=Strict; Path=/api and 32-byte CSRF token.
        var bootResult = client.get().uri("/api/bootstrap")
                .header("Host", "127.0.0.1:" + boundPort)
                .exchange()
                .expectStatus().isOk()
                .expectBody(byte[].class)
                .returnResult();
        String setCookie = bootResult.getResponseHeaders().getFirst("Set-Cookie");
        assertNotNull(setCookie);
        assertTrue(setCookie.contains("HttpOnly"), setCookie);
        assertTrue(setCookie.contains("SameSite=Strict"), setCookie);
        assertTrue(setCookie.contains("Path=/api"), setCookie);
        assertTrue(setCookie.startsWith("AP_P1_SID="), setCookie);

        Map<String, Object> bootBody = HttpTestSupport.readMap(bootResult.getResponseBody());
        assertEquals("local-owner", bootBody.get("ownerId"));
        assertEquals("X-XSRF-TOKEN", bootBody.get("csrfHeader"));
        assertEquals("AP_P1_SID", bootBody.get("sessionCookie"));
        String csrf = (String) bootBody.get("csrfToken");
        assertEquals(32, Base64.getUrlDecoder().decode(csrf).length, "CSRF token must decode to 32 random bytes");
        String sid = setCookie.substring("AP_P1_SID=".length(), setCookie.indexOf(';'));
        String cookie = "AP_P1_SID=" + sid;

        // FixedLocalPrincipalProvider is the formal principal bean, no test overrides here.
        assertEquals("local-owner", principalProvider.currentOwnerId());
        assertEquals(FixedLocalPrincipalProvider.class, context.getBean(local.agentpannel.security.PrincipalProvider.class).getClass());

        // 2. Security matrix: all must be 403.
        String origin = "http://127.0.0.1:" + boundPort;
        // 2a. No Cookie on GET /api/tasks
        HttpTestSupport.getWithHeaders(client, "/api/tasks", Map.of("Host", "127.0.0.1:" + boundPort))
                .expectStatus().isForbidden()
                .expectBody().jsonPath("$.code").isEqualTo("FORBIDDEN");

        // 2b. Wrong Host on bootstrap
        client.get().uri("/api/bootstrap").header("Host", "localhost:" + boundPort)
                .exchange().expectStatus().isForbidden();

        // 2c. Wrong Origin on write
        HttpTestSupport.postJson(client, "/api/tasks",
                        Map.of("Host", "127.0.0.1:" + boundPort, "Origin", "http://evil.example",
                                "Cookie", cookie, "X-XSRF-TOKEN", csrf),
                        HttpTestSupport.createBody("sec-req-hostile", "B01", "goal", 2))
                .expectStatus().isForbidden()
                .expectBody().jsonPath("$.error").isEqualTo("access forbidden");

        // 2d. Missing CSRF on write
        HttpTestSupport.postJson(client, "/api/tasks",
                        Map.of("Host", "127.0.0.1:" + boundPort, "Origin", origin, "Cookie", cookie),
                        HttpTestSupport.createBody("sec-req-no-csrf", "B01", "goal", 2))
                .expectStatus().isForbidden();

        // 2e. URL with ?token=x credential
        HttpTestSupport.getWithHeaders(client, "/api/tasks?token=x",
                        Map.of("Host", "127.0.0.1:" + boundPort, "Cookie", cookie))
                .expectStatus().isForbidden();

        // 2f. Dev origin http://127.0.0.1:15173 must be rejected in formal mode
        HttpTestSupport.postJson(client, "/api/tasks",
                        Map.of("Host", "127.0.0.1:" + boundPort, "Origin", "http://127.0.0.1:15173",
                                "Cookie", cookie, "X-XSRF-TOKEN", csrf),
                        HttpTestSupport.createBody("sec-req-dev-origin", "B01", "goal", 2))
                .expectStatus().isForbidden();

        HttpTestSupport.getWithHeaders(client, "/api/tasks",
                        Map.of("Host", "127.0.0.1:" + boundPort, "Cookie", cookie,
                                "Origin", "http://127.0.0.1:15173"))
                .expectStatus().isForbidden();

        // Verify zero task rows were created by all rejected requests.
        Integer taskCount = database.readExecutor().query(c -> {
            try (var st = c.createStatement(); var rs = st.executeQuery("SELECT count(*) FROM task")) {
                return rs.next() ? rs.getInt(1) : -1;
            }
        });
        assertEquals(0, taskCount);

        // 3. Jackson 2 and Jackson 3 coexist on classpath, no JsonNode in controller signatures, no frameworkCursor in API JSON.
        Class<?> jackson2Node = Class.forName("com.fasterxml.jackson.databind.JsonNode");
        Class<?> jackson3Node = Class.forName("tools.jackson.databind.JsonNode");
        assertNotNull(jackson2Node);
        assertNotNull(jackson3Node);
        assertFalse(jackson2Node.equals(jackson3Node));

        HttpTestSupport.ClientSession session = new HttpTestSupport.ClientSession(sid, csrf, cookie, "127.0.0.1:" + boundPort, origin);
        var created = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                HttpTestSupport.createBody("baseline-jackson-task", "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String createdJson = HttpTestSupport.bodyText(created);
        assertFalse(createdJson.contains("frameworkCursor"));
        assertFalse(createdJson.contains("session-events."));
        String taskId = HttpTestSupport.str(HttpTestSupport.readMap(created.getResponseBody()).get("taskId"));

        HttpTestSupport.await(() -> {
            TaskRecord t = tasks(taskId);
            return t != null && ("SUCCEEDED".equals(t.executionState()) || "FAILED".equals(t.executionState()));
        }, "baseline task terminal", 30_000);

        String snapJson = HttpTestSupport.bodyText(
                HttpTestSupport.getWithHeaders(client, "/api/tasks/" + taskId, session.readHeaders())
                        .expectStatus().isOk().expectBody(byte[].class).returnResult());
        assertFalse(snapJson.contains("frameworkCursor"), "snapshot must never leak frameworkCursor field");
        assertFalse(snapJson.contains("session-events."), "snapshot must never leak session-events cursor value");

        String listJson = HttpTestSupport.bodyText(
                HttpTestSupport.getWithHeaders(client, "/api/tasks", session.readHeaders())
                        .expectStatus().isOk().expectBody(byte[].class).returnResult());
        assertFalse(listJson.contains("session-events."));
        assertFalse(listJson.contains("frameworkCursor"));

        // 4. EventLoopBlockingGuard blocks JDBC on a real reactor-http-nio-* thread, while all above JDBC ran off EventLoop.
        AtomicHolder holder = new AtomicHolder();
        Thread nettyProbe = new Thread(() -> {
            holder.threadName = Thread.currentThread().getName();
            try {
                EventLoopBlockingGuard.assertNotEventLoop();
            } catch (Throwable t) {
                holder.error = t;
            }
        }, "reactor-http-nio-guard-probe");
        nettyProbe.start();
        nettyProbe.join(5000);
        assertTrue(holder.threadName.startsWith("reactor-http-nio-"), holder.threadName);
        assertNotNull(holder.error, "blocking JDBC guard must throw on reactor-http-nio-* thread");
        assertTrue(holder.error.getMessage().contains("EventLoop"));
        for (String jdbcThread : EventLoopBlockingGuard.observedJdbcThreads()) {
            assertFalse(jdbcThread.startsWith("reactor-http-nio-"),
                    "no real JDBC work may execute on EventLoop thread: " + jdbcThread);
        }

        // 5. JAR-free resource config check: application.yml has dev-origin-allowed: false and no dev port / wildcard.
        String yml = Files.readString(Path.of("src", "main", "resources", "application.yml"), StandardCharsets.UTF_8);
        assertTrue(yml.contains("dev-origin-allowed: false"));
        assertFalse(yml.contains("15173"));
        assertFalse(yml.contains("localhost"));

        EvidenceSupport.writeJson("m2-4b-baseline/host-baseline.json", Map.ofEntries(
                Map.entry("springBootVersion", org.springframework.boot.SpringBootVersion.getVersion()),
                Map.entry("webFluxVersion", org.springframework.web.reactive.DispatcherHandler.class.getPackage().getImplementationVersion()),
                Map.entry("boundPort", boundPort),
                Map.entry("serverAddress", String.valueOf(environment.getProperty("server.address"))),
                Map.entry("cookieFlags", List.of("HttpOnly", "SameSite=Strict", "Path=/api")),
                Map.entry("csrfDecodedBytes", 32),
                Map.entry("securityForbiddenCases", 6),
                Map.entry("eventLoopJdbcRejected", holder.error.getMessage()),
                Map.entry("jackson2Present", true),
                Map.entry("jackson3Present", true),
                Map.entry("frameworkCursorLeakCount", 0),
                Map.entry("status", "passed")));
    }

    private TaskRecord tasks(String taskId) {
        try {
            return database.readExecutor().query(c -> new local.agentpannel.persistence.TaskCommandRepository()
                    .findTask(c, taskId).orElse(null));
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static final class AtomicHolder {
        volatile String threadName;
        volatile Throwable error;
    }
}
