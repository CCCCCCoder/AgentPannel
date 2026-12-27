package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(
        classes = AgentPannelApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "agentpannel.security.allowed-host=127.0.0.1:0",
                "agentpannel.security.dev-origin-allowed=false"
        })
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class P1StaticResourceAndEvidenceTest {
    private static final Path WORKSPACE =
            EvidenceSupport.ensureDirectory("m3-b-workspaces/static-evidence-" + System.nanoTime());
    private static WebTestClient client;
    private static int boundPort;
    private static String host;

    @Autowired private Environment environment;

    @DynamicPropertySource
    static void properties(org.springframework.test.context.DynamicPropertyRegistry registry) {
        registry.add("agentpannel.data-dir", WORKSPACE::toString);
    }

    @BeforeAll
    void setup() {
        boundPort = Integer.parseInt(environment.getProperty("local.server.port", "0"));
        host = "127.0.0.1:" + boundPort;
        client = HttpTestSupport.webTestClient(boundPort);
    }

    @Test
    void staticRoutesSpaGuardsHostAndToolEvidenceFields() throws Exception {
        var redirect = client.get().uri("/p1").header("Host", host).exchange()
                .expectStatus().isFound().expectBody().returnResult();
        assertEquals("/p1/", redirect.getResponseHeaders().getLocation().toString());
        assertEquals(null, redirect.getResponseHeaders().getFirst("Set-Cookie"));

        var html = client.get().uri("/p1/").header("Host", host).exchange()
                .expectStatus().isOk().expectBody(byte[].class).returnResult();
        String contentType = html.getResponseHeaders().getContentType().toString();
        assertTrue(contentType.startsWith("text/html"), contentType);
        assertTrue(contentType.contains("UTF-8"), contentType);
        assertEquals("no-cache", html.getResponseHeaders().getCacheControl());
        assertEquals("nosniff", html.getResponseHeaders().getFirst("X-Content-Type-Options"));
        assertEquals(null, html.getResponseHeaders().getFirst("Set-Cookie"));
        String htmlText = new String(html.getResponseBody(), StandardCharsets.UTF_8);
        assertFalse(htmlText.contains("15173"), "HTML must not reference Vite dev server");

        Matcher assetMatcher = Pattern.compile("(?:src|href)=\"(/p1/assets/[A-Za-z0-9._-]+)\"").matcher(htmlText);
        int assetCount = 0;
        while (assetMatcher.find()) {
            String uri = assetMatcher.group(1);
            assetCount++;
            var asset = client.get().uri(uri).header("Host", host).exchange()
                    .expectStatus().isOk().expectBody(byte[].class).returnResult();
            String ct = asset.getResponseHeaders().getContentType().toString();
            if (uri.endsWith(".js")) assertTrue(ct.startsWith("application/javascript"), ct);
            if (uri.endsWith(".css")) assertTrue(ct.startsWith("text/css"), ct);
            String cc = asset.getResponseHeaders().getCacheControl();
            assertTrue(cc.contains("max-age=31536000") && cc.contains("public") && cc.contains("immutable"), cc);
            assertTrue(asset.getResponseBody().length > 100);
        }
        assertTrue(assetCount >= 2, "Expected hashed js and css assets, found " + assetCount);

        client.get().uri("/p1/p1.html").header("Host", host).exchange().expectStatus().isOk();
        assertEquals("/p1/", client.get().uri("/").header("Host", host).exchange()
                .expectStatus().isFound().returnResult(Void.class).getResponseHeaders().getLocation().getPath());

        // Missing asset must never fall back to p1.html.
        var missingAsset = client.get().uri("/p1/assets/missing.js").header("Host", host).exchange()
                .expectStatus().isNotFound().expectBody(byte[].class).returnResult();
        assertFalse(missingAsset.getResponseBody() != null
                && new String(missingAsset.getResponseBody(), StandardCharsets.UTF_8).contains("<html"));
        client.get().uri("/p1/assets/evil.js.map").header("Host", host).exchange().expectStatus().isNotFound();
        client.get().uri("/p1/nested/route").header("Host", host).exchange().expectStatus().isNotFound();
        client.get().uri("/p1/%2e%2e/application.yml").header("Host", host).exchange().expectStatus().value(s -> assertTrue(s == 400 || s == 404, "traversal must be 400/404, got " + s));
        client.get().uri("/p1/assets/..%2fapplication.yml").header("Host", host).exchange()
                .expectStatus().value(s -> assertTrue(s == 400 || s == 404, "traversal must be 400/404, got " + s));

        // Unmatched /api paths return JSON 404, never HTML.
        var api404 = client.get().uri("/api/nonexistent").header("Host", host).exchange()
                .expectStatus().isNotFound().expectBody(byte[].class).returnResult();
        assertTrue(api404.getResponseHeaders().getContentType().toString().startsWith("application/json"),
                String.valueOf(api404.getResponseHeaders().getContentType()));
        Map<String, Object> api404Body = HttpTestSupport.readMap(api404.getResponseBody());
        assertEquals("NOT_FOUND", api404Body.get("code"));
        assertFalse(api404.getResponseBody() != null
                && new String(api404.getResponseBody(), StandardCharsets.UTF_8).contains("<html"));

        // Host mismatch is 403 even without cookie; no AP_P1_SID required for HTML.
        client.get().uri("/p1/").header("Host", "localhost:" + boundPort).exchange().expectStatus().isForbidden();
        client.get().uri("/p1").header("Host", "evil.example").exchange().expectStatus().isForbidden();
        client.get().uri("/p1/assets/" + java.util.UUID.randomUUID() + ".js")
                .header("Host", "evil.example").exchange().expectStatus().isForbidden();

        // toolEvidences snapshot alignment for T01 explicit threshold 2.
        HttpTestSupport.ClientSession session = HttpTestSupport.bootstrap(client, boundPort);
        String reqId = "m3b-evidence-" + System.nanoTime();
        var created = HttpTestSupport.postJson(client, "/api/tasks", session.writeHeaders(),
                        HttpTestSupport.createBody(reqId, "B01", "请核对 B01 v1，显式阈值 2。", 2))
                .expectStatus().isAccepted().expectBody(byte[].class).returnResult();
        String taskId = String.valueOf(HttpTestSupport.readMap(created.getResponseBody()).get("taskId"));
        HttpTestSupport.await(() -> {
            Map<String, Object> snap = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(
                    client, "/api/tasks/" + taskId, session.readHeaders())
                    .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
            return "DELIVERED".equals(snap.get("deliveryState"));
        }, "task delivered with evidence", 60_000);

        Map<String, Object> snap = HttpTestSupport.readMap(HttpTestSupport.getWithHeaders(
                client, "/api/tasks/" + taskId, session.readHeaders())
                .expectStatus().isOk().expectBody(byte[].class).returnResult().getResponseBody());
        List<Object> evidences = HttpTestSupport.listOf(snap.get("toolEvidences"));
        assertFalse(evidences.isEmpty());
        Map<String, Object> check = evidences.stream()
                .map(HttpTestSupport::mapOf)
                .filter(e -> "check_batch".equals(e.get("name")))
                .findFirst().orElseThrow();
        assertEquals("v1", check.get("batchVersion"));
        assertEquals(2, ((Number) check.get("threshold")).intValue());
        assertEquals(4, ((Number) check.get("scannedCount")).intValue());
        assertEquals(2, ((Number) check.get("anomalyCount")).intValue());
        assertEquals(List.of("R03", "R04"), HttpTestSupport.listOf(check.get("anomalyIds")));
        Map<String, Object> counts = HttpTestSupport.mapOf(check.get("counts"));
        assertEquals(4, ((Number) counts.get("scannedCount")).intValue());
        assertEquals(2, counts.get("anomalyCount"));
        assertNotNull(check.get("anomalies"));
        assertEquals(2, HttpTestSupport.listOf(check.get("anomalies")).size());

        EvidenceSupport.writeJson("m3-b-static-evidence/summary.json", Map.of(
                "assetCount", assetCount,
                "staticSecurityMatrixPassed", true,
                "api404ContentType", api404.getResponseHeaders().getContentType().toString(),
                "toolEvidenceCheck", check));
    }

}
