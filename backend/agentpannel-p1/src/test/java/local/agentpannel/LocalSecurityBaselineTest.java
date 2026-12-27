package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.security.BootstrapSessionManager;
import local.agentpannel.security.FixedLocalPrincipalProvider;
import local.agentpannel.security.LocalOriginPolicy;
import local.agentpannel.security.SecurityForbiddenException;
import org.junit.jupiter.api.Test;

class LocalSecurityBaselineTest {
    private static final String HOST = "127.0.0.1:18087";
    private static final String ORIGIN = "http://127.0.0.1:18087";

    @Test
    void sessionEntropyCsrfConstantTimeExpiryAndRestartInvalidation() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-26T00:00:00Z"));
        Clock clock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return now.get(); }
        };
        BootstrapSessionManager manager = new BootstrapSessionManager(clock);
        BootstrapSessionManager.LocalSession s1 = manager.getOrCreateSession(null);
        byte[] decodedCsrf = Base64.getUrlDecoder().decode(s1.csrfToken());
        assertEquals(32, decodedCsrf.length);
        assertEquals(32, Base64.getUrlDecoder().decode(s1.sessionId()).length);
        assertEquals("AP_P1_SID", BootstrapSessionManager.SESSION_COOKIE_NAME);
        assertEquals("X-XSRF-TOKEN", BootstrapSessionManager.CSRF_HEADER_NAME);
        assertEquals(Duration.ofHours(8), BootstrapSessionManager.IDLE_TIMEOUT);
        assertEquals(Duration.ofHours(24), BootstrapSessionManager.MAX_LIFETIME);
        assertTrue(manager.verifyCsrfToken(s1, s1.csrfToken()));
        assertFalse(manager.verifyCsrfToken(s1, s1.csrfToken().substring(0, s1.csrfToken().length() - 1) + "X"));
        assertFalse(manager.verifyCsrfToken(s1, null));
        assertFalse(manager.verifyCsrfToken(s1, s1.csrfToken() + "extra"));
        String s1String = s1.toString();
        assertFalse(s1String.contains(s1.sessionId()));
        assertFalse(s1String.contains(s1.csrfToken()));
        assertTrue(manager.validateSession(s1.sessionId()).isPresent());
        assertEquals(s1.sessionId(), manager.getOrCreateSession(s1.sessionId()).sessionId());

        now.updateAndGet(t -> t.plus(Duration.ofHours(7)));
        assertTrue(manager.validateSession(s1.sessionId()).isPresent());
        now.updateAndGet(t -> t.plus(Duration.ofHours(7).plusMinutes(59)));
        assertTrue(manager.validateSession(s1.sessionId()).isPresent(), "idle 7h59m < 8h even though 14h59m old");
        now.updateAndGet(t -> t.plus(Duration.ofHours(8).plusSeconds(1)));
        assertTrue(manager.validateSession(s1.sessionId()).isEmpty(), "idle >8h must expire");
        BootstrapSessionManager.LocalSession s2 = manager.getOrCreateSession(s1.sessionId());
        assertNotEquals(s1.sessionId(), s2.sessionId());

        now.set(Instant.parse("2026-12-26T00:00:00Z"));
        BootstrapSessionManager idleFreeManager = new BootstrapSessionManager(clock);
        BootstrapSessionManager.LocalSession s3 = idleFreeManager.getOrCreateSession(null);
        for (int hour = 1; hour <= 23; hour++) {
            now.updateAndGet(t -> t.plus(Duration.ofHours(1)));
            assertTrue(idleFreeManager.validateSession(s3.sessionId()).isPresent(), "alive at hour " + hour);
        }
        now.updateAndGet(t -> t.plus(Duration.ofHours(1).plusSeconds(1)));
        assertTrue(idleFreeManager.validateSession(s3.sessionId()).isEmpty(), "24h absolute lifetime exceeded");

        BootstrapSessionManager afterRestart = new BootstrapSessionManager(clock);
        assertTrue(afterRestart.validateSession(s2.sessionId()).isEmpty());
        assertEquals("local-owner", new FixedLocalPrincipalProvider().currentOwnerId());

        EvidenceSupport.writeJson("m2-4a-security/session-baseline.json", Map.of(
                "csrfTokenBytes", decodedCsrf.length,
                "sessionIdBytes", 32,
                "idleTimeoutHours", 8,
                "maxLifetimeHours", 24,
                "idleExpiryVerified", true,
                "absolute24hExpiryVerified", true,
                "restartInvalidationVerified", true,
                "toStringRedacted", true,
                "formalPrincipal", "local-owner"));
    }

    @Test
    void originHostFetchSiteQueryAndCsrfMatrix() {
        BootstrapSessionManager sessions = new BootstrapSessionManager();
        LocalOriginPolicy prod = new LocalOriginPolicy(sessions);
        BootstrapSessionManager.LocalSession session = sessions.getOrCreateSession(null);
        String cookie = "AP_P1_SID=" + session.sessionId();

        prod.validateRequest(LocalOriginPolicy.RequestSecurityContext.of(
                "GET", "/api/bootstrap", Map.of("Host", HOST), null));
        prod.validateRequest(LocalOriginPolicy.RequestSecurityContext.of(
                "GET", "/api/tasks", Map.of("Host", HOST, "Cookie", cookie, "Sec-Fetch-Site", "same-origin"), null));
        prod.validateRequest(LocalOriginPolicy.RequestSecurityContext.of(
                "GET", "/api/tasks/t1/events", Map.of("Host", HOST, "Cookie", cookie), null));

        for (String badHost : new String[]{"localhost:18087", "evil.example", "127.0.0.1:9999", null}) {
            Map<String, String> headers = new java.util.HashMap<>();
            if (badHost != null) headers.put("Host", badHost);
            headers.put("Cookie", cookie);
            SecurityForbiddenException ex = assertThrows(SecurityForbiddenException.class, () ->
                    prod.validateRequest(LocalOriginPolicy.RequestSecurityContext.of("GET", "/api/tasks", headers, null)));
            assertEquals(403, ex.statusCode());
        }

        prod.validateRequest(writeContext(cookie, ORIGIN, session.csrfToken(), null));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext(cookie, "http://127.0.0.1:15173", session.csrfToken(), null)));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext(cookie, "*", session.csrfToken(), null)));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext(cookie, null, session.csrfToken(), null)));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext(cookie, ORIGIN, session.csrfToken(), "cross-site")));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext(cookie, ORIGIN, session.csrfToken(), "same-site")));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext(cookie, ORIGIN, null, null)));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext(cookie, ORIGIN, "wrong-token", null)));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                writeContext("AP_P1_SID=bogus", ORIGIN, session.csrfToken(), null)));

        LocalOriginPolicy devPolicy = new LocalOriginPolicy(HOST, java.util.Set.of(ORIGIN), true, sessions);
        devPolicy.validateRequest(writeContext(cookie, "http://127.0.0.1:15173", session.csrfToken(), null));
        assertFalse(prod.devOriginAllowed());
        assertTrue(devPolicy.devOriginAllowed());
        assertThrows(IllegalArgumentException.class, () -> new LocalOriginPolicy(
                HOST, java.util.Set.of("*"), false, sessions));
        assertThrows(IllegalArgumentException.class, () -> new LocalOriginPolicy(
                HOST, java.util.Set.of("http://localhost:15173"), false, sessions));

        for (String query : new String[]{"token=abc", "csrf=abc", "sid=abc", "session=abc", "xsrf=abc", "api_key=abc", "key=abc", "after=ap1.x&token=t"}) {
            assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                    LocalOriginPolicy.RequestSecurityContext.of("GET", "/api/tasks", Map.of("Host", HOST, "Cookie", cookie), query)),
                    "query must be rejected: " + query);
        }

        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                LocalOriginPolicy.RequestSecurityContext.of("GET", "/api/tasks/t1/events",
                        Map.of("Host", HOST, "Cookie", cookie, "Sec-Fetch-Site", "cross-site"), null)));
        assertThrows(SecurityForbiddenException.class, () -> prod.validateRequest(
                LocalOriginPolicy.RequestSecurityContext.of("GET", "/api/bootstrap",
                        Map.of("Host", HOST, "Sec-Fetch-Site", "cross-site"), null)));

        EvidenceSupport.writeJson("m2-4a-security/origin-host-csrf-matrix.json", Map.of(
                "exactHost", HOST,
                "formalOrigin", ORIGIN,
                "prodRejectsDevOrigin15173", true,
                "devFlagExplicitlyEnables15173", true,
                "wildcardAndLocalhostRejected", true,
                "crossSiteFetchRejected", true,
                "urlCredentialParamsRejected", 8,
                "missingOrWrongCsrfRejected", true,
                "sessionCookieValidated", cookie.startsWith("AP_P1_SID=")));
        assertNotNull(session.csrfToken().getBytes(StandardCharsets.UTF_8));
    }

    private static LocalOriginPolicy.RequestSecurityContext writeContext(
            String cookie, String origin, String csrf, String fetchSite) {
        Map<String, String> headers = new java.util.HashMap<>();
        headers.put("Host", HOST);
        headers.put("Content-Type", "application/json");
        if (cookie != null) headers.put("Cookie", cookie);
        if (origin != null) headers.put("Origin", origin);
        if (csrf != null) headers.put("X-XSRF-TOKEN", csrf);
        if (fetchSite != null) headers.put("Sec-Fetch-Site", fetchSite);
        return LocalOriginPolicy.RequestSecurityContext.of("POST", "/api/tasks/t1/actions", headers, null);
    }
}
