package local.agentpannel.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.LongSupplier;

/** In-memory per-start browser sessions with 8h idle / 24h absolute expiry and Synchronizer CSRF. */
public final class BootstrapSessionManager {
    public static final String SESSION_COOKIE_NAME = "AP_P1_SID";
    public static final String CSRF_HEADER_NAME = "X-XSRF-TOKEN";
    public static final Duration IDLE_TIMEOUT = Duration.ofHours(8);
    public static final Duration MAX_LIFETIME = Duration.ofHours(24);
    public static final int CSRF_TOKEN_BYTES = 32;

    private final ConcurrentMap<String, LocalSession> sessions = new ConcurrentHashMap<>();
    private final LongSupplier epochMillis;
    private final SecureRandom random = new SecureRandom();

    public BootstrapSessionManager() {
        this(Clock.systemUTC());
    }

    public BootstrapSessionManager(Clock clock) {
        Clock nonNull = java.util.Objects.requireNonNull(clock, "clock");
        this.epochMillis = nonNull::millis;
    }

    private BootstrapSessionManager(LongSupplier epochMillis, boolean direct) {
        this.epochMillis = epochMillis;
    }

    public static BootstrapSessionManager withClockSupplier(LongSupplier epochMillisSupplier) {
        return new BootstrapSessionManager(
                java.util.Objects.requireNonNull(epochMillisSupplier), true);
    }

    public record LocalSession(String sessionId, String csrfToken, long createdAt, long lastAccessedAt) {
        public LocalSession withLastAccessedAt(long timestamp) {
            return new LocalSession(sessionId, csrfToken, createdAt, timestamp);
        }

        public String sessionCookieValue() {
            return SESSION_COOKIE_NAME + "=" + sessionId;
        }

        @Override
        public String toString() {
            return "LocalSession[sessionId=<redacted>, csrfToken=<redacted>, createdAt="
                    + createdAt + ", lastAccessedAt=" + lastAccessedAt + "]";
        }
    }

    public LocalSession getOrCreateSession(String existingSid) {
        if (existingSid != null && !existingSid.isBlank()) {
            Optional<LocalSession> valid = validateSession(existingSid);
            if (valid.isPresent()) {
                return valid.get();
            }
        }
        long now = epochMillis.getAsLong();
        String sid = randomToken();
        String csrf = randomToken();
        LocalSession created = new LocalSession(sid, csrf, now, now);
        sessions.put(sid, created);
        return created;
    }

    public Optional<LocalSession> validateSession(String sid) {
        if (sid == null || sid.isBlank()) {
            return Optional.empty();
        }
        LocalSession current = sessions.get(sid);
        if (current == null) {
            return Optional.empty();
        }
        long now = epochMillis.getAsLong();
        if (!isAlive(current, now)) {
            sessions.remove(sid, current);
            return Optional.empty();
        }
        LocalSession refreshed = current.withLastAccessedAt(now);
        return sessions.replace(sid, current, refreshed)
                ? Optional.of(refreshed)
                : validateSession(sid);
    }

    public boolean verifyCsrfToken(LocalSession session, String presentedToken) {
        if (session == null || presentedToken == null) {
            return false;
        }
        byte[] expected = session.csrfToken().getBytes(StandardCharsets.UTF_8);
        byte[] presented = presentedToken.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expected, presented);
    }

    public int activeSessionCount() {
        long now = epochMillis.getAsLong();
        sessions.entrySet().removeIf(entry -> !isAlive(entry.getValue(), now));
        return sessions.size();
    }

    private boolean isAlive(LocalSession session, long now) {
        return now - session.lastAccessedAt() < IDLE_TIMEOUT.toMillis()
                && now - session.createdAt() < MAX_LIFETIME.toMillis();
    }

    private String randomToken() {
        byte[] bytes = new byte[CSRF_TOKEN_BYTES];
        random.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
