package local.agentpannel.security;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Enforces exact loopback Host, allowed Origin, Sec-Fetch-Site and session+CSRF on local APIs. */
public final class LocalOriginPolicy {
    public static final String DEFAULT_ALLOWED_HOST = "127.0.0.1:18087";
    public static final String DEFAULT_ALLOWED_ORIGIN = "http://127.0.0.1:18087";
    public static final String DEV_ORIGIN = "http://127.0.0.1:15173";

    private static final Set<String> SENSITIVE_QUERY_KEYS =
            Set.of("sid", "session", "token", "csrf", "xsrf", "api_key", "apikey", "key");
    private static final Set<String> WRITE_METHODS = Set.of("POST", "PUT", "DELETE", "PATCH");

    private volatile String allowedHost;
    private volatile Set<String> allowedOrigins;
    private final boolean devOriginAllowed;
    private final BootstrapSessionManager sessions;

    public record RequestSecurityContext(
            String method,
            String path,
            Map<String, String> headers,
            String rawQuery,
            Map<String, List<String>> multiValueQuery) {
        public static RequestSecurityContext of(
                String method, String path, Map<String, String> headers, String rawQuery) {
            return new RequestSecurityContext(method, path, headers, rawQuery, null);
        }

        public String header(String name) {
            if (headers == null) {
                return null;
            }
            String direct = headers.get(name);
            if (direct != null) {
                return direct;
            }
            for (var entry : headers.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(name)) {
                    return entry.getValue();
                }
            }
            return null;
        }
    }

    public record SecurityPrincipal(String ownerId, BootstrapSessionManager.LocalSession session) {}

    public LocalOriginPolicy(BootstrapSessionManager sessions) {
        this(DEFAULT_ALLOWED_HOST, Set.of(DEFAULT_ALLOWED_ORIGIN), false, sessions);
    }

    public LocalOriginPolicy(
            String allowedHost,
            Collection<String> allowedOrigins,
            boolean devOriginAllowed,
            BootstrapSessionManager sessions) {
        this.allowedHost = java.util.Objects.requireNonNull(allowedHost);
        java.util.Objects.requireNonNull(allowedOrigins);
        for (String origin : allowedOrigins) {
            if (origin == null || origin.equals("*") || origin.contains("*")) {
                throw new IllegalArgumentException("wildcard Origin is never allowed");
            }
            String lower = origin.toLowerCase(Locale.ROOT);
            if (lower.contains("localhost") && !DEFAULT_ALLOWED_ORIGIN.equals(origin)
                    && !DEV_ORIGIN.equals(origin)) {
                throw new IllegalArgumentException("localhost Origin alias is not allowed");
            }
        }
        this.allowedOrigins = Set.copyOf(allowedOrigins);
        this.devOriginAllowed = devOriginAllowed;
        this.sessions = java.util.Objects.requireNonNull(sessions);
    }

    public boolean devOriginAllowed() {
        return devOriginAllowed;
    }

    public String allowedHost() {
        return allowedHost;
    }

    public Set<String> effectiveAllowedOrigins() {
        Set<String> currentOrigins = allowedOrigins;
        if (!devOriginAllowed) {
            return currentOrigins;
        }
        java.util.LinkedHashSet<String> origins = new java.util.LinkedHashSet<>(currentOrigins);
        origins.add(DEV_ORIGIN);
        return java.util.Collections.unmodifiableSet(origins);
    }

    /** Only invoked when server.port=0 binds an ephemeral loopback test port. Never enables dev origins. */
    public synchronized void updateEphemeralLoopbackEndpoint(int boundPort) {
        if (boundPort <= 0 || boundPort > 65535) {
            throw new IllegalArgumentException("boundPort must be in 1..65535");
        }
        String host = "127.0.0.1:" + boundPort;
        String origin = "http://" + host;
        this.allowedHost = host;
        this.allowedOrigins = Set.of(origin);
    }

    public void validateRequest(RequestSecurityContext ctx) {
        if (ctx == null || ctx.method() == null) {
            throw new SecurityForbiddenException("invalid request context");
        }
        String host = ctx.header("Host");
        if (!allowedHost.equals(host)) {
            throw new SecurityForbiddenException("Host mismatch");
        }
        rejectSensitiveQuery(ctx);
        String origin = ctx.header("Origin");
        String fetchSite = ctx.header("Sec-Fetch-Site");
        String method = ctx.method().toUpperCase(Locale.ROOT);
        boolean isBootstrap =
                "GET".equals(method) && "/api/bootstrap".equals(normalizePath(ctx.path()));

        if (WRITE_METHODS.contains(method)) {
            if (origin == null || !effectiveAllowedOrigins().contains(origin)) {
                throw new SecurityForbiddenException("write Origin is missing or not allowed");
            }
            if (fetchSite != null && !"same-origin".equals(fetchSite)) {
                throw new SecurityForbiddenException("Sec-Fetch-Site rejected for write");
            }
            requireValidSessionAndCsrf(ctx);
            return;
        }

        if (origin != null && !effectiveAllowedOrigins().contains(origin)) {
            throw new SecurityForbiddenException("Origin not allowed");
        }
        if (fetchSite != null) {
            if (isBootstrap) {
                if ("cross-site".equals(fetchSite)) {
                    throw new SecurityForbiddenException("Sec-Fetch-Site cross-site rejected");
                }
            } else if (!"same-origin".equals(fetchSite) && !"none".equals(fetchSite)) {
                throw new SecurityForbiddenException("Sec-Fetch-Site must be same-origin or none");
            }
        }
        if (!isBootstrap) {
            requireValidSession(ctx);
        }
    }

    public SecurityPrincipal validateWriteRequest(RequestSecurityContext ctx, PrincipalProvider principals) {
        validateRequest(ctx);
        BootstrapSessionManager.LocalSession session = requireValidSession(ctx);
        if (!sessions.verifyCsrfToken(session, ctx.header(BootstrapSessionManager.CSRF_HEADER_NAME))) {
            throw new SecurityForbiddenException("CSRF token mismatch");
        }
        String ownerId = principals.currentOwnerId();
        if (ownerId == null || ownerId.isBlank()) {
            throw new SecurityForbiddenException("principal is missing");
        }
        return new SecurityPrincipal(ownerId, session);
    }

    private void requireValidSessionAndCsrf(RequestSecurityContext ctx) {
        BootstrapSessionManager.LocalSession session = requireValidSession(ctx);
        if (!sessions.verifyCsrfToken(session, ctx.header(BootstrapSessionManager.CSRF_HEADER_NAME))) {
            throw new SecurityForbiddenException("CSRF token missing or mismatch");
        }
    }

    private BootstrapSessionManager.LocalSession requireValidSession(RequestSecurityContext ctx) {
        String cookie = ctx.header("Cookie");
        String sid = extractSessionCookie(cookie);
        return sessions.validateSession(sid)
                .orElseThrow(() -> new SecurityForbiddenException("session is missing or expired"));
    }

    public static String extractSessionCookie(String cookieHeader) {
        if (cookieHeader == null || cookieHeader.isBlank()) {
            return null;
        }
        for (String part : cookieHeader.split(";")) {
            String item = part.trim();
            int eq = item.indexOf('=');
            if (eq > 0
                    && BootstrapSessionManager.SESSION_COOKIE_NAME.equals(item.substring(0, eq).trim())) {
                return item.substring(eq + 1).trim();
            }
        }
        return null;
    }

    private static void rejectSensitiveQuery(RequestSecurityContext ctx) {
        if (ctx.rawQuery() != null && !ctx.rawQuery().isEmpty()) {
            for (String pair : ctx.rawQuery().split("&")) {
                if (pair.isEmpty()) {
                    continue;
                }
                int eq = pair.indexOf('=');
                String rawKey = eq >= 0 ? pair.substring(0, eq) : pair;
                String key = URLDecoder.decode(rawKey, StandardCharsets.UTF_8)
                        .toLowerCase(Locale.ROOT);
                if (SENSITIVE_QUERY_KEYS.contains(key)) {
                    throw new SecurityForbiddenException("credentials must never be passed in URL query");
                }
            }
        }
        if (ctx.multiValueQuery() != null) {
            for (String key : ctx.multiValueQuery().keySet()) {
                if (key != null && SENSITIVE_QUERY_KEYS.contains(key.toLowerCase(Locale.ROOT))) {
                    throw new SecurityForbiddenException("credentials must never be passed in URL query");
                }
            }
        }
    }

    private static String normalizePath(String path) {
        if (path == null) {
            return "";
        }
        int query = path.indexOf('?');
        return query >= 0 ? path.substring(0, query) : path;
    }
}
