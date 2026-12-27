package local.agentpannel.runtime.agentscope;

import java.util.regex.Pattern;

public final class DiagnosticSanitizer {
    private static final Pattern BEARER =
            Pattern.compile("(?i)(Bearer\\s+)[A-Za-z0-9._~+/=-]+");
    private static final Pattern URL_USERINFO =
            Pattern.compile("(?i)([a-z][a-z0-9+.-]*://)[^/@\\s]+@");

    private DiagnosticSanitizer() {}

    public static String redact(String value, String configuredSecret) {
        if (value == null) {
            return null;
        }
        String sanitized = value;
        if (configuredSecret != null && !configuredSecret.isBlank()) {
            sanitized = sanitized.replace(configuredSecret, "[REDACTED]");
        }
        sanitized = BEARER.matcher(sanitized).replaceAll("$1[REDACTED]");
        return URL_USERINFO.matcher(sanitized).replaceAll("$1[REDACTED]@");
    }
}
