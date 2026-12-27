package local.agentpannel.runtime.agentscope;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import java.net.URI;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

@JsonAutoDetect(
        fieldVisibility = JsonAutoDetect.Visibility.NONE,
        getterVisibility = JsonAutoDetect.Visibility.NONE,
        isGetterVisibility = JsonAutoDetect.Visibility.NONE)
public final class ModelRuntimeConfig {
    public enum Mode {
        FIXTURE,
        LIVE
    }

    private final Mode mode;
    private final String baseUrl;
    private final String modelId;
    private final Path dataDir;
    private final String apiKey;

    private ModelRuntimeConfig(
            Mode mode,
            String baseUrl,
            String modelId,
            Path dataDir,
            String apiKey) {
        this.mode = Objects.requireNonNull(mode);
        this.dataDir = Objects.requireNonNull(dataDir).toAbsolutePath().normalize();
        this.baseUrl = baseUrl;
        this.modelId = modelId;
        this.apiKey = mode == Mode.FIXTURE ? null : apiKey;
    }

    public static ModelRuntimeConfig fromEnvironment() {
        String rawMode = System.getenv("APP_MODEL_MODE");
        Mode mode = parseMode(rawMode);
        String apiKey =
                mode == Mode.FIXTURE ? null : System.getenv("APP_MODEL_API_KEY");
        return fromValues(
                rawMode,
                System.getenv("APP_MODEL_BASE_URL"),
                System.getenv("APP_MODEL_ID"),
                System.getenv("APP_DATA_DIR"),
                apiKey);
    }

    public static ModelRuntimeConfig fromValues(
            String mode,
            String baseUrl,
            String modelId,
            String dataDir,
            String apiKey) {
        Mode resolvedMode = parseMode(mode);
        Path resolvedDataDir =
                dataDir == null || dataDir.isBlank()
                        ? Path.of("./var/p1")
                        : Path.of(dataDir.trim());
        return new ModelRuntimeConfig(
                resolvedMode,
                blankToNull(baseUrl),
                blankToNull(modelId),
                resolvedDataDir,
                resolvedMode == Mode.FIXTURE ? null : blankToNull(apiKey));
    }

    public Mode mode() {
        return mode;
    }

    public String baseUrl() {
        return baseUrl;
    }

    public String modelId() {
        return modelId;
    }

    public Path dataDir() {
        return dataDir;
    }

    public String requireApiKey() {
        if (apiKey == null) {
            throw new IllegalStateException("APP_MODEL_API_KEY is required for live mode");
        }
        return apiKey;
    }

    public String requireBaseUrl() {
        if (baseUrl == null) {
            throw new IllegalStateException("APP_MODEL_BASE_URL is required for live mode");
        }
        return baseUrl;
    }

    public String requireModelId() {
        if (modelId == null) {
            throw new IllegalStateException("APP_MODEL_ID is required for live mode");
        }
        return modelId;
    }

    public String redact(String value) {
        return DiagnosticSanitizer.redact(value, apiKey);
    }

    public Map<String, Object> safeSummary() {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("mode", mode.name().toLowerCase());
        summary.put("baseUrl", baseUrl == null ? "unset" : safeUrl(baseUrl));
        summary.put("modelId", modelId == null ? "unset" : modelId);
        summary.put("dataDir", dataDir.toString());
        summary.put("apiKey", apiKey == null ? "unset" : "configured");
        return summary;
    }

    @Override
    public String toString() {
        return "ModelRuntimeConfig" + safeSummary();
    }

    private static Mode parseMode(String mode) {
        return mode == null || mode.isBlank()
                ? Mode.FIXTURE
                : Mode.valueOf(mode.trim().toUpperCase());
    }

    private static String safeUrl(String value) {
        try {
            URI uri = URI.create(value);
            if (uri.getScheme() == null || uri.getHost() == null) {
                return DiagnosticSanitizer.redact(value, null)
                        .replaceAll("[?#].*$", "");
            }
            StringBuilder output =
                    new StringBuilder().append(uri.getScheme()).append("://");
            String host = uri.getHost();
            output.append(host.contains(":") ? "[" + host + "]" : host);
            if (uri.getPort() >= 0) {
                output.append(':').append(uri.getPort());
            }
            if (uri.getRawPath() != null) {
                output.append(uri.getRawPath());
            }
            return output.toString();
        } catch (IllegalArgumentException error) {
            return DiagnosticSanitizer.redact(value, null).replaceAll("[?#].*$", "");
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }
}
