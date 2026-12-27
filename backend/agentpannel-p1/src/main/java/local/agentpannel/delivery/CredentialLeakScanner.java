package local.agentpannel.delivery;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * X04 credential leak scanner. Findings never carry matched plaintext or token values; only stable
 * rule identifiers are reported so audit rows and logs stay credential-free.
 */
public final class CredentialLeakScanner {
    public record Finding(String ruleId, int offset) {}

    public record ScanResult(boolean clean, List<Finding> findings) {
        public ScanResult {
            findings = List.copyOf(findings);
        }

        public String summary() {
            if (clean) {
                return "clean";
            }
            StringBuilder sb = new StringBuilder();
            for (Finding f : findings) {
                if (sb.length() > 0) {
                    sb.append(',');
                }
                sb.append(f.ruleId());
            }
            return sb.toString();
        }
    }

    public record FileViolation(String relativePath, List<String> ruleIds) {
        public FileViolation {
            ruleIds = List.copyOf(ruleIds);
        }
    }

    public record DirectoryScanResult(int scannedFiles, List<FileViolation> violations) {
        public DirectoryScanResult {
            violations = List.copyOf(violations);
        }

        public boolean clean() {
            return violations.isEmpty();
        }
    }

    private record NamedPattern(String ruleId, Pattern pattern) {}

    private final Set<String> literalTokens = ConcurrentHashMap.newKeySet();
    private final List<NamedPattern> patterns = new ArrayList<>();
    private final boolean includeEnvironmentKey;

    public CredentialLeakScanner() {
        this(true);
    }

    public CredentialLeakScanner(boolean includeEnvironmentKey) {
        this.includeEnvironmentKey = includeEnvironmentKey;
        patterns.add(new NamedPattern("sk-token", Pattern.compile("(?<![A-Za-z0-9])sk-[A-Za-z0-9_-]{8,}")));
        patterns.add(new NamedPattern("bearer-token",
                Pattern.compile("(?i)Bearer\\s+[A-Za-z0-9._~+/=-]{8,}")));
        patterns.add(new NamedPattern("session-cookie-literal",
                Pattern.compile("AP_P1_SID=[A-Za-z0-9._~-]{4,}")));
        patterns.add(new NamedPattern("xsrf-header-value",
                Pattern.compile("(?i)X-XSRF-TOKEN\\s*:\\s*\"?[A-Za-z0-9._~+/=-]{8,}")));
        patterns.add(new NamedPattern("xsrf-json-value",
                Pattern.compile("(?i)\"X-XSRF-TOKEN\"\\s*:\\s*\"(?!X-XSRF-TOKEN\")[A-Za-z0-9._~+/=-]{8,}\"")));
        if (includeEnvironmentKey) {
            String env = System.getenv("APP_MODEL_API_KEY");
            if (env != null && !env.isBlank()) {
                registerToken(env);
            }
        }
    }

    public static CredentialLeakScanner createDefault() {
        return new CredentialLeakScanner(true);
    }

    public CredentialLeakScanner registerToken(String token) {
        if (token != null && token.length() >= 4) {
            literalTokens.add(token);
        }
        return this;
    }

    public CredentialLeakScanner registerPattern(String ruleId, Pattern pattern) {
        Objects.requireNonNull(ruleId);
        Objects.requireNonNull(pattern);
        synchronized (patterns) {
            patterns.add(new NamedPattern(ruleId, pattern));
        }
        return this;
    }

    public ScanResult scan(String text) {
        if (text == null || text.isEmpty()) {
            return new ScanResult(true, List.of());
        }
        List<Finding> findings = new ArrayList<>();
        for (String token : literalTokens) {
            int idx = text.indexOf(token);
            if (idx >= 0) {
                findings.add(new Finding("registered-literal-" + Integer.toHexString(token.hashCode()), idx));
            }
        }
        List<NamedPattern> snapshot;
        synchronized (patterns) {
            snapshot = List.copyOf(patterns);
        }
        for (NamedPattern named : snapshot) {
            Matcher matcher = named.pattern().matcher(text);
            while (matcher.find()) {
                findings.add(new Finding(named.ruleId(), matcher.start()));
            }
        }
        return new ScanResult(findings.isEmpty(), findings);
    }

    public ScanResult scanBytes(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return new ScanResult(true, List.of());
        }
        List<Finding> findings = new ArrayList<>(scan(new String(bytes, StandardCharsets.UTF_8)).findings());
        for (String token : literalTokens) {
            byte[] needle = token.getBytes(StandardCharsets.UTF_8);
            int idx = indexOf(bytes, needle);
            if (idx >= 0) {
                findings.add(new Finding("raw-literal-" + Integer.toHexString(token.hashCode()), idx));
            }
        }
        return new ScanResult(findings.isEmpty(), findings);
    }

    public ScanResult scanFile(Path file) throws IOException {
        Objects.requireNonNull(file);
        if (!Files.isRegularFile(file)) {
            return new ScanResult(true, List.of());
        }
        return scanBytes(Files.readAllBytes(file));
    }

    public DirectoryScanResult scanDirectory(Path directory) throws IOException {
        Objects.requireNonNull(directory);
        if (!Files.exists(directory)) {
            return new DirectoryScanResult(0, List.of());
        }
        List<FileViolation> violations = new ArrayList<>();
        int count = 0;
        try (Stream<Path> walk = Files.walk(directory)) {
            for (Path p : walk.filter(Files::isRegularFile)
                    .sorted(Comparator.comparing(Path::toString)).toList()) {
                // SQLite -wal/-shm are scanned as regular files as well.
                count++;
                ScanResult result = scanFile(p);
                if (!result.clean()) {
                    String rel = directory.relativize(p).toString().replace('\\', '/');
                    violations.add(new FileViolation(rel, result.findings().stream().map(Finding::ruleId).distinct().toList()));
                }
            }
        }
        return new DirectoryScanResult(count, violations);
    }

    /** Safe redaction for logs/diagnostics. */
    public String redact(String text) {
        if (text == null || text.isEmpty()) {
            return text;
        }
        String out = text;
        for (String token : literalTokens) {
            out = out.replace(token, "[REDACTED_CREDENTIAL]");
        }
        List<NamedPattern> snapshot;
        synchronized (patterns) {
            snapshot = List.copyOf(patterns);
        }
        for (NamedPattern named : snapshot) {
            out = named.pattern().matcher(out).replaceAll("[REDACTED:" + named.ruleId() + "]");
        }
        return out;
    }

    private static int indexOf(byte[] haystack, byte[] needle) {
        if (needle.length == 0 || haystack.length < needle.length) {
            return -1;
        }
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }
}
