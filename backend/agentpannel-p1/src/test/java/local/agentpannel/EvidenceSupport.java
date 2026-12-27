package local.agentpannel;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.UUID;
import java.util.regex.Pattern;

public final class EvidenceSupport {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    private static final DateTimeFormatter RUN_TIME =
            DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
    private static final Pattern SAFE_RUN_ID = Pattern.compile("[A-Za-z0-9._-]+");
    private static final Path BASE_ROOT = resolveBaseRoot();
    private static final String RUN_ID = resolveRunId();
    private static final Path RUN_ROOT = createRunRoot();

    private EvidenceSupport() {}

    public static Path evidenceBase() {
        return BASE_ROOT;
    }

    public static String runId() {
        return RUN_ID;
    }

    public static Path evidenceRoot() {
        return RUN_ROOT;
    }

    public static Path resetDirectory(String relative) {
        Path target = safeResolve(relative);
        try {
            if (Files.exists(target)) {
                try (var paths = Files.walk(target)) {
                    for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                        Files.delete(path);
                    }
                }
            }
            return Files.createDirectories(target);
        } catch (IOException error) {
            throw new IllegalStateException("Unable to prepare evidence directory " + target, error);
        }
    }

    public static Path ensureDirectory(String relative) {
        try {
            return Files.createDirectories(safeResolve(relative));
        } catch (IOException error) {
            throw new IllegalStateException("Unable to create evidence directory", error);
        }
    }

    public static void writeJson(String relative, Object value) {
        try {
            Path target = safeResolve(relative);
            Files.createDirectories(target.getParent());
            MAPPER.writeValue(target.toFile(), value);
        } catch (IOException error) {
            throw new IllegalStateException("Unable to write evidence " + relative, error);
        }
    }

    public static void writeText(String relative, String value) {
        try {
            Path target = safeResolve(relative);
            Files.createDirectories(target.getParent());
            Files.writeString(target, value, StandardCharsets.UTF_8);
        } catch (IOException error) {
            throw new IllegalStateException("Unable to write evidence " + relative, error);
        }
    }

    public static synchronized void recordTestStarted(String testKey) {
        updateTest(
                testKey,
                node -> {
                    node.put("status", "running");
                    node.put("startedAt", Instant.now().toString());
                    node.remove("endedAt");
                    node.remove("failure");
                });
    }

    public static synchronized void recordTestResult(
            String testKey, String status, Throwable failure) {
        updateTest(
                testKey,
                node -> {
                    node.put("status", status);
                    node.put("endedAt", Instant.now().toString());
                    if (failure == null) {
                        node.remove("failure");
                    } else {
                        ObjectNode detail = node.putObject("failure");
                        detail.put("type", failure.getClass().getName());
                        String message = failure.getMessage();
                        detail.put(
                                "message",
                                message == null
                                        ? ""
                                        : message.substring(0, Math.min(message.length(), 500)));
                    }
                });
    }

    private static void updateTest(
            String testKey, java.util.function.Consumer<ObjectNode> change) {
        Path indexPath = BASE_ROOT.resolve("index.json");
        try {
            ObjectNode index = readIndex(indexPath);
            ArrayNode runs = (ArrayNode) index.get("runs");
            ObjectNode run = null;
            for (JsonNode candidate : runs) {
                if (candidate.isObject() && RUN_ID.equals(candidate.path("runId").asText())) {
                    run = (ObjectNode) candidate;
                    break;
                }
            }
            if (run == null) {
                throw new IllegalStateException("Current run missing from index: " + RUN_ID);
            }
            ObjectNode tests = (ObjectNode) run.get("tests");
            ObjectNode test =
                    tests.has(testKey) ? (ObjectNode) tests.get(testKey) : tests.putObject(testKey);
            change.accept(test);
            run.put("updatedAt", Instant.now().toString());
            index.put("updatedAt", Instant.now().toString());
            writeIndex(indexPath, index);
        } catch (IOException error) {
            throw new IllegalStateException("Unable to update evidence index", error);
        }
    }

    private static Path resolveBaseRoot() {
        return Path.of(
                        System.getProperty(
                                "agentpannel.evidence.dir",
                                Path.of("target", "m1-evidence").toString()))
                .toAbsolutePath()
                .normalize();
    }

    private static String resolveRunId() {
        String configured = System.getProperty("agentpannel.run.id");
        if (configured != null && !configured.isBlank()) {
            String trimmed = configured.trim();
            if (!SAFE_RUN_ID.matcher(trimmed).matches()) {
                throw new IllegalArgumentException("Unsafe agentpannel.run.id: " + trimmed);
            }
            return trimmed;
        }
        return LocalDateTime.now(ZoneId.systemDefault()).format(RUN_TIME)
                + "-"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }

    private static Path createRunRoot() {
        Path runRoot = BASE_ROOT.resolve("runs").resolve(RUN_ID).toAbsolutePath().normalize();
        if (!runRoot.startsWith(BASE_ROOT)) {
            throw new IllegalArgumentException("Evidence run escaped base root");
        }
        try {
            Files.createDirectories(runRoot);
            Path index = BASE_ROOT.resolve("index.json");
            synchronized (EvidenceSupport.class) {
                ObjectNode root = readIndex(index);
                ArrayNode runs = (ArrayNode) root.get("runs");
                boolean exists =
                        runs.findValuesAsText("runId").stream().anyMatch(RUN_ID::equals);
                if (!exists) {
                    ObjectNode entry = runs.addObject();
                    entry.put("runId", RUN_ID);
                    entry.put("createdAt", Instant.now().toString());
                    entry.put("updatedAt", Instant.now().toString());
                    entry.put("evidencePath", runRoot.toString());
                    entry.putObject("environment")
                            .put("javaVersion", System.getProperty("java.version"))
                            .put("javaVendor", System.getProperty("java.vendor"))
                            .put("os", System.getProperty("os.name"))
                            .put("userDir", System.getProperty("user.dir"));
                    entry.putObject("tests");
                }
                root.put("updatedAt", Instant.now().toString());
                writeIndex(index, root);
            }
            Path markerDir = Path.of("target").toAbsolutePath().normalize();
            Files.createDirectories(markerDir);
            Files.writeString(
                    markerDir.resolve("agentpannel-run-id.txt"),
                    RUN_ID + System.lineSeparator(),
                    StandardCharsets.UTF_8);
            Files.writeString(
                    markerDir.resolve("agentpannel-evidence-path.txt"),
                    runRoot + System.lineSeparator(),
                    StandardCharsets.UTF_8);
            return runRoot;
        } catch (IOException error) {
            throw new ExceptionInInitializerError(error);
        }
    }

    private static ObjectNode readIndex(Path index) throws IOException {
        if (!Files.exists(index)) {
            ObjectNode root = MAPPER.createObjectNode();
            root.put("schemaVersion", 1);
            root.put("updatedAt", Instant.now().toString());
            root.putArray("runs");
            return root;
        }
        JsonNode parsed = MAPPER.readTree(index.toFile());
        if (parsed == null || !parsed.isObject()) {
            throw new IOException("Evidence index is not a JSON object: " + index);
        }
        return (ObjectNode) parsed;
    }

    private static void writeIndex(Path index, ObjectNode root) throws IOException {
        Files.createDirectories(index.getParent());
        Path temporary = index.resolveSibling(index.getFileName() + ".tmp");
        MAPPER.writeValue(temporary.toFile(), root);
        try {
            Files.move(
                    temporary,
                    index,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException error) {
            Files.move(temporary, index, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static Path safeResolve(String relative) {
        Path root = RUN_ROOT;
        Path target = root.resolve(relative).toAbsolutePath().normalize();
        if (!target.startsWith(root)) {
            throw new IllegalArgumentException("Evidence path escapes run root: " + relative);
        }
        return target;
    }
}
