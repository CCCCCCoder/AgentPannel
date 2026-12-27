package local.agentpannel.review;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import local.agentpannel.storage.AtomicFiles;

public final class ToolEvidenceLedger {
    public interface EvidenceBackend {
        Map<String, Map<String, ReviewDeliveryValidator.ToolEvidence>> loadAll()
                throws IOException;

        void persistTask(
                String taskId, List<ReviewDeliveryValidator.ToolEvidence> evidence)
                throws IOException;
    }

    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private final ConcurrentMap<String, Map<String, ReviewDeliveryValidator.ToolEvidence>>
            byTask = new ConcurrentHashMap<>();
    private final List<Consumer<ReviewDeliveryValidator.ToolEvidence>> observers =
            new CopyOnWriteArrayList<>();
    private final Path directory;
    private final EvidenceWriter writer;
    private final EvidenceBackend backend;

    @FunctionalInterface
    interface EvidenceWriter {
        void write(
                Path directory,
                String taskId,
                List<ReviewDeliveryValidator.ToolEvidence> evidence)
                throws IOException;
    }

    public ToolEvidenceLedger() {
        this.directory = null;
        this.writer = ToolEvidenceLedger::writeEvidenceFile;
        this.backend = null;
    }

    public ToolEvidenceLedger(Path directory) {
        this(directory, ToolEvidenceLedger::writeEvidenceFile);
    }

    public ToolEvidenceLedger(EvidenceBackend backend) {
        this.directory = null;
        this.writer = ToolEvidenceLedger::writeEvidenceFile;
        this.backend = java.util.Objects.requireNonNull(backend);
        try {
            Map<String, Map<String, ReviewDeliveryValidator.ToolEvidence>> loaded =
                    backend.loadAll();
            if (loaded != null) {
                loaded.forEach((key, value) -> byTask.put(key, new ConcurrentHashMap<>(value)));
            }
        } catch (IOException error) {
            throw new ReviewException(
                    ReviewException.Code.TOOL_FAILURE,
                    "unable to load SQLite tool evidence ledger",
                    error);
        }
    }

    ToolEvidenceLedger(Path directory, EvidenceWriter writer) {
        this.directory = directory.toAbsolutePath().normalize();
        this.writer = java.util.Objects.requireNonNull(writer);
        this.backend = null;
        try {
            Files.createDirectories(this.directory);
            load();
        } catch (IOException error) {
            throw new ReviewException(
                    ReviewException.Code.TOOL_FAILURE,
                    "unable to initialize tool evidence ledger",
                    error);
        }
    }

    public void observe(Consumer<ReviewDeliveryValidator.ToolEvidence> observer) {
        observers.add(java.util.Objects.requireNonNull(observer));
    }

    public void record(String taskId, ReviewDeliveryValidator.ToolEvidence evidence) {
        if (taskId == null
                || taskId.isBlank()
                || evidence == null
                || evidence.executionContext() == null
                || !taskId.equals(evidence.executionContext().taskId())) {
            throw new ReviewException(
                    ReviewException.Code.CORRUPT_DATA,
                    "tool evidence is outside its server-bound task context");
        }
        Map<String, ReviewDeliveryValidator.ToolEvidence> taskEvidence =
                byTask.computeIfAbsent(taskId, ignored -> new LinkedHashMap<>());
        synchronized (taskEvidence) {
            ReviewDeliveryValidator.ToolEvidence previous =
                    taskEvidence.get(evidence.toolCallId());
            if (previous != null) {
                if (!previous.equals(evidence)) {
                    throw new ReviewException(
                            ReviewException.Code.CORRUPT_DATA,
                            "toolCallId was reused with different evidence");
                }
                return;
            }
            Map<String, ReviewDeliveryValidator.ToolEvidence> candidate =
                    new LinkedHashMap<>(taskEvidence);
            candidate.put(evidence.toolCallId(), evidence);
            try {
                persist(taskId, candidate);
            } catch (RuntimeException error) {
                throw error;
            }
            taskEvidence.put(evidence.toolCallId(), evidence);
        }
        for (Consumer<ReviewDeliveryValidator.ToolEvidence> observer : observers) {
            observer.accept(evidence);
        }
    }

    public List<ReviewDeliveryValidator.ToolEvidence> evidence(String taskId) {
        Map<String, ReviewDeliveryValidator.ToolEvidence> taskEvidence = byTask.get(taskId);
        if (taskEvidence == null) {
            return List.of();
        }
        synchronized (taskEvidence) {
            return List.copyOf(new ArrayList<>(taskEvidence.values()));
        }
    }

    private void load() throws IOException {
        try (var paths = Files.list(directory)) {
            for (Path path :
                    paths.filter(item -> item.getFileName().toString().endsWith(".json"))
                            .sorted(Comparator.comparing(Path::toString))
                            .toList()) {
                EvidenceFile file = MAPPER.readValue(path.toFile(), EvidenceFile.class);
                if (file == null
                        || file.taskId() == null
                        || file.taskId().isBlank()
                        || file.evidence() == null) {
                    throw new IOException("invalid tool evidence file: " + path);
                }
                if (!path.getFileName().toString().equals(fileName(file.taskId()))) {
                    throw new IOException(
                            "tool evidence filename does not match its taskId: " + path);
                }
                if (byTask.containsKey(file.taskId())) {
                    throw new IOException(
                            "duplicate tool evidence taskId across files: " + file.taskId());
                }
                Map<String, ReviewDeliveryValidator.ToolEvidence> values =
                        new LinkedHashMap<>();
                for (ReviewDeliveryValidator.ToolEvidence item : file.evidence()) {
                    if (item == null
                            || item.toolCallId() == null
                            || item.toolCallId().isBlank()
                            || item.executionContext() == null
                            || !file.taskId().equals(item.executionContext().taskId())
                            || item.inputRevision() == null
                            || !item.inputRevision().equals(item.executionContext().inputRevision())) {
                        throw new IOException("invalid tool evidence entry: " + path);
                    }
                    ReviewDeliveryValidator.ToolEvidence previous =
                            values.putIfAbsent(item.toolCallId(), item);
                    if (previous != null && !previous.equals(item)) {
                        throw new IOException(
                                "conflicting duplicated tool evidence: " + path);
                    }
                }
                byTask.put(file.taskId(), values);
            }
        }
    }

    private void persist(
            String taskId,
            Map<String, ReviewDeliveryValidator.ToolEvidence> taskEvidence) {
        if (backend != null) {
            try {
                backend.persistTask(taskId, List.copyOf(taskEvidence.values()));
            } catch (IOException error) {
                throw new ReviewException(
                        ReviewException.Code.TOOL_FAILURE,
                        "unable to persist tool evidence to SQLite",
                        error);
            }
            return;
        }
        if (directory == null) {
            return;
        }
        try {
            writer.write(directory, taskId, List.copyOf(taskEvidence.values()));
        } catch (AtomicMoveNotSupportedException error) {
            throw new ReviewException(
                    ReviewException.Code.TOOL_FAILURE,
                    "tool evidence persistence requires an atomic filesystem",
                    error);
        } catch (IOException error) {
            throw new ReviewException(
                    ReviewException.Code.TOOL_FAILURE,
                    "unable to persist server-bound tool evidence",
                    error);
        }
    }

    static void writeEvidenceFile(
            Path directory,
            String taskId,
            List<ReviewDeliveryValidator.ToolEvidence> evidence)
            throws IOException {
        Path target = pathFor(directory, taskId);
        Path temporary =
                target.resolveSibling(target.getFileName() + "." + System.nanoTime() + ".tmp");
        try {
            EvidenceFile file = new EvidenceFile(taskId, List.copyOf(evidence));
            byte[] bytes = MAPPER.writeValueAsBytes(file);
            try (FileChannel channel =
                    FileChannel.open(
                            temporary,
                            StandardOpenOption.CREATE_NEW,
                            StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            AtomicFiles.replace(temporary, target);
        } catch (IOException error) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // Preserve the primary storage failure.
            }
            throw error;
        }
    }

    private Path pathFor(String taskId) {
        return pathFor(directory, taskId);
    }

    private static Path pathFor(Path directory, String taskId) {
        return directory.resolve(fileName(taskId));
    }

    private static String fileName(String taskId) {
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(taskId.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest) + ".json";
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }

    private record EvidenceFile(
            String taskId, List<ReviewDeliveryValidator.ToolEvidence> evidence) {}
}
