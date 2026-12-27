package local.agentpannel.task;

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
import java.util.List;
import java.util.Optional;
import local.agentpannel.storage.AtomicFiles;

/**
 * M2.1 专项最小确认存储。每个确认快照独占一个 JSON 文件，不承载完整任务模型。
 * M2.2 将用业务 SQLite 单写线程存储替换本实现。
 */
public final class JsonConfirmationSnapshotStore implements ConfirmationSnapshotStore {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private final Path directory;

    public JsonConfirmationSnapshotStore(Path directory) {
        this.directory = directory.toAbsolutePath().normalize();
        try {
            Files.createDirectories(this.directory);
        } catch (IOException error) {
            throw new ConfirmationStateException(
                    "unable to create confirmation snapshot directory", error);
        }
    }

    public Path directory() {
        return directory;
    }

    @Override
    public synchronized Optional<InteractionConfirmationSnapshot> find(String taskId) {
        requireTaskId(taskId);
        return read(pathFor(taskId));
    }

    @Override
    public synchronized List<InteractionConfirmationSnapshot> list() {
        try (var paths = Files.list(directory)) {
            List<InteractionConfirmationSnapshot> values = new ArrayList<>();
            for (Path path :
                    paths.filter(item -> item.getFileName().toString().endsWith(".json"))
                            .sorted(Comparator.comparing(Path::toString))
                            .toList()) {
                read(path).ifPresent(values::add);
            }
            return List.copyOf(values);
        } catch (IOException error) {
            throw new ConfirmationStateException(
                    "unable to enumerate confirmation snapshots", error);
        }
    }

    @Override
    public synchronized Optional<InteractionConfirmationSnapshot> saveIfVersion(
            InteractionConfirmationSnapshot snapshot, long expectedVersion) {
        if (snapshot == null) {
            throw new ConfirmationStateException("confirmation snapshot is required");
        }
        Path path = pathFor(snapshot.taskId());
        long actualVersion = read(path).map(InteractionConfirmationSnapshot::version).orElse(-1L);
        if (actualVersion != expectedVersion || snapshot.version() != expectedVersion + 1) {
            return Optional.empty();
        }
        writeAtomically(path, snapshot);
        return Optional.of(snapshot);
    }

    private Optional<InteractionConfirmationSnapshot> read(Path path) {
        if (!Files.exists(path)) {
            return Optional.empty();
        }
        try {
            return Optional.of(
                    MAPPER.readValue(path.toFile(), InteractionConfirmationSnapshot.class));
        } catch (IOException error) {
            throw new ConfirmationStateException(
                    "unable to read confirmation snapshot " + path, error);
        }
    }

    private void writeAtomically(Path path, InteractionConfirmationSnapshot snapshot) {
        Path temporary =
                path.resolveSibling(path.getFileName() + "." + System.nanoTime() + ".tmp");
        try {
            byte[] bytes = MAPPER.writeValueAsBytes(snapshot);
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
            AtomicFiles.replace(temporary, path);
        } catch (AtomicMoveNotSupportedException error) {
            throw new ConfirmationStateException(
                    "confirmation persistence requires an atomic filesystem for " + path,
                    error);
        } catch (IOException error) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // The original failure is the actionable storage error.
            }
            throw new ConfirmationStateException(
                    "unable to persist confirmation snapshot " + path, error);
        }
    }

    private Path pathFor(String taskId) {
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(taskId.getBytes(StandardCharsets.UTF_8));
            return directory.resolve(HexFormat.of().formatHex(digest) + ".json");
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }

    private static void requireTaskId(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            throw new ConfirmationStateException("taskId is required");
        }
    }
}
