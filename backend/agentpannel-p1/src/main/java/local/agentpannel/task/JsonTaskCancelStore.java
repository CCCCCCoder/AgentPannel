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

public final class JsonTaskCancelStore implements TaskCancelStore {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private final Path directory;

    public JsonTaskCancelStore(Path confirmationDirectory) {
        this.directory =
                confirmationDirectory
                        .toAbsolutePath()
                        .normalize()
                        .resolve("cancel-states");
        try {
            Files.createDirectories(directory);
        } catch (IOException error) {
            throw new ConfirmationStateException(
                    "unable to create cancel state directory", error);
        }
    }

    public Path directory() {
        return directory;
    }

    public synchronized Optional<TaskCancelRecord> find(String taskId) {
        requireTaskId(taskId);
        return read(pathFor(taskId));
    }

    public synchronized List<TaskCancelRecord> list() {
        try (var paths = Files.list(directory)) {
            List<TaskCancelRecord> values = new ArrayList<>();
            for (Path path :
                    paths.filter(item -> item.getFileName().toString().endsWith(".json"))
                            .sorted(Comparator.comparing(Path::toString))
                            .toList()) {
                read(path).ifPresent(values::add);
            }
            return List.copyOf(values);
        } catch (IOException error) {
            throw new ConfirmationStateException(
                    "unable to enumerate cancel states", error);
        }
    }

    public synchronized TaskCancelRecord save(
            String taskId, TaskCancelStatus status, String requestId) {
        long nextVersion =
                find(taskId).map(record -> record.version() + 1).orElse(1L);
        return save(taskId, status, requestId, nextVersion);
    }

    public synchronized TaskCancelRecord save(
            String taskId, TaskCancelStatus status, String requestId, long version) {
        requireTaskId(taskId);
        TaskCancelRecord record =
                new TaskCancelRecord(
                        taskId, status, requestId, version, System.currentTimeMillis());
        writeAtomically(pathFor(taskId), record);
        return record;
    }

    private Optional<TaskCancelRecord> read(Path path) {
        if (!Files.exists(path)) {
            return Optional.empty();
        }
        try {
            return Optional.of(MAPPER.readValue(path.toFile(), TaskCancelRecord.class));
        } catch (IOException error) {
            throw new ConfirmationStateException("unable to read cancel state " + path, error);
        }
    }

    private void writeAtomically(Path path, TaskCancelRecord record) {
        Path temporary =
                path.resolveSibling(path.getFileName() + "." + System.nanoTime() + ".tmp");
        try {
            byte[] bytes = MAPPER.writeValueAsBytes(record);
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
                    "cancel state persistence requires an atomic filesystem for " + path, error);
        } catch (IOException error) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // The original failure is the actionable storage error.
            }
            throw new ConfirmationStateException(
                    "unable to persist cancel state " + path, error);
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
