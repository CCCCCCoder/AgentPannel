package local.agentpannel.storage;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

public final class AtomicFiles {
    @FunctionalInterface
    interface MoveOperation {
        void move(Path source, Path target) throws IOException;
    }

    private AtomicFiles() {}

    public static void replace(Path source, Path target) throws IOException {
        replace(
                source,
                target,
                (from, to) ->
                        Files.move(
                                from,
                                to,
                                StandardCopyOption.ATOMIC_MOVE,
                                StandardCopyOption.REPLACE_EXISTING));
    }

    static void replace(Path source, Path target, MoveOperation operation)
            throws IOException {
        try {
            operation.move(source, target);
        } catch (AtomicMoveNotSupportedException error) {
            throw new AtomicMoveNotSupportedException(
                    source.toString(),
                    target.toString(),
                    "atomic replacement requires a supported filesystem: "
                            + error.getReason());
        }
    }
}
