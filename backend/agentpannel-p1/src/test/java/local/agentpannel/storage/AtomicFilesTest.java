package local.agentpannel.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

final class AtomicFilesTest {
    @Test
    void atomicMoveUnsupportedFailsExplicitlyWithoutReplacingTarget() throws Exception {
        Path root = EvidenceSupport.resetDirectory("atomic/unsupported");
        Path source = root.resolve("candidate.tmp");
        Path target = root.resolve("published.json");
        Files.writeString(source, "new", StandardCharsets.UTF_8);
        Files.writeString(target, "original", StandardCharsets.UTF_8);
        AtomicMoveNotSupportedException error =
                assertThrows(
                        AtomicMoveNotSupportedException.class,
                        () ->
                                AtomicFiles.replace(
                                        source,
                                        target,
                                        (from, to) -> {
                                            throw new AtomicMoveNotSupportedException(
                                                    from.toString(),
                                                    to.toString(),
                                                    "injected filesystem limitation");
                                        }));
        assertTrue(error.getReason().contains("atomic replacement requires"));
        assertEquals("original", Files.readString(target, StandardCharsets.UTF_8));
        assertTrue(Files.exists(source));
        EvidenceSupport.writeJson(
                "atomic/unsupported-move.json",
                Map.of(
                        "failed", true,
                        "reason", error.getReason(),
                        "target", Files.readString(target, StandardCharsets.UTF_8),
                        "sourceStillExists", Files.exists(source)));
    }
}
