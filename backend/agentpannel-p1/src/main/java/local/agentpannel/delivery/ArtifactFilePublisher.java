package local.agentpannel.delivery;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import local.agentpannel.persistence.TransactionGuard;

/**
 * Physical artifact file publisher (docs/03 section 8.2/8.3).
 *
 * <p>Never uses Files.move(..., ATOMIC_MOVE) as a non-overwrite primitive. NTFS mode uses
 * Files.createLink(target, temp) after CREATE_NEW temp write, force(true), close and full re-read.
 * All file IO runs outside SQLite write transactions guarded by TransactionGuard.
 */
public final class ArtifactFilePublisher {
    public enum PublishMode {
        NTFS_HARDLINK,
        FALLBACK_UNIQUE_NAME
    }

    public enum LinkStatus {
        LINKED,
        REUSED_SAME_DIGEST,
        CONFLICT_DIFFERENT,
        UNSUPPORTED
    }

    public record LinkOutcome(LinkStatus status, String observedDigest, String detail) {}

    public record WriteVerification(String digest, long size) {}

    private static final Pattern SAFE_NAME = Pattern.compile("[A-Za-z0-9._-]+");
    private static final Pattern OWN_TEMP = Pattern.compile("^\\.[A-Za-z0-9._-]+\\.[0-9a-f-]{36}\\.tmp$");
    private static final Pattern FALLBACK_NAME = Pattern.compile("^report-[0-9a-f-]{36}\\.md$");

    private final Path workspace;
    private final Path artifactsDir;
    private final boolean hardLinksDisabled;

    public ArtifactFilePublisher(Path workspace) {
        this(workspace, false);
    }

    public ArtifactFilePublisher(Path workspace, boolean hardLinksDisabled) {
        this.workspace = Objects.requireNonNull(workspace).toAbsolutePath().normalize();
        this.artifactsDir = this.workspace.resolve("artifacts").toAbsolutePath().normalize();
        this.hardLinksDisabled = hardLinksDisabled;
    }

    public Path workspace() {
        return workspace;
    }

    public Path artifactsDir() {
        return artifactsDir;
    }

    public boolean hardLinksDisabled() {
        return hardLinksDisabled;
    }

    /** Deterministic server-side target name (never client-supplied). */
    public String targetPhysicalName(String taskId, String kind, String inputRevision) {
        String raw = nullSafe(taskId) + "|" + nullSafe(kind) + "|" + nullSafe(inputRevision);
        return "report-" + sha256Hex(raw.getBytes(StandardCharsets.UTF_8)).substring(0, 32) + ".md";
    }

    public String newTempPhysicalName(String targetName) {
        requireSafeName(targetName);
        return "." + targetName + "." + UUID.randomUUID() + ".tmp";
    }

    public String newFallbackPhysicalName() {
        return "report-" + UUID.randomUUID() + ".md";
    }

    public Path resolveSafe(String physicalName) {
        requireSafeName(physicalName);
        Path resolved = artifactsDir.resolve(physicalName).normalize();
        if (!resolved.getParent().equals(artifactsDir)) {
            throw new IllegalArgumentException("artifact path escaped artifacts directory");
        }
        return resolved;
    }

    public Path tempFileFor(String tempPhysicalName) {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        return resolveSafe(tempPhysicalName);
    }

    public Path targetFileFor(String targetPhysicalName) {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        return resolveSafe(targetPhysicalName);
    }

    public WriteVerification writeNewFileAndVerify(String physicalName, byte[] bytes) throws IOException {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        Objects.requireNonNull(bytes);
        Path path = resolveSafe(physicalName);
        Files.createDirectories(artifactsDir);
        byte[] reread = null;
        try {
            try (FileChannel channel = FileChannel.open(path,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            reread = Files.readAllBytes(path);
            if (reread.length != bytes.length || !Arrays.equals(reread, bytes)) {
                throw new IOException("re-read byte verification failed for " + physicalName);
            }
            String digest = sha256Hex(reread);
            if (!digest.equals(sha256Hex(bytes))) {
                throw new IOException("re-read digest mismatch for " + physicalName);
            }
            return new WriteVerification(digest, reread.length);
        } catch (IOException | RuntimeException error) {
            // Only ever clean up the file path we just created via CREATE_NEW and verified ownership.
            try {
                Files.deleteIfExists(path);
            } catch (IOException suppressed) {
                error.addSuppressed(suppressed);
            }
            throw error;
        }
    }

    /** Read-only verification of any safe physical file; never mutates the file. */
    public WriteVerification verifyExisting(String physicalName, String expectedDigest, long expectedSize)
            throws IOException {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        Path path = resolveSafe(physicalName);
        if (!Files.isRegularFile(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("file is missing or not a regular file: " + physicalName);
        }
        byte[] bytes = Files.readAllBytes(path);
        String digest = sha256Hex(bytes);
        boolean matches = (expectedSize < 0 || bytes.length == expectedSize)
                && (expectedDigest == null || expectedDigest.equals(digest));
        if (!matches) {
            throw new IOException("digest or size mismatch for " + physicalName);
        }
        return new WriteVerification(digest, bytes.length);
    }

    public String digestOfFile(String physicalName) throws IOException {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        return sha256Hex(Files.readAllBytes(resolveSafe(physicalName)));
    }

    public byte[] readBytes(String physicalName) throws IOException {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        return Files.readAllBytes(resolveSafe(physicalName));
    }

    public LinkOutcome createHardLink(String targetPhysicalName, String tempPhysicalName) throws IOException {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        Path target = resolveSafe(targetPhysicalName);
        Path temp = resolveSafe(tempPhysicalName);
        try {
            Files.createLink(target, temp);
            return new LinkOutcome(LinkStatus.LINKED, digestOfFile(targetPhysicalName), "hardlink-created");
        } catch (FileAlreadyExistsException alreadyExists) {
            String targetDigest = digestOfFile(targetPhysicalName);
            String tempDigest = digestOfFile(tempPhysicalName);
            if (targetDigest.equals(tempDigest)) {
                return new LinkOutcome(LinkStatus.REUSED_SAME_DIGEST, targetDigest, "existing-target-same-digest");
            }
            return new LinkOutcome(LinkStatus.CONFLICT_DIFFERENT, targetDigest, "existing-target-different-digest");
        } catch (UnsupportedOperationException unsupported) {
            return new LinkOutcome(LinkStatus.UNSUPPORTED, null,
                    "hardlink-unsupported: " + unsupported.getClass().getSimpleName());
        } catch (java.nio.file.FileSystemException fsError) {
            // Non-EXISTENT link failures (cross-device, filesystem not supporting hard links, etc.).
            return new LinkOutcome(LinkStatus.UNSUPPORTED, null,
                    "hardlink-filesystem-unsupported: " + fsError.getClass().getSimpleName());
        } catch (SecurityException secError) {
            return new LinkOutcome(LinkStatus.UNSUPPORTED, null, "hardlink-security-restricted");
        }
    }

    /** Only deletes a known own temp name (.&lt;target&gt;.&lt;uuid&gt;.tmp), never directories or unknown files. */
    public boolean deleteOwnTemp(String tempPhysicalName) throws IOException {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        if (tempPhysicalName == null || !OWN_TEMP.matcher(tempPhysicalName).matches()) {
            throw new IllegalArgumentException("refusing to delete non-own temp file name");
        }
        return Files.deleteIfExists(resolveSafe(tempPhysicalName));
    }

    /** Only deletes an own fallback unique candidate after caller verified it is not registered. */
    public boolean deleteOwnFallbackCandidate(String physicalName) throws IOException {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        if (physicalName == null || !FALLBACK_NAME.matcher(physicalName).matches()) {
            throw new IllegalArgumentException("refusing to delete non-fallback-candidate name");
        }
        return Files.deleteIfExists(resolveSafe(physicalName));
    }

    public static String sha256Hex(byte[] bytes) {
        try {
            return java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static void requireSafeName(String name) {
        if (name == null || name.isBlank() || name.contains("..") || !SAFE_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("unsafe artifact physical name");
        }
        Path p = Path.of(name);
        if (p.getNameCount() != 1 || !p.getFileName().toString().equals(name)) {
            throw new IllegalArgumentException("physical name must be a single file name");
        }
    }

    private static String nullSafe(String s) {
        return s == null ? "" : s;
    }
}
