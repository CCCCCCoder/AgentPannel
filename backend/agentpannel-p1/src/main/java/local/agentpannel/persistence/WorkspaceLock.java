package local.agentpannel.persistence;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Exclusive OS file lock on {@code <workspace>/.workspace.lock}. Must be acquired before opening or
 * migrating business SQLite or LocalBackend. Never uses a PID file as a lock.
 */
public final class WorkspaceLock implements AutoCloseable {
    private final Path lockFile;
    private final FileChannel channel;
    private final FileLock lock;
    private final AtomicBoolean closed = new AtomicBoolean();

    private WorkspaceLock(Path lockFile, FileChannel channel, FileLock lock) {
        this.lockFile = lockFile;
        this.channel = channel;
        this.lock = lock;
    }

    public static WorkspaceLock acquire(Path workspace) {
        Path absoluteWorkspace = workspace.toAbsolutePath().normalize();
        Path lockFile = absoluteWorkspace.resolve(".workspace.lock");
        FileChannel channel = null;
        FileLock lock = null;
        try {
            java.nio.file.Files.createDirectories(absoluteWorkspace);
            channel =
                    FileChannel.open(
                            lockFile,
                            StandardOpenOption.CREATE,
                            StandardOpenOption.WRITE);
            lock = channel.tryLock();
            if (lock == null) {
                closeQuietly(channel);
                throw new WorkspaceLockException(
                        "workspace lock is already held by another process: " + lockFile);
            }
            return new WorkspaceLock(lockFile, channel, lock);
        } catch (OverlappingFileLockException error) {
            closeQuietly(channel);
            throw new WorkspaceLockException(
                    "workspace lock overlaps an existing lock in this JVM: " + lockFile, error);
        } catch (IOException error) {
            closeQuietly(channel);
            throw new WorkspaceLockException(
                    "unable to acquire workspace lock: " + lockFile, error);
        }
    }

    public Path lockFile() {
        return lockFile;
    }

    public boolean isValid() {
        return !closed.get() && lock.isValid();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        RuntimeException failure = null;
        try {
            lock.release();
        } catch (IOException | RuntimeException error) {
            failure = new WorkspaceLockException("failed to release workspace lock", error);
        }
        try {
            channel.close();
        } catch (IOException error) {
            WorkspaceLockException wrapped =
                    new WorkspaceLockException("failed to close workspace lock channel", error);
            if (failure == null) {
                failure = wrapped;
            } else {
                failure.addSuppressed(wrapped);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static void closeQuietly(FileChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (IOException ignored) {
            // Preserve the lock acquisition failure.
        }
    }

    /**
     * Standalone entry point for process-level lock contention tests. Exits non-zero on contention
     * before touching business.db, durable/ or LocalBackend.
     */
    public static void main(String[] args) {
        String workspace = null;
        String holdMillis = "60000";
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--workspace" -> workspace = args[++i];
                case "--hold-ms" -> holdMillis = args[++i];
                default -> {
                    System.err.println("Unknown argument: " + args[i]);
                    System.exit(2);
                }
            }
        }
        if (workspace == null || workspace.isBlank()) {
            System.err.println("--workspace is required");
            System.exit(2);
        }
        try (WorkspaceLock lock = acquire(Path.of(workspace))) {
            System.out.println("WORKSPACE_LOCK_ACQUIRED");
            System.out.flush();
            Thread.sleep(Long.parseLong(holdMillis));
            System.out.println("WORKSPACE_LOCK_RELEASED");
            System.out.flush();
        } catch (WorkspaceLockException error) {
            System.err.println("WORKSPACE_LOCK_CONTENTION: " + error.getMessage());
            System.err.flush();
            System.exit(73);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            System.exit(74);
        } catch (Exception error) {
            error.printStackTrace(System.err);
            System.exit(75);
        }
    }
}
