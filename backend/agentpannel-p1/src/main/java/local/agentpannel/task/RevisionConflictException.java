package local.agentpannel.task;

/** HTTP 409 semantic: stale observedRevision, carries currentRevision. */
public final class RevisionConflictException extends RuntimeException {
    private final long currentRevision;
    private final String snapshotPath;

    public RevisionConflictException(String message, long currentRevision) {
        this(message, currentRevision, null);
    }

    public RevisionConflictException(String message, long currentRevision, String snapshotPath) {
        super(message);
        this.currentRevision = currentRevision;
        this.snapshotPath = snapshotPath;
    }

    public long currentRevision() {
        return currentRevision;
    }

    public String snapshotPath() {
        return snapshotPath;
    }

    public int statusCode() {
        return 409;
    }
}
