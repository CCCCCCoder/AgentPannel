package local.agentpannel.application;

import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import local.agentpannel.delivery.DeterministicReportBuilder;
import local.agentpannel.delivery.ReportService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.task.TaskNotFoundException;

/**
 * Reads server-registered artifacts safely and delegates formal delivery to ReportService. Physical
 * paths always come from the server-side artifact index, never from client input.
 */
public final class TaskArtifactService {
    private final BusinessDatabase database;
    private final TaskService tasks;
    private volatile ReportService reportService;

    public TaskArtifactService(BusinessDatabase database, TaskService tasks) {
        this(database, tasks, null);
    }

    public TaskArtifactService(BusinessDatabase database, TaskService tasks, ReportService reportService) {
        this.database = database;
        this.tasks = tasks;
        this.reportService = reportService;
    }

    public void attachReportService(ReportService reportService) {
        this.reportService = reportService;
    }

    public ReportService reportService() {
        return reportService;
    }

    /** Delegates normal delivery to ReportService; never silently regenerates missing/corrupted R6 files. */
    public void ensureDeliveredArtifactRegistered(String taskId) {
        ReportService svc = reportService;
        if (svc == null) {
            svc = defaultReportService();
            reportService = svc;
        }
        svc.deliver(taskId);
    }

    private ReportService defaultReportService() {
        return new ReportService(
                database,
                () -> tasks.bridge(),
                tasks.dataSourceForDeliveryPublic(),
                tasks,
                local.agentpannel.delivery.CredentialLeakScanner.createDefault(),
                false);
    }

    public ArtifactDownload readOwnedArtifact(String ownerId, String taskId, String artifactId) {
        Map<String, Object> row = database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement(
                    "SELECT a.task_id, t.owner_id, a.physical_name, a.digest, a.size, a.input_revision FROM artifact a "
                            + "JOIN task t ON t.task_id=a.task_id WHERE a.artifact_id=? AND a.task_id=?")) {
                ps.setString(1, artifactId);
                ps.setString(2, taskId);
                try (var rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    Map<String, Object> m = new HashMap<>();
                    m.put("ownerId", rs.getString("owner_id"));
                    m.put("physicalName", rs.getString("physical_name"));
                    m.put("digest", rs.getString("digest"));
                    m.put("size", rs.getLong("size"));
                    m.put("inputRevision", rs.getString("input_revision"));
                    return m;
                }
            }
        });
        if (row == null || !ownerId.equals(row.get("ownerId"))) {
            throw TaskNotFoundException.generic();
        }
        String physical = (String) row.get("physicalName");
        Path baseDir = database.workspace().resolve("artifacts").toAbsolutePath().normalize();
        Path file = baseDir.resolve(physical).normalize();
        if (!file.getParent().equals(baseDir)) {
            throw new IllegalStateException("artifact physical path invalid");
        }
        ReportService svc = reportService;
        try {
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
                if (svc != null) {
                    svc.deliver(taskId); // records R6 audit + DELIVERY_FAILED/DELIVERY_CONFLICT without touching file
                }
                throw new DeliveryArtifactConflictException("DELIVERY_CONFLICT: registered artifact file is missing");
            }
            byte[] bytes = Files.readAllBytes(file);
            String actualDigest = DeterministicReportBuilder.sha256Hex(bytes);
            if (!actualDigest.equals(row.get("digest"))) {
                if (svc != null) {
                    svc.deliver(taskId); // records R6 REGISTERED_CORRUPTED audit without touching file
                }
                throw new DeliveryArtifactConflictException("DELIVERY_CONFLICT: registered artifact digest mismatch");
            }
            return new ArtifactDownload(physical, bytes, actualDigest);
        } catch (DeliveryArtifactConflictException e) {
            throw e;
        } catch (Exception e) {
            throw new DeliveryArtifactConflictException("DELIVERY_CONFLICT: artifact read failed");
        }
    }

    public record ArtifactDownload(String filename, byte[] content, String sha256) {}

    public static final class DeliveryArtifactConflictException extends RuntimeException {
        public DeliveryArtifactConflictException(String message) {
            super(message);
        }

        public int statusCode() {
            return 409;
        }
    }
}
