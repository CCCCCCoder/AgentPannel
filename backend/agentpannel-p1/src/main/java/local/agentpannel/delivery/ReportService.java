package local.agentpannel.delivery;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.domain.ExecutionState;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.SqliteConfirmationSnapshotStore;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.TransactionGuard;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewResult;
import local.agentpannel.review.ThresholdSource;
import local.agentpannel.review.ToolEvidenceLedger;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.TaskNotFoundException;
import local.agentpannel.task.TaskToolSurface;

/**
 * Trusted report delivery service (docs/03 sections 8.1-8.4). All file IO, SHA-256, force and
 * hard-link calls run outside SQLite write transactions; DB transactions are short single-writer ops.
 */
public final class ReportService {
    public static final String KIND_REPORT = "report";

    public enum Stage {
        INTENT_RECORDED,
        TEMP_WRITE_STARTED,
        TEMP_VERIFIED,
        TARGET_LINKED,
        REGISTRATION_COMMITTED
    }

    public record StageContext(
            Stage stage,
            String taskId,
            String intentId,
            String targetPhysicalName,
            String tempPhysicalName,
            byte[] candidateBytes) {}

    @FunctionalInterface
    public interface StageObserver {
        StageObserver NOOP = (context) -> {};

        void onStage(StageContext context);
    }

    public record ArtifactRow(
            String artifactId,
            String taskId,
            String kind,
            String inputRevision,
            String physicalName,
            String digest,
            long size,
            String state) {}

    public record ReportOutcome(
            String taskId,
            boolean delivered,
            boolean conflict,
            boolean rejected,
            String code,
            String reason,
            int attempt,
            String artifactId,
            String physicalName,
            String digest,
            long size,
            String publishMode,
            String matrixCase) {
        public static ReportOutcome of(String taskId, boolean delivered, String code, String reason,
                                       ArtifactRow row, String matrixCase) {
            return new ReportOutcome(taskId, delivered, !delivered && "DELIVERY_CONFLICT".equals(code),
                    !delivered && !"DELIVERY_CONFLICT".equals(code), code, reason, 0,
                    row != null ? row.artifactId() : null,
                    row != null ? row.physicalName() : null,
                    row != null ? row.digest() : null,
                    row != null ? row.size() : 0,
                    null, matrixCase);
        }
    }

    private static final TaskCommandRepository TASK_REPO = new TaskCommandRepository();

    private final BusinessDatabase database;
    private final Supplier<AgentScopeBridge> bridgeSupplier;
    private final ReviewDataSource dataSource;
    private final TaskService tasks;
    private final CredentialLeakScanner leakScanner;
    private final ArtifactFilePublisher files;
    private final DeliveryIntentStore intents;
    private final ReportVerificationGate gate;
    private final DeterministicReportBuilder builder = new DeterministicReportBuilder();
    private final SqliteConfirmationSnapshotStore snapshots;
    private final ConcurrentHashMap<String, ReentrantLock> taskLocks = new ConcurrentHashMap<>();
    private volatile DualCursorProjectionService projection;
    private volatile StageObserver stageObserver = StageObserver.NOOP;

    public ReportService(
            BusinessDatabase database,
            Supplier<AgentScopeBridge> bridgeSupplier,
            ReviewDataSource dataSource,
            TaskService tasks,
            CredentialLeakScanner leakScanner,
            boolean hardLinksDisabled) {
        this(database, bridgeSupplier, dataSource, tasks, leakScanner, hardLinksDisabled, null);
    }

    public ReportService(
            BusinessDatabase database,
            Supplier<AgentScopeBridge> bridgeSupplier,
            ReviewDataSource dataSource,
            TaskService tasks,
            CredentialLeakScanner leakScanner,
            boolean hardLinksDisabled,
            ArtifactFilePublisher customPublisher) {
        this.database = Objects.requireNonNull(database);
        this.bridgeSupplier = Objects.requireNonNull(bridgeSupplier);
        this.dataSource = Objects.requireNonNull(dataSource);
        this.tasks = tasks;
        this.leakScanner = leakScanner != null ? leakScanner : CredentialLeakScanner.createDefault();
        this.files = customPublisher != null
                ? customPublisher : new ArtifactFilePublisher(database.workspace(), hardLinksDisabled);
        this.intents = new DeliveryIntentStore(database);
        this.gate = new ReportVerificationGate(this.leakScanner);
        this.snapshots = new SqliteConfirmationSnapshotStore(database);
    }

    public ArtifactFilePublisher publisher() {
        return files;
    }

    public DeliveryIntentStore intents() {
        return intents;
    }

    public ReportVerificationGate gate() {
        return gate;
    }

    public void setStageObserver(StageObserver stageObserver) {
        this.stageObserver = stageObserver != null ? stageObserver : StageObserver.NOOP;
    }

    public StageObserver stageObserver() {
        return stageObserver;
    }

    private void notifyStage(Stage stage, String taskId, String intentId, String targetName, String tempName, byte[] bytes) {
        stageObserver.onStage(new StageContext(stage, taskId, intentId, targetName, tempName, bytes));
    }

    private ToolEvidenceLedger resolveLedger() {
        AgentScopeBridge bridge = bridgeSupplier.get();
        return bridge != null ? bridge.evidenceLedger() : null;
    }

    private DualCursorProjectionService projection() {
        if (projection == null) {
            synchronized (this) {
                if (projection == null) {
                    projection = tasks != null ? tasks.platformProjection()
                            : new DualCursorProjectionService(database, bridgeSupplier.get());
                }
            }
        }
        return projection;
    }

    private ReentrantLock lockFor(String taskId) {
        return taskLocks.computeIfAbsent(taskId, k -> new ReentrantLock());
    }

    /** Entry used by pump / startup normal delivery path. Idempotent and never auto-overwrites R6/R5. */
    public ReportOutcome deliver(String taskId) {
        ReentrantLock lock = lockFor(taskId);
        lock.lock();
        try {
            return deliverInternal(taskId, false, null, false);
        } catch (IOException e) {
            throw new IllegalStateException("delivery IO failure: " + safeMessage(e), e);
        } finally {
            lock.unlock();
        }
    }

    /** Startup recovery scan of unfinished intents and registered artifacts (R1-R6). */
    public Map<String, ReportOutcome> recoverPendingOnStartup() {
        Map<String, ReportOutcome> results = new LinkedHashMap<>();
        List<String> taskIds = database.readExecutor().query(c -> {
            List<String> list = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT task_id FROM task WHERE turn_id IS NOT NULL ORDER BY created_at")) {
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) list.add(rs.getString(1));
                }
            }
            return list;
        });
        for (String taskId : taskIds) {
            TaskRecord task = getTask(taskId);
            if (task == null || "CANCELED".equals(task.cancelStatus())
                    || BlockReason.DEFINITION_MISSING.name().equals(task.blockReason())) {
                continue;
            }
            try {
                results.put(taskId, deliver(taskId));
            } catch (RuntimeException error) {
                results.put(taskId, new ReportOutcome(taskId, false, false, true, "RECOVERY_ERROR",
                        safeMessage(error), 0, null, null, null, 0, null, "ERROR"));
            }
        }
        return results;
    }

    /** Controlled retryDelivery (R6/R5). Never overwrites old physical path. */
    public ReportOutcome retryDelivery(String taskId) {
        ReentrantLock lock = lockFor(taskId);
        lock.lock();
        try {
            return deliverInternal(taskId, true, null, true);
        } catch (IOException e) {
            throw new IllegalStateException("retryDelivery IO failure: " + safeMessage(e), e);
        } finally {
            lock.unlock();
        }
    }

    /** Low-level publication entry used by G06 tests with caller-supplied candidate bytes. */
    public ReportOutcome publishCandidateBytes(String taskId, String inputRevision, byte[] bytes, String publishModeOverride) {
        ReentrantLock lock = lockFor(taskId);
        lock.lock();
        try {
            String digest = DeterministicReportBuilder.sha256Hex(bytes);
            ArtifactRow existing = findArtifact(taskId, KIND_REPORT, inputRevision);
            if (existing != null) {
                if (existing.digest().equals(digest) && physicalMatches(existing, bytes)) {
                    ReportOutcome same = ReportOutcome.of(taskId, true, "ALREADY_REGISTERED_SAME", "已存在同摘要登记", existing, "IDEMPOTENT");
                    return withMeta(same, 0, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name(), bytes.length);
                }
                String targetName = files.targetPhysicalName(taskId, KIND_REPORT, inputRevision);
                int attempt = intents.maxAttempt(taskId, KIND_REPORT, inputRevision) + 1;
                String mode = publishModeOverride != null ? publishModeOverride
                        : ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name();
                DeliveryIntentStore.Intent conflict = intents.insertIntent(taskId, KIND_REPORT, inputRevision, attempt,
                        targetName, files.newTempPhysicalName(targetName), mode);
                intents.updateState(conflict.intentId(), "CONFLICT", digest, (long) bytes.length, "candidate-differs-from-registered");
                intents.insertAudit(taskId, existing.artifactId(), inputRevision, targetName,
                        digest, existing.digest(), "CONFLICT_EXISTING_DIFFERENT", "losing candidate differs from unique registration");
                return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                        "候选内容与已唯一登记报告冲突，未覆盖原登记", attempt,
                        existing.artifactId(), existing.physicalName(), digest, bytes.length, mode, "R5");
            }
            String targetName = files.targetPhysicalName(taskId, KIND_REPORT, inputRevision);
            if (publishModeOverride == null
                    || ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name().equals(publishModeOverride)) {
                if (Files.isRegularFile(files.targetFileFor(targetName))) {
                    String targetDigest = files.digestOfFile(targetName);
                    if (!targetDigest.equals(digest)) {
                        int attempt = intents.maxAttempt(taskId, KIND_REPORT, inputRevision) + 1;
                        DeliveryIntentStore.Intent intent = intents.insertIntent(taskId, KIND_REPORT, inputRevision, attempt,
                                targetName, files.newTempPhysicalName(targetName), ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
                        intents.updateState(intent.intentId(), "CONFLICT", digest, (long) bytes.length, "pre-existing-target-different");
                        intents.insertAudit(taskId, null, inputRevision, targetName, digest, targetDigest,
                                "CONFLICT_EXISTING_DIFFERENT", "target exists with different digest before registration");
                        markTaskDeliveryConflict(taskId, DeliveryState.RECONCILING, BlockReason.DELIVERY_CONFLICT.name());
                        return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                                "目标物理文件已存在且摘要冲突", attempt, null, targetName, digest, bytes.length,
                                ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name(), "R5");
                    }
                }
            }
            return publishNew(taskId, inputRevision, bytes, attemptFor(taskId, inputRevision), publishModeOverride);
        } catch (IOException e) {
            throw new IllegalStateException("IO error publishing candidate", e);
        } finally {
            lock.unlock();
        }
    }

    private ReportOutcome withMeta(ReportOutcome o, int attempt, String mode, long size) {
        return new ReportOutcome(o.taskId(), o.delivered(), o.conflict(), o.rejected(), o.code(), o.reason(),
                attempt, o.artifactId(), o.physicalName(), o.digest(), size, mode, o.matrixCase());
    }

    private int attemptFor(String taskId, String inputRevision) {
        return 0; // allocated atomically inside the delivery_intent write transaction
    }

    private ReportOutcome deliverInternal(String taskId, boolean explicitRetry, String overrideMode, boolean bypassPrecondition6)
            throws IOException {
        TaskRecord task = getTask(taskId);
        if (task == null) {
            throw TaskNotFoundException.generic();
        }
        String kind = KIND_REPORT;
        String rev = task.inputRevision();
        ArtifactRow existing = findArtifact(taskId, kind, rev);

        // Registered row exists: R4 (consistent) or R6 (missing / corrupted).
        if (existing != null) {
            PhysicalCheck check = checkPhysical(existing);
            if (check.ok()) {
                cleanupOwnTempFilesForTask(taskId, rev);
                ensureTaskDeliveredQuietly(taskId, task);
                return ReportOutcome.of(taskId, true, "DELIVERED", "已登记报告核验一致", existing, "R4");
            }
            String eventType = check.missing() ? "REGISTERED_MISSING" : "REGISTERED_CORRUPTED";
            boolean alreadyMarkedR6 = BlockReason.DELIVERY_CONFLICT.name().equals(task.blockReason())
                    && DeliveryState.DELIVERY_FAILED.name().equals(task.deliveryState());
            if (!alreadyMarkedR6 || !hasAuditFor(taskId, existing.physicalName(), eventType, check.observedDigest())) {
                intents.insertAudit(taskId, existing.artifactId(), rev, existing.physicalName(),
                        existing.digest(), check.observedDigest(), eventType,
                        check.missing() ? "registered artifact file missing" : "registered artifact digest mismatch");
            }
            if (!alreadyMarkedR6 || !DeliveryState.DELIVERY_FAILED.name().equals(task.deliveryState())) {
                markTaskDeliveryConflict(taskId, DeliveryState.DELIVERY_FAILED, BlockReason.DELIVERY_CONFLICT.name());
            }
            if (!explicitRetry) {
                return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                        check.missing() ? "已登记报告文件缺失" : "已登记报告文件损坏或摘要被篡改",
                        intents.maxAttempt(taskId, kind, rev), existing.artifactId(), existing.physicalName(),
                        check.observedDigest(), 0, null, "R6");
            }
            intents.insertAudit(taskId, existing.artifactId(), rev, existing.physicalName(),
                    existing.digest(), check.observedDigest(), "RETRY_SUPERSEDED",
                    "controlled retryDelivery supersedes logical registration without overwriting old path");
            VerifiedBuild build = buildFromTrustedEvidence(task);
            if (!build.allowed()) {
                return build.rejectionOutcome(taskId);
            }
            return publishRetryToNewPhysical(task, build.bytes(), newUniqueName(), existing);
        }

        // No registration: examine pending intents and physical targets (R2 / R3 / R5 / R1).
        if (!explicitRetry) {
            List<DeliveryIntentStore.Intent> allIntents = intents.findAll(taskId, kind, rev);
            DeliveryIntentStore.Intent latest = latestActionableIntent(allIntents);
            if (latest != null) {
                ReportOutcome resumed = resumeFromIntent(task, latest);
                if (resumed != null) {
                    return resumed;
                }
            }
            String deterministicTarget = files.targetPhysicalName(taskId, kind, rev);
            Path targetPath = files.targetFileFor(deterministicTarget);
            if (Files.isRegularFile(targetPath)) {
                VerifiedBuild probe = buildFromTrustedEvidence(task);
                if (!probe.allowed()) {
                    return probe.rejectionOutcome(taskId);
                }
                String targetDigest = files.digestOfFile(deterministicTarget);
                if (targetDigest.equals(DeterministicReportBuilder.sha256Hex(probe.bytes()))) {
                    return registerTargetOnly(task, deterministicTarget, targetDigest, probe.bytes().length, "R3");
                }
                long targetSize = Files.size(targetPath);
                intents.insertAudit(taskId, null, rev, deterministicTarget, DeterministicReportBuilder.sha256Hex(probe.bytes()),
                        targetDigest, "CONFLICT_EXISTING_DIFFERENT", "orphan target file differs from verified candidate");
                markTaskDeliveryConflict(taskId, DeliveryState.RECONCILING, BlockReason.DELIVERY_CONFLICT.name());
                return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                        "存在冲突的目标文件且无对应登记（R5），原文件未改动", 0, null, deterministicTarget, targetDigest,
                        targetSize, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name(), "R5");
            }
        }

        VerifiedBuild build = buildFromTrustedEvidence(task);
        if (!build.allowed()) {
            persistGateRejection(task, build.decision());
            return build.rejectionOutcome(taskId);
        }
        if (explicitRetry) {
            return publishRetryToNewPhysical(task, build.bytes(), newUniqueName(), null);
        }
        return publishNew(taskId, rev, build.bytes(), attemptFor(taskId, rev), overrideMode);
    }

    private String newUniqueName() {
        return "report-" + UUID.randomUUID() + ".md";
    }

    private DeliveryIntentStore.Intent latestActionableIntent(List<DeliveryIntentStore.Intent> all) {
        for (int i = all.size() - 1; i >= 0; i--) {
            String s = all.get(i).state();
            if ("INTENDED".equals(s) || "TEMP_WRITTEN".equals(s) || "PUBLISHED".equals(s)) {
                return all.get(i);
            }
        }
        return null;
    }

    private ReportOutcome resumeFromIntent(TaskRecord task, DeliveryIntentStore.Intent intent) throws IOException {
        String taskId = task.taskId();
        String rev = task.inputRevision();
        if (ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name().equals(intent.publishMode())) {
            Path file = files.resolveSafe(intent.targetPhysicalName());
            if (!Files.isRegularFile(file)) {
                intents.updateState(intent.intentId(), "FAILED", intent.expectedDigest(), intent.expectedSize(), "fallback-candidate-missing");
                return null;
            }
            String digest = files.digestOfFile(intent.targetPhysicalName());
            if (intent.expectedDigest() != null && !intent.expectedDigest().equals(digest)) {
                files.deleteOwnFallbackCandidate(intent.targetPhysicalName());
                intents.updateState(intent.intentId(), "FAILED", intent.expectedDigest(), intent.expectedSize(), "fallback-partial-discarded");
                return null;
            }
            return registerFallbackCandidate(task, intent, digest, Files.size(file));
        }

        String targetName = intent.targetPhysicalName();
        String tempName = intent.tempPhysicalName();
        Path target = files.targetFileFor(targetName);
        Path temp = files.tempFileFor(tempName);
        String expectedDigest = intent.expectedDigest();
        Long expectedSize = intent.expectedSize();

        // R3: target exists.
        if (Files.isRegularFile(target)) {
            String targetDigest = files.digestOfFile(targetName);
            long targetSize = Files.size(target);
            String tempDigest = Files.isRegularFile(temp) ? files.digestOfFile(tempName) : null;
            boolean matchesExpected = (expectedDigest != null && expectedDigest.equals(targetDigest))
                    || (expectedDigest == null && targetDigest != null && targetDigest.equals(tempDigest));
            if (matchesExpected) {
                try {
                    files.deleteOwnTemp(tempName);
                } catch (IOException ignored) {
                }
                return registerTargetOnly(task, targetName, targetDigest, targetSize, "R3");
            }
            // R5: target exists with digest conflict. Keep target bytes zero-modified.
            intents.updateState(intent.intentId(), "CONFLICT", expectedDigest, expectedSize, "target-digest-conflict");
            intents.insertAudit(taskId, null, rev, targetName, expectedDigest, targetDigest,
                    "CONFLICT_EXISTING_DIFFERENT", "R5 target exists with conflicting digest");
            try {
                files.deleteOwnTemp(tempName);
            } catch (IOException ignored) {
            }
            markTaskDeliveryConflict(taskId, DeliveryState.RECONCILING, BlockReason.DELIVERY_CONFLICT.name());
            return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                    "目标文件与交付意图摘要冲突（R5），未覆盖原文件", intent.attempt(), null, targetName, targetDigest,
                    targetSize, intent.publishMode(), "R5");
        }

        // R2: target absent, check own temp file.
        if (Files.isRegularFile(temp)) {
            long tempSize = Files.size(temp);
            String tempDigest = files.digestOfFile(tempName);
            boolean complete = (expectedDigest == null || expectedDigest.equals(tempDigest))
                    && (expectedSize == null || expectedSize == tempSize)
                    && tempSize > 0;
            if (complete) {
                ArtifactFilePublisher.LinkOutcome link = files.createHardLink(targetName, tempName);
                if (link.status() == ArtifactFilePublisher.LinkStatus.LINKED
                        || link.status() == ArtifactFilePublisher.LinkStatus.REUSED_SAME_DIGEST) {
                    intents.updateState(intent.intentId(), "PUBLISHED", tempDigest, tempSize, "resumed-r2-link");
                    return completeRegistration(task, intent, targetName, tempDigest, tempSize, "R2");
                }
                if (link.status() == ArtifactFilePublisher.LinkStatus.CONFLICT_DIFFERENT) {
                    files.deleteOwnTemp(tempName);
                    intents.updateState(intent.intentId(), "CONFLICT", tempDigest, tempSize, "r2-link-conflict");
                    intents.insertAudit(taskId, null, rev, targetName, tempDigest, link.observedDigest(),
                            "CONFLICT_EXISTING_DIFFERENT", "R2 resume found conflicting target");
                    markTaskDeliveryConflict(taskId, DeliveryState.RECONCILING, BlockReason.DELIVERY_CONFLICT.name());
                    return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                            "R2 接续发布时目标冲突，原目标未改动", intent.attempt(), null, targetName, link.observedDigest(), 0,
                            intent.publishMode(), "R5");
                }
            } else {
                // Half-written / corrupted temp: clean ONLY our own temp and rebuild from frozen evidence.
                files.deleteOwnTemp(tempName);
                intents.updateState(intent.intentId(), "FAILED", tempDigest, tempSize, "half-written-temp-cleaned");
            }
        } else {
            intents.updateState(intent.intentId(), "FAILED", expectedDigest, expectedSize, "temp-not-created-yet");
        }
        VerifiedBuild rebuild = buildFromTrustedEvidence(task);
        if (!rebuild.allowed()) {
            return rebuild.rejectionOutcome(taskId);
        }
        return publishNew(taskId, rev, rebuild.bytes(), intents.maxAttempt(taskId, KIND_REPORT, rev) + 1, null);
    }

    private ReportOutcome registerTargetOnly(TaskRecord task, String targetName, String digest, long size, String matrix) {
        ArtifactRow row = database.writer().submitInternal("artifact-register-target", task.taskId() + "-" + targetName, c -> {
            ArtifactRow prior = findArtifactOn(c, task.taskId(), KIND_REPORT, task.inputRevision());
            if (prior != null) {
                return prior;
            }
            String artifactId = newArtifactId(task.taskId(), targetName);
            insertArtifactRowInTx(c, artifactId, task, targetName, digest, size);
            markTaskDeliveredInTx(c, task.taskId(), task);
            appendDeliveryEventInTx(c, task, "artifact.published", artifactId, targetName, digest, size, "DELIVERED");
            return new ArtifactRow(artifactId, task.taskId(), KIND_REPORT, task.inputRevision(), targetName, digest, size, "DELIVERED");
        });
        markLatestIntentRegistered(task.taskId(), targetName, digest, size);
        return ReportOutcome.of(task.taskId(), true, "DELIVERED", "只读核验后补唯一登记", row, matrix);
    }

    private ReportOutcome publishNew(String taskId, String rev, byte[] bytes, int attempt, String modeOverride)
            throws IOException {
        boolean preferHardlink = !files.hardLinksDisabled()
                && (modeOverride == null
                || ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name().equals(modeOverride));
        String digest = DeterministicReportBuilder.sha256Hex(bytes);
        long size = bytes.length;
        if (preferHardlink) {
            String targetName = files.targetPhysicalName(taskId, KIND_REPORT, rev);
            String tempName = files.newTempPhysicalName(targetName);
            DeliveryIntentStore.Intent intent = intents.insertIntent(taskId, KIND_REPORT, rev, attempt,
                    targetName, tempName, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
            notifyStage(Stage.INTENT_RECORDED, taskId, intent.intentId(), targetName, tempName, bytes);
            try {
                notifyStage(Stage.TEMP_WRITE_STARTED, taskId, intent.intentId(), targetName, tempName, bytes);
                files.writeNewFileAndVerify(tempName, bytes);
            } catch (IOException | RuntimeException writeErr) {
                intents.updateState(intent.intentId(), "FAILED", digest, size, "temp-write-failed: " + safeMessage(writeErr));
                if (writeErr instanceof IOException io) throw io;
                throw new IOException(writeErr);
            }
            intents.updateState(intent.intentId(), "TEMP_WRITTEN", digest, size, "temp-forced-and-verified");
            notifyStage(Stage.TEMP_VERIFIED, taskId, intent.intentId(), targetName, tempName, bytes);

            ArtifactFilePublisher.LinkOutcome link = files.createHardLink(targetName, tempName);
            switch (link.status()) {
                case LINKED, REUSED_SAME_DIGEST -> {
                    intents.updateState(intent.intentId(), "PUBLISHED", digest, size, link.detail());
                    notifyStage(Stage.TARGET_LINKED, taskId, intent.intentId(), targetName, tempName, bytes);
                    ReportOutcome registered = completeRegistration(loadTask(taskId), intent, targetName, digest, size, "R1");
                    notifyStage(Stage.REGISTRATION_COMMITTED, taskId, intent.intentId(), targetName, tempName, bytes);
                    return registered;
                }
                case CONFLICT_DIFFERENT -> {
                    files.deleteOwnTemp(tempName);
                    intents.updateState(intent.intentId(), "CONFLICT", digest, size, "createLink-target-already-exists-different");
                    intents.insertAudit(taskId, null, rev, targetName, digest, link.observedDigest(),
                            "CONFLICT_EXISTING_DIFFERENT", "createLink FileAlreadyExistsException with different SHA-256");
                    ArtifactRow existing = findArtifact(taskId, KIND_REPORT, rev);
                    if (existing != null) {
                        return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                                "目标已存在不同摘要内容，另一方候选进入待核对", attempt, existing.artifactId(), targetName,
                                link.observedDigest(), size, intent.publishMode(), "R5");
                    }
                    markTaskDeliveryConflict(taskId, DeliveryState.RECONCILING, BlockReason.DELIVERY_CONFLICT.name());
                    return new ReportOutcome(taskId, false, true, false, "DELIVERY_CONFLICT",
                            "目标文件冲突且摘要不同，原目标字节零改动", attempt, null, targetName, link.observedDigest(), size,
                            intent.publishMode(), "R5");
                }
                case UNSUPPORTED -> {
                    try {
                        files.deleteOwnTemp(tempName);
                    } catch (IOException ignored) {
                    }
                    intents.updateState(intent.intentId(), "FAILED", digest, size, "hardlink-unsupported-fallback");
                }
            }
        }

        // FALLBACK_UNIQUE_NAME path.
        String uniquePhysical = files.newFallbackPhysicalName();
        DeliveryIntentStore.Intent fbIntent = intents.insertIntent(taskId, KIND_REPORT, rev, attemptFor(taskId, rev),
                uniquePhysical, uniquePhysical, ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name());
        updateExpectedOnIntent(fbIntent.intentId(), digest, size);
        files.writeNewFileAndVerify(uniquePhysical, bytes);
        intents.updateState(fbIntent.intentId(), "PUBLISHED", digest, size, "fallback-unique-written-and-verified");
        return registerFallbackCandidate(loadTask(taskId), fbIntent, digest, size);
    }

    private ReportOutcome registerFallbackCandidate(TaskRecord task, DeliveryIntentStore.Intent fbIntent,
                                                    String digest, long size) {
        String uniquePhysical = fbIntent.targetPhysicalName();
        ArtifactRow row = database.writer().submitInternal("artifact-register-fallback", task.taskId() + "-" + uniquePhysical, c -> {
            ArtifactRow prior = findArtifactOn(c, task.taskId(), KIND_REPORT, task.inputRevision());
            if (prior != null) {
                return prior.physicalName().equals(uniquePhysical) ? prior : null;
            }
            String artifactId = newArtifactId(task.taskId(), uniquePhysical);
            insertArtifactRowInTx(c, artifactId, task, uniquePhysical, digest, size);
            markTaskDeliveredInTx(c, task.taskId(), task);
            appendDeliveryEventInTx(c, task, "artifact.published", artifactId, uniquePhysical, digest, size, "DELIVERED");
            return new ArtifactRow(artifactId, task.taskId(), KIND_REPORT, task.inputRevision(), uniquePhysical, digest, size, "DELIVERED");
        });
        if (row != null) {
            intents.updateState(fbIntent.intentId(), "REGISTERED", digest, size, "logical-slot-registered");
            return new ReportOutcome(task.taskId(), true, false, false, "DELIVERED", "退路模式唯一逻辑登记成功",
                    fbIntent.attempt(), row.artifactId(), row.physicalName(), row.digest(), row.size(),
                    ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name(), "R1");
        }
        try {
            files.deleteOwnFallbackCandidate(uniquePhysical);
        } catch (IOException e) {
            throw new IllegalStateException("unable to clean loser fallback candidate", e);
        }
        intents.updateState(fbIntent.intentId(), "FAILED", digest, size, "SUPERSEDED_BY_CONCURRENT_CANDIDATE");
        ArtifactRow winner = findArtifact(task.taskId(), KIND_REPORT, task.inputRevision());
        return new ReportOutcome(task.taskId(), false, true, false, "CANDIDATE_NOT_REGISTERED",
                "并发候选仅唯一逻辑登记胜出，败方已清理己方文件", fbIntent.attempt(),
                winner != null ? winner.artifactId() : null, uniquePhysical, digest, size,
                ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name(), "R5");
    }

    private ReportOutcome completeRegistration(TaskRecord task, DeliveryIntentStore.Intent intent,
                                              String targetName, String digest, long size, String matrix) {
        ArtifactRow row = database.writer().submitInternal("artifact-register", task.taskId() + "-" + targetName, c -> {
            ArtifactRow prior = findArtifactOn(c, task.taskId(), KIND_REPORT, task.inputRevision());
            if (prior != null) {
                return prior;
            }
            String artifactId = newArtifactId(task.taskId(), targetName);
            insertArtifactRowInTx(c, artifactId, task, targetName, digest, size);
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE delivery_intent SET state='REGISTERED', updated_at=? WHERE intent_id=?")) {
                ps.setLong(1, System.currentTimeMillis());
                ps.setString(2, intent.intentId());
                ps.executeUpdate();
            }
            markTaskDeliveredInTx(c, task.taskId(), task);
            appendDeliveryEventInTx(c, task, "artifact.published", artifactId, targetName, digest, size, "DELIVERED");
            return new ArtifactRow(artifactId, task.taskId(), KIND_REPORT, task.inputRevision(), targetName, digest, size, "DELIVERED");
        });
        if (intent.tempPhysicalName() != null && intent.tempPhysicalName().startsWith(".")
                && !intent.tempPhysicalName().equals(row.physicalName())) {
            try {
                files.deleteOwnTemp(intent.tempPhysicalName());
            } catch (IOException ignored) {
            }
        }
        return new ReportOutcome(task.taskId(), true, false, false, "DELIVERED", "防覆盖发布并唯一登记完成",
                intent.attempt(), row.artifactId(), row.physicalName(), row.digest(), row.size(),
                intent.publishMode(), matrix);
    }

    private ReportOutcome publishRetryToNewPhysical(TaskRecord task, byte[] bytes,
                                                    String newPhysical, ArtifactRow oldRow) {
        TransactionGuard.check(TransactionGuard.ForbiddenOperation.FILE_DELIVERY_OPERATION);
        String digest = DeterministicReportBuilder.sha256Hex(bytes);
        long size = bytes.length;
        int attempt = intents.maxAttempt(task.taskId(), KIND_REPORT, task.inputRevision()) + 1;
        String mode = files.hardLinksDisabled()
                ? ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name()
                : ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name();
        String tempName = files.hardLinksDisabled() ? newPhysical : files.newTempPhysicalName(newPhysical);
        DeliveryIntentStore.Intent intent = intents.insertIntent(task.taskId(), KIND_REPORT, task.inputRevision(), attempt,
                newPhysical, tempName, mode);
        updateExpectedOnIntent(intent.intentId(), digest, size);
        try {
            files.writeNewFileAndVerify(tempName, bytes);
            intents.updateState(intent.intentId(), "TEMP_WRITTEN", digest, size, "retry-temp-verified");
            if (ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name().equals(mode)) {
                ArtifactFilePublisher.LinkOutcome link = files.createHardLink(newPhysical, tempName);
                if (link.status() != ArtifactFilePublisher.LinkStatus.LINKED) {
                    try {
                        files.deleteOwnTemp(tempName);
                    } catch (IOException ignored) {
                    }
                    intents.updateState(intent.intentId(), "FAILED", digest, size, "retry-target-unexpectedly-exists");
                    throw new IllegalStateException("retry unique target unexpectedly existed: " + newPhysical);
                }
            }
            intents.updateState(intent.intentId(), "PUBLISHED", digest, size, "retry-physical-published");
            ArtifactRow updated = database.writer().submitInternal("artifact-retry-register",
                    task.taskId() + "-" + intent.intentId(), c -> {
                        ArtifactRow prior = findArtifactOn(c, task.taskId(), KIND_REPORT, task.inputRevision());
                        String artifactId = prior != null ? prior.artifactId() : newArtifactId(task.taskId(), newPhysical);
                        if (prior != null) {
                            try (PreparedStatement ps = c.prepareStatement(
                                    "UPDATE artifact SET physical_name=?, digest=?, size=?, state='DELIVERED', created_at=? "
                                            + "WHERE task_id=? AND kind=? AND input_revision=?")) {
                                ps.setString(1, newPhysical);
                                ps.setString(2, digest);
                                ps.setLong(3, size);
                                ps.setLong(4, System.currentTimeMillis());
                                ps.setString(5, task.taskId());
                                ps.setString(6, KIND_REPORT);
                                ps.setString(7, task.inputRevision());
                                ps.executeUpdate();
                            }
                        } else {
                            insertArtifactRowInTx(c, artifactId, task, newPhysical, digest, size);
                        }
                        markTaskDeliveredInTx(c, task.taskId(), task);
                        appendDeliveryEventInTx(c, task, "artifact.retried", artifactId, newPhysical, digest, size, "DELIVERED");
                        return new ArtifactRow(artifactId, task.taskId(), KIND_REPORT, task.inputRevision(),
                                newPhysical, digest, size, "DELIVERED");
                    });
            intents.updateState(intent.intentId(), "REGISTERED", digest, size, "retry-registered-new-physical");
            if (tempName.startsWith(".")) {
                try {
                    files.deleteOwnTemp(tempName);
                } catch (IOException ignored) {
                }
            }
            return new ReportOutcome(task.taskId(), true, false, false, "DELIVERED",
                    "retryDelivery 已用全新物理名重新交付，旧损坏路径未改动", attempt,
                    updated.artifactId(), updated.physicalName(), updated.digest(), updated.size(), mode, "R6-RETRY");
        } catch (IOException e) {
            intents.updateState(intent.intentId(), "FAILED", digest, size, "retry-io-error");
            throw new IllegalStateException("retryDelivery publish failed", e);
        }
    }

    private static void insertArtifactRowInTx(Connection c, String artifactId, TaskRecord task,
                                              String physicalName, String digest, long size) throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO artifact(artifact_id, task_id, kind, input_revision, physical_name, digest, size, state, created_at) "
                        + "VALUES (?,?,?,?,?,?,?, 'DELIVERED', ?)")) {
            ps.setString(1, artifactId);
            ps.setString(2, task.taskId());
            ps.setString(3, KIND_REPORT);
            ps.setString(4, task.inputRevision());
            ps.setString(5, physicalName);
            ps.setString(6, digest);
            ps.setLong(7, size);
            ps.setLong(8, System.currentTimeMillis());
            ps.executeUpdate();
        }
    }

    private record VerifiedBuild(boolean allowed, byte[] bytes,
                                 ReportVerificationGate.GateDecision decision, ReportOutcome rejection) {
        static VerifiedBuild reject(ReportOutcome out) {
            return new VerifiedBuild(false, null, null, out);
        }

        static VerifiedBuild ok(byte[] bytes, ReportVerificationGate.GateDecision decision) {
            return new VerifiedBuild(true, bytes, decision, null);
        }

        ReportOutcome rejectionOutcome(String taskId) {
            if (rejection != null) {
                return rejection;
            }
            return ReportOutcome.of(taskId, false, "DELIVERY_REJECTED",
                    decision != null ? decision.reason() : "rejected", null, "REJECTED");
        }
    }

    private VerifiedBuild buildFromTrustedEvidence(TaskRecord task) {
        GateBundle bundle = gatherGateContext(task);
        ReportVerificationGate.GateDecision decision = gate.evaluate(bundle.context());
        if (!decision.allowed()) {
            persistGateRejection(task, decision);
            return VerifiedBuild.reject(new ReportOutcome(task.taskId(), false, false, true, "DELIVERY_REJECTED",
                    "拒绝条件 " + decision.failedCondition() + " (" + decision.code() + "): " + decision.reason(),
                    0, null, null, null, 0, null, "REJECTED"));
        }
        boolean planSync = computePlanSynchronized(task);
        String narrative = safeNarrative(task.taskId(), decision.expected());
        DeterministicReportBuilder.BuildContext bctx = new DeterministicReportBuilder.BuildContext(
                task.taskId(), task.turnId(), decision.reviewInput(), decision.expected(),
                DeterministicReportBuilder.evidenceRefsFrom(bundle.evidence()), planSync, narrative);
        byte[] bytes = builder.build(bctx);
        ReportVerificationGate.GateDecision post = gate.verifyReportText(
                new String(bytes, StandardCharsets.UTF_8), decision);
        if (!post.allowed()) {
            persistGateRejection(task, post);
            return VerifiedBuild.reject(new ReportOutcome(task.taskId(), false, false, true, "DELIVERY_REJECTED",
                    "拒绝条件 " + post.failedCondition() + ": " + post.reason(),
                    0, null, null, null, 0, null, "REJECTED"));
        }
        persistPlanSync(task.taskId(), planSync);
        return VerifiedBuild.ok(bytes, decision);
    }

    private record GateBundle(ReportVerificationGate.Context context,
                              List<ReviewDeliveryValidator.ToolEvidence> evidence) {}

    private GateBundle gatherGateContext(TaskRecord task) {
        boolean turnSucceeded = false;
        boolean turnCancelled = false;
        boolean cancelFence = "CANCELED".equals(task.cancelStatus())
                || "CANCEL_REQUESTED".equals(task.cancelStatus());
        boolean unknownPending = BlockReason.UNKNOWN.name().equals(task.blockReason())
                || BlockReason.NATIVE_TOOL_RECONCILIATION.name().equals(task.blockReason());
        Function<String, ReviewDeliveryValidator.ResolvedToolExecution> execResolver = null;
        List<ReviewDeliveryValidator.ToolEvidence> evidence = List.of();
        AgentScopeBridge bridge = bridgeSupplier.get();
        if (bridge != null && task.turnId() != null) {
            try {
                var view = bridge.turn(task.taskId()).status();
                turnSucceeded = view.status() == io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED;
                turnCancelled = view.status() == io.agentscope.durable.DurableTypes.TurnStatus.CANCELLED
                        || view.cancellationRequested();
                cancelFence = cancelFence || !bridge.hasExecutionPermission(task.taskId()) || turnCancelled;
                for (var b : bridge.turn(task.taskId()).progress().blockers()) {
                    if (b.kind() == io.agentscope.durable.DurableTypes.BlockerKind.TOOL_OUTCOME_UNCONFIRMED
                            || b.kind() == io.agentscope.durable.DurableTypes.BlockerKind.NATIVE_TOOL_RECONCILIATION) {
                        unknownPending = true;
                    }
                }
            } catch (RuntimeException ignored) {
            }
            ToolEvidenceLedger ledger = resolveLedger();
            if (ledger != null) {
                evidence = ledger.evidence(task.taskId());
            }
            final AgentScopeBridge bRef = bridge;
            execResolver = toolCallId -> resolveToolExecution(bRef, task.taskId(), toolCallId);
        } else {
            turnSucceeded = ExecutionState.SUCCEEDED.name().equals(task.executionState());
        }

        ReviewInput input = null;
        ReviewInput frozenConfirmationInput = null;
        String expectedConfirmationRef = null;
        InteractionConfirmationSnapshot snap = snapshots.find(task.taskId()).orElse(null);
        if (snap != null && snap.state() == InteractionConfirmationState.CONFIRMED && snap.reviewInput() != null) {
            frozenConfirmationInput = snap.reviewInput();
            expectedConfirmationRef = snap.reviewInput().confirmationRef();
        }
        Map<String, Object> reviewRow = latestReviewInputRow(task.taskId());
        if (frozenConfirmationInput != null) {
            input = reviewRow != null ? inputFromRow(task, reviewRow, frozenConfirmationInput) : frozenConfirmationInput;
            if (reviewRow != null
                    && !Objects.equals(reviewRow.get("confirmation_ref"), frozenConfirmationInput.confirmationRef())) {
                input = rawInputFromRow(task, reviewRow);
            }
        } else if (reviewRow != null) {
            input = inputFromRow(task, reviewRow, null);
        } else if (task.explicitThreshold() != null) {
            input = ReviewInput.explicit(task.taskId(), task.inputRevision(), task.definitionVersion(),
                    task.batchId(), task.dataVersion(), task.explicitThreshold());
        }

        ReportVerificationGate.Builder b = new ReportVerificationGate.Builder(task.taskId(), task.turnId(), dataSource)
                .definitionVersion(task.definitionVersion())
                .inputRevision(task.inputRevision())
                .turnSucceeded(turnSucceeded)
                .turnCancelled(turnCancelled)
                .cancelFenceActive(cancelFence)
                .reviewInput(input)
                .frozenConfirmationInput(frozenConfirmationInput)
                .expectedConfirmationRef(expectedConfirmationRef)
                .evidence(evidence)
                .unknownReconciliationPending(unknownPending);
        if (execResolver != null) {
            b.executionResolver(execResolver);
        }
        return new GateBundle(b.build(), evidence);
    }

    private Map<String, Object> latestReviewInputRow(String taskId) {
        return database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT * FROM review_input WHERE task_id=? ORDER BY rowid DESC LIMIT 1")) {
                ps.setString(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return null;
                    }
                    Map<String, Object> m = new HashMap<>();
                    m.put("input_revision", rs.getString("input_revision"));
                    m.put("definition_version", rs.getString("definition_version"));
                    m.put("batch_id", rs.getString("batch_id"));
                    m.put("data_version", rs.getString("data_version"));
                    m.put("threshold", rs.getInt("threshold"));
                    m.put("threshold_source", rs.getString("threshold_source"));
                    m.put("confirmation_ref", rs.getString("confirmation_ref"));
                    return m;
                }
            }
        });
    }

    private ReviewInput inputFromRow(TaskRecord task, Map<String, Object> row, ReviewInput confirmedFallback) {
        String source = String.valueOf(row.get("threshold_source"));
        String rev = (String) row.get("input_revision");
        String defVer = (String) row.get("definition_version");
        String batchId = (String) row.get("batch_id");
        String dataVer = (String) row.get("data_version");
        int threshold = ((Number) row.get("threshold")).intValue();
        String confRef = (String) row.get("confirmation_ref");
        if (!ThresholdSource.CONFIRMED_INTERACTION.name().equals(source)
                && task.explicitThreshold() != null && task.explicitThreshold() == threshold) {
            rev = task.inputRevision();
            defVer = task.definitionVersion();
            batchId = task.batchId();
            dataVer = task.dataVersion();
        }
        try {
            return new ReviewInput(task.taskId(), rev, defVer, task.ownerId(),
                    java.util.Set.of(batchId), batchId, dataVer, threshold,
                    ThresholdSource.valueOf(source), confRef);
        } catch (RuntimeException e) {
            return confirmedFallback;
        }
    }

    private ReviewInput rawInputFromRow(TaskRecord task, Map<String, Object> row) {
        try {
            return new ReviewInput(task.taskId(), String.valueOf(row.get("input_revision")),
                    String.valueOf(row.get("definition_version")), task.ownerId(),
                    java.util.Set.of(String.valueOf(row.get("batch_id"))), String.valueOf(row.get("batch_id")),
                    String.valueOf(row.get("data_version")), ((Number) row.get("threshold")).intValue(),
                    ThresholdSource.valueOf(String.valueOf(row.get("threshold_source"))),
                    (String) row.get("confirmation_ref"));
        } catch (RuntimeException e) {
            return null;
        }
    }

    private ReviewDeliveryValidator.ResolvedToolExecution resolveToolExecution(
            AgentScopeBridge bridge, String taskId, String toolCallId) {
        try {
            var tc = bridge.turn(taskId).getToolCall(toolCallId);
            if (tc == null || tc.origin() == null) {
                return null;
            }
            var run = bridge.turn(taskId).getRun(tc.origin().runId());
            if (run == null) {
                return null;
            }
            String appliedRun = null;
            if (tc.appliedAt() != null && tc.appliedAt().runId() != null
                    && bridge.turn(taskId).getRun(tc.appliedAt().runId()) != null) {
                appliedRun = tc.appliedAt().runId();
            }
            return new ReviewDeliveryValidator.ResolvedToolExecution(run.turnId(), run.runId(), appliedRun);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private boolean computePlanSynchronized(TaskRecord task) {
        boolean planToolEnabled = task.toolSurface() != null
                && TaskToolSurface.valueOf(task.toolSurface()).enablesTaskList();
        if (!planToolEnabled) {
            return true;
        }
        AgentScopeBridge bridge = bridgeSupplier.get();
        if (bridge == null || task.turnId() == null) {
            return true;
        }
        try {
            return local.agentpannel.runtime.agentscope.ToolOutcomeInspector
                    .readTodoTrace(bridge.turn(task.taskId())).planSynchronized();
        } catch (RuntimeException e) {
            return true;
        }
    }

    private String safeNarrative(String taskId, ReviewResult result) {
        boolean sortByDeviation = Boolean.TRUE.equals(database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT count(*) FROM supplement_input WHERE task_id=? AND state='APPLIED'")) {
                ps.setString(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() && rs.getInt(1) > 0;
                }
            }
        }));
        List<ReviewResult.Anomaly> ordered = new ArrayList<>(result.anomalies());
        if (sortByDeviation) {
            ordered.sort(java.util.Comparator.comparingLong(a -> Math.abs(a.difference())));
        }
        if (ordered.isEmpty()) {
            return "无异常记录（扫描 " + result.scannedCount() + " 条，异常 0 条）。";
        }
        List<String> ids = ordered.stream().map(ReviewResult.Anomaly::recordId).toList();
        StringBuilder sb = new StringBuilder("异常记录排序: ").append(String.join("、", ids)).append("。");
        for (String id : ids) {
            for (var a : ordered) {
                if (a.recordId().equals(id)) {
                    String dir = a.direction() == ReviewResult.Direction.HIGHER ? "偏高" : "偏低";
                    sb.append(' ').append(a.recordId()).append("（偏差绝对值 ").append(Math.abs(a.difference()))
                            .append('，').append(dir).append('）');
                }
            }
        }
        return sb.toString();
    }

    private void persistGateRejection(TaskRecord task, ReportVerificationGate.GateDecision decision) {
        TaskRecord fresh = getTask(task.taskId());
        if (fresh == null || freshExec(fresh) != ExecutionState.SUCCEEDED) {
            return;
        }
        if (unknownBlock(fresh.blockReason())) {
            return;
        }
        String reasonCode = decision != null ? decision.code() : "DELIVERY_REJECTED";
        String reasonText = decision != null ? decision.reason() : reasonCode;
        String cleanReason = reasonText.length() > 200 ? reasonText.substring(0, 200) : reasonText;
        try {
            String targetName = files.targetPhysicalName(task.taskId(), KIND_REPORT, task.inputRevision());
            List<DeliveryIntentStore.Intent> existingIntents = intents.findAll(
                    task.taskId(), KIND_REPORT, task.inputRevision());
            String lastReason = existingIntents.isEmpty() ? null : existingIntents.get(existingIntents.size() - 1).reason();
            String recordReason = reasonCode + ": " + cleanReason;
            if (!Objects.equals(lastReason, recordReason)) {
                int attempt = intents.maxAttempt(task.taskId(), KIND_REPORT, task.inputRevision()) + 1;
                DeliveryIntentStore.Intent failed = intents.insertIntent(task.taskId(), KIND_REPORT, task.inputRevision(),
                        attempt, targetName,
                        files.newTempPhysicalName(targetName),
                        files.hardLinksDisabled()
                                ? ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name()
                                : ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
                intents.updateState(failed.intentId(), "FAILED", null, null, recordReason);
            }
        } catch (RuntimeException ignored) {
        }
        database.writer().submitInternal("report-gate-reject", task.taskId() + "-" + reasonCode, c -> {
            TaskRecord now = findTaskOn(c, task.taskId());
            if (now == null || unknownBlock(now.blockReason())) {
                return null;
            }
            if (!DeliveryState.DELIVERY_FAILED.name().equals(now.deliveryState())) {
                updateDeliveryColumnsInTx(c, task.taskId(), now.executionState(), DeliveryState.DELIVERY_FAILED.name(),
                        now.blockReason(), null, null);
                appendDeliveryEventInTx(c, now, "task.state_changed", null, reasonCode, null, 0, "DELIVERY_FAILED");
            }
            return null;
        });
    }

    private static ExecutionState freshExec(TaskRecord t) {
        try {
            return ExecutionState.valueOf(t.executionState());
        } catch (RuntimeException e) {
            return ExecutionState.PENDING;
        }
    }

    private static boolean unknownBlock(String b) {
        return BlockReason.UNKNOWN.name().equals(b) || BlockReason.NATIVE_TOOL_RECONCILIATION.name().equals(b);
    }

    private void persistPlanSync(String taskId, boolean planSync) {
        database.writer().submitInternal("report-plan-sync", taskId, c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE task SET plan_synchronized=?, plan_sync_warning=? WHERE task_id=?")) {
                ps.setInt(1, planSync ? 1 : 0);
                ps.setString(2, planSync ? null : TaskControlService.PLAN_WARNING_UNSYNCED);
                ps.setString(3, taskId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    private void ensureTaskDeliveredQuietly(String taskId, TaskRecord known) {
        boolean planSync = computePlanSynchronized(known);
        database.writer().submitInternal("report-ensure-delivered-quiet", taskId, c -> {
            TaskRecord fresh = findTaskOn(c, taskId);
            boolean needsState = !ExecutionState.SUCCEEDED.name().equals(fresh.executionState())
                    || !DeliveryState.DELIVERED.name().equals(fresh.deliveryState())
                    || !BlockReason.NONE.name().equals(fresh.blockReason());
            if (needsState) {
                updateDeliveryColumnsInTx(c, taskId, ExecutionState.SUCCEEDED.name(),
                        DeliveryState.DELIVERED.name(), BlockReason.NONE.name(), planSync,
                        planSync ? null : TaskControlService.PLAN_WARNING_UNSYNCED);
            } else {
                try (PreparedStatement ps = c.prepareStatement(
                        "UPDATE task SET plan_synchronized=?, plan_sync_warning=? WHERE task_id=?")) {
                    ps.setInt(1, planSync ? 1 : 0);
                    ps.setString(2, planSync ? null : TaskControlService.PLAN_WARNING_UNSYNCED);
                    ps.setString(3, taskId);
                    ps.executeUpdate();
                }
            }
            return null;
        });
    }

    private void markTaskDeliveredInTx(Connection c, String taskId, TaskRecord known) throws java.sql.SQLException {
        boolean planSync = computePlanSynchronized(known);
        updateDeliveryColumnsInTx(c, taskId, ExecutionState.SUCCEEDED.name(), DeliveryState.DELIVERED.name(),
                BlockReason.NONE.name(), planSync, planSync ? null : TaskControlService.PLAN_WARNING_UNSYNCED);
    }

    private void markTaskDeliveryConflict(String taskId, DeliveryState deliveryState, String blockReason) {
        database.writer().submitInternal("report-mark-conflict", taskId + "-" + deliveryState, c -> {
            TaskRecord fresh = findTaskOn(c, taskId);
            if (fresh == null) {
                return null;
            }
            boolean changed = !Objects.equals(fresh.deliveryState(), deliveryState.name())
                    || !Objects.equals(fresh.blockReason(), blockReason);
            if (changed) {
                updateDeliveryColumnsInTx(c, taskId, fresh.executionState(), deliveryState.name(), blockReason, null, null);
                appendDeliveryEventInTx(c, fresh, "task.state_changed", null, deliveryState.name(), null, 0, deliveryState.name());
            }
            return null;
        });
    }

    private static void updateDeliveryColumnsInTx(Connection c, String taskId, String exec, String deliv,
                                                 String block, Boolean planSync, String planWarn) throws java.sql.SQLException {
        StringBuilder sql = new StringBuilder(
                "UPDATE task SET execution_state=?, delivery_state=?, block_reason=?, revision=revision+1, updated_at=?");
        if (planSync != null) {
            sql.append(", plan_synchronized=?, plan_sync_warning=?");
        }
        sql.append(" WHERE task_id=?");
        try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
            int i = 1;
            ps.setString(i++, exec);
            ps.setString(i++, deliv);
            ps.setString(i++, block);
            ps.setLong(i++, System.currentTimeMillis());
            if (planSync != null) {
                ps.setInt(i++, planSync ? 1 : 0);
                ps.setString(i++, planWarn);
            }
            ps.setString(i, taskId);
            ps.executeUpdate();
        }
    }

    private void appendDeliveryEventInTx(Connection c, TaskRecord task, String eventType, String artifactId,
                                         String physicalOrCode, String digest, long size, String deliveryState) {
        try {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("taskId", task.taskId());
            if (artifactId != null) {
                payload.put("artifactId", artifactId);
            }
            payload.put("deliveryState", deliveryState);
            if (physicalOrCode != null && physicalOrCode.startsWith("report-")) {
                payload.put("physicalName", physicalOrCode);
            } else if (physicalOrCode != null && !physicalOrCode.equals(deliveryState)) {
                payload.put("code", physicalOrCode);
            }
            if (digest != null) {
                payload.put("digest", digest);
            }
            if (size > 0) {
                payload.put("size", size);
            }
            projection().appendPlatformEventInTx(c, task.ownerId(), task.taskId(), eventType, null, null, payload);
        } catch (Exception e) {
            throw new IllegalStateException("unable to append client event in tx", e);
        }
    }

    private void markLatestIntentRegistered(String taskId, String targetName, String digest, long size) {
        database.writer().submitInternal("delivery-intent-mark-reg", taskId + "-" + targetName, c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE delivery_intent SET state='REGISTERED', expected_digest=COALESCE(expected_digest, ?), "
                            + "expected_size=COALESCE(expected_size, ?), updated_at=? WHERE task_id=? AND target_physical_name=? "
                            + "AND state IN ('INTENDED','TEMP_WRITTEN','PUBLISHED')")) {
                ps.setString(1, digest);
                ps.setLong(2, size);
                ps.setLong(3, System.currentTimeMillis());
                ps.setString(4, taskId);
                ps.setString(5, targetName);
                ps.executeUpdate();
            }
            return null;
        });
    }

    private void updateExpectedOnIntent(String intentId, String digest, long size) {
        database.writer().submitInternal("delivery-intent-expected", intentId, c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE delivery_intent SET expected_digest=?, expected_size=?, updated_at=? WHERE intent_id=?")) {
                ps.setString(1, digest);
                ps.setLong(2, size);
                ps.setLong(3, System.currentTimeMillis());
                ps.setString(4, intentId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    private void cleanupOwnTempFilesForTask(String taskId, String inputRevision) {
        List<DeliveryIntentStore.Intent> all = intents.findAll(taskId, KIND_REPORT, inputRevision);
        for (DeliveryIntentStore.Intent intent : all) {
            String temp = intent.tempPhysicalName();
            if (temp != null && temp.startsWith(".")) {
                try {
                    files.deleteOwnTemp(temp);
                } catch (IOException | RuntimeException ignored) {
                }
            }
        }
    }

    private record PhysicalCheck(boolean ok, boolean missing, String observedDigest) {}

    private PhysicalCheck checkPhysical(ArtifactRow row) {
        try {
            Path path = files.resolveSafe(row.physicalName());
            if (!Files.isRegularFile(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                return new PhysicalCheck(false, true, null);
            }
            byte[] bytes = Files.readAllBytes(path);
            String digest = DeterministicReportBuilder.sha256Hex(bytes);
            boolean ok = digest.equals(row.digest()) && bytes.length == row.size();
            return new PhysicalCheck(ok, false, digest);
        } catch (Exception e) {
            return new PhysicalCheck(false, true, null);
        }
    }

    private boolean physicalMatches(ArtifactRow row, byte[] expectedBytes) {
        try {
            byte[] actual = files.readBytes(row.physicalName());
            return java.util.Arrays.equals(actual, expectedBytes);
        } catch (Exception e) {
            return false;
        }
    }

    private boolean hasAuditFor(String taskId, String physical, String eventType, String observedDigest) {
        Boolean found = database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT 1 FROM artifact_audit WHERE task_id=? AND physical_name=? AND event_type=? "
                            + "AND COALESCE(observed_digest,'')=COALESCE(?, '') LIMIT 1")) {
                ps.setString(1, taskId);
                ps.setString(2, physical);
                ps.setString(3, eventType);
                ps.setString(4, observedDigest);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        });
        return Boolean.TRUE.equals(found);
    }

    public ArtifactRow findArtifact(String taskId, String kind, String inputRevision) {
        return database.readExecutor().query(c -> findArtifactOn(c, taskId, kind, inputRevision));
    }

    public ArtifactRow findArtifactById(String artifactId) {
        return database.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT * FROM artifact WHERE artifact_id=?")) {
                ps.setString(1, artifactId);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? mapArtifact(rs) : null;
                }
            }
        });
    }

    private static ArtifactRow findArtifactOn(Connection c, String taskId, String kind, String rev) throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT * FROM artifact WHERE task_id=? AND kind=? AND input_revision=?")) {
            ps.setString(1, taskId);
            ps.setString(2, kind);
            ps.setString(3, rev);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? mapArtifact(rs) : null;
            }
        }
    }

    private static ArtifactRow mapArtifact(ResultSet rs) throws java.sql.SQLException {
        return new ArtifactRow(rs.getString("artifact_id"), rs.getString("task_id"), rs.getString("kind"),
                rs.getString("input_revision"), rs.getString("physical_name"), rs.getString("digest"),
                rs.getLong("size"), rs.getString("state"));
    }

    private static String newArtifactId(String taskId, String physical) {
        return "art-" + UUID.nameUUIDFromBytes((taskId + "\n" + physical).getBytes(StandardCharsets.UTF_8));
    }

    private TaskRecord getTask(String taskId) {
        return database.readExecutor().query(c -> findTaskOn(c, taskId));
    }

    private static TaskRecord findTaskOn(Connection c, String taskId) throws java.sql.SQLException {
        return TASK_REPO.findTask(c, taskId).orElse(null);
    }

    private TaskRecord loadTask(String taskId) {
        return getTask(taskId);
    }

    private static String safeMessage(Throwable t) {
        String m = t.getMessage();
        return m == null ? t.getClass().getSimpleName() : m.length() > 180 ? m.substring(0, 180) : m;
    }
}
