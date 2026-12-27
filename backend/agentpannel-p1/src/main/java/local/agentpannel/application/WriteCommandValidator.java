package local.agentpannel.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.observation.TaskFullSnapshot;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.CommandRecord;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.security.LocalOriginPolicy;
import local.agentpannel.security.PrincipalProvider;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.InvalidCommandException;
import local.agentpannel.task.RevisionConflictException;
import local.agentpannel.task.SemanticValidationException;
import local.agentpannel.task.TaskNotFoundException;

/**
 * Strict docs/03 section 7.4 nine-step write pipeline. Ordering is part of the public contract:
 * 1 security(403) -> 2 structure(400) -> 3 ownership(404) -> 4 idempotency(409/replay) ->
 * 5 target applicability -> 6 observedRevision(400/409) -> 7 semantic(422)/state(409) ->
 * 8 BEGIN IMMEDIATE atomic admit -> 9 202 persisted acceptance.
 */
public final class WriteCommandValidator {
    public static final int MAX_BODY_BYTES = 65_536;
    public static final int MAX_REQUEST_ID_LENGTH = 128;
    private static final Pattern REQUEST_ID_PATTERN = Pattern.compile("[A-Za-z0-9._:-]+");
    private static final ObjectMapper CANONICAL_MAPPER =
            new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    public record WriteCommandRequest(
            String requestId,
            String kind,
            String taskId,
            String targetId,
            Long observedRevision,
            Map<String, Object> payload,
            Integer bodySizeBytes) {
        public int effectiveBodySize() {
            if (bodySizeBytes != null) {
                return bodySizeBytes;
            }
            try {
                return CANONICAL_MAPPER.writeValueAsBytes(payload == null ? Map.of() : payload).length;
            } catch (Exception e) {
                return MAX_BODY_BYTES + 1;
            }
        }
    }

    public record AcceptedResult(
            int statusCode,
            boolean replayed,
            CommandRecord command,
            TaskFullSnapshot snapshot,
            String snapshotPath) {}

    @FunctionalInterface
    public interface InTransactionAcceptor {
        String accept(Connection c, TaskRecord lockedTask) throws Exception;
    }

    private final BusinessDatabase database;
    private final LocalOriginPolicy originPolicy;
    private final PrincipalProvider principalProvider;
    private final DualCursorProjectionService projectionService;
    private final TaskCommandRepository repository = new TaskCommandRepository();

    public WriteCommandValidator(
            BusinessDatabase database,
            LocalOriginPolicy originPolicy,
            PrincipalProvider principalProvider,
            DualCursorProjectionService projectionService) {
        this.database = java.util.Objects.requireNonNull(database);
        this.originPolicy = java.util.Objects.requireNonNull(originPolicy);
        this.principalProvider = java.util.Objects.requireNonNull(principalProvider);
        this.projectionService = java.util.Objects.requireNonNull(projectionService);
    }

    public BusinessDatabase database() {
        return database;
    }

    public AcceptedResult execute(
            LocalOriginPolicy.RequestSecurityContext securityContext,
            WriteCommandRequest request,
            InTransactionAcceptor acceptor) {
        PreCheckResult pre = validateSteps1To7(securityContext, request);
        String ownerId = pre.ownerId();
        String kind = pre.request().kind();
        String targetId = pre.targetId();
        String payloadHash = pre.payloadHash();

        AcceptedResult result = database.writer().submitInternal(
                "write-validator-admit",
                ownerId + ":" + request.requestId(),
                c -> {
                    TaskRecord lockedTask = null;
                    if (pre.existingTask()) {
                        lockedTask = repository.findTask(c, request.taskId()).orElse(null);
                        if (lockedTask == null || !lockedTask.ownerId().equals(ownerId)) {
                            throw TaskNotFoundException.generic();
                        }
                    }
                    Optional<CommandRecord> concurrent =
                            repository.findCommand(c, ownerId, request.requestId());
                    if (concurrent.isPresent()) {
                        CommandRecord prior = concurrent.get();
                        if (!sameCommand(prior, kind, targetId, request.taskId(), payloadHash)) {
                            throw new CommandConflictException("requestId conflict");
                        }
                        return replayResult(ownerId, prior);
                    }
                    if (pre.existingTask()
                            && request.observedRevision() != null
                            && request.observedRevision().longValue() != lockedTask.revision()) {
                        throw new RevisionConflictException(
                                "stale observedRevision", lockedTask.revision(),
                                snapshotPath(lockedTask.taskId()));
                    }
                    String finalTaskId = lockedTask != null ? lockedTask.taskId() : request.taskId();
                    if (finalTaskId == null || finalTaskId.isBlank()) {
                        finalTaskId = "task-" + java.util.UUID.nameUUIDFromBytes(
                                (ownerId + "\n" + request.requestId()).getBytes(StandardCharsets.UTF_8)).toString();
                    }
                    String resultRef;
                    String state;
                    long now = System.currentTimeMillis();
                    if (acceptor != null) {
                        resultRef = acceptor.accept(c, lockedTask);
                        state = "ACCEPTED";
                    } else {
                        resultRef = finalTaskId;
                        state = "ACCEPTED";
                    }
                    insertCommandRow(c, ownerId, request.requestId(), finalTaskId, kind, targetId,
                            payloadHash, "payload:" + payloadHash, state, resultRef, now);
                    if (lockedTask != null) {
                        try (PreparedStatement ps = c.prepareStatement(
                                "UPDATE task SET revision=revision+1, updated_at=? WHERE task_id=?")) {
                            ps.setLong(1, now);
                            ps.setString(2, lockedTask.taskId());
                            ps.executeUpdate();
                        }
                        projectionService.appendPlatformEventInTx(
                                c, ownerId, lockedTask.taskId(), "command.updated", null, null,
                                Map.of("requestId", request.requestId(), "kind", kind, "commandState", state));
                    }
                    final String acceptedTaskId = finalTaskId;
                    TaskRecord refreshed = lockedTask != null
                            ? repository.findTask(c, lockedTask.taskId()).orElse(lockedTask)
                            : null;
                    CommandRecord persisted = repository.findCommand(c, ownerId, request.requestId()).orElseThrow();
                    return new AcceptedResult(
                            202,
                            false,
                            persisted,
                            null,
                            refreshed != null ? snapshotPath(refreshed.taskId()) : snapshotPath(acceptedTaskId));
                });

        if (result.snapshot() != null || result.replayed()) {
            return result;
        }
        String taskId = result.command().taskId();
        TaskFullSnapshot snapshot;
        try {
            snapshot = projectionService.readSnapshot(ownerId, taskId);
        } catch (TaskNotFoundException e) {
            snapshot = null;
        }
        return new AcceptedResult(202, false, result.command(), snapshot,
                snapshot != null ? snapshotPath(taskId) : result.snapshotPath());
    }

    public PreCheckResult validateSteps1To7(
            LocalOriginPolicy.RequestSecurityContext securityContext, WriteCommandRequest request) {
        // Step 1: security (403)
        String ownerId = originPolicy.validateWriteRequest(securityContext, principalProvider).ownerId();

        // Step 2: structure (400)
        validateStructure(request);
        String kind = normalizeKind(request.kind());
        Map<String, Object> payload = request.payload() == null ? Map.of() : request.payload();
        String targetId = request.targetId();
        String payloadHash = computePayloadHash(kind, payload, targetId);
        final String kindFinal = kind;

        // Step 3: ownership (404, strictly before idempotency and semantics)
        boolean existingTask = !"CREATE_TASK".equals(kind);
        TaskRecord task = null;
        if (existingTask) {
            String taskId = request.taskId();
            if (taskId == null || taskId.isBlank()) {
                throw TaskNotFoundException.generic();
            }
            final String lookupTaskId = taskId;
            task = database.readExecutor()
                    .query(c -> repository.findTask(c, lookupTaskId).orElse(null));
            if (task == null || !task.ownerId().equals(ownerId)) {
                throw TaskNotFoundException.generic();
            }
            if (targetId != null && !targetId.isBlank() && ("ANSWER_INTERACTION".equals(kindFinal) || kindFinal.startsWith("INTERACTION"))) {
                boolean belongs = database.readExecutor().query(c -> interactionBelongsToTask(c, lookupTaskId, targetId));
                if (!belongs) {
                    throw TaskNotFoundException.generic();
                }
            }
            if (request.targetId() != null && kindFinal.startsWith("ARTIFACT")) {
                final String artifactId = request.targetId();
                boolean belongs = database.readExecutor().query(c -> artifactBelongsToTask(c, lookupTaskId, artifactId));
                if (!belongs) {
                    throw TaskNotFoundException.generic();
                }
            }
        }

        // Step 4: idempotency on (ownerId, requestId); payloadHash excludes observedRevision
        CommandRecord prior = database.readExecutor()
                .query(c -> repository.findCommand(c, ownerId, request.requestId()).orElse(null));
        if (prior != null) {
            if (!sameCommand(prior, kindFinal, targetId, request.taskId(), payloadHash)) {
                throw new CommandConflictException("requestId was reused with different semantics or target");
            }
            return new PreCheckResult(ownerId, request, kind, targetId, payloadHash, existingTask, task, prior, true);
        }

        // Step 5: target applicability (Turn / interaction / command target matching)
        final TaskRecord ownedTask = task;
        if (ownedTask != null && "ANSWER_INTERACTION".equals(kind)) {
            if (request.targetId() != null && ownedTask.turnId() != null) {
                boolean turnMatches = database.readExecutor().query(c ->
                        interactionTurnMatches(c, ownedTask.taskId(), request.targetId(), ownedTask.turnId()));
                if (!turnMatches) {
                    throw new CommandConflictException("interaction target does not match original Turn");
                }
            }
        }
        if (task != null && "RETRY_DELIVERY".equals(kind) && task.turnId() == null) {
            throw new CommandConflictException("task has no Turn to retry delivery");
        }

        // Step 6: observedRevision required for existing-task commands (400 missing, 409 stale)
        if (existingTask) {
            if (request.observedRevision() == null) {
                throw new InvalidCommandException("observedRevision is required for existing-task commands");
            }
            if (request.observedRevision().longValue() != task.revision()) {
                throw new RevisionConflictException(
                        "stale observedRevision " + request.observedRevision() + "; currentRevision=" + task.revision(),
                        task.revision(),
                        snapshotPath(task.taskId()));
            }
        }

        // Step 7: semantic validation (422) BEFORE state/single-slot conflict (409)
        if ("ANSWER_INTERACTION".equals(kind)) {
            TaskControlSupport.validateThresholdPayload(payload);
        } else if ("APPEND_INPUT".equals(kind)) {
            Object text = payload.get("text");
            if (!(text instanceof String s) || s.isBlank()) {
                throw new SemanticValidationException("supplement text must be a non-blank string");
            }
            String lower = s.toLowerCase(java.util.Locale.ROOT);
            if (lower.contains("batchid") || lower.contains("换批次") || lower.contains("修改批次")
                    || lower.matches(".*(阈值改|把阈值|修改阈值|threshold\\s*[:=]).*")) {
                throw new SemanticValidationException("supplement cannot modify batchId or confirmed threshold");
            }
        } else if ("CREATE_TASK".equals(kind)) {
            Object threshold = payload.get("threshold");
            if (threshold != null) {
                if (!(threshold instanceof Integer || threshold instanceof Long)) {
                    throw new SemanticValidationException("threshold must be an integer");
                }
                long value = ((Number) threshold).longValue();
                if (value < 0 || value > 10_000) {
                    throw new SemanticValidationException("threshold must be between 0 and 10000");
                }
            }
        }

        if (ownedTask != null && "ANSWER_INTERACTION".equals(kind)) {
            if ("CANCELED".equals(ownedTask.cancelStatus()) || "CANCELING".equals(ownedTask.executionState())) {
                throw new CommandConflictException("cannot answer a cancelled task");
            }
            if (targetId != null) {
                String state = database.readExecutor().query(c -> interactionState(c, ownedTask.taskId(), targetId));
                if (state != null && !List.of("PENDING", "SUBMITTING", "ACCEPTED", "RECONCILING").contains(state)) {
                    throw new CommandConflictException("interaction is not in an answerable state");
                }
            }
        }

        return new PreCheckResult(ownerId, request, kind, targetId, payloadHash, existingTask, task, null, false);
    }

    public String computePayloadHash(String kind, Map<String, Object> payload, String targetId) {
        try {
            Map<String, Object> canonical = new LinkedHashMap<>();
            canonical.put("kind", kind);
            canonical.put("payload", payload == null ? Map.of() : payload);
            canonical.put("targetId", targetId);
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(CANONICAL_MAPPER.writeValueAsBytes(canonical));
            return HexFormat.of().formatHex(digest);
        } catch (Exception error) {
            throw new IllegalStateException("unable to compute payloadHash", error);
        }
    }

    private void validateStructure(WriteCommandRequest request) {
        if (request == null) {
            throw new InvalidCommandException("request body is required");
        }
        if (request.effectiveBodySize() > MAX_BODY_BYTES) {
            throw new InvalidCommandException("request body exceeds maximum size");
        }
        if (request.requestId() == null || request.requestId().isBlank()
                || request.requestId().length() > MAX_REQUEST_ID_LENGTH
                || !REQUEST_ID_PATTERN.matcher(request.requestId()).matches()) {
            throw new InvalidCommandException("requestId is missing or malformed");
        }
        if (request.kind() == null || request.kind().isBlank()) {
            throw new InvalidCommandException("command kind is required");
        }
        String kind = normalizeKind(request.kind());
        Map<String, Object> payload = request.payload();
        if (payload == null) {
            payload = Map.of();
        }
        if ("CREATE_TASK".equals(kind)) {
            Object batchId = payload.get("batchId");
            Object goal = payload.get("goal");
            if (!(batchId instanceof String b) || b.isBlank() || !(goal instanceof String g) || g.isBlank()) {
                throw new InvalidCommandException("CREATE_TASK requires non-blank batchId and goal");
            }
        } else if ("ANSWER_INTERACTION".equals(kind)) {
            Object threshold = payload.get("threshold");
            if (!(threshold instanceof Integer || threshold instanceof Long
                    || threshold instanceof Short || threshold instanceof Byte)) {
                throw new InvalidCommandException("answer payload requires integer threshold field");
            }
        } else if ("APPEND_INPUT".equals(kind)) {
            if (!(payload.get("text") instanceof String)) {
                throw new InvalidCommandException("APPEND_INPUT requires string text");
            }
        }
    }

    private boolean sameCommand(CommandRecord prior, String kind, String targetId, String taskId, String payloadHash) {
        if (!prior.kind().equals(kind) || !prior.payloadHash().equals(payloadHash)) {
            return false;
        }
        if (prior.targetId() != null && !prior.targetId().equals(targetId)) {
            return false;
        }
        if (prior.targetId() == null && targetId != null) {
            return false;
        }
        return taskId == null || prior.taskId().equals(taskId);
    }

    private AcceptedResult replayResult(String ownerId, CommandRecord prior) {
        TaskFullSnapshot snapshot = null;
        try {
            snapshot = projectionService.readSnapshot(ownerId, prior.taskId());
        } catch (RuntimeException ignored) {
        }
        return new AcceptedResult(
                202, true, prior, snapshot,
                snapshot != null ? snapshotPath(prior.taskId()) : snapshotPath(prior.taskId()));
    }

    private static void insertCommandRow(Connection c, String ownerId, String requestId, String taskId,
            String kind, String targetId, String hash, String ref, String state, String resultRef, long now)
            throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO command(owner_id, request_id, task_id, kind, target_id, payload_hash, payload_ref, state, result_ref, created_at, updated_at) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, ownerId);
            ps.setString(2, requestId);
            ps.setString(3, taskId);
            ps.setString(4, kind);
            ps.setString(5, targetId);
            ps.setString(6, hash);
            ps.setString(7, ref);
            ps.setString(8, state);
            ps.setString(9, resultRef);
            ps.setLong(10, now);
            ps.setLong(11, now);
            ps.executeUpdate();
        }
    }

    private static boolean interactionBelongsToTask(Connection c, String taskId, String interactionId)
            throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT 1 FROM interaction WHERE task_id=? AND interaction_id=?")) {
            ps.setString(1, taskId);
            ps.setString(2, interactionId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static boolean interactionTurnMatches(Connection c, String taskId, String interactionId, String turnId)
            throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT 1 FROM interaction WHERE task_id=? AND interaction_id=? AND turn_id=?")) {
            ps.setString(1, taskId);
            ps.setString(2, interactionId);
            ps.setString(3, turnId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static String interactionState(Connection c, String taskId, String interactionId)
            throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT state FROM interaction WHERE task_id=? AND interaction_id=? ORDER BY rowid DESC LIMIT 1")) {
            ps.setString(1, taskId);
            ps.setString(2, interactionId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static boolean artifactBelongsToTask(Connection c, String taskId, String artifactId)
            throws java.sql.SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT 1 FROM artifact WHERE task_id=? AND artifact_id=?")) {
            ps.setString(1, taskId);
            ps.setString(2, artifactId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static String normalizeKind(String kind) {
        if (kind == null) {
            return "";
        }
        String upper = kind.trim().toUpperCase(java.util.Locale.ROOT);
        return switch (upper) {
            case "PAUSE", "PAUSE_TASK" -> "PAUSE";
            case "RESUME", "RESUME_TASK" -> "RESUME";
            case "CANCEL", "CANCEL_TASK" -> "CANCEL";
            case "APPEND_INPUT", "SUPPLEMENT" -> "APPEND_INPUT";
            case "ANSWER", "ANSWER_INTERACTION" -> "ANSWER_INTERACTION";
            default -> upper;
        };
    }

    private static String snapshotPath(String taskId) {
        return "/api/tasks/" + taskId;
    }

    public record PreCheckResult(
            String ownerId,
            WriteCommandRequest request,
            String kind,
            String targetId,
            String payloadHash,
            boolean existingTask,
            TaskRecord task,
            CommandRecord prior,
            boolean replayed) {}
}
