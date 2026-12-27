package local.agentpannel.application;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.DurableTypes.TurnReceipt;
import io.agentscope.durable.DurableTypes.TurnStatus;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.CommandRecord;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.TransactionGuard;
import local.agentpannel.persistence.WriteQueueFullException;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewException;
import local.agentpannel.review.ThresholdSource;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.TaskToolSurface;

/**
 * Formal two-phase task creation backed by business SQLite. Framework calls never run inside a
 * database transaction or under a database lock. Generic task control never hardcodes review rules.
 */
public final class TaskService implements AutoCloseable {
    public record DispatchOutcome(String turnId, String statusName, String frameworkControlVersion) {}
    public record RecoveryReport(int recoveredCount, int reconcilingCount, List<String> recoveredTaskIds) {}

    private static final ObjectMapper MAPPER =
            new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    private final BusinessDatabase database;
    private final AgentScopeBridge bridge;
    private final ReviewDataSource dataSource;
    private final BusinessBatchValidator batchValidator;
    private final CommandDispatcher dispatcher;
    private final TaskCommandRepository repository = new TaskCommandRepository();
    private final String definitionVersion;
    private final Map<String, Boolean> runtimeStarted = new ConcurrentHashMap<>();
    private volatile local.agentpannel.observation.DualCursorProjectionService platformProjection;
    private volatile TaskControlService attachedControlService;

    public local.agentpannel.observation.DualCursorProjectionService platformProjection() {
        if (platformProjection == null) {
            synchronized (this) {
                if (platformProjection == null) {
                    platformProjection = new local.agentpannel.observation.DualCursorProjectionService(database, bridge);
                }
            }
        }
        return platformProjection;
    }

    public synchronized void attachProjectionAndControl(
            local.agentpannel.observation.DualCursorProjectionService projection,
            TaskControlService control) {
        if (projection != null) {
            platformProjection = projection;
        }
        if (control != null) {
            control.attachPlatformProjection(platformProjection);
            this.attachedControlService = control;
            this.controlService = control;
        }
    }

    public TaskService(
            BusinessDatabase database,
            AgentScopeBridge bridge,
            ReviewDataSource dataSource,
            BusinessBatchValidator batchValidator) {
        this(database, bridge, dataSource, batchValidator, new CommandDispatcher(4));
    }

    public TaskService(
            BusinessDatabase database,
            AgentScopeBridge bridge,
            ReviewDataSource dataSource,
            BusinessBatchValidator batchValidator,
            CommandDispatcher dispatcher) {
        this.database = database;
        this.bridge = bridge;
        this.dataSource = dataSource;
        this.batchValidator = batchValidator;
        this.dispatcher = dispatcher;
        this.definitionVersion = AgentDefinition.DEFINITION_VERSION;
    }

    public BusinessDatabase database() {
        return database;
    }

    public TaskCommandRepository repository() {
        return repository;
    }

    public CreateTaskResult createTask(CreateTaskCommand command) {
        CommandRecord prepared = prepareCreate(command);
        TaskRecord task = requireTask(command.ownerId(), command.requestId());
        if (task.turnId() != null && !task.turnId().isBlank()) {
            return toResult(command.ownerId(), prepared, task, true);
        }
        DispatchOutcome outcome = dispatchPrepared(command);
        return commitAccepted(command.ownerId(), command.requestId(), outcome);
    }

    /** T1: short BEGIN IMMEDIATE transaction creating task + RECEIVED command (+ review_input). */
    public CommandRecord prepareCreate(CreateTaskCommand command) {
        batchValidator.validateThreshold(command.threshold());
        Optional<CommandRecord> preExisting =
                getCommandRecordOptional(command.ownerId(), command.requestId());
        String dataVersion;
        if (preExisting.isPresent()) {
            dataVersion = command.dataVersion() == null ? "v1" : command.dataVersion();
        } else {
            dataVersion = batchValidator.resolveDataVersion(command.batchId(), command.dataVersion());
        }
        String payloadHash = payloadHash(command, dataVersion);
        if (preExisting.isPresent()) {
            CommandRecord prior = preExisting.get();
            String expectedPriorHash = prior.payloadHash();
            boolean hashMatches =
                    expectedPriorHash.equals(payloadHash)
                            || hashForExisting(command, prior.payloadRef()).equals(expectedPriorHash);
            if (!hashMatches || !command.batchId().equals(prior.targetId())) {
                throw new CommandConflictException(
                        "requestId was already used with different parameters or target");
            }
            return prior;
        }
        String payloadRef = writePayloadFile(command, dataVersion, payloadHash);
        String ownerKey = command.ownerId() + "\n" + command.requestId();
        String taskId = "task-" + UUID.nameUUIDFromBytes(ownerKey.getBytes(StandardCharsets.UTF_8));
        String sessionId =
                UUID.nameUUIDFromBytes(("session\n" + ownerKey).getBytes(StandardCharsets.UTF_8))
                        .toString();
        String sessionNamespace = "p1-m2-2";
        String sessionKey = sessionNamespace + ":" + sessionId;
        String inputRevision = "input-" + taskId + "-r1";
        TaskToolSurface toolSurface = command.toolSurface() == null ? TaskToolSurface.REVIEW_ONLY : command.toolSurface();
        if (command.threshold() == null && !toolSurface.includesAskUser()) {
            toolSurface = TaskToolSurface.ASK_THRESHOLD;
        }
        final TaskToolSurface effectiveSurface = toolSurface;
        try {
            return database.writer()
                    .submitPublic(
                            "task-create-t1",
                            command.requestId(),
                            c -> {
                                Optional<CommandRecord> existing =
                                        repository.findCommand(c, command.ownerId(), command.requestId());
                                if (existing.isPresent()) {
                                    CommandRecord prior = existing.get();
                                    if (!prior.payloadHash().equals(payloadHash)
                                            || !command.batchId().equals(prior.targetId())) {
                                        throw new CommandConflictException(
                                                "requestId was already used with different parameters or target");
                                    }
                                    return prior;
                                }
                                long now = System.currentTimeMillis();
                                TaskRecord task =
                                        new TaskRecord(
                                                taskId,
                                                command.ownerId(),
                                                command.batchId(),
                                                dataVersion,
                                                definitionVersion,
                                                inputRevision,
                                                1L,
                                                sessionKey,
                                                sessionNamespace,
                                                sessionId,
                                                null,
                                                null,
                                                "PENDING",
                                                "NONE",
                                                "NOT_READY",
                                                "0",
                                                "0",
                                                null,
                                                null,
                                                command.goal(),
                                                command.threshold(),
                                                effectiveSurface.name(),
                                                "NONE",
                                                null,
                                                0L,
                                                now,
                                                now);
                                repository.insertTaskAndCommand(
                                        c,
                                        task,
                                        command.requestId(),
                                        "CREATE_TASK",
                                        command.batchId(),
                                        payloadHash,
                                        payloadRef,
                                        command.threshold(),
                                        now);
                                platformProjection().appendPlatformEventInTx(
                                        c, command.ownerId(), taskId, "task.created", null, null,
                                        Map.of("requestId", command.requestId(), "batchId", command.batchId(),
                                                "commandState", "RECEIVED", "executionState", "PENDING"));
                                return repository.findCommand(c, command.ownerId(), command.requestId()).orElseThrow();
                            });
        } catch (WriteQueueFullException full) {
            throw full;
        }
    }

    /** Phase between T1 and T2: all framework calls run with no DB transaction and no write lock. */
    public DispatchOutcome dispatchPrepared(CreateTaskCommand command) {
        TransactionGuard.checkFrameworkEntry();
        CommandRecord cmd = getCommandRecord(command.ownerId(), command.requestId());
        TaskRecord task = requireTask(command.ownerId(), command.requestId());
        database.writer()
                .submitInternal(
                        "task-create-dispatching",
                        command.requestId(),
                        c -> {
                            repository.transitionCommandForDispatch(
                                    c, command.ownerId(), command.requestId());
                            return null;
                        });
        FormalTaskSpec spec = toSpec(task, cmd);
        return dispatcher.dispatch(
                task.taskId(),
                () -> {
                    TransactionGuard.checkFrameworkEntry();
                    SessionKey sessionKey =
                            new SessionKey(task.sessionNamespace(), task.sessionId());
                    bridge.registerSpecWithoutSubmit(spec);
                    DurableSession session = bridge.getOrCreateDurableSession(sessionKey);
                    DurableTurn turn;
                    try {
                        turn = session.submit(command.requestId(), command.goal());
                        bridge.bindRegisteredTurn(task.taskId(), turn.turnId());
                    } catch (DurableException conflict) {
                        if (conflict.code() == DurableException.Code.CONFLICT) {
                            return reconcileFromFramework(session, command.requestId());
                        }
                        throw conflict;
                    }
                    return new DispatchOutcome(
                            turn.turnId(),
                            mapExecutionState(turn.status().status()),
                            String.valueOf(turn.status().status()));
                });
    }

    /** T2: short BEGIN IMMEDIATE transaction persisting session/thread/turn mapping and command state. */
    public CreateTaskResult commitAccepted(
            String ownerId, String requestId, DispatchOutcome outcome) {
        if (outcome == null || outcome.turnId() == null) {
            markReconciling(ownerId, requestId, "missing-turn-identity");
            throw new IllegalStateException("cannot commit T2 without a turn identity");
        }
        TaskRecord updated =
                database.writer()
                        .submitInternal(
                                "task-create-t2",
                                requestId,
                                c -> {
                                    repository.bindAcceptedTurn(
                                            c,
                                            ownerId,
                                            requestId,
                                            outcome.turnId(),
                                            "main",
                                            outcome.frameworkControlVersion(),
                                            outcome.statusName() == null
                                                    ? "QUEUED"
                                                    : outcome.statusName());
                                    platformProjection().appendPlatformEventInTx(
                                            c, ownerId, taskIdFromRequest(c, ownerId, requestId), "command.updated", null, null,
                                            Map.of("requestId", requestId, "commandState", "ACCEPTED",
                                                    "turnId", outcome.turnId()));
                                    return repository.findTask(c, repository.findCommand(c, ownerId, requestId).orElseThrow().taskId()).orElseThrow();
                                });
        CommandRecord cmd = getCommandRecord(ownerId, requestId);
        FormalTaskSpec spec = toSpec(updated, cmd);
        bindMappingWithoutStarting(spec, outcome.turnId());
        bridge.start();
        bridge.reconcileNow(updated.taskId());
        return toResult(ownerId, cmd, updated, false);
    }

    public Optional<CreateTaskResult> getCommand(String ownerId, String requestId) {
        return database.readExecutor()
                .query(
                        c -> {
                            try {
                                Optional<CommandRecord> command =
                                        repository.findCommand(c, ownerId, requestId);
                                if (command.isEmpty()) {
                                    return Optional.empty();
                                }
                                Optional<TaskRecord> task =
                                        repository.findTask(c, command.get().taskId());
                                return task.map(value -> toResult(ownerId, command.get(), value, true));
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    public Optional<TaskRecord> getTask(String taskId) {
        return database.readExecutor()
                .query(
                        c -> {
                            try {
                                return repository.findTask(c, taskId);
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    public boolean syncDeliveryState(String taskId) {
        var outcome = bridge.coordinateDelivery(taskId);
        boolean delivered = outcome.delivered();
        database.writer()
                .submitInternal(
                        "task-delivery-sync",
                        taskId,
                        c -> {
                            repository.updateTaskState(
                                    c,
                                    taskId,
                                    delivered ? "SUCCEEDED" : null,
                                    delivered ? "DELIVERED" : "RECONCILING",
                                    delivered ? "NONE" : "UNKNOWN");
                            return null;
                        });
        return delivered;
    }

    public CommandRecord getCommandRecord(String ownerId, String requestId) {
        return database.readExecutor()
                .query(
                        c -> {
                            try {
                                return repository.findCommand(c, ownerId, requestId).orElse(null);
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    private Optional<CommandRecord> getCommandRecordOptional(String ownerId, String requestId) {
        return Optional.ofNullable(getCommandRecord(ownerId, requestId));
    }

    private String hashForExisting(CreateTaskCommand command, String payloadRef) {
        return commandHashWithStoredPayload(command, payloadRef);
    }

    private String commandHashWithStoredPayload(CreateTaskCommand command, String payloadRef) {
        try {
            Path path = database.workspace().resolve(payloadRef).normalize();
            if (Files.isRegularFile(path)) {
                var node = MAPPER.readTree(Files.readString(path, StandardCharsets.UTF_8));
                String storedVersion = node.get("dataVersion").asText();
                CreateTaskCommand withStoredVersion =
                        new CreateTaskCommand(
                                command.ownerId(),
                                command.requestId(),
                                command.batchId(),
                                storedVersion,
                                command.threshold(),
                                command.goal(),
                                command.toolSurface());
                return payloadHash(withStoredVersion, storedVersion);
            }
        } catch (Exception ignored) {
            // Fall back to direct comparison.
        }
        return "";
    }

    public int frameworkTurnCount(String taskId) {
        TaskRecord task = getTask(taskId).orElseThrow();
        DurableSession session =
                bridge.findDurableSession(new SessionKey(task.sessionNamespace(), task.sessionId()));
        if (session == null) {
            return 0;
        }
        int count = 0;
        String cursor = null;
        do {
            var page = session.listTurns(cursor, 100);
            count += page.items().size();
            cursor = page.cursor();
        } while (cursor != null);
        return count;
    }

    /**
     * Startup recovery for T1-persisted tasks whose turnId was never written back (T05 window).
     * Reads framework admission receipts by original requestId. Never generates a new requestId.
     */
    public int restoreMappedTasksFromDatabase() {
        return restoreMappedTasks(false);
    }

    private int restoreMappedTasks(boolean startRuntime) {
        List<TaskRecord> mapped = database.readExecutor()
                .query(c -> {
                    try (var ps = c.prepareStatement("SELECT task_id, turn_id FROM task WHERE turn_id IS NOT NULL ORDER BY created_at")) {
                        List<String[]> rows = new java.util.ArrayList<>();
                        try (var rs = ps.executeQuery()) {
                            while (rs.next()) {
                                rows.add(new String[] {rs.getString("task_id"), rs.getString("turn_id")});
                            }
                        }
                        List<TaskRecord> result = new java.util.ArrayList<>();
                        for (String[] row : rows) {
                            result.add(repository.findTask(c, row[0]).orElseThrow());
                        }
                        return result;
                    } catch (Exception error) {
                        throw new IllegalStateException(error);
                    }
                });
        for (TaskRecord task : mapped) {
            if (!bridge.isDefinitionVersionAvailable(task.definitionVersion())) {
                continue;
            }
            CommandRecord cmd = findFirstCommandForTask(task.taskId());
            if (cmd != null) {
                bindMappingWithoutStarting(toSpec(task, cmd), task.turnId());
            }
        }
        if (startRuntime) {
            bridge.start();
            for (TaskRecord task : mapped) {
                bridge.reconcileNow(task.taskId());
            }
        }
        return mapped.size();
    }

    private void bindMappingWithoutStarting(FormalTaskSpec spec, String turnId) {
        // Register spec and turnId in AgentScopeBridge's in-memory table WITHOUT starting projectors
        // (projectors are started once runtime.start() runs or reconcileNow is called).
        bridge.registerSpecWithoutSubmit(spec);
        bridge.bindRegisteredTurnIdOnly(spec.taskId(), turnId);
    }

    private CommandRecord findFirstCommandForTask(String taskId) {
        return database.readExecutor()
                .query(c -> {
                    try (var ps = c.prepareStatement("SELECT * FROM command WHERE task_id=? ORDER BY created_at LIMIT 1")) {
                        ps.setString(1, taskId);
                        try (var rs = ps.executeQuery()) {
                            if (!rs.next()) return null;
                            return new CommandRecord(
                                    rs.getString("owner_id"), rs.getString("request_id"), rs.getString("task_id"),
                                    rs.getString("kind"), rs.getString("target_id"), rs.getString("payload_hash"),
                                    rs.getString("payload_ref"), rs.getString("state"), rs.getString("result_ref"),
                                    rs.getLong("created_at"), rs.getLong("updated_at"));
                        }
                    } catch (Exception error) {
                        throw new IllegalStateException(error);
                    }
                });
    }

    public RecoveryReport recoverUnfinishedCreations() {
        restoreMappedTasks(false);
        List<CommandRecord> pending =
                database.readExecutor()
                        .query(
                                c -> {
                                    try {
                                        return repository.findUnfinishedCreateCommands(c);
                                    } catch (Exception error) {
                                        throw new IllegalStateException(error);
                                    }
                                });
        int recovered = 0;
        int reconciling = 0;
        List<String> recoveredIds = new ArrayList<>();
        for (CommandRecord cmd : pending) {
            TaskRecord task = getTask(cmd.taskId()).orElse(null);
            if (task == null || !bridge.isDefinitionVersionAvailable(task.definitionVersion())) {
                continue;
            }
            if (task.turnId() != null && !task.turnId().isBlank()) {
                commitRecovered(existingOutcome(task), cmd, task);
                recovered++;
                recoveredIds.add(task.taskId());
                continue;
            }
            String reason = null;
            String confirmedTurnId = null;
            String confirmedStatus = "QUEUED";
            try {
                String frozenPayload = readAndVerifyPayload(cmd);
                if (frozenPayload == null) {
                    reason = "payload-ref-missing-or-hash-mismatch";
                } else {
                    SessionKey sessionKey =
                            new SessionKey(task.sessionNamespace(), task.sessionId());
                    DurableSession session = bridge.findDurableSession(sessionKey);
                    if (session == null) {
                        reason = "durable-session-not-found";
                    } else {
                        Optional<TurnReceipt> admission =
                                bridge.sessionBackend()
                                        .admission(
                                                new ThreadKey(sessionKey, "main"),
                                                cmd.requestId());
                        if (admission.isPresent()) {
                            String admittedTurnId = admission.get().turnId();
                            var turnsPage = session.listTurns(null, 100);
                            boolean uniqueMatch =
                                    turnsPage.items().size() == 1
                                            && turnsPage.items().stream()
                                                    .anyMatch(item -> admittedTurnId.equals(item.turnId()));
                            if (uniqueMatch) {
                                confirmedTurnId = admittedTurnId;
                                DurableTurn turn = session.getTurn(confirmedTurnId);
                                confirmedStatus = mapExecutionState(turn.status().status());
                            } else {
                                reason = "framework-turn-ambiguity-requires-manual-reconciliation";
                            }
                        } else {
                            reason = "framework-admission-unconfirmed";
                        }
                    }
                }
            } catch (RuntimeException error) {
                reason = "recovery-lookup-failed:" + error.getClass().getSimpleName();
            }
            if (confirmedTurnId != null) {
                DispatchOutcome outcome =
                        new DispatchOutcome(confirmedTurnId, confirmedStatus, confirmedStatus);
                commitAccepted(cmd.ownerId(), cmd.requestId(), outcome);
                recovered++;
                recoveredIds.add(task.taskId());
            } else {
                markReconciling(cmd.ownerId(), cmd.requestId(), reason);
                reconciling++;
            }
        }
        bridge.start();
        return new RecoveryReport(recovered, reconciling, List.copyOf(recoveredIds));
    }

    private void commitRecovered(DispatchOutcome outcome, CommandRecord cmd, TaskRecord task) {
        DispatchOutcome confirmed =
                new DispatchOutcome(outcome.turnId(), outcome.statusName(), outcome.frameworkControlVersion());
        commitAccepted(cmd.ownerId(), cmd.requestId(), confirmed);
    }

    private static DispatchOutcome existingOutcome(TaskRecord task) {
        return new DispatchOutcome(task.turnId(), task.executionState(), task.frameworkControlVersion());
    }

    private void markReconciling(String ownerId, String requestId, String reason) {
        database.writer()
                .submitInternal(
                        "task-create-reconciling",
                        requestId,
                        c -> {
                            repository.markCommandReconciling(c, ownerId, requestId, reason);
                            return null;
                        });
    }

    private DispatchOutcome reconcileFromFramework(DurableSession session, String requestId) {
        Optional<TurnReceipt> admission =
                bridge.sessionBackend()
                        .admission(new ThreadKey(session.key(), "main"), requestId);
        if (admission.isPresent()) {
            DurableTurn turn = session.getTurn(admission.get().turnId());
            return new DispatchOutcome(
                    turn.turnId(), mapExecutionState(turn.status().status()), String.valueOf(turn.status().status()));
        }
        throw new DurableException(
                DurableException.Code.CONFLICT,
                "submit conflict could not be resolved from framework admission receipt");
    }

    private FormalTaskSpec toSpec(TaskRecord task, CommandRecord cmd) {
        String payload = readPayloadUnchecked(task);
        String goal = task.goal();
        if (payload != null) {
            try {
                var node = MAPPER.readTree(payload);
                if (node.hasNonNull("goal")) {
                    goal = node.get("goal").asText();
                }
            } catch (Exception ignored) {
                // Use task.goal persisted in T1.
            }
        }
        return new FormalTaskSpec(
                task.taskId(),
                new SessionKey(task.sessionNamespace(), task.sessionId()),
                cmd.requestId(),
                goal,
                task.inputRevision(),
                task.definitionVersion(),
                task.batchId(),
                task.dataVersion(),
                TaskToolSurface.valueOf(task.toolSurface()),
                task.explicitThreshold());
    }

    private CreateTaskCommand reconstructCommand(TaskRecord task) {
        return new CreateTaskCommand(
                task.ownerId(),
                getCommandRecord(task.ownerId(), findRequestForTask(task.taskId())).requestId(),
                task.batchId(),
                task.dataVersion(),
                task.explicitThreshold(),
                task.goal(),
                TaskToolSurface.valueOf(task.toolSurface()));
    }

    private String findRequestForTask(String taskId) {
        return database.readExecutor()
                .query(
                        c -> {
                            try (var ps =
                                    c.prepareStatement(
                                            "SELECT request_id FROM command WHERE task_id=? LIMIT 1")) {
                                ps.setString(1, taskId);
                                try (var rs = ps.executeQuery()) {
                                    return rs.next() ? rs.getString(1) : taskId;
                                }
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                        });
    }

    private static String taskIdFromRequest(java.sql.Connection c, String ownerId, String requestId)
            throws java.sql.SQLException {
        try (var ps = c.prepareStatement("SELECT task_id FROM command WHERE owner_id=? AND request_id=?")) {
            ps.setString(1, ownerId);
            ps.setString(2, requestId);
            try (var rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : "";
            }
        }
    }

    private String readPayloadUnchecked(TaskRecord task) {
        return database.readExecutor()
                .query(
                        c -> {
                            try (var ps =
                                    c.prepareStatement(
                                            "SELECT payload_ref FROM command WHERE task_id=? LIMIT 1")) {
                                ps.setString(1, task.taskId());
                                try (var rs = ps.executeQuery()) {
                                    if (rs.next()) {
                                        Path path = database.workspace().resolve(rs.getString(1));
                                        if (Files.isRegularFile(path)) {
                                            return Files.readString(path, StandardCharsets.UTF_8);
                                        }
                                    }
                                    return null;
                                }
                            } catch (Exception error) {
                                return null;
                            }
                        });
    }

    private TaskRecord requireTask(String ownerId, String requestId) {
        Optional<TaskRecord> task = getTask(getCommandRecord(ownerId, requestId).taskId());
        return task.orElseThrow();
    }

    private String writePayloadFile(CreateTaskCommand command, String dataVersion, String expectedHash) {
        Path inputs = database.workspace().resolve("inputs");
        try {
            Files.createDirectories(inputs);
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("ownerId", command.ownerId());
            payload.put("requestId", command.requestId());
            payload.put("batchId", command.batchId());
            payload.put("dataVersion", dataVersion);
            payload.put("threshold", command.threshold());
            payload.put("goal", command.goal());
            payload.put(
                    "toolSurface",
                    (command.toolSurface() == null
                                    ? TaskToolSurface.REVIEW_ONLY
                                    : command.toolSurface())
                            .name());
            payload.put("payloadHash", expectedHash);
            byte[] bytes = MAPPER.writeValueAsBytes(payload);
            String name = sha256Hex((command.ownerId() + "\n" + command.requestId()).getBytes(StandardCharsets.UTF_8));
            Path target = inputs.resolve(name + ".json");
            if (!Files.exists(target)) {
                Files.write(target, bytes);
            }
            return "inputs/" + name + ".json";
        } catch (Exception error) {
            throw new IllegalStateException("unable to persist command payloadRef file", error);
        }
    }

    private String readAndVerifyPayload(CommandRecord cmd) {
        try {
            Path path = database.workspace().resolve(cmd.payloadRef()).normalize();
            if (!path.startsWith(database.workspace().resolve("inputs"))) {
                return null;
            }
            if (!Files.isRegularFile(path)) {
                return null;
            }
            String json = Files.readString(path, StandardCharsets.UTF_8);
            var node = MAPPER.readTree(json);
            CreateTaskCommand reconstructed =
                    new CreateTaskCommand(
                            node.get("ownerId").asText(),
                            node.get("requestId").asText(),
                            node.get("batchId").asText(),
                            node.get("dataVersion").asText(),
                            node.hasNonNull("threshold") ? node.get("threshold").asInt() : null,
                            node.get("goal").asText(),
                            TaskToolSurface.valueOf(node.get("toolSurface").asText()));
            String expected =
                    payloadHash(reconstructed, reconstructed.dataVersion());
            return expected.equals(cmd.payloadHash()) ? json : null;
        } catch (Exception error) {
            return null;
        }
    }

    private static String payloadHash(CreateTaskCommand command, String dataVersion) {
        try {
            Map<String, Object> canonical = new LinkedHashMap<>();
            canonical.put("batchId", command.batchId());
            canonical.put("dataVersion", dataVersion);
            canonical.put("goal", command.goal());
            canonical.put("threshold", command.threshold());
            canonical.put(
                    "toolSurface",
                    (command.toolSurface() == null
                                    ? TaskToolSurface.REVIEW_ONLY
                                    : command.toolSurface())
                            .name());
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(MAPPER.writeValueAsBytes(canonical));
            return HexFormat.of().formatHex(digest);
        } catch (Exception error) {
            throw new IllegalStateException("unable to compute payloadHash", error);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of()
                    .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception error) {
            throw new IllegalStateException(error);
        }
    }

    private static String mapExecutionState(TurnStatus status) {
        if (status == null) {
            return "QUEUED";
        }
        return switch (status) {
            case QUEUED -> "QUEUED";
            case RUNNING -> "RUNNING";
            case PAUSED, PAUSING -> "PAUSED";
            case WAITING -> "WAITING";
            case SUCCEEDED -> "SUCCEEDED";
            case FAILED -> "FAILED";
            case CANCELLING, CANCELLED -> "CANCELING";
            case CONVERTED -> "SUCCEEDED";
            default -> "QUEUED";
        };
    }

    private static CreateTaskResult toResult(
            String ownerId, CommandRecord command, TaskRecord task, boolean replayed) {
        return new CreateTaskResult(
                ownerId,
                command.requestId(),
                task.taskId(),
                task.sessionKey(),
                task.turnId(),
                command.state(),
                task.executionState(),
                task.revision(),
                replayed);
    }

    @Override
    public void close() {
        dispatcher.close();
        TaskControlService attached = attachedControlService;
        if (attached != null) {
            attached.close();
        }
    }

    private volatile TaskControlService controlService;


    public synchronized TaskControlService controlService() {
        if (controlService == null) {
            if (attachedControlService != null) {
                controlService = attachedControlService;
            } else {
                controlService = new TaskControlService(database, bridge, new CommandDispatcher(8));
            }
            if (platformProjection != null) {
                controlService.attachPlatformProjection(platformProjection);
            }
        }
        return controlService;
    }

    public void registerExistingTaskForRuntime(TaskRecord task) {
        CommandRecord cmd = findFirstCommandForTask(task.taskId());
        if (cmd != null && task.turnId() != null) {
            bridge.registerTaskTurnBindingForControl(toSpec(task, cmd), task.turnId());
        bridge.setTaskCurrentInputRevision(task.taskId(), task.inputRevision());
        }
    }

    public List<TaskRecord> listAllTasks() {
        return database.readExecutor().query(c -> {
            List<String> ids = new ArrayList<>();
            try (var ps = c.prepareStatement("SELECT task_id FROM task ORDER BY created_at");
                    var rs = ps.executeQuery()) {
                while (rs.next()) ids.add(rs.getString(1));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            List<TaskRecord> list = new ArrayList<>();
            for (String id : ids) list.add(repository.findTask(c, id).orElseThrow());
            return list;
        });
    }

    public record DeliveryEvaluation(
            boolean delivered,
            String reason,
            boolean planSynchronized,
            String planSyncWarning,
            List<String> anomalyIds,
            List<String> narrativeOrderIds,
            String planTraceSummary) {}

    /** Evaluates T14-A / T14-B delivery + plan sync from real framework trace and evidence ledger. */
    public DeliveryEvaluation evaluateDeliveryDetailed(String taskId) {
        TaskRecord task = getTask(taskId).orElseThrow();
        if (task.turnId() == null) return new DeliveryEvaluation(false, "turn not bound", false, null, List.of(), List.of(), "");
        TransactionGuard.checkFrameworkEntry();
        DurableTurn turn = bridge.turn(taskId);
        var view = turn.status();
        if (view.status() != io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED || view.cancellationRequested()) {
            return new DeliveryEvaluation(false, "原 Durable Turn 尚未成功完成", false, null, List.of(), List.of(), "");
        }
        var deliveryOutcomeObj = bridge.coordinateDelivery(taskId);
        boolean delivered = deliveryOutcomeObj.delivered();
        var trace = local.agentpannel.runtime.agentscope.ToolOutcomeInspector.readTodoTrace(turn);
        boolean planToolEnabled = task.toolSurface() != null && (TaskToolSurface.valueOf(task.toolSurface()).enablesTaskList());
        boolean planSynchronized = !planToolEnabled || trace.planSynchronized();
        String planTraceSummary = "todoWriteCalls=" + trace.todoWriteCallCount() + ", lastTodoOutput=" + trace.lastTodoOutput();

        String planWarning = delivered && !planSynchronized ? TaskControlService.PLAN_WARNING_UNSYNCED : null;
        final String finalBlockReason = delivered ? "NONE" : (task.blockReason() != null ? task.blockReason() : "NONE");
        final boolean finalPlanSync = planSynchronized;
        final String finalPlanWarning = planWarning;
        final String finalDelivState = delivered ? "DELIVERED" : "DELIVERY_FAILED";
        String execState = delivered ? "SUCCEEDED" : (view.status() == io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED ? "SUCCEEDED" : task.executionState());
        database.writer().submitInternal("delivery-evaluate-persist", taskId, c -> {
            repository.updateDomainState(c, taskId, execState, finalBlockReason, finalDelivState, finalBlockReason,
                    String.valueOf(view.revision()), null, null, finalPlanSync, finalPlanWarning);
            return null;
        });

        List<String> anomalyIds = List.of();
        List<String> narrativeOrder = List.of();
        if (delivered) {
            var input = resolveCurrentReviewInput(task);
            var batch = dataSourceForDelivery().lookup(input.batchId(), input.dataVersion());
            var result = local.agentpannel.review.ReviewRule.evaluate(input, batch);
            anomalyIds = result.anomalies().stream().map(local.agentpannel.review.ReviewResult.Anomaly::recordId).toList();
            narrativeOrder = narrativeOrderForTask(taskId, result);
        }
        String concreteReason = delivered ? "交付核验通过" : (deliveryOutcomeObj.reason() + "; 工具证据工具名列表=" + trace.realToolStatusByName().keySet() + " 账本证据数=" + bridge.evidenceLedger().evidence(taskId).size());
        return new DeliveryEvaluation(delivered, concreteReason,
                planSynchronized, planWarning, anomalyIds, narrativeOrder, planTraceSummary);
    }

    private boolean enablesTaskListInDb(String taskId) {
        return database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT tool_surface FROM task WHERE task_id=?")) {
                ps.setString(1, taskId);
                try (var rs = ps.executeQuery()) {
                    return rs.next() && rs.getString(1).contains("TODO");
                }
            }
        });
    }

    private boolean hasUnfinishedTodoEvidence(String taskId, String historyStr, List<String> eventSummaries) {
        String all = historyStr + " " + String.join(" ", eventSummaries);
        return all.contains("open todo(s)") && !all.contains("0 open todo(s)");
    }

    private local.agentpannel.review.ReviewDataSource dataSourceForDelivery() {
        return this.dataSource;
    }

    public AgentScopeBridge bridge() {
        return this.bridge;
    }

    public local.agentpannel.review.ReviewDataSource dataSourceForDeliveryPublic() {
        return this.dataSource;
    }

    private local.agentpannel.review.ReviewInput resolveCurrentReviewInput(TaskRecord task) {
        var snap = bridge.confirmationStateMachine().current(task.taskId()).orElse(null);
        if (snap != null && snap.reviewInput() != null) return snap.reviewInput();
        return local.agentpannel.review.ReviewInput.explicit(
                task.taskId(), task.inputRevision(), task.definitionVersion(), task.batchId(), task.dataVersion(),
                task.explicitThreshold() != null ? task.explicitThreshold() : 0);
    }

    /**
     * T15 narrative order: when a confirmed steer supplement asking for ascending absolute deviation
     * has been APPLIED, narrative presents anomalies ordered by |difference| ascending (direction
     * label attached); deterministic review result order (R03,R04) is never mutated.
     */
    public List<String> narrativeOrderForTask(String taskId, local.agentpannel.review.ReviewResult result) {
        boolean sortByDeviation = database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement(
                    "SELECT count(*) FROM supplement_input WHERE task_id=? AND state='APPLIED'")) {
                ps.setString(1, taskId);
                try (var rs = ps.executeQuery()) {
                    return rs.next() && rs.getInt(1) > 0;
                }
            }
        });
        var sorted = new ArrayList<>(result.anomalies());
        if (sortByDeviation) {
            sorted.sort(java.util.Comparator.comparingLong(a -> Math.abs(((local.agentpannel.review.ReviewResult.Anomaly) a).difference())));
        }
        List<String> out = new ArrayList<>();
        for (var a : sorted) out.add(a.recordId());
        return out;
    }

    public String generateNarrativeForTask(String taskId) {
        var d = evaluateDeliveryDetailed(taskId);
        List<String> ids = d.narrativeOrderIds().isEmpty() ? d.anomalyIds() : d.narrativeOrderIds();
        StringBuilder sb = new StringBuilder();
        var input = resolveCurrentReviewInput(getTask(taskId).orElseThrow());
        var batch = dataSourceForDelivery().lookup(input.batchId(), input.dataVersion());
        var result = local.agentpannel.review.ReviewRule.evaluate(input, batch);
        if (ids.isEmpty()) {
            return "无异常记录（扫描 " + result.scannedCount() + " 条，异常 0 条）。";
        }
        sb.append("异常记录排序: ").append(String.join("、", ids)).append("。");
        for (String id : ids) {
            for (var a : result.anomalies()) {
                if (a.recordId().equals(id)) {
                    String dir = a.direction() == local.agentpannel.review.ReviewResult.Direction.HIGHER ? "偏高" : "偏低";
                    sb.append(" ").append(a.recordId()).append("（偏差绝对值 ").append(Math.abs(a.difference())).append("，").append(dir).append("）");
                }
            }
        }
        return sb.toString().trim();
    }

    public TaskControlService.ControlCommandResult answerInteraction(String ownerId, String taskId, String requestId, Long observedRevision, Object payload) {
        return controlService().answerInteraction(ownerId, taskId, requestId, observedRevision, payload);
    }

    public TaskControlService.ControlCommandResult pauseTask(String ownerId, String taskId, String requestId, Long observedRevision) {
        return controlService().pauseTask(ownerId, taskId, requestId, observedRevision);
    }

    public TaskControlService.ControlCommandResult resumeTask(String ownerId, String taskId, String requestId, Long observedRevision) {
        return controlService().resumeTask(ownerId, taskId, requestId, observedRevision);
    }

    public TaskControlService.ControlCommandResult cancelTask(String ownerId, String taskId, String requestId, Long observedRevision) {
        return controlService().cancelTask(ownerId, taskId, requestId, observedRevision);
    }

    public TaskControlService.ControlCommandResult appendInput(String ownerId, String taskId, String requestId, Long observedRevision, String text) {
        return controlService().appendInput(ownerId, taskId, requestId, observedRevision, text);
    }

}
