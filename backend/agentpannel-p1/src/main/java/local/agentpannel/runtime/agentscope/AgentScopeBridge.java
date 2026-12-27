package local.agentpannel.runtime.agentscope;

import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.model.Model;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableRuntime;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.SessionBackend;
import io.agentscope.durable.DurableTypes.CommandReceipt;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.RunView;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ToolExecutionView;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.TurnView;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import local.agentpannel.application.MinimalDeliveryCoordinator;
import local.agentpannel.application.MinimalDeliveryOutcome;
import local.agentpannel.review.BatchScope;
import local.agentpannel.review.ExecutionContext;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ReviewExecutionAudit;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.review.ToolEvidenceLedger;
import local.agentpannel.task.AcceptedAnswerReceipt;
import local.agentpannel.task.CandidateThreshold;
import local.agentpannel.task.ConfirmationCommand;
import local.agentpannel.task.ConfirmationConflictException;
import local.agentpannel.task.ConfirmationGate;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.ConfirmationStateMachine;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.JsonConfirmationSnapshotStore;
import local.agentpannel.task.JsonTaskCancelStore;
import local.agentpannel.task.TaskCancelStore;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.SqliteConfirmationSnapshotStore;
import local.agentpannel.persistence.SqliteTaskCancelStore;
import local.agentpannel.persistence.SqliteToolEvidenceLedger;
import local.agentpannel.persistence.TransactionGuard;
import local.agentpannel.task.TaskToolSurface;
import local.agentpannel.task.TaskCancelRecord;
import local.agentpannel.task.TaskCancelStatus;

public final class AgentScopeBridge implements AutoCloseable {
    public record TaskHandle(String taskId, SessionKey sessionKey, String turnId) {}

    @FunctionalInterface
    public interface CancelDispatch {
        CommandReceipt cancel(DurableTurn turn, String requestId);
    }

    @FunctionalInterface
    public interface TurnStatusProbe {
        TurnView status(DurableTurn turn);
    }

    public enum FrameworkCancelObservation {
        CANCELLED,
        CANCELLING,
        CONFIRMED_NOT_CANCELLED,
        UNKNOWN
    }

    private record SessionIdentity(String namespace, String sessionId) {}

    private static final class RegisteredTask {
        private final FormalTaskSpec spec;
        private final ReviewInput explicitInput;
        private volatile String turnId;

        private RegisteredTask(
                FormalTaskSpec spec, ReviewInput explicitInput, String turnId) {
            this.spec = spec;
            this.explicitInput = explicitInput;
            this.turnId = turnId;
        }

        private void bindTurnId(String boundTurnId) {
            if (boundTurnId == null || boundTurnId.isBlank()) {
                throw new ConfirmationStateException(
                        "Durable submission did not return a Turn identity");
            }
            this.turnId = boundTurnId;
        }
    }

    private final AgentScopeBridgeConfig config;
    private final ConfirmationSnapshotStore snapshots;
    private final TaskCancelStore cancelStore;
    private final ConfirmationStateMachine stateMachine;
    private final ConfirmationGate gate;
    private final ToolEvidenceLedger evidence;
    private final MinimalDeliveryCoordinator deliveries;
    private final ConfirmationCredentialVerifier verifier;
    private final ReviewExecutionAudit executionAudit;
    private final ConfirmationLifecycleObserver lifecycleObserver;
    private final CancelDispatch cancelDispatch;
    private final TurnStatusProbe turnStatusProbe;
    private final List<io.agentscope.core.tool.ToolCallInterceptor> toolInterceptors;
    private final ConcurrentMap<String, RegisteredTask> tasks = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, java.util.concurrent.atomic.AtomicReference<String>> taskInputRevisionRefs =
            new ConcurrentHashMap<>();
    private volatile java.util.Set<String> availableDefinitionVersions;
    private final ConcurrentMap<SessionIdentity, RegisteredTask> tasksBySession =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, ConfirmationProjector> projectors =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Object> answerLocks = new ConcurrentHashMap<>();
    private final Object registrationMonitor = new Object();
    private final SessionBackend backend;
    private final DurableRuntime runtime;
    private final AtomicBoolean closed = new AtomicBoolean();

    private AgentScopeBridge(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            Consumer<ConfirmationGate.WaitEvent> waitObserver,
            ConfirmationCredentialVerifier verifier,
            ReviewExecutionAudit executionAudit,
            ConfirmationLifecycleObserver lifecycleObserver,
            CancelDispatch cancelDispatch,
            TurnStatusProbe turnStatusProbe) {
        this(config, model, dataSource, snapshots, waitObserver, verifier, executionAudit,
                lifecycleObserver, cancelDispatch, turnStatusProbe, null);
    }

    private AgentScopeBridge(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            Consumer<ConfirmationGate.WaitEvent> waitObserver,
            ConfirmationCredentialVerifier verifier,
            ReviewExecutionAudit executionAudit,
            ConfirmationLifecycleObserver lifecycleObserver,
            CancelDispatch cancelDispatch,
            TurnStatusProbe turnStatusProbe,
            List<io.agentscope.core.tool.ToolCallInterceptor> toolInterceptors) {
        this(
                config,
                model,
                dataSource,
                snapshots,
                new JsonTaskCancelStore(config.confirmationStoreDirectory()),
                new ToolEvidenceLedger(
                        config.confirmationStoreDirectory().resolve("tool-evidence")),
                waitObserver,
                verifier,
                executionAudit,
                lifecycleObserver,
                cancelDispatch,
                turnStatusProbe,
                toolInterceptors);
    }

    private AgentScopeBridge(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            TaskCancelStore cancelStore,
            ToolEvidenceLedger evidenceLedger,
            Consumer<ConfirmationGate.WaitEvent> waitObserver,
            ConfirmationCredentialVerifier verifier,
            ReviewExecutionAudit executionAudit,
            ConfirmationLifecycleObserver lifecycleObserver,
            CancelDispatch cancelDispatch,
            TurnStatusProbe turnStatusProbe) {
        this(config, model, dataSource, snapshots, cancelStore, evidenceLedger, waitObserver, verifier,
                executionAudit, lifecycleObserver, cancelDispatch, turnStatusProbe, null);
    }

    private AgentScopeBridge(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            TaskCancelStore cancelStore,
            ToolEvidenceLedger evidenceLedger,
            Consumer<ConfirmationGate.WaitEvent> waitObserver,
            ConfirmationCredentialVerifier verifier,
            ReviewExecutionAudit executionAudit,
            ConfirmationLifecycleObserver lifecycleObserver,
            CancelDispatch cancelDispatch,
            TurnStatusProbe turnStatusProbe,
            List<io.agentscope.core.tool.ToolCallInterceptor> toolInterceptors) {
        this.config = Objects.requireNonNull(config);
        this.snapshots = Objects.requireNonNull(snapshots);
        this.cancelStore = Objects.requireNonNull(cancelStore);
        this.stateMachine = new ConfirmationStateMachine(snapshots, cancelStore);
        this.gate = new ConfirmationGate(stateMachine, waitObserver);
        this.verifier = Objects.requireNonNull(verifier);
        this.lifecycleObserver =
                lifecycleObserver == null
                        ? ConfirmationLifecycleObserver.NOOP
                        : lifecycleObserver;
        this.cancelDispatch =
                cancelDispatch != null ? cancelDispatch : DurableTurn::cancel;
        this.turnStatusProbe =
                turnStatusProbe != null ? turnStatusProbe : DurableTurn::status;
        this.toolInterceptors = toolInterceptors == null ? List.of() : List.copyOf(toolInterceptors);
        this.executionAudit =
                executionAudit == null ? ReviewExecutionAudit.NOOP : executionAudit;
        this.evidence = Objects.requireNonNull(evidenceLedger);
        this.deliveries =
                new MinimalDeliveryCoordinator(
                        snapshots,
                        dataSource,
                        evidence,
                        this::explicitInputBinding,
                        this::resolveToolExecution,
                        taskId -> stateMachine.isExecutionPermitted(taskId));
        this.backend = LocalBackend.open(config.localBackendDirectory());
        try {
            recoverRegistrations();
            AgentScopeAdapter adapter = createAdapter(model, dataSource);
            this.runtime =
                    DurableRuntime.builder()
                            .backend(backend)
                            .harness(
                                    AgentDefinition.AGENT_ID,
                                    AgentDefinition.DEFINITION_VERSION,
                                    adapter)
                            .parallelism(config.parallelism())
                            .observerParallelism(4)
                            .observationInterval(java.time.Duration.ofMillis(100))
                            .leaseDuration(config.leaseDuration())
                            .pollInterval(java.time.Duration.ofMillis(200))
                            .build();
            restoreCancelBarriersBeforeStart();
            attachRecoveredProjectors();
            if (config.autoStart()) {
                runtime.start();
            }
        } catch (RuntimeException error) {
            backend.close();
            throw error;
        }
    }

    public static AgentScopeBridge open(
            AgentScopeBridgeConfig config, Model model, ReviewDataSource dataSource) {
        return open(
                config,
                model,
                dataSource,
                new JsonConfirmationSnapshotStore(config.confirmationStoreDirectory()),
                ignored -> {});
    }

    public static AgentScopeBridge open(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            Consumer<ConfirmationGate.WaitEvent> waitObserver) {
        return open(
                config,
                model,
                dataSource,
                snapshots,
                waitObserver,
                new ConfirmationCredentialVerifier(),
                ReviewExecutionAudit.NOOP);
    }

    public static AgentScopeBridge open(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            Consumer<ConfirmationGate.WaitEvent> waitObserver,
            ConfirmationCredentialVerifier verifier,
            ReviewExecutionAudit executionAudit) {
        if (snapshots instanceof JsonConfirmationSnapshotStore fileStore
                && !fileStore.directory().equals(config.confirmationStoreDirectory())) {
            throw new IllegalArgumentException(
                    "confirmation snapshot store directory does not match bridge configuration");
        }
        return new AgentScopeBridge(
                config,
                Objects.requireNonNull(model),
                Objects.requireNonNull(dataSource),
                snapshots,
                waitObserver == null ? ignored -> {} : waitObserver,
                verifier,
                executionAudit,
                ConfirmationLifecycleObserver.NOOP,
                null,
                null);
    }

    public static AgentScopeBridge open(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            Consumer<ConfirmationGate.WaitEvent> waitObserver,
            ConfirmationCredentialVerifier verifier,
            ReviewExecutionAudit executionAudit,
            ConfirmationLifecycleObserver lifecycleObserver) {
        if (snapshots instanceof JsonConfirmationSnapshotStore fileStore
                && !fileStore.directory().equals(config.confirmationStoreDirectory())) {
            throw new IllegalArgumentException(
                    "confirmation snapshot store directory does not match bridge configuration");
        }
        return new AgentScopeBridge(
                config,
                Objects.requireNonNull(model),
                Objects.requireNonNull(dataSource),
                snapshots,
                waitObserver == null ? ignored -> {} : waitObserver,
                verifier,
                executionAudit,
                lifecycleObserver,
                null,
                null);
    }

    public static AgentScopeBridge openWithCancelDelegates(
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationSnapshotStore snapshots,
            Consumer<ConfirmationGate.WaitEvent> waitObserver,
            ConfirmationCredentialVerifier verifier,
            ReviewExecutionAudit executionAudit,
            ConfirmationLifecycleObserver lifecycleObserver,
            CancelDispatch cancelDispatch,
            TurnStatusProbe turnStatusProbe) {
        return new AgentScopeBridge(
                config,
                Objects.requireNonNull(model),
                Objects.requireNonNull(dataSource),
                snapshots,
                waitObserver == null ? ignored -> {} : waitObserver,
                verifier == null ? new ConfirmationCredentialVerifier() : verifier,
                executionAudit,
                lifecycleObserver,
                cancelDispatch,
                turnStatusProbe);
    }

    public TaskHandle submit(FormalTaskSpec spec) {
        ensureOpen();
        Objects.requireNonNull(spec);
        ReviewInput explicit =
                spec.explicitThreshold() == null
                        ? null
                        : ReviewInput.explicit(
                                spec.taskId(),
                                spec.inputRevision(),
                                spec.definitionVersion(),
                                spec.batchId(),
                                spec.dataVersion(),
                                spec.explicitThreshold());
        synchronized (registrationMonitor) {
            if (tasks.containsKey(spec.taskId())) {
                throw new ConfirmationStateException("taskId is already registered");
            }
            SessionIdentity sessionIdentity =
                    new SessionIdentity(
                            spec.sessionKey().namespace(), spec.sessionKey().sessionId());
            if (tasksBySession.containsKey(sessionIdentity)) {
                throw new ConfirmationStateException(
                        "one formal task must own at most one Durable Session");
            }
            RegisteredTask task = new RegisteredTask(spec, explicit, null);
            tasks.put(spec.taskId(), task);
            tasksBySession.put(sessionIdentity, task);
            TaskHandle handle;
            try {
                DurableSession session =
                        runtime.createSession(spec.sessionKey(), AgentDefinition.AGENT_ID);
                DurableTurn turn = session.submit(spec.initialRequestId(), spec.prompt());
                task.bindTurnId(turn.turnId());
                handle = new TaskHandle(spec.taskId(), spec.sessionKey(), turn.turnId());
            } catch (RuntimeException error) {
                tasks.remove(spec.taskId(), task);
                tasksBySession.remove(sessionIdentity, task);
                throw error;
            }
            if (explicit != null) {
                projector(task).start(spec.taskId());
            }
            return handle;
        }
    }

    public void setTaskCurrentInputRevision(String taskId, String initialRevision) {
        taskInputRevisionRefs.computeIfAbsent(taskId, k -> new java.util.concurrent.atomic.AtomicReference<>(initialRevision))
                .set(initialRevision);
    }

    public void setAvailableDefinitionVersions(java.util.Set<String> versions) {
        this.availableDefinitionVersions = java.util.Set.copyOf(versions);
    }

    public boolean isDefinitionVersionAvailable(String version) {
        java.util.Set<String> allowed = availableDefinitionVersions;
        if (allowed == null) {
            return AgentDefinition.DEFINITION_VERSION.equals(version);
        }
        return allowed.contains(version);
    }

    /** Starts (or reconciles) the confirmation projector for a bound task after T2/Phase A. */
    public void ensureConfirmationProjector(String taskId) {
        ensureOpen();
        TransactionGuard.checkFrameworkEntry();
        RegisteredTask task = requireTask(taskId);
        projector(task).start(taskId);
    }

    public ConfirmationStateMachine confirmationStateMachine() {
        return stateMachine;
    }

    /** Register only the answerRequestId mapping needed by projector before dispatch. */
    public void registerTaskTurnBindingForControl(FormalTaskSpec spec, String turnId) {
        registerSpecWithoutSubmit(spec);
        bindRegisteredTurnIdOnly(spec.taskId(), turnId);
    }

    public void start() {
        ensureOpen();
        TransactionGuard.checkFrameworkEntry();
        runtime.start();
    }

    /**
     * Opens AgentScopeBridge backed by business SQLite stores for confirmation snapshots, cancel
     * records and tool evidence. Caller owns BusinessDatabase and WorkspaceLock lifecycle.
     */
    public static AgentScopeBridge openSqlite(
            BusinessDatabase database,
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource) {
        return openSqlite(database, config, model, dataSource, ConfirmationLifecycleObserver.NOOP);
    }

    public static AgentScopeBridge openSqlite(
            BusinessDatabase database,
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationLifecycleObserver lifecycleObserver) {
        return openSqlite(database, config, model, dataSource, lifecycleObserver, null);
    }

    public static AgentScopeBridge openSqlite(
            BusinessDatabase database,
            AgentScopeBridgeConfig config,
            Model model,
            ReviewDataSource dataSource,
            ConfirmationLifecycleObserver lifecycleObserver,
            List<io.agentscope.core.tool.ToolCallInterceptor> toolInterceptors) {
        // Always defer runtime.start() on SQLite-backed bridges so persisted task->turn bindings
        // are restored into memory before any framework worker can schedule a Turn.
        AgentScopeBridgeConfig deferredConfig =
                new AgentScopeBridgeConfig(
                        config.localBackendDirectory(),
                        config.agentWorkspace(),
                        config.confirmationStoreDirectory(),
                        config.confirmationWaitTimeout(),
                        config.projectionPageSize(),
                        config.parallelism(),
                        false,
                        config.leaseDuration());
        return new AgentScopeBridge(
                deferredConfig,
                Objects.requireNonNull(model),
                Objects.requireNonNull(dataSource),
                new SqliteConfirmationSnapshotStore(database),
                new SqliteTaskCancelStore(database),
                new SqliteToolEvidenceLedger(database).createLedger(),
                ignored -> {},
                new ConfirmationCredentialVerifier(),
                ReviewExecutionAudit.NOOP,
                lifecycleObserver == null ? ConfirmationLifecycleObserver.NOOP : lifecycleObserver,
                null,
                null,
                toolInterceptors);
    }

    /**
     * Registers an already-admitted (or not-yet-admitted) Durable session+turn mapping without
     * holding any Java lock across framework calls. Never calls session.submit.
     */
    public void registerBoundTurn(FormalTaskSpec spec, String boundTurnId) {
        ensureOpen();
        TransactionGuard.checkFrameworkEntry();
        Objects.requireNonNull(spec);
        Objects.requireNonNull(boundTurnId);
        SessionIdentity sessionIdentity =
                new SessionIdentity(
                        spec.sessionKey().namespace(), spec.sessionKey().sessionId());
        RegisteredTask task;
        synchronized (registrationMonitor) {
            RegisteredTask existing = tasks.get(spec.taskId());
            if (existing != null && existing.turnId == null) {
                existing.bindTurnId(boundTurnId);
                if (explicitInputBinding(spec.taskId()) != null || spec.explicitThreshold() != null) {
                    projector(existing).start(spec.taskId());
                }
                return;
            }
            if (existing != null) {
                if (!boundTurnId.equals(existing.turnId)) {
                    throw new ConfirmationStateException(
                            "taskId already bound to a different Durable turn: " + spec.taskId());
                }
                return;
            }
            RegisteredTask bySession = tasksBySession.get(sessionIdentity);
            if (bySession != null && !bySession.spec.taskId().equals(spec.taskId())) {
                throw new ConfirmationStateException("SessionKey belongs to a different taskId");
            }
            ReviewInput explicit =
                    spec.explicitThreshold() == null
                            ? null
                            : ReviewInput.explicit(
                                    spec.taskId(),
                                    spec.inputRevision(),
                                    spec.definitionVersion(),
                                    spec.batchId(),
                                    spec.dataVersion(),
                                    spec.explicitThreshold());
            task = new RegisteredTask(spec, explicit, null);
            task.bindTurnId(boundTurnId);
            tasks.put(spec.taskId(), task);
            tasksBySession.put(sessionIdentity, task);
        }
        // Ensure the framework session object is resolvable outside monitor locks.
        DurableSession session = runtime.getSession(spec.sessionKey());
        session.getTurn(boundTurnId);
        if (explicitInputBinding(spec.taskId()) != null || spec.explicitThreshold() != null) {
            projector(task).start(spec.taskId());
        }
    }

    public TaskHandle submitUnlocked(FormalTaskSpec spec) {
        ensureOpen();
        TransactionGuard.checkFrameworkEntry();
        Objects.requireNonNull(spec);
        registerSpecWithoutSubmit(spec);
        DurableSession session = getOrCreateDurableSession(spec.sessionKey());
        DurableTurn turn = session.submit(spec.initialRequestId(), spec.prompt());
        bindRegisteredTurn(spec.taskId(), turn.turnId());
        return new TaskHandle(spec.taskId(), spec.sessionKey(), turn.turnId());
    }

    public DurableSession getOrCreateDurableSession(SessionKey key) {
        ensureOpen();
        TransactionGuard.checkFrameworkEntry();
        try {
            return runtime.getSession(key);
        } catch (DurableException error) {
            if (error.code() != DurableException.Code.NOT_FOUND) {
                throw error;
            }
        }
        return runtime.createSession(key, AgentDefinition.AGENT_ID);
    }

    public DurableSession findDurableSession(SessionKey key) {
        ensureOpen();
        TransactionGuard.checkFrameworkEntry();
        try {
            return runtime.getSession(key);
        } catch (DurableException error) {
            if (error.code() == DurableException.Code.NOT_FOUND) {
                return null;
            }
            throw error;
        }
    }

    public SessionBackend sessionBackend() {
        ensureOpen();
        TransactionGuard.checkFrameworkEntry();
        return backend;
    }

    public void registerSpecWithoutSubmit(FormalTaskSpec spec) {
        ensureOpen();
        SessionIdentity sessionIdentity =
                new SessionIdentity(
                        spec.sessionKey().namespace(), spec.sessionKey().sessionId());
        synchronized (registrationMonitor) {
            RegisteredTask existing = tasks.get(spec.taskId());
            if (existing != null) {
                return;
            }
            if (tasksBySession.containsKey(sessionIdentity)) {
                throw new ConfirmationStateException(
                        "one formal task must own at most one Durable Session");
            }
            ReviewInput explicit =
                    spec.explicitThreshold() == null
                            ? null
                            : ReviewInput.explicit(
                                    spec.taskId(),
                                    spec.inputRevision(),
                                    spec.definitionVersion(),
                                    spec.batchId(),
                                    spec.dataVersion(),
                                    spec.explicitThreshold());
            RegisteredTask task = new RegisteredTask(spec, explicit, null);
            tasks.put(spec.taskId(), task);
            tasksBySession.put(sessionIdentity, task);
        }
    }

    public void bindRegisteredTurnIdOnly(String taskId, String turnId) {
        ensureOpen();
        RegisteredTask task = requireTask(taskId);
        if (task.turnId != null && !task.turnId.equals(turnId)) {
            throw new ConfirmationStateException("taskId already bound to a different Durable turn: " + taskId);
        }
        task.bindTurnId(turnId);
        if (task.spec.explicitThreshold() != null) {
            projector(task).start(taskId);
        }
    }

    public void bindRegisteredTurn(String taskId, String turnId) {
        ensureOpen();
        RegisteredTask task = requireTask(taskId);
        task.bindTurnId(turnId);
        if (explicitInputBinding(taskId) != null) {
            projector(task).start(taskId);
        }
    }

    public DurableTurn turn(String taskId) {
        ensureOpen();
        RegisteredTask task = requireTask(taskId);
        String turnId = task.turnId;
        if (turnId == null || turnId.isBlank()) {
            throw new ConfirmationStateException("task has no bound Durable Turn");
        }
        return runtime.getSession(task.spec.sessionKey()).getTurn(turnId);
    }

    public DurableSession session(String taskId) {
        ensureOpen();
        return runtime.getSession(requireTask(taskId).spec.sessionKey());
    }

    public CommandReceipt answer(
            String taskId, String answerRequestId, int threshold) {
        ensureOpen();
        RegisteredTask task = requireTask(taskId);
        synchronized (answerLocks.computeIfAbsent(taskId, ignored -> new Object())) {
            if (!stateMachine.isExecutionPermitted(taskId)) {
                throw new ConfirmationStateException(
                        "task cancellation fence is raised; answer is forbidden");
            }
            DurableTurn turn = turn(taskId);
            InteractionConfirmationSnapshot current =
                    stateMachine.current(taskId).orElse(null);
            if (current != null) {
                ConfirmationCommand existing = current.command();
                if (existing.answerRequestId().equals(answerRequestId)) {
                    if (existing.candidateThreshold().value() != threshold) {
                        throw new ConfirmationConflictException(
                                "answerRequestId was already used with a different threshold");
                    }
                    List<Interaction> pendingInteractions = turn.pendingInteractions();
                    if (!pendingInteractions.isEmpty()) {
                        Interaction pending =
                                ThresholdInteractionPolicy.requireSingle(
                                        turn.turnId(), pendingInteractions);
                        if (!sameTarget(existing, pending)) {
                            throw new ConfirmationConflictException(
                                    "answerRequestId was already used for a different interaction target");
                        }
                    }
                    if (current.acceptedReceipt() != null) {
                        return acceptedReceipt(current.acceptedReceipt());
                    }
                    throw new ConfirmationStateException(
                            "answer dispatch was already claimed; reconcile without redispatching");
                }
                throw new ConfirmationConflictException(
                        "confirmation slot is already occupied by a different answer request");
            }
            Interaction pending = requireSingleThresholdInteraction(turn);
            ConfirmationCommand command =
                    new ConfirmationCommand(
                            taskId,
                            task.spec.sessionKey().namespace(),
                            task.spec.sessionKey().sessionId(),
                            pending.threadId(),
                            pending.turnId(),
                            pending.id(),
                            pending.requestId(),
                            answerRequestId,
                            task.spec.inputRevision(),
                            task.spec.definitionVersion(),
                            task.spec.batchId(),
                            task.spec.dataVersion(),
                            new CandidateThreshold(threshold),
                            task.spec.toolSurface());
            ConfirmationStateMachine.DispatchClaim claim = stateMachine.beginDispatch(command);
            if (!claim.dispatchLeader()) {
                throw new ConfirmationStateException(
                        "answer dispatch was claimed by another caller");
            }
            InteractionConfirmationSnapshot submission = claim.snapshot();
            gate.signal(submission);
            projector(task).start(taskId);

            CommandReceipt receipt;
            try {
                receipt =
                        turn.respond(
                                answerRequestId,
                                pending.id(),
                                DurableJson.value(Map.of("threshold", threshold)));
            } catch (RuntimeException error) {
                InteractionConfirmationSnapshot reconciling =
                        stateMachine.reconciling(taskId);
                gate.signal(reconciling);
                throw error;
            }
            if (!"accepted".equalsIgnoreCase(receipt.status())) {
                InteractionConfirmationSnapshot reconciling =
                        stateMachine.reconciling(taskId);
                gate.signal(reconciling);
                throw new ConfirmationStateException(
                        "framework did not accept the original Turn response: "
                                + receipt.status());
            }
            InteractionConfirmationSnapshot accepted =
                    stateMachine.accepted(
                            taskId,
                            new AcceptedAnswerReceipt(
                                    receipt.requestId(),
                                    receipt.turnId(),
                                    receipt.operation(),
                                    receipt.status(),
                                    receipt.cursor(),
                                    receipt.acceptedAt()));
            gate.signal(accepted);
            return receipt;
        }
    }

    public CommandReceipt cancel(String taskId, String requestId) {
        ensureOpen();
        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("taskId must not be blank");
        }
        if (requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("cancel requestId must not be blank");
        }
        DurableTurn durableTurn = turn(taskId);
        ConfirmationStateMachine.CancelClaim claim =
                stateMachine.claimCancel(taskId, requestId);
        TaskCancelRecord record = claim.record();

        if (claim.alreadyCancelled()) {
            establishIrreversibleCancel(taskId);
            if (stateMachine.cancelRecord(taskId).map(TaskCancelRecord::status)
                            .orElse(TaskCancelStatus.NONE)
                            != TaskCancelStatus.CANCELLED
                    && observeFrameworkCancel(durableTurn)
                            == FrameworkCancelObservation.CANCELLED) {
                stateMachine.markCancelled(taskId);
            }
            return new CommandReceipt(
                    requestId,
                    durableTurn.turnId(),
                    "CANCEL",
                    "already_cancelled",
                    null,
                    null,
                    null,
                    null,
                    System.currentTimeMillis());
        }

        if (claim.reconciling()) {
            establishIrreversibleCancel(taskId);
            FrameworkCancelObservation observation = observeFrameworkCancel(durableTurn);
            if (observation == FrameworkCancelObservation.CANCELLED
                    || observation == FrameworkCancelObservation.CANCELLING) {
                return replayAcceptedCancel(durableTurn, taskId, requestId);
            }
            throw new ConfirmationStateException(
                    "task cancellation is already in CANCEL_RECONCILING; refusing duplicate dispatch");
        }

        if (!claim.dispatchLeader()) {
            throw new ConfirmationStateException(
                    "cancellation request is already in flight with this requestId: "
                            + record.requestId());
        }

        CommandReceipt receipt = null;
        RuntimeException dispatchError = null;
        try {
            receipt = cancelDispatch.cancel(durableTurn, requestId);
        } catch (RuntimeException error) {
            dispatchError = error;
        }

        FrameworkCancelObservation observation = observeFrameworkCancel(durableTurn);
        if (observation == FrameworkCancelObservation.CANCELLED
                || observation == FrameworkCancelObservation.CANCELLING) {
            if (observation == FrameworkCancelObservation.CANCELLED) {
                stateMachine.markCancelled(taskId);
            } else if (!stateMachine.markCancelAcceptedForCommand(
                    taskId, requestId, record.version())) {
                stateMachine.observeFrameworkCancelling(taskId);
            }
            establishIrreversibleCancel(taskId);
            return receipt != null
                    ? receipt
                    : new CommandReceipt(
                            requestId,
                            durableTurn.turnId(),
                            "CANCEL",
                            "accepted",
                            null,
                            null,
                            null,
                            null,
                            System.currentTimeMillis());
        }

        if (dispatchError == null
                && receipt != null
                && "accepted".equalsIgnoreCase(receipt.status())) {
            if (stateMachine.markCancelAcceptedForCommand(
                    taskId, requestId, record.version())) {
                establishIrreversibleCancel(taskId);
                return receipt;
            }
        }

        boolean definiteRejection =
                (dispatchError != null && isDefiniteCancelRejection(dispatchError))
                        || (receipt != null && isDefiniteCancelRejectionStatus(receipt.status()));
        if (definiteRejection && observation == FrameworkCancelObservation.CONFIRMED_NOT_CANCELLED) {
            ConfirmationStateMachine.CancelClearResult clearResult =
                    stateMachine.clearTemporaryCancelRequest(
                            taskId, requestId, record.version());
            if (clearResult == ConfirmationStateMachine.CancelClearResult.CLEARED) {
                resumeAfterCancelRejection(taskId);
                if (dispatchError != null) {
                    throw new ConfirmationStateException(
                            "framework rejected cancellation without cancelling Turn: "
                                    + dispatchError.getMessage(),
                            dispatchError);
                }
                throw new ConfirmationStateException(
                        "framework did not accept cancellation and Turn is not cancelling: "
                                + receipt.status());
            }
            if (clearResult
                    == ConfirmationStateMachine.CancelClearResult.ALREADY_IRREVERSIBLE) {
                establishIrreversibleCancel(taskId);
            }
            if (dispatchError != null) {
                throw dispatchError;
            }
            throw new ConfirmationStateException(
                    "framework did not accept cancellation and Turn is not cancelling: "
                            + receipt.status());
        }

        boolean reconcilingMarked =
                stateMachine.markCancelReconcilingForCommand(
                        taskId, requestId, record.version());
        if (reconcilingMarked) {
            establishIrreversibleCancel(taskId);
        }
        if (dispatchError != null) {
            throw new ConfirmationStateException(
                    "cancel dispatch outcome is unconfirmed (observation="
                            + observation
                            + "); cancel state is "
                            + stateMachine.cancelRecord(taskId)
                                    .map(recordValue -> recordValue.status().name())
                                    .orElse("NONE")
                            + ": "
                            + dispatchError.getMessage(),
                    dispatchError);
        }
        throw new ConfirmationStateException(
                "cancel receipt is null or indeterminate (status="
                        + (receipt == null ? "null" : receipt.status())
                        + ", observation="
                        + observation
                        + "); cancel state is "
                        + stateMachine.cancelRecord(taskId)
                                .map(recordValue -> recordValue.status().name())
                                .orElse("NONE"));
    }

    private CommandReceipt replayAcceptedCancel(
            DurableTurn durableTurn, String taskId, String requestId) {
        try {
            CommandReceipt replay = cancelDispatch.cancel(durableTurn, requestId);
            recordAcceptedCancel(taskId, requestId, durableTurn);
            if (replay != null) {
                return replay;
            }
        } catch (RuntimeException ignored) {
            // Already accepted cancellation is irreversible even if replay dispatch fails.
        }
        recordAcceptedCancel(taskId, requestId, durableTurn);
        return new CommandReceipt(
                requestId,
                durableTurn.turnId(),
                "CANCEL",
                "accepted",
                null,
                null,
                null,
                null,
                System.currentTimeMillis());
    }

    private void establishIrreversibleCancel(String taskId) {
        stateMachine.raiseCancelFence(taskId);
        gate.cancel(taskId);
        InteractionConfirmationSnapshot current =
                stateMachine.current(taskId).orElse(null);
        if (current != null) {
            gate.signal(current);
        }
    }

    private void resumeAfterCancelRejection(String taskId) {
        RegisteredTask task = tasks.get(taskId);
        if (task == null) {
            gate.resumeAfterCancelRejection(taskId);
            return;
        }
        projector(task).start(taskId);
        InteractionConfirmationSnapshot snapshot =
                stateMachine.current(taskId).orElse(null);
        if (snapshot != null
                && snapshot.state() == InteractionConfirmationState.CONFIRMED) {
            gate.signal(snapshot);
        } else {
            gate.resumeAfterCancelRejection(taskId);
        }
        projector(task).triggerNonBlockingReconcile(taskId);
    }

    public ConfirmationProjector projector(String taskId) {
        return projectors.get(taskId);
    }

    public ConfirmationGate gate() {
        return gate;
    }

    public ConfirmationStateMachine stateMachine() {
        return stateMachine;
    }

    public Optional<TaskCancelRecord> cancellation(String taskId) {
        return stateMachine.cancelRecord(taskId);
    }

    private void recordAcceptedCancel(
            String taskId,
            String requestId,
            DurableTurn durableTurn,
            FrameworkCancelObservation observation) {
        if (observation == FrameworkCancelObservation.CANCELLED) {
            stateMachine.markCancelled(taskId);
        } else {
            stateMachine.observeFrameworkCancelling(taskId);
        }
    }

    private void recordAcceptedCancel(
            String taskId, String requestId, DurableTurn durableTurn) {
        FrameworkCancelObservation observation = observeFrameworkCancel(durableTurn);
        if (observation == FrameworkCancelObservation.CANCELLED) {
            stateMachine.markCancelled(taskId);
        } else {
            stateMachine.observeFrameworkCancelling(taskId);
        }
    }

    public Optional<InteractionConfirmationSnapshot> confirmation(String taskId) {
        return stateMachine.current(taskId);
    }

    public MinimalDeliveryOutcome coordinateDelivery(String taskId) {
        DurableTurn turn = turn(taskId);
        TurnStatus status = turn.status().status();
        MinimalDeliveryOutcome outcome =
                deliveries.coordinate(
                        taskId,
                        turn.turnId(),
                        status == TurnStatus.SUCCEEDED
                                && stateMachine.isExecutionPermitted(taskId),
                        status == TurnStatus.CANCELLED
                                || !stateMachine.isExecutionPermitted(taskId));
        return outcome;
    }

    public Optional<MinimalDeliveryOutcome> deliveryOutcome(String taskId) {
        return deliveries.recorded(taskId);
    }

    public MinimalDeliveryCoordinator deliveries() {
        return deliveries;
    }

    public ToolEvidenceLedger evidenceLedger() {
        return evidence;
    }

    public List<ConfirmationProjector.Diagnostic> projectionDiagnostics(String taskId) {
        ConfirmationProjector projector = projectors.get(taskId);
        return projector == null ? List.of() : projector.diagnostics();
    }

    public boolean hasExecutionPermission(String taskId) {
        return stateMachine.isExecutionPermitted(taskId);
    }

    public void reconcileNow(String taskId) {
        ensureOpen();
        RegisteredTask task = requireTask(taskId);
        DurableTurn durableTurn = turn(taskId);
        reconcileCancelState(taskId, durableTurn);
        ConfirmationProjector projector = projector(task);
        projector.start(taskId);
        projector.reconcileNow(taskId);
    }

    private void reconcileCancelState(String taskId, DurableTurn durableTurn) {
        Optional<TaskCancelRecord> record = stateMachine.cancelRecord(taskId);
        if (record.isPresent()
                && (record.get().status() == TaskCancelStatus.CANCEL_RECONCILING
                        || record.get().status() == TaskCancelStatus.CANCEL_REQUESTED
                        || record.get().status() == TaskCancelStatus.CANCEL_ACCEPTED)) {
            FrameworkCancelObservation observation = observeFrameworkCancel(durableTurn);
            if (observation == FrameworkCancelObservation.CANCELLED) {
                stateMachine.markCancelled(taskId);
            } else if (observation == FrameworkCancelObservation.CANCELLING) {
                stateMachine.observeFrameworkCancelling(taskId);
            }
        }
        FrameworkCancelObservation observation = observeFrameworkCancel(durableTurn);
        if (observation == FrameworkCancelObservation.CANCELLED
                || observation == FrameworkCancelObservation.CANCELLING) {
            if (observation == FrameworkCancelObservation.CANCELLED) {
                stateMachine.markCancelled(taskId);
            }
            establishIrreversibleCancel(taskId);
        }
    }

    private FrameworkCancelObservation observeFrameworkCancel(DurableTurn durableTurn) {
        try {
            TurnView view = turnStatusProbe.status(durableTurn);
            if (view == null || view.status() == null) {
                return FrameworkCancelObservation.UNKNOWN;
            }
            if (view.status() == TurnStatus.CANCELLED) {
                return FrameworkCancelObservation.CANCELLED;
            }
            if (view.cancellationRequested() || view.status() == TurnStatus.CANCELLING) {
                return FrameworkCancelObservation.CANCELLING;
            }
            return FrameworkCancelObservation.CONFIRMED_NOT_CANCELLED;
        } catch (RuntimeException error) {
            return FrameworkCancelObservation.UNKNOWN;
        }
    }

    private static boolean isDefiniteCancelRejectionStatus(String status) {
        if (status == null) {
            return false;
        }
        String normalized = status.toLowerCase(java.util.Locale.ROOT);
        return normalized.equals("rejected")
                || normalized.equals("refused")
                || normalized.equals("denied")
                || normalized.equals("invalid")
                || normalized.equals("conflict")
                || normalized.equals("not_found")
                || normalized.equals("fenced")
                || normalized.equals("incompatible");
    }

    private static boolean isDefiniteCancelRejection(RuntimeException error) {
        if (error instanceof DurableException durableError) {
            return switch (durableError.code()) {
                case INVALID, CONFLICT, NOT_FOUND, FENCED, INCOMPATIBLE -> true;
                default -> false;
            };
        }
        return false;
    }

    private AgentScopeAdapter createAdapter(Model model, ReviewDataSource dataSource) {
        return AgentScopeAdapter.forHarness(
                binding -> {
                    RuntimeContext context = binding.context();
                    RegisteredTask task = resolveTask(context);
                    ExecutionContext executionContext =
                            new ExecutionContext(
                                    task.spec.taskId(),
                                    context.getTurnId(),
                                    context.getRunId(),
                                    task.spec.inputRevision(),
                                    task.spec.definitionVersion(),
                                    (taskInputRevisionRefs.containsKey(task.spec.taskId()) ? () -> taskInputRevisionRefs.get(task.spec.taskId()).get() : null));
                    ReviewInput explicit = task.explicitInput;
                    ReviewTools tools =
                            ReviewTools.durable(
                                    () ->
                                            new BatchScope(
                                                    task.spec.batchId(),
                                                    task.spec.dataVersion()),
                                    () -> {
                                        if (explicit != null) {
                                            return explicit;
                                        }
                                        return stateMachine
                                                .current(task.spec.taskId())
                                                .filter(
                                                        snapshot ->
                                                                snapshot.state()
                                                                        == InteractionConfirmationState
                                                                                .CONFIRMED)
                                                .map(
                                                        InteractionConfirmationSnapshot
                                                                ::reviewInput)
                                                .orElse(null);
                                    },
                                    dataSource,
                                    executionContext,
                                    explicit == null
                                            ? gate
                                            : null,
                                    stateMachine,
                                    evidence,
                                    executionAudit,
                                    config.confirmationWaitTimeout());
                    return AgentDefinition.durableBuilder(
                            model,
                            AgentDefinition.toolkit(tools, task.spec.toolSurface().includesAskUser(), toolInterceptors),
                            task.spec.toolSurface().enablesTaskList(),
                            config.agentWorkspace());
                },
                Map.of());
    }

    private void recoverRegistrations() {
        java.util.Set<String> cancelTracked = new java.util.HashSet<>();
        for (TaskCancelRecord record : cancelStore.list()) {
            if (record.status() != TaskCancelStatus.NONE) {
                cancelTracked.add(record.taskId());
            }
        }
        for (InteractionConfirmationSnapshot snapshot : snapshots.list()) {
            if (snapshot == null
                    || (snapshot.state() == InteractionConfirmationState.CLOSED
                            && !cancelTracked.contains(snapshot.taskId()))) {
                continue;
            }
            ConfirmationCommand command = snapshot.command();
            if (!AgentDefinition.DEFINITION_VERSION.equals(
                    command.definitionVersion())) {
                throw new ConfirmationStateException(
                        "refusing to recover a task with an unavailable definition version");
            }
            SessionKey key =
                    new SessionKey(
                            command.sessionNamespace(), command.sessionId());
            FormalTaskSpec spec =
                    new FormalTaskSpec(
                            command.taskId(),
                            key,
                            "recovered-" + command.taskId(),
                            "recovered task",
                            command.inputRevision(),
                            command.definitionVersion(),
                            command.batchId(),
                            command.dataVersion(),
                            command.toolSurface(),
                            null);
            RegisteredTask task =
                    new RegisteredTask(spec, null, command.turnId());
            SessionIdentity identity =
                    new SessionIdentity(key.namespace(), key.sessionId());
            if (tasks.putIfAbsent(spec.taskId(), task) != null) {
                throw new ConfirmationStateException(
                        "duplicate recovered taskId: " + spec.taskId());
            }
            if (tasksBySession.putIfAbsent(identity, task) != null) {
                tasks.remove(spec.taskId(), task);
                throw new ConfirmationStateException(
                        "duplicate recovered SessionKey ownership: " + key);
            }
        }
    }

    private void attachRecoveredProjectors() {
        for (RegisteredTask task : tasks.values()) {
            if (task.turnId == null) {
                continue;
            }
            InteractionConfirmationSnapshot snapshot =
                    stateMachine.current(task.spec.taskId()).orElse(null);
            if (snapshot == null
                    || snapshot.state() == InteractionConfirmationState.CLOSED) {
                continue;
            }
            projector(task).start(task.spec.taskId());
        }
    }

    private void restoreCancelBarriersBeforeStart() {
        for (RegisteredTask task : tasks.values()) {
            if (task.turnId == null || task.turnId.isBlank()) {
                continue;
            }
            String taskId = task.spec.taskId();
            DurableTurn durableTurn =
                    runtime.getSession(task.spec.sessionKey()).getTurn(task.turnId);
            FrameworkCancelObservation observation =
                    observeFrameworkCancel(durableTurn);
            if (observation == FrameworkCancelObservation.CANCELLED) {
                stateMachine.markCancelled(taskId);
            } else if (observation == FrameworkCancelObservation.CANCELLING) {
                String requestId =
                        stateMachine.cancelRecord(taskId)
                                .map(TaskCancelRecord::requestId)
                                .orElse(taskId + "-cancel-observed");
                stateMachine.markCancelAccepted(taskId, requestId);
            } else {
                TaskCancelStatus persistedStatus =
                        stateMachine.cancelRecord(taskId)
                                .map(TaskCancelRecord::status)
                                .orElse(TaskCancelStatus.NONE);
                if (persistedStatus == TaskCancelStatus.CANCEL_REQUESTED) {
                    TaskCancelRecord current =
                            stateMachine.cancelRecord(taskId).orElse(null);
                    if (current != null) {
                        stateMachine.markCancelReconcilingForCommand(
                                taskId, current.requestId(), current.version());
                    }
                } else if (persistedStatus != TaskCancelStatus.NONE) {
                    stateMachine.restoreCancelFence(taskId, persistedStatus);
                }
            }
            if (stateMachine.isIrreversiblyCancelled(taskId)
                    || stateMachine.hasTemporaryCancelPending(taskId)) {
                if (stateMachine.isIrreversiblyCancelled(taskId)) {
                    stateMachine.raiseCancelFence(taskId);
                }
                gate.cancel(taskId);
            }
        }
        for (TaskCancelRecord record : cancelStore.list()) {
            if (record.status() == TaskCancelStatus.CANCEL_REQUESTED
                    && !tasks.containsKey(record.taskId())) {
                TaskCancelRecord current =
                        stateMachine.cancelRecord(record.taskId()).orElse(record);
                stateMachine.markCancelReconcilingForCommand(
                        record.taskId(), current.requestId(), current.version());
            }
            if (record.status().blocksExecution()
                    && (record.status() != TaskCancelStatus.CANCEL_REQUESTED
                            || !tasks.containsKey(record.taskId()))) {
                stateMachine.restoreCancelFence(record.taskId(), record.status());
                if (tasks.containsKey(record.taskId())
                        || stateMachine.isIrreversiblyCancelled(record.taskId())) {
                    stateMachine.raiseCancelFence(record.taskId());
                    gate.cancel(record.taskId());
                }
            }
        }
    }

    private ConfirmationProjector projector(RegisteredTask task) {
        return projectors.computeIfAbsent(
                task.spec.taskId(),
                ignored ->
                        new ConfirmationProjector(
                                runtime.getSession(task.spec.sessionKey()),
                                turn(task.spec.taskId()),
                                stateMachine,
                                gate,
                                verifier,
                                config.projectionPageSize(),
                                (taskId, status) -> {
                                    if (status == TurnStatus.SUCCEEDED) {
                                        coordinateDelivery(taskId);
                                    }
                                },
                                lifecycleObserver));
    }

    private RegisteredTask resolveTask(RuntimeContext context) {
        if (context == null
                || context.getUserId() == null
                || context.getSessionId() == null
                || context.getTurnId() == null
                || context.getRunId() == null) {
            throw new ConfirmationStateException(
                    "Durable invocation lacks server-bound execution identity");
        }
        RegisteredTask task;
        synchronized (registrationMonitor) {
            task =
                    tasksBySession.get(
                            new SessionIdentity(
                                    context.getUserId(), context.getSessionId()));
            if (task == null
                    || task.turnId == null
                    || !task.turnId.equals(context.getTurnId())) {
                throw new ConfirmationStateException(
                        "Durable invocation cannot be mapped to the original formal task");
            }
        }
        if (!"main".equals(context.getThreadId())) {
            throw new ConfirmationStateException(
                    "formal tasks may only execute on the main Thread");
        }
        return task;
    }

    private Interaction requireSingleThresholdInteraction(DurableTurn turn) {
        return ThresholdInteractionPolicy.requireSingle(
                turn.turnId(), turn.pendingInteractions());
    }

    private static boolean sameTarget(
            ConfirmationCommand command, Interaction pending) {
        return command.threadId().equals(pending.threadId())
                && command.turnId().equals(pending.turnId())
                && command.interactionId().equals(pending.id())
                && command.interactionRequestId().equals(pending.requestId());
    }

    private static CommandReceipt acceptedReceipt(AcceptedAnswerReceipt receipt) {
        return new CommandReceipt(
                receipt.requestId(),
                receipt.turnId(),
                receipt.operation(),
                receipt.status(),
                receipt.cursor(),
                null,
                null,
                null,
                receipt.acceptedAt());
    }

    private MinimalDeliveryCoordinator.ExplicitInputBinding explicitInputBinding(
            String taskId) {
        RegisteredTask task = tasks.get(taskId);
        if (task == null
                || task.explicitInput == null
                || task.turnId == null
                || task.turnId.isBlank()) {
            return null;
        }
        return new MinimalDeliveryCoordinator.ExplicitInputBinding(
                task.explicitInput, task.turnId);
    }

    private ReviewDeliveryValidator.ResolvedToolExecution resolveToolExecution(
            String taskId, String toolCallId) {
        try {
            DurableTurn durableTurn = turn(taskId);
            ToolExecutionView toolCall = durableTurn.getToolCall(toolCallId);
            if (toolCall == null || toolCall.origin() == null) {
                return null;
            }
            RunView run = durableTurn.getRun(toolCall.origin().runId());
            if (run == null
                    || !durableTurn.turnId().equals(run.turnId())
                    || !run.runId().equals(toolCall.origin().runId())) {
                return null;
            }
            String appliedRunId = null;
            if (toolCall.appliedAt() != null && toolCall.appliedAt().runId() != null) {
                RunView appliedRun = durableTurn.getRun(toolCall.appliedAt().runId());
                if (appliedRun != null && durableTurn.turnId().equals(appliedRun.turnId())) {
                    appliedRunId = appliedRun.runId();
                }
            }
            return new ReviewDeliveryValidator.ResolvedToolExecution(
                    durableTurn.turnId(), run.runId(), appliedRunId);
        } catch (RuntimeException error) {
            return null;
        }
    }

    private RegisteredTask requireTask(String taskId) {
        RegisteredTask task = tasks.get(taskId);
        if (task == null) {
            throw new ConfirmationStateException("unknown formal task: " + taskId);
        }
        return task;
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("AgentScopeBridge is closed");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        RuntimeException failure = null;
        for (ConfirmationProjector projector : projectors.values()) {
            try {
                projector.close();
            } catch (RuntimeException error) {
                failure = merge(failure, error);
            }
        }
        try {
            runtime.close();
        } catch (RuntimeException error) {
            failure = merge(failure, error);
        }
        try {
            backend.close();
        } catch (RuntimeException error) {
            failure = merge(failure, error);
        }
        try {
            snapshots.close();
        } catch (RuntimeException error) {
            failure = merge(failure, error);
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static RuntimeException merge(RuntimeException first, RuntimeException next) {
        if (first == null) {
            return next;
        }
        first.addSuppressed(next);
        return first;
    }
}
