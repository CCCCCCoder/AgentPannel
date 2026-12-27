package local.agentpannel;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CommandDispatcher;
import local.agentpannel.application.StartupRecoveryCoordinator;
import local.agentpannel.application.TaskArtifactService;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.application.WriteCommandValidator;
import local.agentpannel.observation.ClientEventBroadcaster;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.BusinessSchemaMigrator;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.ConfirmationLifecycleObserver;
import local.agentpannel.runtime.agentscope.FrameworkEventBridgePump;
import local.agentpannel.runtime.agentscope.ModelRuntimeConfig;
import local.agentpannel.runtime.agentscope.OpenAiModelFactory;
import local.agentpannel.runtime.agentscope.TaskSurfaceModel;
import local.agentpannel.security.BootstrapSessionManager;
import local.agentpannel.security.FixedLocalPrincipalProvider;
import local.agentpannel.security.LocalOriginPolicy;
import local.agentpannel.security.PrincipalProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.server.context.WebServerInitializedEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.core.annotation.Order;

@Configuration
public class AgentPannelRuntimeConfiguration {
    @Bean(destroyMethod = "close")
    public AgentPannelRuntimeLifecycle agentPannelRuntimeLifecycle(
            @Value("${agentpannel.data-dir:${APP_DATA_DIR:./var/p1}}") String dataDir,
            @Value("${agentpannel.model-mode:${APP_MODEL_MODE:fixture}}") String modelMode,
            @Value("${agentpannel.security.allowed-host:127.0.0.1:18087}") String allowedHost,
            @Value("${agentpannel.security.dev-origin-allowed:false}") boolean devOriginAllowed,
            org.springframework.beans.factory.ObjectProvider<io.agentscope.core.model.Model> modelProvider) {
        return new AgentPannelRuntimeLifecycle(
                Path.of(dataDir).toAbsolutePath().normalize(), modelMode, allowedHost, devOriginAllowed,
                modelProvider.getIfAvailable());
    }

    @Bean
    public BusinessDatabase businessDatabase(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.database();
    }

    @Bean(destroyMethod = "")
    public WorkspaceLock workspaceLock(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.workspaceLock();
    }

    @Bean
    public AgentScopeBridge agentScopeBridge(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.bridge();
    }

    @Bean
    public TaskService taskService(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.tasks();
    }

    @Bean
    public TaskControlService taskControlService(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.control();
    }

    @Bean
    public DualCursorProjectionService dualCursorProjectionService(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.projection();
    }

    @Bean
    public PrincipalProvider principalProvider() {
        return new FixedLocalPrincipalProvider();
    }

    @Bean
    public BootstrapSessionManager bootstrapSessionManager() {
        return new BootstrapSessionManager();
    }

    @Bean
    public LocalOriginPolicy localOriginPolicy(
            BootstrapSessionManager sessions, AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.originPolicy(sessions);
    }

    @Bean
    public WriteCommandValidator writeCommandValidator(
            BusinessDatabase database,
            LocalOriginPolicy policy,
            PrincipalProvider principal,
            DualCursorProjectionService projection) {
        return new WriteCommandValidator(database, policy, principal, projection);
    }

    @Bean
    public TaskArtifactService taskArtifactService(
            BusinessDatabase database, TaskService tasks, AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.artifacts();
    }

    @Bean
    public local.agentpannel.delivery.ReportService reportService(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.reportService();
    }

    @Bean
    public FrameworkEventBridgePump frameworkEventBridgePump(AgentPannelRuntimeLifecycle lifecycle) {
        return lifecycle.pump();
    }

    public static final class AgentPannelRuntimeLifecycle {
        private final Path workspace;
        private final String modelMode;
        private final String configuredAllowedHost;
        private final boolean devOriginAllowed;
        private volatile WorkspaceLock workspaceLock;
        private volatile BusinessDatabase database;
        private volatile AgentScopeBridge bridge;
        private volatile TaskService tasks;
        private volatile TaskControlService control;
        private volatile DualCursorProjectionService projection;
        private volatile StartupRecoveryCoordinator.RecoverySummary recoverySummary;
        private volatile FrameworkEventBridgePump pump;
        private volatile TaskArtifactService artifactService;
        private volatile local.agentpannel.delivery.ReportService reportService;
        private volatile LocalOriginPolicy originPolicy;
        private volatile BootstrapSessionManager sessions;
        private volatile int boundPort;
        private volatile boolean closed;

        private final io.agentscope.core.model.Model modelOverride;

        AgentPannelRuntimeLifecycle(Path workspace, String modelMode, String allowedHost, boolean devOriginAllowed,
                io.agentscope.core.model.Model modelOverride) {
            this.workspace = workspace;
            this.modelOverride = modelOverride;
            this.modelMode = modelMode == null || modelMode.isBlank()
                    ? "fixture" : modelMode.trim().toLowerCase(java.util.Locale.ROOT);
            this.configuredAllowedHost = allowedHost;
            this.devOriginAllowed = devOriginAllowed;
            if (!"fixture".equals(this.modelMode) && !"live".equals(this.modelMode)) {
                throw new IllegalArgumentException("APP_MODEL_MODE must be fixture or live");
            }
            start();
        }

        private void start() {
            this.workspaceLock = WorkspaceLock.acquire(workspace);
            try {
                this.database = BusinessDatabase.open(workspace);
                this.database.migrate();
                BatchDataset dataSource = BatchDataset.b01V1();
                BusinessBatchValidator batchValidator = new BusinessBatchValidator() {
                    @Override
                    public String resolveDataVersion(String batchId, String requestedDataVersion) {
                        BatchLookup found = dataSource.lookup(batchId, requestedDataVersion);
                        return found.dataVersion();
                    }
                };
                AtomicReference<FrameworkEventBridgePump> pumpRef = new AtomicReference<>();
                ConfirmationLifecycleObserver lifecycleObserver = (point, taskId) -> {
                    if (point == ConfirmationLifecycleObserver.CommitPoint.AFTER_CONFIRM_COMMIT
                            && pumpRef.get() != null) {
                        pumpRef.get().trigger(taskId);
                    }
                };
                AgentScopeBridgeConfig bridgeConfig = new AgentScopeBridgeConfig(
                        workspace.resolve("durable"),
                        workspace.resolve("agent-workspace"),
                        workspace.resolve("app"),
                        Duration.ofSeconds(5),
                        100,
                        2,
                        false);
                io.agentscope.core.model.Model model = "live".equals(modelMode)
                        ? OpenAiModelFactory.create(ModelRuntimeConfig.fromEnvironment())
                        : (modelOverride != null ? modelOverride : new TaskSurfaceModel());
                this.bridge = AgentScopeBridge.openSqlite(database, bridgeConfig, model, dataSource, lifecycleObserver);
                this.bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
                this.control = new TaskControlService(database, bridge, new CommandDispatcher(8));
                this.tasks = new TaskService(database, bridge, dataSource, batchValidator);
                ClientEventBroadcaster broadcaster = new ClientEventBroadcaster();
                this.projection = new DualCursorProjectionService(
                        database, bridge, broadcaster, System.getenv("APP_MODEL_API_KEY"));
                this.tasks.attachProjectionAndControl(projection, control);
                this.reportService = new local.agentpannel.delivery.ReportService(
                        database, () -> this.bridge, dataSource, tasks,
                        new local.agentpannel.delivery.CredentialLeakScanner(System.getenv("APP_MODEL_API_KEY") != null)
                                .registerToken(System.getenv("APP_MODEL_API_KEY")),
                        "true".equalsIgnoreCase(System.getenv("AGENTPANNEL_DISABLE_HARDLINK")));
                this.artifactService = new TaskArtifactService(database, tasks, reportService);
                StartupRecoveryCoordinator recovery =
                        new StartupRecoveryCoordinator(database, () -> bridge, tasks, control);
                recovery.attachArtifactRecoveryHook(reportService::recoverPendingOnStartup);
                this.recoverySummary = recovery.recoverAll(
                        workspaceLock.isValid(), BusinessSchemaMigrator.CURRENT_VERSION);
                this.pump = new FrameworkEventBridgePump(projection, bridge, tasks, control, artifactService);
                pumpRef.set(pump);
                for (TaskRecord task : tasks.listAllTasks()) {
                    if (task.turnId() != null) {
                        pump.track(task.taskId());
                    }
                }
            } catch (RuntimeException error) {
                close();
                throw error;
            }
        }

        synchronized LocalOriginPolicy originPolicy(BootstrapSessionManager sessions) {
            this.sessions = sessions;
            if (originPolicy == null) {
                originPolicy = new LocalOriginPolicy(
                        configuredAllowedHost, Set.of("http://" + configuredAllowedHost),
                        devOriginAllowed, sessions);
            }
            return originPolicy;
        }

        @EventListener
        @Order(10)
        public void onWebServerInitialized(WebServerInitializedEvent event) {
            this.boundPort = event.getWebServer().getPort();
            updateOriginPolicyIfEphemeral();
        }

        public synchronized void updateOriginPolicyIfEphemeral() {
            if (originPolicy != null && configuredAllowedHost != null
                    && configuredAllowedHost.endsWith(":0") && boundPort > 0) {
                originPolicy.updateEphemeralLoopbackEndpoint(boundPort);
            }
        }

        public WorkspaceLock workspaceLock() { return workspaceLock; }
        public BusinessDatabase database() { return database; }
        public AgentScopeBridge bridge() { return bridge; }
        public TaskService tasks() { return tasks; }
        public TaskControlService control() { return control; }
        public DualCursorProjectionService projection() { return projection; }
        public TaskArtifactService artifacts() { return artifactService; }
        public local.agentpannel.delivery.ReportService reportService() { return reportService; }
        public FrameworkEventBridgePump pump() { return pump; }
        public StartupRecoveryCoordinator.RecoverySummary recoverySummary() { return recoverySummary; }
        public String modelMode() { return modelMode; }

        @jakarta.annotation.PreDestroy
        public synchronized void close() {
            if (closed) {
                return;
            }
            closed = true;
            if (pump != null) {
                try { pump.close(); } catch (RuntimeException ignored) {}
            }
            if (tasks != null) {
                try { tasks.close(); } catch (RuntimeException ignored) {}
            } else if (control != null) {
                try { control.close(); } catch (RuntimeException ignored) {}
            }
            if (bridge != null) {
                try { bridge.close(); } catch (RuntimeException ignored) {}
            }
            if (database != null) {
                try { database.close(); } catch (RuntimeException ignored) {}
            }
            if (workspaceLock != null) {
                try { workspaceLock.close(); } catch (RuntimeException ignored) {}
            }
        }
    }
}
