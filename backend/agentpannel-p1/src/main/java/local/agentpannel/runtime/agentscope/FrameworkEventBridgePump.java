package local.agentpannel.runtime.agentscope;

import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTypes.EventFilter;
import io.agentscope.durable.EventStreamOptions;
import io.agentscope.durable.SessionEventSubscription;
import io.agentscope.durable.SessionStreamEvent;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.persistence.TaskRecord;

/**
 * Bridges framework committed session events into DualCursorProjectionService on an isolated worker.
 * Framework callback threads never block on SQLite and never cancel underlying Durable turns.
 */
public final class FrameworkEventBridgePump implements AutoCloseable {
    private static final long PERIODIC_INTERVAL_MS = 1000L;

    private final DualCursorProjectionService projection;
    private final AgentScopeBridge bridge;
    private final TaskService tasks;
    private final TaskControlService control;
    private final local.agentpannel.application.TaskArtifactService artifacts;
    private final ExecutorService executor;
    private final ExecutorService scheduler;
    private final Map<String, SessionEventSubscription> subscriptions = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> queued = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> dirty = new ConcurrentHashMap<>();
    private final Set<String> knownTasks = ConcurrentHashMap.newKeySet();
    private volatile boolean running = true;
    private Thread schedulerThread;

    public FrameworkEventBridgePump(
            DualCursorProjectionService projection,
            AgentScopeBridge bridge,
            TaskService tasks,
            TaskControlService control,
            local.agentpannel.application.TaskArtifactService artifacts) {
        this.projection = projection;
        this.bridge = bridge;
        this.tasks = tasks;
        this.control = control;
        this.artifacts = artifacts;
        this.executor = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "framework-event-pump-worker");
            t.setDaemon(true);
            return t;
        });
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "framework-event-pump-timer");
            t.setDaemon(true);
            return t;
        });
        ((java.util.concurrent.ScheduledExecutorService) scheduler).scheduleWithFixedDelay(
                this::safeTick, 500, PERIODIC_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void track(String taskId) {
        knownTasks.add(taskId);
        attachSubscription(taskId);
        trigger(taskId);
    }

    public void trigger(String taskId) {
        if (!running) {
            return;
        }
        dirty.computeIfAbsent(taskId, k -> new AtomicBoolean(false)).set(true);
        AtomicBoolean queuedFlag = queued.computeIfAbsent(taskId, k -> new AtomicBoolean(false));
        if (queuedFlag.compareAndSet(false, true)) {
            try {
                executor.submit(() -> drain(taskId, queuedFlag));
            } catch (RuntimeException rejected) {
                queuedFlag.set(false);
            }
        }
    }

    public void syncBlocking(String taskId) {
        if (!running) {
            return;
        }
        trigger(taskId);
        try {
            TaskRecord task = tasks.getTask(taskId).orElse(null);
            if (task != null && task.turnId() != null) {
                control.syncAndGetDisplay(taskId);
                projection.syncFrameworkEvents(taskId);
                syncDeliveryIfSettled(taskId);
            }
        } catch (RuntimeException ignored) {
        }
    }

    private void drain(String taskId, AtomicBoolean queuedFlag) {
        try {
            AtomicBoolean flag = dirty.get(taskId);
            if (flag != null && flag.getAndSet(false)) {
                try {
                    TaskRecord task = tasks.getTask(taskId).orElse(null);
                    if (task != null && task.turnId() != null) {
                        control.syncAndGetDisplay(taskId);
                        projection.syncFrameworkEvents(taskId);
                        syncDeliveryIfSettled(taskId);
                    }
                } catch (RuntimeException ignored) {
                    // Projection will be retried on next trigger or periodic tick.
                }
            }
        } finally {
            queuedFlag.set(false);
            AtomicBoolean flag = dirty.get(taskId);
            if (running && flag != null && flag.get()) {
                trigger(taskId);
            }
        }
    }

    private void syncDeliveryIfSettled(String taskId) {
        try {
            var view = bridge.turn(taskId).status();
            if (view.status() == io.agentscope.durable.DurableTypes.TurnStatus.SUCCEEDED
                    && !view.cancellationRequested()) {
                artifacts.ensureDeliveredArtifactRegistered(taskId);
            }
        } catch (RuntimeException ignored) {
        }
    }

    private void attachSubscription(String taskId) {
        if (subscriptions.containsKey(taskId)) {
            return;
        }
        try {
            TaskRecord task = tasks.getTask(taskId).orElse(null);
            if (task == null || task.turnId() == null) {
                return;
            }
            DurableSession session = bridge.findDurableSession(
                    new io.agentscope.durable.DurableTypes.SessionKey(task.sessionNamespace(), task.sessionId()));
            if (session == null) {
                return;
            }
            EventFilter filter = new EventFilter("main", task.turnId(), null);
            SessionEventSubscription sub = session.subscribeEvents(
                    filter, EventStreamOptions.defaults(), (SessionStreamEvent ev) -> trigger(taskId));
            SessionEventSubscription prior = subscriptions.putIfAbsent(taskId, sub);
            if (prior != null) {
                sub.close();
            }
        } catch (RuntimeException ignored) {
        }
    }

    private void safeTick() {
        if (!running) {
            return;
        }
        try {
            for (TaskRecord task : tasks.listAllTasks()) {
                if (!knownTasks.add(task.taskId())) {
                    continue;
                }
                track(task.taskId());
            }
            for (String taskId : knownTasks) {
                TaskRecord task = tasks.getTask(taskId).orElse(null);
                if (task != null && task.turnId() != null) {
                    if (!subscriptions.containsKey(taskId)) {
                        attachSubscription(taskId);
                    }
                    trigger(taskId);
                }
            }
        } catch (RuntimeException ignored) {
        }
    }

    @Override
    public void close() {
        running = false;
        for (SessionEventSubscription sub : subscriptions.values()) {
            try {
                sub.close();
            } catch (RuntimeException ignored) {
            }
        }
        subscriptions.clear();
        scheduler.shutdownNow();
        executor.shutdownNow();
    }
}
