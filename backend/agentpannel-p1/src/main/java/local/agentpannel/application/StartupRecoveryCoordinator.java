package local.agentpannel.application;

import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.domain.BlockReason;
import local.agentpannel.domain.DeliveryState;
import local.agentpannel.domain.ExecutionState;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.CommandRecord;
import local.agentpannel.persistence.SqliteConfirmationSnapshotStore;
import local.agentpannel.persistence.SqliteTaskCancelStore;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.TaskCancelStatus;
import local.agentpannel.task.TaskCancelStore;

/**
 * Fixed-order startup recovery coordinator (docs/03 6.7 & M2.3 task 2.4). Never mutates framework
 * tables directly and never creates replacement Sessions or Turns.
 */
public final class StartupRecoveryCoordinator {
    public record ReconciliationFact(String taskId, String requestId, String kind, String classification, String detail) {}
    public record RecoverySummary(
            boolean workspaceLockHeld,
            int businessSchemaVersion,
            int definitionMissingCount,
            List<ReconciliationFact> facts,
            TaskService.RecoveryReport createRecoveryReport,
            int projectedConfirmations,
            int cursorRestoredSubscriptions,
            int deliveryCheckedTasks,
            boolean runtimeStarted) {}

    private final BusinessDatabase database;
    private final TaskService taskService;
    private final TaskControlService controlService;
    private final java.util.function.Supplier<local.agentpannel.runtime.agentscope.AgentScopeBridge> bridgeOpener;

    public StartupRecoveryCoordinator(
            BusinessDatabase database,
            java.util.function.Supplier<local.agentpannel.runtime.agentscope.AgentScopeBridge> bridgeOpener,
            TaskService taskService,
            TaskControlService controlService) {
        this.database = database;
        this.bridgeOpener = bridgeOpener;
        this.taskService = taskService;
        this.controlService = controlService;
    }

    /**
     * Runs recovery steps 3..8. Steps 1 (WorkspaceLock) and 2 (BusinessDatabase open + migrate) are
     * verified before execution; TaskService instance must belong to this database/workspace.
     */
    public RecoverySummary recoverAll(boolean workspaceLockHeld, int businessSchemaVersion) {
        if (!workspaceLockHeld || businessSchemaVersion < 1) {
            throw new IllegalStateException("WorkspaceLock and migrated business.db must be established before StartupRecoveryCoordinator");
        }
        var bridge = bridgeOpener.get();

        // Step 3: verify persisted definitionVersion against runtime registry.
        List<TaskRecord> allTasks = database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT task_id FROM task ORDER BY created_at");
                    var rs = ps.executeQuery()) {
                List<TaskRecord> list = new ArrayList<>();
                TaskCommandRepository repo = new TaskCommandRepository();
                while (rs.next()) {
                    list.add(repo.findTask(c, rs.getString(1)).orElseThrow());
                }
                return list;
            }
        });
        int defMissing = 0;
        for (TaskRecord task : allTasks) {
            if (!bridge.isDefinitionVersionAvailable(task.definitionVersion())) {
                database.writer().submitInternal("recovery-def-missing", task.taskId(), c -> {
                    new TaskCommandRepository().markDefinitionMissing(c, task.taskId());
                    return null;
                });
                defMissing++;
            } else if (task.turnId() != null) {
                taskService.registerExistingTaskForRuntime(task);
            }
        }

        // Step 4: inspect RECONCILING / SUBMITTING commands, pending interactions and orphan CANCEL_REQUESTED.
        ConfirmationSnapshotStore snapshotStore = new SqliteConfirmationSnapshotStore(database);
        TaskCancelStore cancelStore = new SqliteTaskCancelStore(database);
        List<CommandRecord> pendingCmds = database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement(
                    "SELECT owner_id, request_id FROM command WHERE state IN ('RECONCILING','DISPATCHING','RECEIVED') OR kind='ANSWER_INTERACTION'")) {
                List<String[]> keys = new ArrayList<>();
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) keys.add(new String[] {rs.getString(1), rs.getString(2)});
                }
                TaskCommandRepository repo = new TaskCommandRepository();
                List<CommandRecord> result = new ArrayList<>();
                for (String[] k : keys) {
                    repo.findCommand(c, k[0], k[1]).ifPresent(result::add);
                }
                return result;
            }
        });

        List<ReconciliationFact> facts = new ArrayList<>();
        int projectedConfirmations = 0;
        for (CommandRecord cmd : pendingCmds) {
            TaskRecord task = taskService.getTask(cmd.taskId()).orElse(null);
            if (task == null || !bridge.isDefinitionVersionAvailable(task.definitionVersion())) continue;
            InteractionConfirmationSnapshot snap = snapshotStore.find(task.taskId()).orElse(null);

            // If framework already committed confirmation six elements -> project CONFIRMED atomically (X05-B / X05-C).
            if (snap != null && snap.state() != InteractionConfirmationState.CONFIRMED
                    && snap.state() != InteractionConfirmationState.CLOSED
                    && snap.state() != InteractionConfirmationState.CONFLICT
                    && cmd.kind().equals("ANSWER_INTERACTION")) {
                try {
                    bridge.ensureConfirmationProjector(task.taskId());
                    bridge.reconcileNow(task.taskId());
                    var updated = snapshotStore.find(task.taskId()).orElse(null);
                    if (updated != null && updated.state() == InteractionConfirmationState.CONFIRMED) {
                        projectedConfirmations++;
                        facts.add(new ReconciliationFact(task.taskId(), cmd.requestId(), cmd.kind(), "COMMITTED", "projected CONFIRMED from six-element verification"));
                        continue;
                    }
                } catch (RuntimeException e) {
                    // fall through to observation
                }
            }

            String classification = "UNKNOWN";
            String detail = "";
            if (task.turnId() != null && bridge.isDefinitionVersionAvailable(task.definitionVersion())) {
                try {
                    DurableTurn turn = bridge.turn(task.taskId());
                    if ("ANSWER_INTERACTION".equals(cmd.kind()) && snap != null) {
                        // Check whether respond requestId is present in framework receipts / events (accepted evidence).
                        boolean respondSeen = false;
                        var events = turn.listEvents(null, 500).events();
                        for (var ev : events) {
                            if (ev.data() != null && ev.data().toString().contains(cmd.requestId())) {
                                respondSeen = true;
                                break;
                            }
                        }
                        var receipt = bridge.sessionBackend().admission(
                                new io.agentscope.durable.DurableTypes.ThreadKey(turn.sessionKey(), "main"), cmd.requestId());
                        if (receipt.isPresent()) {
                            classification = "COMMITTED";
                            detail = "control admission found in framework backend";
                        } else if (respondSeen) {
                            classification = "COMMITTED";
                            detail = "respond requestId observed in public committed events";
                            if (snap.state() == InteractionConfirmationState.RECONCILING || snap.state() == InteractionConfirmationState.SUBMITTING) {
                                try {
                                    bridge.confirmationStateMachine().accepted(task.taskId(),
                                            new local.agentpannel.task.AcceptedAnswerReceipt(cmd.requestId(), task.turnId(), "respond", "accepted", null, null));
                                } catch (RuntimeException ignored) {
                                }
                            }
                        } else {
                            // If interaction is no longer pending and no answer evidence -> check resolved interaction
                            boolean stillPending = turn.pendingInteractions().stream().anyMatch(i -> i.id().equals(snap.command().interactionId()));
                            if (!stillPending && turn.status().status() != TurnStatus.CANCELLED) {
                                classification = "COMMITTED";
                                detail = "interaction resolved on framework turn";
                            } else {
                                classification = "NOT_SUBMITTED";
                                detail = "requestId not found in public events; slot remains RECONCILING (no blind resend)";
                            }
                        }
                    } else {
                        var receipt = bridge.sessionBackend().admission(
                                new io.agentscope.durable.DurableTypes.ThreadKey(turn.sessionKey(), "main"), cmd.requestId());
                        if (receipt.isPresent()) {
                            classification = "COMMITTED";
                            detail = "turn admission receipt confirmed";
                        } else {
                            classification = "UNKNOWN";
                            detail = "no admission receipt for command requestId";
                        }
                    }
                } catch (RuntimeException e) {
                    classification = "UNKNOWN";
                    detail = e.getClass().getSimpleName();
                }
            }
            facts.add(new ReconciliationFact(task.taskId(), cmd.requestId(), cmd.kind(), classification, detail));
        }

        // Orphan CANCEL_REQUESTED: delegate to bridge's restoreCancelBarriers semantics + reconcile.
        for (var record : cancelStore.list()) {
            if (record.status() == TaskCancelStatus.CANCEL_REQUESTED && taskService.getTask(record.taskId()).isPresent()) {
                var task = taskService.getTask(record.taskId()).orElseThrow();
                if (bridge.isDefinitionVersionAvailable(task.definitionVersion()) && task.turnId() != null) {
                    try { controlService.cancelTask(task.ownerId(), task.taskId(), record.requestId(), task.revision()); } catch (RuntimeException ignored) {}
                }
            }
        }

        bridge.start();

        // Step 5-6: Project confirmations, evidence, 3D state, cancel fences and frameworkCursor in single writer txs.
        int projected = 0;
        int subscriptions = 0;
        for (TaskRecord task : taskService.listAllTasks()) {
            if (!bridge.isDefinitionVersionAvailable(task.definitionVersion()) || task.turnId() == null) continue;
            try {
                bridge.ensureConfirmationProjector(task.taskId());
                bridge.reconcileNow(task.taskId());
                subscriptions++;
            } catch (RuntimeException ignored) {
            }
            if (taskService.controlService().getDisplayInfo(task.taskId()).blockReason() == BlockReason.UNKNOWN
                    || taskService.controlService().getDisplayInfo(task.taskId()).blockReason() == BlockReason.NATIVE_TOOL_RECONCILIATION) {
                // Never auto-convert UNKNOWN to success/failure; record observation.
            }
            try {
                controlService.syncAndGetDisplay(task.taskId());
                projected++;
            } catch (RuntimeException ignored) {
            }
        }

        // Step 7: T05 unfinished create association recovery.
        TaskService.RecoveryReport createReport = taskService.recoverUnfinishedCreations();

        // Step 8: Scan reliable terminal / pending delivery tasks and run delivery verification.
        int deliveryChecked = 0;
        if (artifactRecoveryHook != null) {
            Map<String, ?> reportOutcomes = artifactRecoveryHook.get();
            deliveryChecked += reportOutcomes.size();
        } else {
        for (TaskRecord task : taskService.listAllTasks()) {
            if (!bridge.isDefinitionVersionAvailable(task.definitionVersion()) || task.turnId() == null) continue;
            if (taskService.controlService().getDisplayInfo(task.taskId()).blockReason() == BlockReason.UNKNOWN
                    || taskService.controlService().getDisplayInfo(task.taskId()).blockReason() == BlockReason.NATIVE_TOOL_RECONCILIATION) {
                continue; // UNKNOWN must never auto-deliver.
            }
            try {
                var view = bridge.turn(task.taskId()).status();
                if (view.status() == TurnStatus.SUCCEEDED && !"DELIVERED".equals(taskService.getTask(task.taskId()).orElseThrow().deliveryState())) {
                    taskService.syncDeliveryState(task.taskId());
                    deliveryChecked++;
                }
            } catch (RuntimeException ignored) {
            }
        }
        }

        return new RecoverySummary(true, businessSchemaVersion, defMissing, List.copyOf(facts), createReport, projectedConfirmations, subscriptions, deliveryChecked, true);
    }

    private java.util.function.Supplier<Map<String, ?>> artifactRecoveryHook;

    public void attachArtifactRecoveryHook(java.util.function.Supplier<Map<String, ?>> hook) {
        this.artifactRecoveryHook = hook;
    }
}
