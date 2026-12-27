package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CreateTaskResult;
import local.agentpannel.application.TaskService;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewException;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import org.junit.jupiter.api.Test;

class T05RecoveryIntegrationTest {
    private static final BusinessBatchValidator VALIDATOR = new BusinessBatchValidator() {
        @Override
        public String resolveDataVersion(String batchId, String requestedDataVersion) {
            if (!BatchDataset.B01_ID.equals(batchId)) {
                throw new ReviewException(ReviewException.Code.NOT_FOUND, "batch not found");
            }
            return BatchDataset.B01_VERSION;
        }
    };

    @Test
    void t05FrameworkAcceptedBeforeT2CrashRecoversOriginalTurnAndReconcilesUnknown() throws Exception {
        Path ws1 = EvidenceSupport.ensureDirectory("t05/ws-crash-" + System.nanoTime());
        Path ws2 = EvidenceSupport.ensureDirectory("t05/ws-no-admission-" + System.nanoTime());

        // Child JVM 1: real Durable session.submit accepted, then Runtime.halt(97) before T2.
        ChildRun crash1 = runChild(ws1, "before-t2");
        assertEquals(97, crash1.exitCode, "expected Runtime.halt(97) exit code: " + crash1.output);
        assertTrue(crash1.output.contains("FRAMEWORK_ADMITTED_TURN="), crash1.output);
        String admittedTurnId = extract(crash1.output, "FRAMEWORK_ADMITTED_TURN=", " TASK_ID=");

        // Reopen full WorkspaceLock + BusinessDatabase + AgentScopeBridge + TaskService in this JVM.
        String recoveredTurnId;
        int durableTurnCountBeforeAndAfter;
        try (WorkspaceLock lock = WorkspaceLock.acquire(ws1);
             BusinessDatabase db = BusinessDatabase.open(ws1)) {
            db.migrate();
            AgentScopeBridgeConfig config = new AgentScopeBridgeConfig(
                    ws1.resolve("durable"), ws1.resolve("agent-workspace"), ws1.resolve("app"),
                    Duration.ofSeconds(5), 100, 2, true);
            try (AgentScopeBridge bridge = AgentScopeBridge.openSqlite(
                    db, config, RecordingModel.fixture(), BatchDataset.b01V1());
                 TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR)) {
                var before = tasks.getCommand("owner-crash", "t05-crash-request-01").orElseThrow();
                assertEquals(null, before.turnId(), "precondition: T2 was not written before crash");
                assertEquals("DISPATCHING", before.commandState());

                TaskService.RecoveryReport report = tasks.recoverUnfinishedCreations();
                assertEquals(1, report.recoveredCount(), "expected automatic recovery: " + report);
                assertEquals(0, report.reconcilingCount());
                var after = tasks.getCommand("owner-crash", "t05-crash-request-01").orElseThrow();
                recoveredTurnId = after.turnId();
                assertEquals(admittedTurnId, recoveredTurnId);
                assertEquals(before.taskId(), after.taskId());
                assertEquals("ACCEPTED", after.commandState());

                // Independent query of Durable session.listTurns proves total Turn count == 1.
                DurableSession session = bridge.session(before.taskId());
                durableTurnCountBeforeAndAfter = session.listTurns(null, 100).items().size();
                assertEquals(1, durableTurnCountBeforeAndAfter, "T05 recovery must never create a second Turn");

                // Complete delivery on the original turn.
                DurableTurn turn = bridge.turn(after.taskId());
                if (turn.status().status() != TurnStatus.SUCCEEDED) {
                    turn.await(Duration.ofSeconds(30)).toCompletableFuture().get(35, TimeUnit.SECONDS);
                }
                assertEquals(TurnStatus.SUCCEEDED, turn.status().status());
                assertTrue(tasks.syncDeliveryState(after.taskId()), "delivery verification must pass on recovered turn");
                assertEquals("DELIVERED", tasks.getTask(after.taskId()).orElseThrow().deliveryState());
            }
        }

        // Case 2: T1 persisted, process crashed BEFORE Durable submit. Recovery must NOT blindly resubmit.
        ChildRun crash2 = runChild(ws2, "no-admission");
        assertEquals(96, crash2.exitCode, crash2.output);
        int reconcilingTurnCount;
        try (WorkspaceLock lock = WorkspaceLock.acquire(ws2);
             BusinessDatabase db = BusinessDatabase.open(ws2)) {
            db.migrate();
            AgentScopeBridgeConfig config = new AgentScopeBridgeConfig(
                    ws2.resolve("durable"), ws2.resolve("agent-workspace"), ws2.resolve("app"),
                    Duration.ofSeconds(5), 100, 2, true);
            try (AgentScopeBridge bridge = AgentScopeBridge.openSqlite(
                    db, config, RecordingModel.fixture(), BatchDataset.b01V1());
                 TaskService tasks = new TaskService(db, bridge, BatchDataset.b01V1(), VALIDATOR)) {
                TaskService.RecoveryReport report = tasks.recoverUnfinishedCreations();
                assertEquals(0, report.recoveredCount());
                assertEquals(1, report.reconcilingCount());
                var state = tasks.getCommand("owner-crash", "t05-crash-request-01").orElseThrow();
                assertEquals("RECONCILING", state.commandState());
                assertEquals(null, state.turnId(), "unconfirmed admission must not fabricate or blind-resubmit a Turn");
                // Re-run recovery again -> idempotently stays RECONCILING with 0 Turns.
                TaskService.RecoveryReport report2 = tasks.recoverUnfinishedCreations();
                assertEquals(1, report2.reconcilingCount());
                reconcilingTurnCount = tasks.frameworkTurnCount(state.taskId());
                assertEquals(0, reconcilingTurnCount);
            }
        }

        EvidenceSupport.writeJson("t05/t05-result.json", Map.of(
                "crashChildExitCode", crash1.exitCode,
                "frameworkAdmittedTurnIdBeforeCrash", admittedTurnId,
                "recoveredTurnId", recoveredTurnId,
                "durableListTurnsCount", durableTurnCountBeforeAndAfter,
                "originalTurnDeliveredAfterRestart", true,
                "noAdmissionCrashExitCode", crash2.exitCode,
                "unconfirmedAdmissionCommandState", "RECONCILING",
                "unconfirmedAdmissionBlindResubmitTurnCount", reconcilingTurnCount,
                "status", "passed"));
    }

    private record ChildRun(int exitCode, String output) {}

    private static ChildRun runChild(Path workspace, String mode) throws Exception {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java.exe").toString();
        String classpath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                javaBin, "-Dfile.encoding=UTF-8", "-cp", classpath,
                T05ChildCrashMain.class.getName(), workspace.toString(), mode);
        pb.redirectErrorStream(true);
        Process process = pb.start();
        StringBuilder output = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                output.append(line).append("\n");
            }
        }
        boolean done = process.waitFor(60, TimeUnit.SECONDS);
        assertTrue(done, "crash child timed out: " + output);
        return new ChildRun(process.exitValue(), output.toString());
    }

    private static String extract(String text, String prefix, String suffix) {
        int start = text.indexOf(prefix);
        if (start < 0) throw new AssertionError("prefix not found: " + text);
        start += prefix.length();
        int end = text.indexOf(suffix, start);
        if (end < 0) throw new AssertionError("suffix not found: " + text);
        return text.substring(start, end).trim();
    }
}
