package local.agentpannel.fault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

class ExternalCrashT05AndDb08Test {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void t05ExternalOsKillAfterFrameworkAdmissionBeforeT2RecoversOriginalTurn() throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle c = controller.newCase("T05");
        Path childWs = c.sourceWorkspace();
        ExternalCrashController.ChildHandle crashChild = controller.startChild(
                c, childWs, "t05-crash", List.of(), Map.of());
        Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(60));
        assertEquals("T05_AFTER_FRAMEWORK_ADMIT_BEFORE_T2", marker.get("checkpoint"));
        String admittedTurnId = String.valueOf(marker.get("turnId"));
        assertNotNull(admittedTurnId);
        assertFalse(admittedTurnId.isBlank());

        ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(c, crashChild, marker);
        assertTrue(crash.exitCode() != 0, "external OS force kill must exit non-zero");
        assertTrue(crash.gracefulShutdownHookAbsent(), "shutdown hook must NOT run on force kill");
        assertTrue(crash.processTreeExited());
        assertTrue(Files.isRegularFile(c.crashedDir().resolve("app/business.db")));
        assertTrue(Files.isDirectory(c.crashedDir().resolve("durable")), "durable/ directory must be snapshotted");

        // Crashed scene precondition: query a temporary copy so crashed-before-recovery stays byte-immutable.
        Path probeDir = c.caseDir().resolve("precondition-read-probe");
        Files.createDirectories(probeDir);
        Path readProbeCopy = probeDir.resolve("business.db");
        Files.copy(c.crashedDir().resolve("app/business.db"), readProbeCopy);
        for (String suffix : List.of("-wal", "-shm")) {
            Path side = c.crashedDir().resolve("app/business.db" + suffix);
            if (Files.exists(side)) {
                Files.copy(side, probeDir.resolve("business.db" + suffix));
            }
        }
        try (var conn = java.sql.DriverManager.getConnection(
                "jdbc:sqlite:" + readProbeCopy)) {
            try (var rs = conn.createStatement().executeQuery("SELECT turn_id FROM task WHERE task_id='" + marker.get("taskId") + "'")) {
                assertTrue(rs.next());
                assertEquals(null, rs.getString(1), "T2 turn_id must be null in crashed-before-recovery snapshot");
            }
        }
        ExternalCrashController.deleteTreeQuietly(probeDir);

        controller.prepareRecoveredFromCrashed(c);
        controller.runChildToCompletion(c, c.recoveredDir(), "t05-recover",
                List.of(admittedTurnId), Map.of(), Duration.ofSeconds(90), 0);

        Map<String, Object> rec = MAPPER.readValue(c.recoveredDir().resolve("t05-recovery-result.json").toFile(), Map.class);
        assertEquals(admittedTurnId, rec.get("recoveredTurnId"), "recovered turnId must equal pre-crash admitted turnId");
        assertEquals(Integer.valueOf(1), ((Number) rec.get("durableTurnCount")).intValue(), "session.listTurns count must be exactly 1");
        assertEquals("SUCCEEDED", rec.get("turnStatus"));
        assertEquals("DELIVERED", rec.get("deliveryState"));
        assertEquals(Boolean.TRUE, rec.get("delivered"));
        controller.assertCrashedSceneImmutable(c);

        Path reportFile = c.recoveredDir().resolve("artifacts").resolve(String.valueOf(rec.get("artifactPhysicalName")));
        assertTrue(Files.isRegularFile(reportFile));
        assertEquals(rec.get("artifactSha256"), ExternalCrashController.sha256Hex(Files.readAllBytes(reportFile)));

        ExternalCrashController.writeJsonForced(runDirSummary("T05-summary.json"), Map.of(
                "status", "passed",
                "case", "T05",
                "crashResult", MAPPER.convertValue(crash, Map.class),
                "marker", marker,
                "recoveryResult", rec,
                "crashedSceneImmutableVerified", true));
    }

    @Test
    void db08ExternalOsKillWithRealWalAndShmSidecarsRollsBackUncommittedTransaction() throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle c = controller.newCase("DB08");
        Path childWs = c.sourceWorkspace();
        ExternalCrashController.ChildHandle crashChild = controller.startChild(
                c, childWs, "db08-crash", List.of(), Map.of());
        Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(60));
        assertEquals("DB08_UNCOMMITTED_TX_B_OPEN", marker.get("checkpoint"));
        Map<String, Object> extra = (Map<String, Object>) marker.get("extra");
        long markerWalSize = ((Number) extra.get("walSize")).longValue();
        assertTrue(Boolean.TRUE.equals(extra.get("walExists")), "WAL must exist before external kill");
        assertTrue(markerWalSize > 0, "WAL must be non-empty from uncommitted transaction B: " + markerWalSize);
        assertTrue(Boolean.TRUE.equals(extra.get("shmExists")), "SHM must exist before external kill");

        ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(c, crashChild, marker);
        assertTrue(crash.exitCode() != 0);
        assertTrue(crash.gracefulShutdownHookAbsent());

        Path crashedWal = c.crashedDir().resolve("app/business.db-wal");
        assertTrue(Files.isRegularFile(c.crashedDir().resolve("app/business.db")));
        assertTrue(Files.isRegularFile(crashedWal), "crashed-before-recovery must preserve business.db-wal sidecar");
        assertTrue(Files.size(crashedWal) > 0, "preserved WAL must be non-empty");
        assertTrue(Files.isDirectory(c.crashedDir().resolve("durable")), "durable/ side directory preserved");

        controller.prepareRecoveredFromCrashed(c);
        // Verify in recovered-after-restart/ and then second full restart (no -wal after clean close) in same dir.
        controller.runChildToCompletion(c, c.recoveredDir(), "db08-verify",
                List.of(c.crashedDir().toString()), Map.of(), Duration.ofSeconds(60), 0);
        Map<String, Object> verify1 = MAPPER.readValue(c.recoveredDir().resolve("db08-verify-result.json").toFile(), Map.class);
        assertEquals(Integer.valueOf(1), ((Number) verify1.get("committedA")).intValue(), "committed transaction A must be readable");
        assertEquals(Integer.valueOf(1), ((Number) verify1.get("committedA2")).intValue());
        assertEquals(Integer.valueOf(0), ((Number) verify1.get("uncommittedProbeRows")).intValue(), "uncommitted tx B row leaked!");
        assertEquals(Integer.valueOf(0), ((Number) verify1.get("bigUncommittedRows")).intValue(), "uncommitted tx B bulk rows leaked!");
        assertEquals("ok", verify1.get("integrityCheck"));

        // Restart a second time to prove clean WAL replay remains consistent.
        controller.runChildToCompletion(c, c.recoveredDir(), "db08-verify",
                List.of(c.crashedDir().toString()), Map.of(), Duration.ofSeconds(60), 0);
        controller.assertCrashedSceneImmutable(c);

        ExternalCrashController.writeJsonForced(runDirSummary("DB08-summary.json"), Map.of(
                "status", "passed",
                "case", "DB08",
                "preKillWalSize", markerWalSize,
                "preservedCrashedWalSize", Files.size(crashedWal),
                "crashResult", MAPPER.convertValue(crash, Map.class),
                "verification", verify1,
                "crashedSceneImmutableVerified", true));
    }

    private static Path runDirSummary(String name) {
        return EvidenceSupport.ensureDirectory("m2-5b-summaries").resolve(name);
    }
}
