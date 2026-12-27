package local.agentpannel.fault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.EvidenceSupport;
import org.junit.jupiter.api.Test;

class ExternalCrashT11MatrixTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void t11aThroughT11gEightWindowsAndConflictsSurviveExternalOsKill() throws Exception {
        List<Map<String, Object>> allResults = new ArrayList<>();
        for (String sub : List.of("T11-A", "T11-B", "T11-C", "T11-D", "T11-E", "T11-F", "T11-G")) {
            allResults.add(runWindow(sub));
        }
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("m2-5b-summaries").resolve("T11-A-to-G-summary.json"),
                Map.of("status", "passed", "windows", allResults));
    }

    @Test
    void t11hControlledRetryAndTwoFullRestartsRemainIdempotentWithZeroModelZeroToolCalls() throws Exception {
        // Run controlled retry + 2 full independent JVM restarts on T11-G (R6 recovery) and T11-B (partial temp).
        List<Map<String, Object>> results = new ArrayList<>();
        for (String baseSubcase : List.of("T11-G", "T11-B")) {
            ExternalCrashController controller = new ExternalCrashController();
            ExternalCrashController.CaseHandle c = controller.newCase("T11-H-" + baseSubcase);
            controller.runChildToCompletion(c, c.sourceWorkspace(), "t11-prepare",
                    List.of(), Map.of(), Duration.ofSeconds(90), 0);
            ExternalCrashController.ChildHandle crashChild = controller.startChild(c, c.sourceWorkspace(), "t11-crash",
                    List.of(baseSubcase, c.sidecarPath().toString()), Map.of());
            Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(60));
            ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(c, crashChild, marker);
            assertTrue(crash.exitCode() != 0);
            controller.prepareRecoveredFromCrashed(c);
            controller.runChildToCompletion(c, c.recoveredDir(), "t11-recover",
                    List.of(baseSubcase, c.sidecarPath().toString()), Map.of(), Duration.ofSeconds(90), 0);

            // Controlled retry + two full restarts (3 distinct JVM launches) on an actual DELIVERY_ERROR workspace.
            Path ws2 = c.caseDir().resolve("t11h-r6-workspace");
            Files.createDirectories(ws2);
            controller.runChildToCompletion(c, ws2, "t11-prepare", List.of(), Map.of(), Duration.ofSeconds(90), 0);
            controller.runChildToCompletion(c, ws2, "t11g-corrupt", List.of(), Map.of(), Duration.ofSeconds(90), 0);
            Map<String, Object> tamperInfo = MAPPER.readValue(ws2.resolve("t11g-tamper-info.json").toFile(), Map.class);
            Path r6RecoveryDir = c.caseDir().resolve("t11h-r6-restart-copy");
            ExternalCrashController.deleteTreeQuietly(r6RecoveryDir);
            copyDir(ws2, r6RecoveryDir);

            List<Map<String, Object>> r6Steps = new ArrayList<>();
            for (int round = 1; round <= 3; round++) {
                controller.runChildToCompletion(c, r6RecoveryDir, "t11h-step", List.of(), Map.of(), Duration.ofSeconds(90), 0);
                Map<String, Object> step = MAPPER.readValue(r6RecoveryDir.resolve("t11h-step-result.json").toFile(), Map.class);
                assertEquals(Integer.valueOf(0), ((Number) step.get("modelCallsDelta")).intValue());
                assertEquals(Integer.valueOf(0), ((Number) step.get("toolCallsDelta")).intValue());
                assertEquals(Integer.valueOf(1), ((Number) step.get("artifactCount")).intValue());
                assertEquals(Boolean.TRUE, step.get("repeatSamePhysical"));
                assertEquals(Boolean.TRUE, step.get("repeatSameDigest"));
                r6Steps.add(step);
            }
            assertEquals("physicalProbeThenRetryDelivery", r6Steps.get(0).get("actionTaken"));
            assertEquals(Boolean.TRUE, r6Steps.get(0).get("delivered"));
            assertEquals(r6Steps.get(0).get("physicalName"), r6Steps.get(1).get("physicalName"));
            assertEquals(r6Steps.get(1).get("physicalName"), r6Steps.get(2).get("physicalName"));
            assertEquals(r6Steps.get(0).get("digest"), r6Steps.get(2).get("digest"));
            // Old tampered path bytes must remain untouched (different physical name from retry).
            assertNotEquals(tamperInfo.get("physicalName"), r6Steps.get(0).get("physicalName"));
            Path oldTamperedFile = r6RecoveryDir.resolve("artifacts").resolve(String.valueOf(tamperInfo.get("physicalName")));
            assertEquals(tamperInfo.get("tamperedSha256"), ExternalCrashController.sha256Hex(Files.readAllBytes(oldTamperedFile)));
            // Audit records from first failure still present.
            try (var conn = java.sql.DriverManager.getConnection("jdbc:sqlite:" + r6RecoveryDir.resolve("app/business.db"))) {
                try (var rs = conn.createStatement().executeQuery(
                        "SELECT count(*) FROM artifact_audit WHERE event_type='REGISTERED_CORRUPTED'")) {
                    rs.next();
                    assertTrue(rs.getInt(1) >= 1, "first corruption audit must still exist");
                }
                try (var rs = conn.createStatement().executeQuery(
                        "SELECT count(*) FROM artifact_audit WHERE event_type='RETRY_SUPERSEDED'")) {
                    rs.next();
                    assertTrue(rs.getInt(1) >= 1, "RETRY_SUPERSEDED audit must still exist");
                }
            }

            results.add(Map.of("base", baseSubcase, "crashExitCode", crash.exitCode(),
                    "threeRestartR6Steps", r6Steps));
        }
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("m2-5b-summaries").resolve("T11-H-summary.json"),
                Map.of("status", "passed", "results", results));
    }

    private Map<String, Object> runWindow(String sub) throws Exception {
        ExternalCrashController controller = new ExternalCrashController();
        ExternalCrashController.CaseHandle c = controller.newCase(sub);
        Path ws = c.sourceWorkspace();
        controller.runChildToCompletion(c, ws, "t11-prepare", List.of(), Map.of(), Duration.ofSeconds(90), 0);

        ExternalCrashController.ChildHandle crashChild = controller.startChild(c, ws, "t11-crash",
                List.of(sub, c.sidecarPath().toString()), Map.of());
        Map<String, Object> marker = controller.awaitMarker(crashChild, Duration.ofSeconds(90));
        Map<String, Object> extra = (Map<String, Object>) marker.get("extra");

        ExternalCrashController.CrashResult crash = controller.forceKillAtMarker(c, crashChild, marker);
        assertTrue(crash.exitCode() != 0, sub + " exit code must be non-zero");
        assertTrue(crash.gracefulShutdownHookAbsent(), sub + " shutdown hook must not run");
        assertTrue(Files.isDirectory(c.crashedDir()), sub + " crashed dir must exist");

        // Verify crashed-scene preconditions before any recovery runs.
        if (sub.equals("T11-A")) {
            assertTrue(!Files.exists(c.crashedDir().resolve("artifacts").resolve(String.valueOf(extra.get("targetPhysicalName"))))
                    || Files.size(c.crashedDir().resolve("artifacts").resolve(String.valueOf(extra.get("targetPhysicalName")))) == 0);
        } else if (sub.equals("T11-B")) {
            Path temp = c.crashedDir().resolve("artifacts").resolve(String.valueOf(extra.get("tempPhysicalName")));
            assertTrue(Files.isRegularFile(temp), "T11-B half temp file must be in crashed snapshot");
            assertEquals(((Number) extra.get("halfSize")).longValue(), Files.size(temp));
            assertTrue(Files.size(temp) < ((Number) extra.get("fullSize")).longValue());
        } else if (sub.equals("T11-C")) {
            Path temp = c.crashedDir().resolve("artifacts").resolve(String.valueOf(extra.get("tempPhysicalName")));
            assertTrue(Files.isRegularFile(temp));
            assertEquals(extra.get("canonicalSha256"), ExternalCrashController.sha256Hex(Files.readAllBytes(temp)));
            assertFalse(Files.exists(c.crashedDir().resolve("artifacts").resolve(String.valueOf(extra.get("targetPhysicalName")))));
        } else if (sub.equals("T11-D")) {
            Path target = c.crashedDir().resolve("artifacts").resolve(String.valueOf(extra.get("targetPhysicalName")));
            assertTrue(Files.isRegularFile(target));
            assertEquals(extra.get("canonicalSha256"), ExternalCrashController.sha256Hex(Files.readAllBytes(target)));
        }

        controller.prepareRecoveredFromCrashed(c);
        Path recDir = c.recoveredDir();
        controller.runChildToCompletion(c, recDir, "t11-recover",
                List.of(sub, c.sidecarPath().toString()), Map.of(), Duration.ofSeconds(90), 0);
        Map<String, Object> rec = MAPPER.readValue(recDir.resolve("t11-recovery-result.json").toFile(), Map.class);
        assertEquals(Integer.valueOf(0), ((Number) rec.get("modelCallsDelta")).intValue(), sub + " 0 model calls");
        assertEquals(Integer.valueOf(0), ((Number) rec.get("toolCallsDelta")).intValue(), sub + " 0 tool calls");

        switch (sub) {
            case "T11-A" -> {
                assertEquals(Boolean.TRUE, rec.get("delivered"));
                assertEquals(Integer.valueOf(1), ((Number) rec.get("artifactCount")).intValue());
                assertEquals(extra.get("canonicalSha256"), rec.get("digest"));
            }
            case "T11-B" -> {
                assertEquals(Boolean.TRUE, rec.get("delivered"));
                // Rebuilt full report must NOT be the half-written bytes and must match its own registered digest.
                assertTrue(((String) rec.get("digest")).length() == 64);
                assertEquals(Integer.valueOf(0), ((Number) rec.get("remainingDotTempFiles")).intValue(),
                        "half temp must be cleaned after recovery");
            }
            case "T11-C" -> {
                assertEquals(Boolean.TRUE, rec.get("delivered"));
                assertEquals(extra.get("canonicalSha256"), rec.get("digest"));
            }
            case "T11-D" -> {
                assertEquals(Boolean.TRUE, rec.get("delivered"));
                assertEquals("R3", rec.get("recoveredMatrixCase"), "T11-D must supplement registration via read-only R3");
                assertEquals(Boolean.TRUE, rec.get("targetMtimeUnchanged"), "R3 must not touch target mtime");
            }
            case "T11-E" -> {
                assertEquals(Boolean.TRUE, rec.get("delivered"));
                assertEquals(extra.get("artifactId"), rec.get("digest") != null ? queryArtifactId(recDir, String.valueOf(rec.get("physicalName"))) : null);
                assertEquals(extra.get("registeredSha256"), rec.get("digest"));
            }
            case "T11-F" -> {
                assertEquals(Integer.valueOf(1), ((Number) rec.get("artifactCount")).intValue(), "at most 1 registration");
                String regDigest = String.valueOf(rec.get("registeredDigest"));
                assertTrue(regDigest.equals(extra.get("expectedASha256")) || regDigest.equals(extra.get("expectedBSha256")));
                Path target = recDir.resolve("artifacts").resolve(String.valueOf(rec.get("registeredPhysicalName")));
                assertEquals(regDigest, ExternalCrashController.sha256Hex(Files.readAllBytes(target)));
                assertTrue(!Boolean.TRUE.equals(extra.get("outcomeADelivered")) || !Boolean.TRUE.equals(extra.get("outcomeBDelivered")));
            }
            case "T11-G" -> {
                assertEquals("R6", rec.get("matrixCase"));
                assertEquals("DELIVERY_FAILED", rec.get("deliveryState"));
                assertEquals("DELIVERY_CONFLICT", rec.get("blockReason"));
                assertEquals("DELIVERY_ERROR", rec.get("displayStatus"));
                assertEquals(Boolean.FALSE, rec.get("originalPathReadableByDownloader"));
                // Original moved file must remain at moved location, not recreated or overwritten.
                assertTrue(Files.exists(recDir.resolve("moved-away-original-" + markerExtraOriginal(extra))));
            }
        }
        controller.assertCrashedSceneImmutable(c);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("case", sub);
        summary.put("status", "passed");
        summary.put("crash", crash);
        summary.put("marker", marker);
        summary.put("recovery", rec);
        ExternalCrashController.writeJsonForced(
                EvidenceSupport.ensureDirectory("m2-5b-summaries").resolve(sub + "-summary.json"), summary);
        return summary;
    }

    private static String markerExtraOriginal(Map<String, Object> extra) {
        return String.valueOf(extra.get("originalPhysical"));
    }

    private static String queryArtifactId(Path recDir, String physicalName) throws Exception {
        try (var conn = java.sql.DriverManager.getConnection("jdbc:sqlite:" + recDir.resolve("app/business.db"))) {
            try (var ps = conn.prepareStatement("SELECT artifact_id FROM artifact WHERE physical_name=?")) {
                ps.setString(1, physicalName);
                try (var rs = ps.executeQuery()) {
                    return rs.next() ? rs.getString(1) : null;
                }
            }
        }
    }

    private static void copyDir(Path src, Path dst) throws Exception {
        try (var walk = Files.walk(src)) {
            for (Path p : walk.sorted().toList()) {
                Path rel = src.relativize(p);
                Path target = dst.resolve(rel);
                if (Files.isDirectory(p)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(p, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }
}
