package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import local.agentpannel.delivery.ArtifactFilePublisher;
import local.agentpannel.delivery.DeterministicReportBuilder;
import local.agentpannel.delivery.ReportService;
import local.agentpannel.persistence.TaskRecord;
import org.junit.jupiter.api.Test;

class ReportPublisherAndG06Test {
    @Test
    void ntfsHardlinkPublishSameDigestReuseAndDifferentDigestProtection() throws Exception {
        assertTrue(System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT).contains("win"), "NTFS test must run on Windows");
        M25ReportTestSupport.Env env = M25ReportTestSupport.openFresh("g06-basic", RecordingModel.fixture());
        try {
            ArtifactFilePublisher pub = env.reports.publisher();
            String target = pub.targetPhysicalName("g06-task-basic", "report", "ir-g06-1");
            byte[] payload = "正式报告内容\n第二行 UTF-8\n".getBytes(StandardCharsets.UTF_8);
            String temp = pub.newTempPhysicalName(target);
            pub.writeNewFileAndVerify(temp, payload);
            ArtifactFilePublisher.LinkOutcome first = pub.createHardLink(target, temp);
            assertEquals(ArtifactFilePublisher.LinkStatus.LINKED, first.status());
            Path targetPath = pub.targetFileFor(target);
            Path tempPath = pub.tempFileFor(temp);
            assertTrue(Files.isSameFile(targetPath, tempPath), "NTFS hardlink must share same file inode");
            assertTrue(pub.deleteOwnTemp(temp));
            assertTrue(Files.exists(targetPath), "deleting temp link must keep published target");

            byte[] beforeSame = Files.readAllBytes(targetPath);
            String tempSame = pub.newTempPhysicalName(target);
            pub.writeNewFileAndVerify(tempSame, payload);
            ArtifactFilePublisher.LinkOutcome sameLink = pub.createHardLink(target, tempSame);
            assertEquals(ArtifactFilePublisher.LinkStatus.REUSED_SAME_DIGEST, sameLink.status());
            pub.deleteOwnTemp(tempSame);

            byte[] different = "完全不同的内容必须被拒绝覆盖\n".getBytes(StandardCharsets.UTF_8);
            String tempDiff = pub.newTempPhysicalName(target);
            pub.writeNewFileAndVerify(tempDiff, different);
            ArtifactFilePublisher.LinkOutcome diffLink = pub.createHardLink(target, tempDiff);
            assertEquals(ArtifactFilePublisher.LinkStatus.CONFLICT_DIFFERENT, diffLink.status());
            assertTrue(java.util.Arrays.equals(beforeSame, Files.readAllBytes(targetPath)));
            pub.deleteOwnTemp(tempDiff);

            String taskId = M25ReportTestSupport.createExplicitTask(env, "g06-explicit-create", 2);
            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            TaskRecord task = env.tasks.getTask(taskId).orElseThrow();
            String targetName = pub.targetPhysicalName(taskId, "report", task.inputRevision());
            Path seededTarget = pub.targetFileFor(targetName);
            byte[] foreignBytes = "FOREIGN PRE-EXISTING BYTES".getBytes(StandardCharsets.UTF_8);
            Files.write(seededTarget, foreignBytes, StandardOpenOption.CREATE_NEW);
            String beforeSha = DeterministicReportBuilder.sha256Hex(Files.readAllBytes(seededTarget));
            ReportService.ReportOutcome r1 = env.reports.deliver(taskId);
            assertFalse(r1.delivered());
            assertTrue(r1.conflict(), r1.reason());
            assertEquals(beforeSha, DeterministicReportBuilder.sha256Hex(Files.readAllBytes(seededTarget)));
            assertTrue(java.util.Arrays.equals(foreignBytes, Files.readAllBytes(seededTarget)));
            TaskRecord afterConflict = env.tasks.getTask(taskId).orElseThrow();
            assertEquals("RECONCILING", afterConflict.deliveryState());
            assertEquals("DELIVERY_CONFLICT", afterConflict.blockReason());
            Integer audits = env.db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery(
                        "SELECT count(*) FROM artifact_audit WHERE task_id='" + taskId + "' AND event_type='CONFLICT_EXISTING_DIFFERENT'")) {
                    rs.next();
                    return rs.getInt(1);
                }
            });
            assertTrue(audits >= 1);
            List<String> actions = env.tasks.controlService().getDisplayInfo(taskId).allowedActions();
            assertTrue(actions.contains("retryDelivery"));

            EvidenceSupport.writeJson("m2-5a-g06/ntfs-hardlink-basic.json", Map.of(
                    "status", "passed",
                    "firstLink", first.status().name(),
                    "sameDigestReuse", sameLink.status().name(),
                    "diffConflict", diffLink.status().name(),
                    "serviceConflictCode", r1.code(),
                    "targetDigestUnchanged", true,
                    "auditRows", audits,
                    "allowedActions", actions));
        } finally {
            env.close();
        }
    }

    @Test
    void twoConcurrentDifferentCandidatesHardlinkAtMostOneRegisteredAndOtherConflict() throws Exception {
        M25ReportTestSupport.Env env = M25ReportTestSupport.openFresh("g06-concurrent-ntfs", RecordingModel.fixture());
        try {
            String taskId = M25ReportTestSupport.createExplicitTask(env, "g06-conc-create", 2);
            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            TaskRecord task = env.tasks.getTask(taskId).orElseThrow();
            String inputRev = task.inputRevision();
            assertEquals(null, env.reports.findArtifact(taskId, "report", inputRev));

            ReportService svcA = new ReportService(env.db, () -> env.bridge, local.agentpannel.review.BatchDataset.b01V1(),
                    env.tasks, local.agentpannel.delivery.CredentialLeakScanner.createDefault(), false);
            ReportService svcB = new ReportService(env.db, () -> env.bridge, local.agentpannel.review.BatchDataset.b01V1(),
                    env.tasks, local.agentpannel.delivery.CredentialLeakScanner.createDefault(), false);
            byte[] contentA = "并发候选 A 内容\n".getBytes(StandardCharsets.UTF_8);
            byte[] contentB = "并发候选 B 冲突内容\n".getBytes(StandardCharsets.UTF_8);
            CyclicBarrier barrier = new CyclicBarrier(2);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            List<ReportService.ReportOutcome> results = new ArrayList<>();
            try {
                Future<ReportService.ReportOutcome> f1 = pool.submit(() -> {
                    barrier.await(10, TimeUnit.SECONDS);
                    return svcA.publishCandidateBytes(taskId, inputRev, contentA, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
                });
                Future<ReportService.ReportOutcome> f2 = pool.submit(() -> {
                    barrier.await(10, TimeUnit.SECONDS);
                    return svcB.publishCandidateBytes(taskId, inputRev, contentB, ArtifactFilePublisher.PublishMode.NTFS_HARDLINK.name());
                });
                results.add(f1.get(20, TimeUnit.SECONDS));
                results.add(f2.get(20, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }

            Integer artifactCount = env.db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery("SELECT count(*) FROM artifact WHERE task_id='" + taskId + "'")) {
                    rs.next();
                    return rs.getInt(1);
                }
            });
            assertEquals(Integer.valueOf(1), artifactCount, "at most 1 registered artifact");
            var registered = env.reports.findArtifact(taskId, "report", inputRev);
            Path target = env.reports.publisher().targetFileFor(registered.physicalName());
            byte[] targetBytes = Files.readAllBytes(target);
            assertEquals(registered.digest(), DeterministicReportBuilder.sha256Hex(targetBytes));
            boolean winnerIsA = DeterministicReportBuilder.sha256Hex(contentA).equals(registered.digest());
            boolean loserReportedConflict = results.stream().anyMatch(r -> r.conflict() || r.rejected() || !r.delivered());
            assertTrue(loserReportedConflict, "loser must report conflict or non-delivered outcome: " + results);

            var repeat1 = svcA.deliver(taskId);
            var repeat2 = svcA.deliver(taskId);
            assertTrue(repeat1.delivered() && repeat2.delivered(), "repeat1=" + repeat1 + " repeat2=" + repeat2);
            assertEquals(registered.physicalName(), repeat2.physicalName());
            assertEquals(registered.digest(), DeterministicReportBuilder.sha256Hex(Files.readAllBytes(target)));

            Integer conflictIntents = env.db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery(
                        "SELECT count(*) FROM delivery_intent WHERE task_id='" + taskId + "' AND state='CONFLICT'")) {
                    rs.next();
                    return rs.getInt(1);
                }
            });
            EvidenceSupport.writeJson("m2-5a-g06/concurrent-hardlink-two-candidates.json", Map.of(
                    "status", "passed",
                    "winnerIsA", winnerIsA,
                    "artifactCount", artifactCount,
                    "conflictIntentRows", conflictIntents,
                    "loserOutcomeCodes", results.stream().map(ReportService.ReportOutcome::code).toList(),
                    "targetDigest", registered.digest()));
        } finally {
            env.close();
        }
    }

    @Test
    void fallbackUniqueNameTwoConcurrentCandidatesOnlyOneLogicalRegistrationAndLoserCleaned() throws Exception {
        M25ReportTestSupport.Env env = M25ReportTestSupport.openFresh("g06-fallback", RecordingModel.fixture());
        try {
            String taskId = M25ReportTestSupport.createExplicitTask(env, "g06-fb-create", 4);
            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            String inputRev = env.tasks.getTask(taskId).orElseThrow().inputRevision();

            ArtifactFilePublisher disabledPub = new ArtifactFilePublisher(env.workspace, true);
            ReportService svcA = new ReportService(env.db, () -> env.bridge, local.agentpannel.review.BatchDataset.b01V1(),
                    env.tasks, local.agentpannel.delivery.CredentialLeakScanner.createDefault(), true, disabledPub);
            ReportService svcB = new ReportService(env.db, () -> env.bridge, local.agentpannel.review.BatchDataset.b01V1(),
                    env.tasks, local.agentpannel.delivery.CredentialLeakScanner.createDefault(), true, disabledPub);
            byte[] a = "退路候选甲：扫描 4 条，异常 0 条\n".getBytes(StandardCharsets.UTF_8);
            byte[] b = "退路候选乙：不同候选内容\n".getBytes(StandardCharsets.UTF_8);
            CyclicBarrier barrier = new CyclicBarrier(2);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            ReportService.ReportOutcome ra;
            ReportService.ReportOutcome rb;
            try {
                Future<ReportService.ReportOutcome> fa = pool.submit(() -> {
                    barrier.await(10, TimeUnit.SECONDS);
                    return svcA.publishCandidateBytes(taskId, inputRev, a, ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name());
                });
                Future<ReportService.ReportOutcome> fb = pool.submit(() -> {
                    barrier.await(10, TimeUnit.SECONDS);
                    return svcB.publishCandidateBytes(taskId, inputRev, b, ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name());
                });
                ra = fa.get(20, TimeUnit.SECONDS);
                rb = fb.get(20, TimeUnit.SECONDS);
            } finally {
                pool.shutdownNow();
            }

            List<ReportService.ArtifactRow> rows = env.db.readExecutor().query(c -> {
                List<ReportService.ArtifactRow> list = new ArrayList<>();
                try (var rs = c.createStatement().executeQuery("SELECT * FROM artifact WHERE task_id='" + taskId + "'")) {
                    while (rs.next()) {
                        list.add(new ReportService.ArtifactRow(rs.getString("artifact_id"), rs.getString("task_id"),
                                rs.getString("kind"), rs.getString("input_revision"), rs.getString("physical_name"),
                                rs.getString("digest"), rs.getLong("size"), rs.getString("state")));
                    }
                }
                return list;
            });
            assertEquals(1, rows.size(), "fallback unique name must yield exactly one logical registration");
            String winnerName = rows.get(0).physicalName();
            assertTrue(winnerName.startsWith("report-") && winnerName.endsWith(".md"));
            assertTrue(Files.exists(disabledPub.targetFileFor(winnerName)));

            List<String> reportFiles;
            try (Stream<Path> s = Files.list(disabledPub.artifactsDir())) {
                reportFiles = s.map(p -> p.getFileName().toString()).filter(n -> n.startsWith("report-")).sorted().toList();
            }
            assertEquals(List.of(winnerName), reportFiles, "loser candidate physical file must be deleted");

            String task2 = M25ReportTestSupport.createExplicitTask(env, "g06-fb-create-2", 4);
            env.bridge.turn(task2).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            String rev2 = env.tasks.getTask(task2).orElseThrow().inputRevision();
            ReportService.ReportOutcome normalFb = svcA.publishCandidateBytes(task2, rev2,
                    "独立任务退路报告\n".getBytes(StandardCharsets.UTF_8), ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name());
            assertTrue(normalFb.delivered(), normalFb.reason());
            assertEquals(ArtifactFilePublisher.PublishMode.FALLBACK_UNIQUE_NAME.name(), normalFb.publishMode());

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("status", "passed");
            evidence.put("winnerPhysicalName", winnerName);
            evidence.put("registeredCount", rows.size());
            evidence.put("remainingReportFiles", reportFiles);
            evidence.put("raCode", ra.code());
            evidence.put("rbCode", rb.code());
            evidence.put("normalFallbackDelivered", normalFb.delivered());
            EvidenceSupport.writeJson("m2-5a-g06/fallback-unique-name-concurrency.json", evidence);
        } finally {
            env.close();
        }
    }
    @Test
    void schemaV4IncrementalMigrationFromV1V2V3ConstraintsAndRepeatedMigrateIdempotency() throws Exception {
        Path ws = EvidenceSupport.resetDirectory("m2-5a-g06/schema-v4-" + System.nanoTime());
        List<Integer> versions = new ArrayList<>();
        try (local.agentpannel.persistence.BusinessDatabase db = local.agentpannel.persistence.BusinessDatabase.open(ws)) {
            var migrator = new local.agentpannel.persistence.BusinessSchemaMigrator();
            try (var c = db.openWriteConnection(); var st = c.createStatement()) {
                st.executeUpdate("CREATE TABLE schema_version (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)");
                for (String sql : invokeSql("v1Statements")) st.executeUpdate(sql);
                st.executeUpdate("INSERT INTO schema_version(version, applied_at) VALUES (1, 1)");
            }
            versions.add(migrator.currentVersion(db.openWriteConnection()));
            applySqlList(ws, 2, "v2Statements");
            versions.add(migrator.currentVersion(db.openWriteConnection()));
            applySqlList(ws, 3, "v3Statements");
            versions.add(migrator.currentVersion(db.openWriteConnection()));
            assertFalse(db.tableNames().contains("delivery_intent"));
            db.migrate();
            versions.add(db.schemaVersion());
            assertEquals(List.of(1, 2, 3, 4), versions);
            assertEquals(4, local.agentpannel.persistence.BusinessSchemaMigrator.CURRENT_VERSION);
            assertTrue(db.tableNames().containsAll(List.of("delivery_intent", "artifact_audit")));

            int countBefore;
            try (var c = db.openWriteConnection(); var rs = c.createStatement().executeQuery("SELECT count(*) FROM schema_version")) {
                rs.next();
                countBefore = rs.getInt(1);
            }
            for (int i = 0; i < 5; i++) {
                db.migrate();
                assertEquals(4, db.schemaVersion());
            }
            try (var c = db.openWriteConnection(); var rs = c.createStatement().executeQuery("SELECT count(*) FROM schema_version")) {
                rs.next();
                assertEquals(countBefore, rs.getInt(1));
            }

            // UNIQUE(task_id, kind, input_revision, attempt) and CHECK constraints enforced.
            try (var c = db.openWriteConnection(); var st = c.createStatement()) {
                st.executeUpdate("INSERT INTO delivery_intent(intent_id, task_id, kind, input_revision, attempt, target_physical_name, temp_physical_name, publish_mode, state, created_at, updated_at) VALUES ('i1','t1','report','r1',1,'a.md','.a.t1.tmp','NTFS_HARDLINK','INTENDED',1,1)");
                assertThrows(org.sqlite.SQLiteException.class, () -> st.executeUpdate("INSERT INTO delivery_intent(intent_id, task_id, kind, input_revision, attempt, target_physical_name, temp_physical_name, publish_mode, state, created_at, updated_at) VALUES ('i2','t1','report','r1',1,'b.md','.b.t2.tmp','NTFS_HARDLINK','INTENDED',1,1)"));
                assertThrows(Exception.class, () -> st.executeUpdate("INSERT INTO delivery_intent(intent_id, task_id, kind, input_revision, attempt, target_physical_name, temp_physical_name, publish_mode, state, created_at, updated_at) VALUES ('i3','t1','report','r1',2,'b.md','.b.t3.tmp','BAD_MODE','INTENDED',1,1)"));
                assertThrows(Exception.class, () -> st.executeUpdate("INSERT INTO delivery_intent(intent_id, task_id, kind, input_revision, attempt, target_physical_name, temp_physical_name, publish_mode, state, created_at, updated_at) VALUES ('i4','t1','report','r1',2,'b.md','.b.t4.tmp','NTFS_HARDLINK','BAD_STATE',1,1)"));
            }
            EvidenceSupport.writeJson("m2-5a-g06/schema-v4-migration.json", Map.of(
                    "status", "passed", "versionSequence", versions, "idempotentRepeats", 5));
        }
    }

    private static void applySqlList(Path ws, int version, String method) throws Exception {
        List<String> sqls = invokeSql(method);
        try (var c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + ws.resolve("app/business.db").toAbsolutePath());
             var st = c.createStatement()) {
            for (String s : sqls) st.executeUpdate(s);
            st.executeUpdate("INSERT INTO schema_version(version, applied_at) VALUES (" + version + ", 1)");
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> invokeSql(String name) throws Exception {
        var m = local.agentpannel.persistence.BusinessSchemaMigrator.class.getDeclaredMethod(name);
        m.setAccessible(true);
        return (List<String>) m.invoke(null);
    }
}
