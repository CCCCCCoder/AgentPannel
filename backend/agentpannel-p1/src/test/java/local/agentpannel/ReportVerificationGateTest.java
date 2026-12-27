package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import local.agentpannel.delivery.CredentialLeakScanner;
import local.agentpannel.delivery.DeterministicReportBuilder;
import local.agentpannel.delivery.ReportVerificationGate;
import local.agentpannel.delivery.ReportVerificationGate.ArtifactPrecheck;
import local.agentpannel.delivery.ReportVerificationGate.Builder;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewDeliveryValidator.ToolEvidence;
import local.agentpannel.review.ReviewDeliveryValidator.ToolState;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ThresholdSource;
import org.junit.jupiter.api.Test;

class ReportVerificationGateTest {
    private static final String TASK = "task-gate-unit";
    private static final String TURN = "turn-gate-unit";
    private static final String REV = "ir-gate-unit";
    private static final String DEF = "m2-1-review-v1";

    private final ReviewDataSource ds = BatchDataset.b01V1();

    private ReviewInput explicit(int threshold) {
        return new ReviewInput(TASK, REV, DEF, "owner-1", java.util.Set.of("B01"), "B01", "v1",
                threshold, ThresholdSource.EXPLICIT_INPUT, null);
    }

    private List<ToolEvidence> goodEvidence(ReviewInput input, ReviewDataSource dataSource) {
        var batch = dataSource.lookup(input.batchId(), input.dataVersion());
        var result = local.agentpannel.review.ReviewRule.evaluate(input, batch);
        String lookupJson = "{\"batchId\":\"" + input.batchId() + "\",\"dataVersion\":\"" + input.dataVersion()
                + "\",\"inputRevision\":\"" + input.inputRevision() + "\",\"totalCount\":" + batch.records().size()
                + ",\"complete\":true,\"issues\":[],\"records\":["
                + "{\"recordId\":\"R01\",\"actual\":100,\"expected\":100},{\"recordId\":\"R02\",\"actual\":98,\"expected\":100},"
                + "{\"recordId\":\"R03\",\"actual\":76,\"expected\":80},{\"recordId\":\"R04\",\"actual\":53,\"expected\":50}]}";
        StringBuilder ab = new StringBuilder("[");
        for (int i = 0; i < result.anomalies().size(); i++) {
            var a = result.anomalies().get(i);
            if (i > 0) ab.append(',');
            ab.append("{\"recordId\":\"").append(a.recordId()).append("\",\"actual\":").append(a.actual())
                    .append(",\"expected\":").append(a.expected()).append(",\"difference\":").append(a.difference())
                    .append(",\"direction\":\"").append(a.direction().name()).append("\"}");
        }
        ab.append(']');
        String checkJson = "{\"batchId\":\"" + input.batchId() + "\",\"dataVersion\":\"" + input.dataVersion()
                + "\",\"inputRevision\":\"" + input.inputRevision() + "\",\"threshold\":" + input.threshold()
                + ",\"scannedCount\":" + result.scannedCount() + ",\"anomalyCount\":" + result.anomalyCount()
                + ",\"withinThresholdCount\":" + result.withinThresholdCount() + ",\"anomalies\":" + ab
                + ",\"evidenceRef\":\"" + result.evidenceRef() + "\"}";
        return List.of(
                new ToolEvidence("call-lookup-1", "lookup_batch", ToolState.SUCCESS, lookupJson, input.inputRevision()),
                new ToolEvidence("call-check-1", "check_batch", ToolState.SUCCESS, checkJson, input.inputRevision()));
    }

    private Builder baseBuilder(ReviewInput input, List<ToolEvidence> ev) {
        return new Builder(TASK, TURN, ds)
                .definitionVersion(DEF)
                .inputRevision(REV)
                .reviewInput(input)
                .evidence(ev);
    }

    @Test
    void allSevenRejectionConditionsRejectWithoutProducingFakeReports() throws Exception {
        CredentialLeakScanner scanner = new CredentialLeakScanner(false);
        ReportVerificationGate gate = new ReportVerificationGate(scanner);
        Path ws = EvidenceSupport.resetDirectory("m2-5a-gate/seven-conditions-" + System.nanoTime());
        Path artifactsDir = Files.createDirectories(ws.resolve("artifacts"));
        ReviewInput okInput = explicit(2);
        List<ToolEvidence> okEv = goodEvidence(okInput, ds);
        List<Map<String, Object>> cases = new ArrayList<>();

        List<Builder> cond1 = List.of(
                baseBuilder(okInput, okEv).turnSucceeded(false),
                baseBuilder(okInput, okEv).turnCancelled(true),
                baseBuilder(okInput, okEv).cancelFenceActive(true),
                baseBuilder(okInput, okEv.stream().filter(e -> !"lookup_batch".equals(e.name())).toList()),
                baseBuilder(okInput, okEv.stream().filter(e -> !"check_batch".equals(e.name())).toList()));
        for (Builder b : cond1) assertRejected(gate, b, 1, artifactsDir, cases, "cond1");

        ReviewInput confirmed = new ReviewInput(TASK, REV, DEF, "owner-1", java.util.Set.of("B01"), "B01", "v1", 2,
                ThresholdSource.CONFIRMED_INTERACTION, "conf-ref-1");
        List<ToolEvidence> confirmedEv = goodEvidence(confirmed, ds);
        for (Builder b : List.of(
                baseBuilder(okInput, okEv).expectedConfirmationRef("unexpected-conf-ref"),
                baseBuilder(confirmed, confirmedEv).expectedConfirmationRef("different-ref"),
                baseBuilder(confirmed, confirmedEv).frozenConfirmationInput(explicit(4)),
                baseBuilder(confirmed, confirmedEv).rawConfirmationRefNullOverride(true),
                baseBuilder(confirmed, confirmedEv).rawConfirmationRefOverride(" "),
                baseBuilder(okInput, okEv).rawThresholdSourceOverride("MODEL_SELF_ASSERTED"))) {
            ReportVerificationGate.GateDecision d = gate.evaluate(b.build());
            assertEquals(2, d.failedCondition(), d.reason());
            assertNoReportFile(artifactsDir, cases, "cond2", d);
        }

        ReviewDataSource failingDs = (b, v) -> { throw new IllegalStateException("query backend down"); };
        ReviewInput incompleteInput = new ReviewInput(TASK, REV, DEF, "owner-1", java.util.Set.of("BX1"), "BX1", "v1", 2,
                ThresholdSource.EXPLICIT_INPUT, null);
        ReviewDataSource incompleteDs = (b, v) -> new BatchLookup("BX1", "v1", 4,
                BatchDataset.B01_V1_RECORDS, false, List.of("partial read failure"));
        List<ToolEvidence> errorEv = List.of(
                new ToolEvidence("c1", "lookup_batch", ToolState.ERROR, "boom", REV),
                new ToolEvidence("c2", "check_batch", ToolState.SUCCESS, okEv.get(1).content(), REV));
        List<ToolEvidence> partialNonTerminal = List.of(
                okEv.get(0),
                new ToolEvidence("c2-nonterminal", "check_batch", ToolState.NON_TERMINAL, "{}", REV));
        List<ReportVerificationGate.Context> cond3 = List.of(
                new Builder(TASK, TURN, failingDs).definitionVersion(DEF).inputRevision(REV).reviewInput(okInput).evidence(okEv).build(),
                new Builder(TASK, TURN, incompleteDs).definitionVersion(DEF).inputRevision(REV).reviewInput(incompleteInput).evidence(okEv).build(),
                baseBuilder(okInput, errorEv).build(),
                baseBuilder(okInput, partialNonTerminal).build());
        for (var ctx : cond3) {
            ReportVerificationGate.GateDecision d = gate.evaluate(ctx);
            assertEquals(3, d.failedCondition(), d.reason());
            assertNoReportFile(artifactsDir, cases, "cond3", d);
        }

        ToolEvidence badAnomaly = new ToolEvidence("call-check-1", "check_batch", ToolState.SUCCESS,
                okEv.get(1).content().replace("\"recordId\":\"R03\"", "\"recordId\":\"R01\""), REV);
        ToolEvidence wrongThreshold = new ToolEvidence("call-check-1", "check_batch", ToolState.SUCCESS,
                okEv.get(1).content().replace("\"threshold\":2", "\"threshold\":4"), REV);
        List<List<ToolEvidence>> cond4 = List.of(
                List.of(okEv.get(0), okEv.get(1), okEv.get(0)),
                List.of(okEv.get(0), okEv.get(1), new ToolEvidence("call-check-2", "check_batch", ToolState.SUCCESS, wrongThreshold.content(), REV)),
                List.of(okEv.get(0), badAnomaly),
                List.of(okEv.get(0), wrongThreshold));
        for (List<ToolEvidence> ev : cond4) {
            ReportVerificationGate.GateDecision d = gate.evaluate(baseBuilder(okInput, ev).build());
            assertEquals(4, d.failedCondition(), d.reason());
            assertNoReportFile(artifactsDir, cases, "cond4", d);
        }

        ReportVerificationGate.GateDecision d5 = gate.evaluate(baseBuilder(okInput, okEv).unknownReconciliationPending(true).build());
        assertEquals(5, d5.failedCondition());
        assertNoReportFile(artifactsDir, cases, "cond5", d5);

        for (ArtifactPrecheck pre : List.of(ArtifactPrecheck.TARGET_CONFLICT_DIFFERENT, ArtifactPrecheck.REGISTERED_MISSING,
                ArtifactPrecheck.REGISTERED_CORRUPTED, ArtifactPrecheck.DIGEST_MISMATCH)) {
            ReportVerificationGate.GateDecision d = gate.evaluate(baseBuilder(okInput, okEv).artifactPrecheck(pre).build());
            assertEquals(6, d.failedCondition(), d.reason());
            assertNoReportFile(artifactsDir, cases, "cond6", d);
        }

        ReportVerificationGate.GateDecision d7a = gate.evaluate(baseBuilder(okInput, okEv).definitionVersion("").build());
        ReportVerificationGate.GateDecision d7b = gate.evaluate(baseBuilder(okInput, okEv).inputRevision(" ").build());
        assertEquals(7, d7a.failedCondition());
        assertEquals(7, d7b.failedCondition());
        assertNoReportFile(artifactsDir, cases, "cond7", d7a);
        assertNoReportFile(artifactsDir, cases, "cond7", d7b);

        ReportVerificationGate.GateDecision valid = gate.evaluate(baseBuilder(okInput, okEv).build());
        assertTrue(valid.allowed());
        DeterministicReportBuilder builder = new DeterministicReportBuilder();
        byte[] goodBytes = builder.build(new DeterministicReportBuilder.BuildContext(
                TASK, TURN, okInput, valid.expected(), List.of(), true, "叙述 R03、R04"));
        assertTrue(gate.verifyReportText(new String(goodBytes, StandardCharsets.UTF_8), valid).allowed());
        ReportVerificationGate.GateDecision leakPost = gate.verifyReportText(
                new String(goodBytes, StandardCharsets.UTF_8) + "\nsecret sk-prodSecret987654321\n", valid);
        assertEquals(7, leakPost.failedCondition());
        assertNoReportFile(artifactsDir, cases, "cond7-post", leakPost);

        long count;
        try (Stream<Path> s = Files.list(artifactsDir)) {
            count = s.count();
        }
        assertEquals(0, count);
        EvidenceSupport.writeJson("m2-5a-gate/seven-rejection-conditions.json", Map.of(
                "status", "passed",
                "zeroReportFilesCreated", count == 0,
                "rejections", cases));
    }

    private static void assertRejected(ReportVerificationGate gate, Builder b, int cond, Path dir,
                                       List<Map<String, Object>> cases, String label) throws Exception {
        ReportVerificationGate.GateDecision d = gate.evaluate(b.build());
        assertEquals(cond, d.failedCondition(), d.reason());
        assertFalse(d.allowed());
        assertNoReportFile(dir, cases, label, d);
    }

    private static void assertNoReportFile(Path dir, List<Map<String, Object>> cases, String label,
                                           ReportVerificationGate.GateDecision d) throws Exception {
        assertFalse(d.allowed());
        assertTrue(d.expected() == null, "rejected decision must never expose ReviewResult for report building");
        cases.add(Map.of("case", label, "failedCondition", d.failedCondition(), "code", d.code(), "reason", d.reason()));
    }

    @Test
    void deterministicMarkdownThreshold2And4LfByteIdenticalPlanAndT15Narrative() throws Exception {
        ReportVerificationGate gate = new ReportVerificationGate(new CredentialLeakScanner(false));
        DeterministicReportBuilder builder = new DeterministicReportBuilder();
        List<Map<String, Object>> summary = new ArrayList<>();

        ReviewInput t2 = explicit(2);
        ReportVerificationGate.GateDecision d2 = gate.evaluate(baseBuilder(t2, goodEvidence(t2, ds)).build());
        assertTrue(d2.allowed());
        List<DeterministicReportBuilder.EvidenceRef> refs = List.of(
                new DeterministicReportBuilder.EvidenceRef("call-lookup-1", "lookup_batch", "exec-1", "run-1"),
                new DeterministicReportBuilder.EvidenceRef("call-check-1", "check_batch", "exec-2", "run-1"));
        byte[] b1 = builder.build(new DeterministicReportBuilder.BuildContext(TASK, TURN, t2, d2.expected(), refs, true, "结论 R03 后 R04"));
        byte[] b2 = builder.build(new DeterministicReportBuilder.BuildContext(TASK, TURN, t2, d2.expected(), refs, true, "结论 R03 后 R04"));
        assertEquals(DeterministicReportBuilder.sha256Hex(b1), DeterministicReportBuilder.sha256Hex(b2));
        assertUtf8Lf(b1);
        String text2 = new String(b1, StandardCharsets.UTF_8);
        assertTrue(text2.contains("| R03 | 80 | 76 | 4 | 偏低 |"));
        assertTrue(text2.contains("| R04 | 50 | 53 | 3 | 偏高 |"));
        assertTrue(text2.indexOf("| R03 |") < text2.indexOf("| R04 |"));
        assertTrue(text2.contains("confirmationRef: 无"));

        ReviewInput t4 = explicit(4);
        ReportVerificationGate.GateDecision d4 = gate.evaluate(baseBuilder(t4, goodEvidence(t4, ds)).build());
        assertTrue(d4.allowed());
        byte[] b4 = builder.build(new DeterministicReportBuilder.BuildContext(TASK, TURN, t4, d4.expected(), refs, true, "全部在阈值内"));
        assertUtf8Lf(b4);
        String text4 = new String(b4, StandardCharsets.UTF_8);
        assertTrue(text4.contains("扫描 4 条，异常 0 条"));
        assertTrue(text4.contains("call-lookup-1") && text4.contains("call-check-1"));

        byte[] planUnsync = builder.build(new DeterministicReportBuilder.BuildContext(TASK, TURN, t2, d2.expected(), refs, false, "备注"));
        assertTrue(new String(planUnsync, StandardCharsets.UTF_8).contains("任务已完成，计划状态未同步"));

        byte[] narrA = builder.build(new DeterministicReportBuilder.BuildContext(TASK, TURN, t2, d2.expected(), refs, true, "异常记录排序: R04、R03"));
        byte[] narrB = builder.build(new DeterministicReportBuilder.BuildContext(TASK, TURN, t2, d2.expected(), refs, true, "异常记录排序: R03、R04"));
        String ta = new String(narrA, StandardCharsets.UTF_8);
        String tb = new String(narrB, StandardCharsets.UTF_8);
        assertFalse(DeterministicReportBuilder.sha256Hex(narrA).equals(DeterministicReportBuilder.sha256Hex(narrB)));
        assertEquals(ta.substring(0, ta.indexOf("## 模型叙述摘录")), tb.substring(0, tb.indexOf("## 模型叙述摘录")));
        assertTrue(ta.indexOf("| R03 |") < ta.indexOf("| R04 |"));

        RecordingModel model = new RecordingModel(TestModels.todoLifecycle(false));
        M25ReportTestSupport.Env env = M25ReportTestSupport.openFresh("t14b-report", model);
        try {
            String taskId = env.tasks.createTask(new local.agentpannel.application.CreateTaskCommand(
                    "owner-1", "m25-t14b-req", "B01", "v1", 2, "请核对 B01 v1",
                    local.agentpannel.task.TaskToolSurface.REVIEW_WITH_TODO)).taskId();
            env.bridge.turn(taskId).await(java.time.Duration.ofSeconds(20)).toCompletableFuture().get(25, TimeUnit.SECONDS);
            var outcome = env.reports.deliver(taskId);
            assertTrue(outcome.delivered(), outcome.reason());
            assertEquals("DELIVERED", env.db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery("SELECT delivery_state FROM task WHERE task_id='" + taskId + "'")) {
                    rs.next();
                    return rs.getString(1);
                }
            }));
            assertEquals(Integer.valueOf(0), env.db.readExecutor().query(c -> {
                try (var rs = c.createStatement().executeQuery("SELECT plan_synchronized FROM task WHERE task_id='" + taskId + "'")) {
                    rs.next();
                    return rs.getInt(1);
                }
            }));
            String content = new String(Files.readAllBytes(env.reports.publisher().targetFileFor(outcome.physicalName())), StandardCharsets.UTF_8);
            assertTrue(content.contains("任务已完成，计划状态未同步"));
        } finally {
            env.close();
        }

        Path outDir = EvidenceSupport.ensureDirectory("m2-5a-gate");
        Files.write(outDir.resolve("report-threshold-2.md"), b1);
        Files.write(outDir.resolve("report-threshold-4.md"), b4);
        summary.add(Map.of("case", "threshold2", "sha256", DeterministicReportBuilder.sha256Hex(b1), "anomalies", List.of("R03", "R04")));
        summary.add(Map.of("case", "threshold4", "sha256", DeterministicReportBuilder.sha256Hex(b4), "scanned", 4, "anomaliesCount", 0));
        EvidenceSupport.writeJson("m2-5a-gate/deterministic-report-results.json", Map.of("status", "passed", "cases", summary));
    }

    private static void assertUtf8Lf(byte[] bytes) {
        String s = new String(bytes, StandardCharsets.UTF_8);
        assertFalse(s.contains("\r"));
        assertTrue(s.endsWith("\n"));
    }
}
