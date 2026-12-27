package local.agentpannel.persistence;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.review.ExecutionContext;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ToolEvidenceLedger;

/** Persists review_evidence keyed by UNIQUE(task_id, input_revision, tool_call_id). */
public final class SqliteToolEvidenceLedger implements ToolEvidenceLedger.EvidenceBackend {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final BusinessDatabase database;

    public SqliteToolEvidenceLedger(BusinessDatabase database) {
        this.database = java.util.Objects.requireNonNull(database);
    }

    public ToolEvidenceLedger createLedger() {
        return new ToolEvidenceLedger(this);
    }

    @Override
    public Map<String, Map<String, ReviewDeliveryValidator.ToolEvidence>> loadAll()
            throws java.io.IOException {
        return database.readExecutor()
                .query(
                        c -> {
                            Map<String, Map<String, ReviewDeliveryValidator.ToolEvidence>> all =
                                    new LinkedHashMap<>();
                            try (PreparedStatement ps =
                                            c.prepareStatement(
                                                    "SELECT task_id, evidence_json FROM review_evidence ORDER BY rowid");
                                    ResultSet rs = ps.executeQuery()) {
                                while (rs.next()) {
                                    ReviewDeliveryValidator.ToolEvidence evidence =
                                            MAPPER.readValue(
                                                    rs.getString("evidence_json"),
                                                    ReviewDeliveryValidator.ToolEvidence.class);
                                    all.computeIfAbsent(
                                                    rs.getString("task_id"),
                                                    k -> new LinkedHashMap<>())
                                            .put(evidence.toolCallId(), evidence);
                                }
                            } catch (Exception error) {
                                throw new IllegalStateException(error);
                            }
                            return all;
                        });
    }

    @Override
    public void persistTask(String taskId, List<ReviewDeliveryValidator.ToolEvidence> evidence)
            throws java.io.IOException {
        List<ReviewDeliveryValidator.ToolEvidence> copy = List.copyOf(evidence);
        List<String> preSerializedJson = new ArrayList<>();
        List<Map<String, Object>> summaries = new ArrayList<>();
        for (ReviewDeliveryValidator.ToolEvidence item : copy) {
            preSerializedJson.add(MAPPER.writeValueAsString(item));
            summaries.add(summarize(item));
        }
        database.writer()
                .submitInternal(
                        "review-evidence-save",
                        taskId + ":" + (copy.isEmpty() ? "empty" : copy.get(copy.size() - 1).toolCallId()),
                        c -> {
                            for (int idx = 0; idx < copy.size(); idx++) {
                                ReviewDeliveryValidator.ToolEvidence item = copy.get(idx);
                                String json = preSerializedJson.get(idx);
                                ExecutionContext ctx = item.executionContext();
                                String runId = ctx != null ? ctx.runId() : "unknown";
                                String platformExecutionId =
                                        platformExecutionId(runId, item.toolCallId());
                                try (PreparedStatement ps =
                                        c.prepareStatement(
                                                "INSERT INTO review_evidence(task_id, input_revision, tool_call_id, "
                                                        + "execution_id, batch_version, threshold, anomaly_ids, counts, "
                                                        + "evidence_ref, evidence_json, created_at) "
                                                        + "VALUES (?,?,?,?,?,?,?,?,?,?,?) "
                                                        + "ON CONFLICT(task_id, input_revision, tool_call_id) DO UPDATE SET "
                                                        + "execution_id=excluded.execution_id, "
                                                        + "evidence_json=excluded.evidence_json, "
                                                        + "batch_version=excluded.batch_version, "
                                                        + "threshold=excluded.threshold, "
                                                        + "anomaly_ids=excluded.anomaly_ids, "
                                                        + "counts=excluded.counts")) {
                                    ps.setString(1, item.executionContext() != null ? item.executionContext().taskId() : taskId);
                                    ps.setString(2, item.inputRevision());
                                    ps.setString(3, item.toolCallId());
                                    ps.setString(4, platformExecutionId);
                                Map<String, Object> summary = summaries.get(idx);
                                ps.setString(5, (String) summary.get("batchVersion"));
                                Object threshold = summary.get("threshold");
                                ps.setInt(6, threshold instanceof Number n ? n.intValue() : 0);
                                ps.setString(7, MAPPER.writeValueAsString(summary.get("anomalyIds")));
                                ps.setString(8, MAPPER.writeValueAsString(summary.get("counts")));
                                ps.setString(9, item.toolCallId());
                                ps.setString(10, json);
                                ps.setLong(11, System.currentTimeMillis());
                                    ps.executeUpdate();
                                }
                            }
                            return null;
                        });
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> summarize(ReviewDeliveryValidator.ToolEvidence item) {
        Map<String, Object> parsed = parseContent(item.content());
        return summarizeValues(item.name(), item.toolCallId(), item.inputRevision(), parsed);
    }

    public static Map<String, Object> parseContent(String content) {
        if (content == null || content.isBlank()) {
            return Map.of();
        }
        try {
            Object value = MAPPER.readValue(content, Object.class);
            if (value instanceof Map<?, ?> map) {
                return (Map<String, Object>) map;
            }
        } catch (Exception ignored) {
            // Non-JSON tool output has no structured summary.
        }
        return Map.of();
    }

    public static Map<String, Object> summarizeValues(
            String toolName, String toolCallId, String inputRevision, Map<String, Object> content) {
        boolean isCheck = "check_batch".equals(toolName) || content.containsKey("threshold");
        String dataVersion = asString(content.get("dataVersion"));
        String batchId = asString(content.get("batchId"));
        List<String> anomalyIds = new ArrayList<>();
        List<Map<String, Object>> anomalies = new ArrayList<>();
        Object rawAnomalies = content.get("anomalies");
        if (rawAnomalies instanceof List<?> list) {
            for (Object entry : list) {
                if (entry instanceof Map<?, ?> map) {
                    Map<String, Object> copy = new LinkedHashMap<>();
                    for (Map.Entry<?, ?> e : map.entrySet()) {
                        if (e.getKey() != null) {
                            copy.put(String.valueOf(e.getKey()), e.getValue());
                        }
                    }
                    anomalies.add(copy);
                    Object recordId = copy.get("recordId");
                    if (recordId != null) {
                        anomalyIds.add(String.valueOf(recordId));
                    }
                }
            }
        }
        Map<String, Object> counts = new LinkedHashMap<>();
        if (isCheck) {
            Integer scanned = asInteger(content.get("scannedCount"));
            Integer anomalyCount = asInteger(content.get("anomalyCount"));
            Integer within = asInteger(content.get("withinThresholdCount"));
            if (scanned != null) counts.put("scannedCount", scanned);
            if (anomalyCount != null) counts.put("anomalyCount", anomalyCount);
            if (within != null) counts.put("withinThresholdCount", within);
        } else if (content.get("totalCount") != null) {
            counts.put("totalCount", content.get("totalCount"));
            if (content.get("complete") != null) counts.put("complete", content.get("complete"));
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("toolCallId", toolCallId);
        result.put("name", toolName != null ? toolName : (isCheck ? "check_batch" : "lookup_batch"));
        result.put("inputRevision", inputRevision);
        result.put("batchId", batchId);
        result.put("batchVersion", dataVersion);
        if (isCheck) {
            result.put("threshold", asInteger(content.get("threshold")));
            result.put("scannedCount", asInteger(content.get("scannedCount")));
            result.put("anomalyCount", asInteger(content.get("anomalyCount")));
            result.put("anomalyIds", anomalyIds);
            result.put("anomalies", anomalies);
        }
        result.put("counts", counts);
        result.put("evidenceRef", content.get("evidenceRef") instanceof String s ? s : toolCallId);
        return result;
    }

    public static String platformExecutionId(String runId, String toolCallId) {
        return "native:" + runId + ":" + toolCallId;
    }

    private static String asString(Object value) {
        return value instanceof String s ? s : "";
    }

    private static Integer asInteger(Object value) {
        return value instanceof Number n ? n.intValue() : null;
    }
}
