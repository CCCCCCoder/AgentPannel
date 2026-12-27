package local.agentpannel.review;

import java.util.List;

public record ReviewResult(
        String batchId,
        String dataVersion,
        int threshold,
        int scannedCount,
        List<Anomaly> anomalies,
        int anomalyCount,
        int withinThresholdCount,
        String evidenceRef) {
    public ReviewResult {
        anomalies = List.copyOf(anomalies);
    }

    public enum Direction {
        LOWER,
        HIGHER
    }

    public record Anomaly(
            String recordId,
            int actual,
            int expected,
            long difference,
            Direction direction) {}
}
