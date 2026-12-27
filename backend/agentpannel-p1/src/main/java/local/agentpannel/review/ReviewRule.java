package local.agentpannel.review;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

public final class ReviewRule {
    private ReviewRule() {}

    public static ReviewResult evaluate(ReviewInput input, BatchLookup batch) {
        return evaluate(input, batch, null);
    }

    public static ReviewResult evaluate(
            ReviewInput input, BatchLookup batch, Runnable evaluationStarted) {
        if (input == null) {
            throw corrupt("review input must be present");
        }
        validateBatch(input.scope(), batch);
        List<ReviewResult.Anomaly> anomalies = new ArrayList<>();
        boolean startObserved = false;
        for (BatchRecord record : batch.records()) {
            if (!startObserved) {
                startObserved = true;
                if (evaluationStarted != null) {
                    evaluationStarted.run();
                }
            }
            long signedDifference = (long) record.actual() - (long) record.expected();
            if (Math.abs(signedDifference) > input.threshold()) {
                anomalies.add(
                        new ReviewResult.Anomaly(
                                record.recordId(),
                                record.actual(),
                                record.expected(),
                                Math.abs(signedDifference),
                                signedDifference < 0
                                        ? ReviewResult.Direction.LOWER
                                        : ReviewResult.Direction.HIGHER));
            }
        }
        String evidenceRef = evidenceRef(input, batch);
        return new ReviewResult(
                input.batchId(),
                input.dataVersion(),
                input.threshold(),
                batch.records().size(),
                anomalies,
                anomalies.size(),
                batch.records().size() - anomalies.size(),
                evidenceRef);
    }

    public static void validateBatch(BatchScope scope, BatchLookup batch) {
        if (scope == null || batch == null) {
            throw corrupt("batch scope and batch must be present");
        }
        if (!batch.complete() || !batch.issues().isEmpty()) {
            throw new ReviewException(
                    ReviewException.Code.INCOMPLETE_DATA,
                    "批次数据不完整: " + String.join("; ", batch.issues()));
        }
        if (!scope.batchId().equals(batch.batchId())
                || !scope.dataVersion().equals(batch.dataVersion())) {
            throw corrupt("批次标识或版本与可信输入不一致");
        }
        if (batch.totalCount() != batch.records().size() || batch.records().isEmpty()) {
            throw corrupt("批次总数与可用记录数不一致");
        }
        Set<String> ids = new HashSet<>();
        for (BatchRecord record : batch.records()) {
            if (record == null || !ids.add(record.recordId())) {
                throw corrupt("批次包含空记录或重复记录");
            }
        }
        if (BatchDataset.B01_ID.equals(scope.batchId())
                && BatchDataset.B01_VERSION.equals(scope.dataVersion())
                && (batch.totalCount() != BatchDataset.B01_V1_RECORDS.size()
                        || !batch.records().equals(BatchDataset.B01_V1_RECORDS))) {
            throw corrupt("B01/v1 与业务完整性基准不一致");
        }
    }

    private static String evidenceRef(ReviewInput input, BatchLookup batch) {
        StringBuilder canonical = new StringBuilder();
        canonical
                .append(input.batchId())
                .append('|')
                .append(input.dataVersion())
                .append('|')
                .append(input.threshold())
                .append('|');
        for (BatchRecord record : batch.records()) {
            canonical
                    .append(record.recordId())
                    .append('=')
                    .append(record.actual())
                    .append('/')
                    .append(record.expected())
                    .append(';');
        }
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            return input.batchId() + "-rule-sha256:" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }

    private static ReviewException corrupt(String message) {
        return new ReviewException(ReviewException.Code.CORRUPT_DATA, message);
    }
}
