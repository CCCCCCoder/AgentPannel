package local.agentpannel.review;

import java.util.List;

public record BatchLookup(
        String batchId,
        String dataVersion,
        long totalCount,
        List<BatchRecord> records,
        boolean complete,
        List<String> issues) {
    public BatchLookup {
        if (records == null || records.isEmpty()) {
            throw new ReviewException(
                    ReviewException.Code.CORRUPT_DATA, "批次必须包含非空记录列表");
        }
        for (BatchRecord record : records) {
            if (record == null) {
                throw new ReviewException(
                        ReviewException.Code.CORRUPT_DATA, "批次记录列表不能包含空项");
            }
        }
        records = List.copyOf(records);
        issues = issues == null ? List.of() : List.copyOf(issues);
    }
}
