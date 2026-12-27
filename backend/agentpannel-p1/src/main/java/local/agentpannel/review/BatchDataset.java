package local.agentpannel.review;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class BatchDataset implements ReviewDataSource {
    public static final String B01_ID = "B01";
    public static final String B01_VERSION = "v1";
    public static final List<BatchRecord> B01_V1_RECORDS =
            List.of(
                    new BatchRecord("R01", 100, 100),
                    new BatchRecord("R02", 100, 98),
                    new BatchRecord("R03", 80, 76),
                    new BatchRecord("R04", 50, 53));

    private final Map<String, BatchLookup> batches;

    public BatchDataset(List<BatchLookup> batches) {
        Map<String, BatchLookup> values = new LinkedHashMap<>();
        for (BatchLookup batch : batches) {
            if (batch == null) {
                throw new ReviewException(
                        ReviewException.Code.CORRUPT_DATA, "批次集合不能包含空项");
            }
            String key = key(batch.batchId(), batch.dataVersion());
            if (values.putIfAbsent(key, batch) != null) {
                throw new ReviewException(
                        ReviewException.Code.CORRUPT_DATA,
                        "批次键重复: " + batch.batchId() + "/" + batch.dataVersion());
            }
        }
        this.batches = Map.copyOf(values);
    }

    public static BatchDataset b01V1() {
        return new BatchDataset(
                List.of(
                        new BatchLookup(
                                B01_ID,
                                B01_VERSION,
                                B01_V1_RECORDS.size(),
                                B01_V1_RECORDS,
                                true,
                                List.of())));
    }

    @Override
    public BatchLookup lookup(String batchId, String dataVersion) {
        BatchLookup value = batches.get(key(batchId, dataVersion));
        if (value == null) {
            throw new ReviewException(
                    ReviewException.Code.NOT_FOUND,
                    "批次不存在或版本不匹配: " + batchId + "/" + dataVersion);
        }
        return value;
    }

    public List<BatchRecord> records(String batchId, String dataVersion) {
        return lookup(batchId, dataVersion).records();
    }

    private static String key(String batchId, String dataVersion) {
        return String.valueOf(batchId) + "\u0000" + String.valueOf(dataVersion);
    }
}
