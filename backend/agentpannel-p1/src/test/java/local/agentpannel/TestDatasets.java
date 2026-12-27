package local.agentpannel;

import java.util.ArrayList;
import java.util.List;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.review.BatchRecord;

public final class TestDatasets {
    private TestDatasets() {}

    public static BatchLookup partial(
            String batchId, String dataVersion, List<BatchRecord> records, String issue) {
        List<String> issues = new ArrayList<>();
        issues.add(issue);
        return new BatchLookup(batchId, dataVersion, 4, records, false, issues);
    }

    public static BatchLookup partialB01(String issue) {
        return partial(
                BatchDataset.B01_ID,
                BatchDataset.B01_VERSION,
                BatchDataset.B01_V1_RECORDS.subList(0, 3),
                issue);
    }
}
