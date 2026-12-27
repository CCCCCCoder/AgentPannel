package local.agentpannel.review;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class ReviewRuleTest {
    private static final List<BatchRecord> HUMAN_B01_V1 =
            List.of(
                    new BatchRecord("R01", 100, 100),
                    new BatchRecord("R02", 100, 98),
                    new BatchRecord("R03", 80, 76),
                    new BatchRecord("R04", 50, 53));

    private static final Map<Integer, List<GoldenAnomaly>> HUMAN_ANOMALIES =
            Map.of(
                    0,
                    List.of(
                            new GoldenAnomaly("R02", 98, 100, 2, "LOWER"),
                            new GoldenAnomaly("R03", 76, 80, 4, "LOWER"),
                            new GoldenAnomaly("R04", 53, 50, 3, "HIGHER")),
                    2,
                    List.of(
                            new GoldenAnomaly("R03", 76, 80, 4, "LOWER"),
                            new GoldenAnomaly("R04", 53, 50, 3, "HIGHER")),
                    4,
                    List.of());

    private final BatchDataset dataset = BatchDataset.b01V1();

    @Test
    void b01V1RecordFieldsMatchHumanGoldData() {
        assertEquals(HUMAN_B01_V1, dataset.lookup("B01", "v1").records());
        assertEquals("R03", dataset.lookup("B01", "v1").records().get(2).recordId());
        assertEquals(80, dataset.lookup("B01", "v1").records().get(2).expected());
        assertEquals(76, dataset.lookup("B01", "v1").records().get(2).actual());
        assertEquals(50, dataset.lookup("B01", "v1").records().get(3).expected());
        assertEquals(53, dataset.lookup("B01", "v1").records().get(3).actual());
    }

    @Test
    void thresholdZeroMatchesHumanGoldAnomaliesFieldByField() {
        assertGolden(0);
    }

    @Test
    void thresholdTwoMatchesHumanGoldAnomaliesFieldByField() {
        assertGolden(2);
    }

    @Test
    void thresholdFourMatchesHumanGoldZeroAnomaly() {
        assertGolden(4);
    }

    @Test
    void evidenceRefUsesTheTrustedInputBatchId() {
        ReviewResult result =
                ReviewRule.evaluate(
                        ReviewInput.explicit("B01", "v1", 2),
                        dataset.lookup("B01", "v1"));
        assertTrue(result.evidenceRef().startsWith("B01-rule-sha256:"));
    }

    @Test
    void extremeIntegerDifferencesUseLongArithmeticWithoutOverflow() {
        BatchLookup extremes =
                new BatchLookup(
                        "X01",
                        "v1",
                        2,
                        List.of(
                                new BatchRecord("X01", Integer.MIN_VALUE, Integer.MAX_VALUE),
                                new BatchRecord("X02", Integer.MAX_VALUE, Integer.MIN_VALUE)),
                        true,
                        List.of());
        ReviewResult result =
                ReviewRule.evaluate(ReviewInput.explicit("X01", "v1", 10_000), extremes);

        assertEquals(2, result.anomalies().size());
        assertEquals(4_294_967_295L, result.anomalies().get(0).difference());
        assertEquals(ReviewResult.Direction.HIGHER, result.anomalies().get(0).direction());
        assertEquals(4_294_967_295L, result.anomalies().get(1).difference());
        assertEquals(ReviewResult.Direction.LOWER, result.anomalies().get(1).direction());
    }

    @Test
    void missingBatchFailsWithoutAResult() {
        ReviewException error =
                assertThrows(ReviewException.class, () -> dataset.lookup("B99", "v1"));
        assertEquals(ReviewException.Code.NOT_FOUND, error.code());
    }

    @Test
    void incompleteAndTamperedFixedDataNeverBecomeZeroAnomalyResults() {
        ReviewInput input = ReviewInput.explicit("B01", "v1", 2);
        BatchLookup partial =
                local.agentpannel.TestDatasets.partialB01("R04 缺失");
        assertEquals(
                ReviewException.Code.INCOMPLETE_DATA,
                assertThrows(ReviewException.class, () -> ReviewRule.evaluate(input, partial)).code());

        BatchLookup tampered =
                new BatchLookup(
                        "B01",
                        "v1",
                        3,
                        HUMAN_B01_V1.subList(0, 3),
                        true,
                        List.of());
        assertEquals(
                ReviewException.Code.CORRUPT_DATA,
                assertThrows(ReviewException.class, () -> ReviewRule.evaluate(input, tampered)).code());
    }

    @Test
    void invalidRecordCollectionsUseDomainCorruptDataErrors() {
        ReviewException nullRecords =
                assertThrows(
                        ReviewException.class,
                        () -> new BatchLookup("B01", "v1", 4, null, true, List.of()));
        assertEquals(ReviewException.Code.CORRUPT_DATA, nullRecords.code());

        ReviewException nullItem =
                assertThrows(
                        ReviewException.class,
                        () ->
                                new BatchLookup(
                                        "B01",
                                        "v1",
                                        1,
                                        Arrays.asList((BatchRecord) null),
                                        true,
                                        List.of()));
        assertEquals(ReviewException.Code.CORRUPT_DATA, nullItem.code());

        ReviewException empty =
                assertThrows(
                        ReviewException.class,
                        () -> new BatchLookup("B01", "v1", 0, List.of(), true, List.of()));
        assertEquals(ReviewException.Code.CORRUPT_DATA, empty.code());
    }

    @Test
    void duplicateBatchKeysAreRejectedInsteadOfOverwritten() {
        BatchLookup first = dataset.lookup("B01", "v1");
        ReviewException error =
                assertThrows(
                        ReviewException.class,
                        () -> new BatchDataset(List.of(first, first)));
        assertEquals(ReviewException.Code.CORRUPT_DATA, error.code());
    }

    private void assertGolden(int threshold) {
        ReviewResult result =
                ReviewRule.evaluate(
                        ReviewInput.explicit("B01", "v1", threshold),
                        dataset.lookup("B01", "v1"));
        assertEquals(4, result.scannedCount());
        assertEquals(HUMAN_ANOMALIES.get(threshold).size(), result.anomalyCount());
        assertEquals(4 - HUMAN_ANOMALIES.get(threshold).size(), result.withinThresholdCount());

        List<GoldenAnomaly> actual =
                result.anomalies().stream()
                        .map(
                                anomaly ->
                                        new GoldenAnomaly(
                                                anomaly.recordId(),
                                                anomaly.actual(),
                                                anomaly.expected(),
                                                anomaly.difference(),
                                                anomaly.direction().name()))
                        .toList();
        assertEquals(HUMAN_ANOMALIES.get(threshold), actual);
        Map<String, BatchRecord> records =
                result.batchId() == null
                        ? Map.of()
                        : HUMAN_B01_V1.stream()
                                .collect(
                                        Collectors.toMap(
                                                BatchRecord::recordId, Function.identity()));
        assertEquals(4, records.size());
    }

    private record GoldenAnomaly(
            String recordId,
            int actual,
            int expected,
            long difference,
            String direction) {}
}
