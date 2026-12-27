package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import local.agentpannel.application.MinimalDeliveryOutcome;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.task.TaskToolSurface;
import org.junit.jupiter.api.Test;

final class MinimalDeliveryRegressionTest {
    @Test
    void md01ExplicitThresholdTwoAndFourEachProduceOneMinimalDeliveryRecord()
            throws Exception {
        List<MinimalDeliveryOutcome> outcomes = new ArrayList<>();
        for (int threshold : List.of(2, 4)) {
            Path root =
                    M21TestSupport.caseRoot(
                            "md/md01-explicit-" + threshold);
            String taskId = "md01-explicit-" + threshold;
            try (AgentScopeBridge bridge =
                    AgentScopeBridge.open(
                            M21TestSupport.config(root, Duration.ofSeconds(5), false),
                            RecordingModel.fixture(),
                            BatchDataset.b01V1())) {
                bridge.submit(
                        M21TestSupport.spec(
                                taskId,
                                "核对 B01",
                                TaskToolSurface.REVIEW_ONLY,
                                threshold));
                bridge.start();
                MinimalDeliveryOutcome outcome =
                        bridge.deliveries()
                                .whenDelivered(taskId)
                                .get(30, TimeUnit.SECONDS);
                assertTrue(outcome.delivered(), outcome.reason());
                assertEquals(
                        outcome,
                        bridge.coordinateDelivery(taskId),
                        "explicit delivery must be unique on replay");
                assertTrue(
                        bridge.confirmation(taskId).isEmpty(),
                        "explicit input must not fabricate a confirmation snapshot");
                int expectedAnomalies = threshold == 2 ? 2 : 0;
                assertEquals(
                        expectedAnomalies,
                        outcome.record().anomalies().size());
                assertEquals(threshold, thresholdFromEvidence(bridge, taskId));
                outcomes.add(outcome);
            }
        }
        EvidenceSupport.writeJson(
                "md/md01-explicit-deliveries.json", outcomes);
    }

    @Test
    void md02EarlyRejectedQueryDoesNotMaskLaterDeliveredState() throws Exception {
        Path root = M21TestSupport.caseRoot("md/md02");
        String taskId = "md02";
        try (AgentScopeBridge bridge =
                AgentScopeBridge.open(
                        M21TestSupport.config(root, Duration.ofSeconds(5), false),
                        RecordingModel.fixture(),
                        BatchDataset.b01V1())) {
            bridge.submit(
                    M21TestSupport.spec(
                            taskId,
                            "核对 B01",
                            TaskToolSurface.REVIEW_ONLY,
                            2));
            MinimalDeliveryOutcome early = bridge.coordinateDelivery(taskId);
            assertFalse(early.delivered());
            assertTrue(bridge.deliveryOutcome(taskId).isEmpty());
            assertTrue(bridge.deliveries().recorded(taskId).isEmpty());

            bridge.start();
            MinimalDeliveryOutcome delivered =
                    bridge.deliveries()
                            .whenDelivered(taskId)
                            .get(30, TimeUnit.SECONDS);
            assertTrue(delivered.delivered());
            assertEquals(delivered, bridge.coordinateDelivery(taskId));
            assertEquals(delivered, bridge.deliveryOutcome(taskId).orElseThrow());
            assertTrue(bridge.deliveries().recorded(taskId).isPresent());

            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("earlyRejected", early);
            evidence.put("eventualDelivered", delivered);
            evidence.put("bridgeOutcome", bridge.deliveryOutcome(taskId).orElseThrow());
            EvidenceSupport.writeJson("md/md02-no-rejected-cache.json", evidence);
        }
    }

    private static int thresholdFromEvidence(AgentScopeBridge bridge, String taskId) {
        return bridge.evidenceLedger().evidence(taskId).stream()
                .filter(item -> item.name().equals("check_batch"))
                .map(
                        item -> {
                            try {
                                return new com.fasterxml.jackson.databind.ObjectMapper()
                                        .readTree(item.content())
                                        .path("threshold")
                                        .asInt();
                            } catch (Exception error) {
                                throw new AssertionError(error);
                            }
                        })
                .findFirst()
                .orElseThrow();
    }
}
