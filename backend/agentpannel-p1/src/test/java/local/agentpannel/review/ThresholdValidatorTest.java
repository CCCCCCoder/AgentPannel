package local.agentpannel.review;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import local.agentpannel.runtime.agentscope.ThresholdAnswerJson;
import org.junit.jupiter.api.Test;

class ThresholdValidatorTest {
    @Test
    void acceptsOnlyValidThresholdObjects() {
        assertEquals(2, ThresholdAnswerJson.parse("{\"threshold\":2}"));
        assertEquals(0, ThresholdAnswerJson.parse("{\"threshold\":0}"));
        assertEquals(10_000, ThresholdAnswerJson.parse("{\"threshold\":10000}"));
    }

    @Test
    void rejectsNumericTypeBoundsShapeAndExtraFields() {
        String[] rejected = {
            "{\"threshold\":-1}",
            "{\"threshold\":10001}",
            "{\"threshold\":2.0}",
            "{\"threshold\":\"2\"}",
            "{\"threshold\":null}",
            "{}",
            "{\"threshold\":2,\"batchId\":\"B01\"}",
            "{\"threshold\":2,\"threshold\":3}",
            "{\"threshold\":2}{}",
            "",
            "[]",
            "2",
            "{\"threshold\":9999999999999}"
        };
        for (String json : rejected) {
            ReviewException error =
                    assertThrows(
                            ReviewException.class,
                            () -> ThresholdAnswerJson.parse(json),
                            json);
            assertEquals(ReviewException.Code.INVALID_INPUT, error.code(), json);
        }
    }
}
