package local.agentpannel.runtime.agentscope;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import local.agentpannel.review.ReviewException;
import local.agentpannel.review.ThresholdValidator;

public final class ThresholdAnswerJson {
    private static final ObjectMapper MAPPER =
            new ObjectMapper()
                    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private ThresholdAnswerJson() {}

    public static int parse(String json) {
        try {
            JsonNode node = MAPPER.readTree(json);
            return validate(node);
        } catch (JsonProcessingException error) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT, "threshold 输入不是有效 JSON");
        }
    }

    public static int validate(JsonNode node) {
        if (node == null) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT, "threshold 输入不能为空");
        }
        try {
            Object decoded = MAPPER.treeToValue(node, Object.class);
            return ThresholdValidator.validatePayload(decoded);
        } catch (JsonProcessingException error) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT, "threshold 输入不是有效 JSON");
        }
    }
}
