package local.agentpannel.review;

import java.util.Map;
import java.util.Set;

public final class ThresholdValidator {
    public static final int MIN = 0;
    public static final int MAX = 10_000;
    private static final Set<String> FIELDS = Set.of("threshold");

    private ThresholdValidator() {}

    public static int validateValue(int threshold) {
        if (threshold < MIN || threshold > MAX) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT,
                    "threshold 必须是 0..10000 的整数");
        }
        return threshold;
    }

    public static int validatePayload(Object decodedJson) {
        if (!(decodedJson instanceof Map<?, ?> payload)) {
            throw invalid("threshold 输入必须是 JSON 对象");
        }
        if (!payload.keySet().equals(FIELDS)) {
            throw invalid("threshold 输入必须且只能包含 threshold 字段");
        }
        Object raw = payload.get("threshold");
        if (!(raw instanceof Integer || raw instanceof Long || raw instanceof Short || raw instanceof Byte)) {
            throw invalid("threshold 必须是 JSON 整数");
        }
        long value = ((Number) raw).longValue();
        if (value < MIN || value > MAX) {
            throw invalid("threshold 必须是 0..10000 的整数");
        }
        return (int) value;
    }

    private static ReviewException invalid(String message) {
        return new ReviewException(ReviewException.Code.INVALID_INPUT, message);
    }
}
