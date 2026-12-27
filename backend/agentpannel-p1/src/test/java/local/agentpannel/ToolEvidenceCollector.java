package local.agentpannel;

import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.ToolResultEndEvent;
import io.agentscope.core.event.ToolResultTextDeltaEvent;
import io.agentscope.core.message.ToolResultState;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.review.ReviewDeliveryValidator;

public final class ToolEvidenceCollector {
    private ToolEvidenceCollector() {}

    public static List<ReviewDeliveryValidator.ToolEvidence> fromEvents(
            List<AgentEvent> events) {
        Map<String, Pending> pending = new LinkedHashMap<>();
        List<ReviewDeliveryValidator.ToolEvidence> evidence = new ArrayList<>();
        for (AgentEvent event : events) {
            if (event instanceof ToolResultTextDeltaEvent delta) {
                pending.computeIfAbsent(
                                delta.getToolCallId(),
                                ignored -> new Pending(delta.getToolCallName()))
                        .content()
                        .append(delta.getDelta());
            } else if (event instanceof ToolResultEndEvent end) {
                Pending value =
                        pending.computeIfAbsent(
                                end.getToolCallId(), ignored -> new Pending(end.getToolCallName()));
                String content = value.content().toString();
                ReviewDeliveryValidator.ToolState state =
                        end.getState() == ToolResultState.SUCCESS
                                ? ReviewDeliveryValidator.ToolState.SUCCESS
                                : end.getState() == ToolResultState.ERROR
                                        ? ReviewDeliveryValidator.ToolState.ERROR
                                        : ReviewDeliveryValidator.ToolState.NON_TERMINAL;
                evidence.add(
                        new ReviewDeliveryValidator.ToolEvidence(
                                end.getToolCallId(),
                                end.getToolCallName(),
                                state,
                                content,
                                ReviewDeliveryValidator.inputRevisionFromContent(content)));
            }
        }
        return List.copyOf(evidence);
    }

    private record Pending(String name, StringBuilder content) {
        private Pending(String name) {
            this(name, new StringBuilder());
        }
    }
}
