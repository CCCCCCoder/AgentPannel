package local.agentpannel.runtime.agentscope;

import io.agentscope.durable.DurableTypes.Interaction;
import java.util.List;
import local.agentpannel.task.ConfirmationStateException;

public final class ThresholdInteractionPolicy {
    private ThresholdInteractionPolicy() {}

    public static Interaction requireSingle(String turnId, List<Interaction> interactions) {
        if (turnId == null || turnId.isBlank() || interactions == null) {
            throw new ConfirmationStateException(
                    "pending threshold interaction inputs are invalid");
        }
        List<Interaction> sameTurn =
                interactions.stream()
                        .filter(item -> item != null && turnId.equals(item.turnId()))
                        .toList();
        if (sameTurn.size() != 1) {
            throw new ConfirmationStateException(
                    "original Durable Turn must have exactly one pending threshold interaction");
        }
        Interaction pending = sameTurn.get(0);
        if (!"main".equals(pending.threadId())
                || !"external_execution".equals(pending.kind())
                || pending.automatic()
                || pending.call() == null
                || !"ask_user".equals(pending.call().path("name").asText())
                || !pending.call().path("arguments").isObject()
                || !"threshold"
                        .equals(
                                pending.call()
                                        .path("arguments")
                                        .path("field")
                                        .asText())) {
            throw new ConfirmationStateException(
                    "pending interaction is not the unique main-thread ask_user threshold question");
        }
        return pending;
    }
}
