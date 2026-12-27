package local.agentpannel.runtime.agentscope;

import io.agentscope.durable.DurableTurn;
import java.util.LinkedHashMap;
import java.util.Map;

/** Reads REAL framework public tool.call.updated events and execution views. */
public final class ToolOutcomeInspector {
    public record TodoTrace(
            boolean todoWriteCalled,
            int todoWriteCallCount,
            boolean planSynchronized,
            String lastTodoOutput,
            Map<String, String> realToolStatusByName) {}

    private ToolOutcomeInspector() {}

    public static TodoTrace readTodoTrace(DurableTurn turn) {
        Map<String, String> nameStatus = new LinkedHashMap<>();
        Map<String, Integer> countedCallIds = new LinkedHashMap<>();
        Map<String, String> callIdToName = new LinkedHashMap<>();
        String lastTodoOutput = null;

        String cursor = null;
        for (int i = 0; i < 50; i++) {
            var page = turn.listEvents(cursor, 200);
            for (var ev : page.events()) {
                var data = ev.data();
                if (data == null) continue;
                if ("tool.call.updated".equals(ev.type())) {
                    String callId = data.path("callId").asText("");
                    String name = data.path("name").asText("");
                    String status = data.path("status").asText("");
                    if (!callId.isEmpty() && !name.isEmpty()) {
                        callIdToName.put(callId, name);
                    }
                    if (name.isEmpty() && !callId.isEmpty()) {
                        name = callIdToName.getOrDefault(callId, "");
                    }
                    if (!name.isEmpty() && !status.isEmpty()) {
                        nameStatus.put(name, status);
                    }
                    if ("todo_write".equals(name) && "REQUESTED".equals(status) && !callId.isEmpty() && !countedCallIds.containsKey(callId)) {
                        countedCallIds.put(callId, 1);
                    }
                    if ("todo_write".equals(name) && "SUCCEEDED".equals(status) && data.has("content")) {
                        var contentArr = data.get("content");
                        if (contentArr.isArray()) {
                            StringBuilder text = new StringBuilder();
                            for (var block : contentArr) {
                                if (block.has("text")) text.append(block.get("text").asText());
                            }
                            if (!text.isEmpty()) lastTodoOutput = text.toString();
                        }
                    }
                }
            }
            cursor = page.cursor();
            if (cursor == null) break;
        }

        int calls = countedCallIds.size();
        boolean planSynced;
        if (calls == 0) {
            planSynced = false;
        } else if (lastTodoOutput != null) {
            String trimmed = lastTodoOutput.stripTrailing();
            planSynced = trimmed.contains("0 open todo(s)") && !trimmed.contains("- [ ]") && !trimmed.contains("- [~]");
        } else {
            // Inspect latest status from snapshot tools projection if content wasn't in last event
            try {
                var snap = turn.snapshot();
                if (snap != null && snap.projection() != null) {
                    var toolsNode = snap.projection().path("tools");
                    if (toolsNode.isArray()) {
                        for (var t : toolsNode) {
                            if ("todo_write".equals(t.path("name").asText(""))) {
                                String c = t.path("content").toString();
                                lastTodoOutput = c;
                            }
                        }
                    }
                }
            } catch (RuntimeException ignored) {}
            planSynced = lastTodoOutput != null && lastTodoOutput.contains("0 open todo(s)") && !lastTodoOutput.contains("- [ ]");
        }
        return new TodoTrace(calls > 0, calls, planSynced, lastTodoOutput, Map.copyOf(nameStatus));
    }
}
