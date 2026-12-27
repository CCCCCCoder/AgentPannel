package local.agentpannel.observation;

import java.util.List;

public record TaskSummaryPage(
        List<TaskFullSnapshot> items, String nextPageCursor, boolean hasMore) {}
