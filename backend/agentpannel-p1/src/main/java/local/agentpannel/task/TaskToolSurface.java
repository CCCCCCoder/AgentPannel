package local.agentpannel.task;

public enum TaskToolSurface {
    REVIEW_ONLY(false, false),
    ASK_THRESHOLD(true, false),
    REVIEW_WITH_TODO(true, true);

    private final boolean includesAskUser;
    private final boolean enablesTaskList;

    TaskToolSurface(boolean includesAskUser, boolean enablesTaskList) {
        this.includesAskUser = includesAskUser;
        this.enablesTaskList = enablesTaskList;
    }

    public boolean includesAskUser() {
        return includesAskUser;
    }

    public boolean enablesTaskList() {
        return enablesTaskList;
    }
}
