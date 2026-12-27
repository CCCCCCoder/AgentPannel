package local.agentpannel.domain;

public enum TaskDisplayStatus {
    NEEDS_RECONCILIATION("待核对"),
    DEFINITION_MISSING("定义缺失，待核对"),
    DELIVERY_ERROR("交付异常"),
    DELIVERING("交付中"),
    CANCELING("取消中"),
    CANCELED("已取消"),
    WAITING_INPUT("等待回答"),
    PAUSED("已暂停"),
    WAITING_AUTO_TOOL("等待自动结果"),
    WAITING_RECOVERY("等待恢复"),
    COMPLETED("已完成"),
    ACCEPTED("已受理"),
    QUEUED("排队中"),
    RUNNING("执行中"),
    FAILED("失败");

    private final String label;

    TaskDisplayStatus(String label) {
        this.label = label;
    }

    public String label() {
        return label;
    }
}
