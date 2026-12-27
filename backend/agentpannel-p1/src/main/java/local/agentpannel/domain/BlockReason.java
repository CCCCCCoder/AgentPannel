package local.agentpannel.domain;

public enum BlockReason {
    NONE,
    USER_INPUT,
    AUTO_TOOL,
    RECOVERY_BACKOFF,
    UNKNOWN,
    NATIVE_TOOL_RECONCILIATION,
    DEFINITION_MISSING,
    DELIVERY_CONFLICT
}
