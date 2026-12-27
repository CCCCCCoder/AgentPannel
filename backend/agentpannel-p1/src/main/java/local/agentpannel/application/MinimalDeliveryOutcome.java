package local.agentpannel.application;

public record MinimalDeliveryOutcome(
        boolean delivered, String reason, MinimalDeliveryRecord record) {
    public MinimalDeliveryOutcome {
        if (reason == null || reason.isBlank()) {
            throw new IllegalArgumentException("delivery outcome reason is required");
        }
        if (delivered && record == null) {
            throw new IllegalArgumentException("delivered outcome requires a record");
        }
        if (!delivered && record != null) {
            throw new IllegalArgumentException("rejected delivery cannot contain a record");
        }
    }

    public static MinimalDeliveryOutcome delivered(MinimalDeliveryRecord record) {
        return new MinimalDeliveryOutcome(true, "唯一最小交付已通过服务端证据复核", record);
    }

    public static MinimalDeliveryOutcome rejected(String reason) {
        return new MinimalDeliveryOutcome(false, reason, null);
    }
}
