package local.agentpannel.review;

public record BatchRecord(String recordId, int expected, int actual) {
    public BatchRecord {
        if (recordId == null || recordId.isBlank()) {
            throw new IllegalArgumentException("recordId must not be blank");
        }
    }
}
