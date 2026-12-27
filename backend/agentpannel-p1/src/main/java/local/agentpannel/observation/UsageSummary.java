package local.agentpannel.observation;

/** Aggregated usage deduplicated by real modelCallId; unknown calls are never counted as zero tokens. */
public record UsageSummary(
        Long totalInputTokens,
        Long totalOutputTokens,
        long knownCallCount,
        long unknownCallCount,
        String usageStatus) {
    public static final String KNOWN = "KNOWN";
    public static final String PARTIAL = "PARTIAL";
    public static final String UNKNOWN = "UNKNOWN";

    public static UsageSummary of(
            long knownCount, long unknownCount, Long sumInput, Long sumOutput) {
        long knownCalls = Math.max(0L, knownCount);
        long unknownCalls = Math.max(0L, unknownCount);
        String status;
        if (unknownCalls == 0 && knownCalls > 0) {
            status = KNOWN;
        } else if (knownCalls == 0) {
            status = UNKNOWN;
        } else {
            status = PARTIAL;
        }
        return new UsageSummary(
                knownCalls == 0 ? null : (sumInput == null ? 0L : sumInput),
                knownCalls == 0 ? null : (sumOutput == null ? 0L : sumOutput),
                knownCalls,
                unknownCalls,
                status);
    }
}
