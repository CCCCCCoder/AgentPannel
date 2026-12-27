package local.agentpannel.review;

@FunctionalInterface
public interface ReviewDataSource {
    BatchLookup lookup(String batchId, String dataVersion);
}
