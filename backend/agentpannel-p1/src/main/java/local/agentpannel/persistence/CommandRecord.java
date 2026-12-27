package local.agentpannel.persistence;

public record CommandRecord(
        String ownerId,
        String requestId,
        String taskId,
        String kind,
        String targetId,
        String payloadHash,
        String payloadRef,
        String state,
        String resultRef,
        long createdAt,
        long updatedAt) {}