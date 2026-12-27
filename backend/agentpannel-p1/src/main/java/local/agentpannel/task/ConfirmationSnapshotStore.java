package local.agentpannel.task;

import java.util.List;
import java.util.Optional;

public interface ConfirmationSnapshotStore extends AutoCloseable {
    Optional<InteractionConfirmationSnapshot> find(String taskId);

    List<InteractionConfirmationSnapshot> list();

    Optional<InteractionConfirmationSnapshot> saveIfVersion(
            InteractionConfirmationSnapshot snapshot, long expectedVersion);

    @Override
    default void close() {}
}
