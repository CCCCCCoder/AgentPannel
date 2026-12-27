package local.agentpannel.observation;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Non-blocking in-memory listeners per taskId. Callers MUST invoke publish() strictly after the
 * SQLite write transaction has committed.
 */
public final class ClientEventBroadcaster {
    public interface Subscription extends AutoCloseable {
        @Override
        void close();
    }

    private final Map<String, CopyOnWriteArrayList<Consumer<ClientEventRecord>>> listeners =
            new ConcurrentHashMap<>();
    private final AtomicLong publishedCount = new AtomicLong();

    public Subscription subscribe(String taskId, Consumer<ClientEventRecord> listener) {
        Objects.requireNonNull(taskId, "taskId");
        Objects.requireNonNull(listener, "listener");
        CopyOnWriteArrayList<Consumer<ClientEventRecord>> bucket =
                listeners.computeIfAbsent(taskId, ignored -> new CopyOnWriteArrayList<>());
        bucket.add(listener);
        return () -> {
            bucket.remove(listener);
            if (bucket.isEmpty()) {
                listeners.remove(taskId, bucket);
            }
        };
    }

    public void publish(ClientEventRecord event) {
        if (event == null) {
            return;
        }
        List<Consumer<ClientEventRecord>> bucket = listeners.get(event.taskId());
        if (bucket == null || bucket.isEmpty()) {
            return;
        }
        publishedCount.incrementAndGet();
        for (Consumer<ClientEventRecord> listener : bucket) {
            try {
                listener.accept(event);
            } catch (RuntimeException ignored) {
                // Isolate misbehaving listeners from other subscribers and the publisher.
            }
        }
    }

    public void publishAll(List<ClientEventRecord> events) {
        if (events != null) {
            for (ClientEventRecord event : events) {
                publish(event);
            }
        }
    }

    public int activeSubscriberCount(String taskId) {
        List<?> list = listeners.get(taskId);
        return list == null ? 0 : list.size();
    }

    public long publishedCount() {
        return publishedCount.get();
    }
}
