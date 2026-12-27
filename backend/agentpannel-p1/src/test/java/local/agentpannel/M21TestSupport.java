package local.agentpannel;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.EventStreamOptions;
import io.agentscope.durable.SessionEventSubscription;
import io.agentscope.durable.SessionStreamEvent;
import java.nio.file.Path;
import java.time.Instant;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.FormalTaskSpec;
import local.agentpannel.task.ConfirmationSnapshotStore;
import local.agentpannel.task.ConfirmationStateException;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.JsonConfirmationSnapshotStore;
import local.agentpannel.task.TaskToolSurface;

final class M21TestSupport {
    static final Duration TIMEOUT = Duration.ofSeconds(30);

    private M21TestSupport() {}

    static Path caseRoot(String relative) {
        return EvidenceSupport.resetDirectory("m2-1/" + relative);
    }

    static AgentScopeBridgeConfig config(
            Path root, Duration confirmationWait, boolean autoStart) {
        return new AgentScopeBridgeConfig(
                root.resolve("durable"),
                root.resolve("agent-workspace"),
                root.resolve("business-confirmation"),
                confirmationWait,
                2,
                2,
                autoStart);
    }

    static FormalTaskSpec spec(
            String taskId,
            String prompt,
            TaskToolSurface surface,
            Integer explicitThreshold) {
        return new FormalTaskSpec(
                taskId,
                new SessionKey("p1-m2-1", taskId + "-session"),
                taskId + "-submit",
                prompt,
                "input-" + taskId + "-r1",
                local.agentpannel.runtime.agentscope.AgentDefinition.DEFINITION_VERSION,
                "B01",
                "v1",
                surface,
                explicitThreshold);
    }

    static DurableTurn awaitPendingInteraction(
            DurableTurn turn, String description) {
        CountDownLatch observed = new CountDownLatch(1);
        AtomicReference<String> seenType = new AtomicReference<>();
        try (SessionEventSubscription ignored =
                turn.subscribeEvents(
                        EventStreamOptions.defaults(),
                        event -> {
                            if (event instanceof SessionStreamEvent.Committed committed
                                    && turn.turnId().equals(committed.event().turnId())
                                    && "interaction.requested"
                                            .equals(committed.event().type())) {
                                seenType.set(committed.event().type());
                                observed.countDown();
                            }
                        })) {
            await(observed, description);
        }
        assertTrue(
                "interaction.requested".equals(seenType.get()),
                "pending interaction event was not observed");
        return turn;
    }

    static void await(CountDownLatch latch, String description) {
        try {
            assertTrue(latch.await(30, TimeUnit.SECONDS), "timed out waiting for " + description);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for " + description, error);
        }
    }

    static void awaitCondition(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("timed out waiting for " + description);
            }
            java.util.concurrent.locks.LockSupport.parkNanos(
                    TimeUnit.MILLISECONDS.toNanos(5));
        }
    }

    static final class Timeline {
        record Event(long sequence, String occurredAt, String thread, String event) {}

        private final AtomicLong sequence = new AtomicLong();
        private final CopyOnWriteArrayList<Event> events = new CopyOnWriteArrayList<>();

        void record(String event) {
            events.add(
                    new Event(
                            sequence.incrementAndGet(),
                            Instant.now().toString(),
                            Thread.currentThread().getName(),
                            event));
        }

        List<Event> events() {
            return List.copyOf(events);
        }
    }

    static final class ControllableStore implements ConfirmationSnapshotStore {
        enum Mode {
            NORMAL,
            BLOCK_CONFIRM,
            FAIL_CONFIRM
        }

        private final JsonConfirmationSnapshotStore delegate;
        private final Timeline timeline;
        private final AtomicInteger confirmFailures = new AtomicInteger();
        private final AtomicReference<Mode> mode = new AtomicReference<>(Mode.NORMAL);
        private volatile CountDownLatch confirmEntered = new CountDownLatch(1);
        private volatile CountDownLatch confirmRelease = new CountDownLatch(1);
        private volatile CountDownLatch confirmAttempted = new CountDownLatch(1);

        ControllableStore(Path directory) {
            this(directory, new Timeline());
        }

        ControllableStore(Path directory, Timeline timeline) {
            this.delegate = new JsonConfirmationSnapshotStore(directory);
            this.timeline = java.util.Objects.requireNonNull(timeline);
        }

        void blockConfirm() {
            confirmEntered = new CountDownLatch(1);
            confirmRelease = new CountDownLatch(1);
            mode.set(Mode.BLOCK_CONFIRM);
        }

        void failConfirm() {
            confirmAttempted = new CountDownLatch(1);
            mode.set(Mode.FAIL_CONFIRM);
        }

        void resume() {
            timeline.record("barrier.release.requested");
            mode.set(Mode.NORMAL);
            confirmRelease.countDown();
        }

        void awaitConfirmEntered() {
            M21TestSupport.await(confirmEntered, "confirmation projection commit point");
        }

        void awaitConfirmAttempted() {
            M21TestSupport.await(confirmAttempted, "confirmation projection attempt");
        }

        int confirmFailures() {
            return confirmFailures.get();
        }

        List<Timeline.Event> timeline() {
            return timeline.events();
        }

        @Override
        public Optional<InteractionConfirmationSnapshot> find(String taskId) {
            return delegate.find(taskId);
        }

        @Override
        public List<InteractionConfirmationSnapshot> list() {
            return delegate.list();
        }

        @Override
        public Optional<InteractionConfirmationSnapshot> saveIfVersion(
                InteractionConfirmationSnapshot snapshot, long expectedVersion) {
            if (snapshot.state() == InteractionConfirmationState.CONFIRMED) {
                Mode current = mode.get();
                if (current == Mode.BLOCK_CONFIRM) {
                    timeline.record("barrier.confirm.enter");
                    confirmEntered.countDown();
                    await(confirmRelease, "confirmation projection release");
                    timeline.record("barrier.confirm.release-observed");
                    Optional<InteractionConfirmationSnapshot> persisted =
                            delegate.saveIfVersion(snapshot, expectedVersion);
                    if (persisted.isPresent()) {
                        timeline.record("confirmation.persisted");
                    }
                    return persisted;
                } else if (current == Mode.FAIL_CONFIRM) {
                    timeline.record("confirmation.failure.injected");
                    confirmFailures.incrementAndGet();
                    confirmAttempted.countDown();
                    throw new ConfirmationStateException(
                            "injected projector storage unavailability");
                }
            }
            return delegate.saveIfVersion(snapshot, expectedVersion);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
