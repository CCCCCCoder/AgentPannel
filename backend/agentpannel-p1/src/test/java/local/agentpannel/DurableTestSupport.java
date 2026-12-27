package local.agentpannel;

import io.agentscope.core.model.Model;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.durable.DurableRuntime;
import io.agentscope.durable.DurableSession;
import io.agentscope.durable.DurableTurn;
import io.agentscope.durable.SessionBackend;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.agentscope.AgentScopeAdapter;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchScope;
import local.agentpannel.review.ReviewDataSource;
import local.agentpannel.review.ReviewInput;
import local.agentpannel.review.ReviewTools;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import io.agentscope.extensions.durable.jdbc.LocalBackend;

public final class DurableTestSupport {
    public static final Duration TIMEOUT = Duration.ofSeconds(30);

    private DurableTestSupport() {}

    public static SessionKey newSessionKey(String prefix) {
        return new SessionKey("p1-m1", prefix + "-" + UUID.randomUUID());
    }

    public static AgentScopeAdapter harnessAdapter(
            Model model,
            java.util.function.Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            boolean includeAskUser,
            boolean enableTaskList,
            Path agentWorkspace,
            boolean asyncTimeoutConflict) {
        return scopedHarnessAdapter(
                model,
                () -> {
                    ReviewInput input = trustedInput.get();
                    return input == null ? null : input.scope();
                },
                trustedInput,
                dataSource,
                includeAskUser,
                enableTaskList,
                agentWorkspace,
                asyncTimeoutConflict);
    }

    public static AgentScopeAdapter scopedHarnessAdapter(
            Model model,
            java.util.function.Supplier<BatchScope> trustedScope,
            java.util.function.Supplier<ReviewInput> trustedInput,
            ReviewDataSource dataSource,
            boolean includeAskUser,
            boolean enableTaskList,
            Path agentWorkspace,
            boolean asyncTimeoutConflict) {
        return AgentScopeAdapter.forHarness(
                binding -> {
                    ReviewTools tools =
                            ReviewTools.scoped(trustedScope, trustedInput, dataSource);
                    var builder =
                            AgentDefinition.durableBuilder(
                                    model,
                                    tools,
                                    includeAskUser,
                                    enableTaskList,
                                    agentWorkspace);
                    if (asyncTimeoutConflict) {
                        builder.asyncToolTimeout(Duration.ofSeconds(1));
                    }
                    return builder;
                },
                Map.of());
    }

    public static AgentScopeAdapter toolkitHarnessAdapter(
            Model model,
            Toolkit toolkit,
            boolean enableTaskList,
            Path agentWorkspace,
            boolean asyncTimeoutConflict) {
        return AgentScopeAdapter.forHarness(
                binding -> {
                    var builder =
                            AgentDefinition.durableBuilder(
                                    model, toolkit, enableTaskList, agentWorkspace);
                    if (asyncTimeoutConflict) {
                        builder.asyncToolTimeout(Duration.ofSeconds(1));
                    }
                    return builder;
                },
                Map.of());
    }

    public static DurableRuntime runtime(SessionBackend backend, AgentScopeAdapter adapter) {
        return DurableRuntime.builder()
                .backend(backend)
                .harness(AgentDefinition.AGENT_ID, AgentDefinition.DEFINITION_VERSION, adapter)
                .parallelism(2)
                .build();
    }

    public static DurableTurn awaitCondition(
            DurableSession session, BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            for (var turn : session.listTurns(null, 100).items()) {
                DurableTurn candidate = session.getTurn(turn.turnId());
                if (condition.getAsBoolean()) {
                    return candidate;
                }
            }
            sleep();
        }
        throw new AssertionError("Timed out waiting for " + description);
    }

    public static DurableTurn awaitPending(DurableSession session, DurableTurn turn) {
        await(() -> !turn.pendingInteractions().isEmpty(), "pending interaction");
        return turn;
    }

    public static void await(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep();
        }
        throw new AssertionError("Timed out waiting for " + description);
    }

    public static void sleep() {
        sleep(25);
    }

    public static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while polling", error);
        }
    }

    public static BatchDataset dataset() {
        return BatchDataset.b01V1();
    }

    public static String join(Throwable error) {
        return Arrays.stream(
                        error.getStackTrace())
                .map(StackTraceElement::toString)
                .limit(8)
                .reduce((left, right) -> left + "\n" + right)
                .map(value -> error.getClass().getName() + ": " + error.getMessage() + "\n" + value)
                .orElse(String.valueOf(error));
    }
}
