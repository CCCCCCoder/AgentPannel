package local.agentpannel.runtime.agentscope;

import java.nio.file.Path;
import java.time.Duration;

public record AgentScopeBridgeConfig(
        Path localBackendDirectory,
        Path agentWorkspace,
        Path confirmationStoreDirectory,
        Duration confirmationWaitTimeout,
        int projectionPageSize,
        int parallelism,
        boolean autoStart,
        Duration leaseDuration) {
    public AgentScopeBridgeConfig {
        if (localBackendDirectory == null
                || agentWorkspace == null
                || confirmationStoreDirectory == null) {
            throw new IllegalArgumentException("bridge directories are required");
        }
        localBackendDirectory = localBackendDirectory.toAbsolutePath().normalize();
        agentWorkspace = agentWorkspace.toAbsolutePath().normalize();
        confirmationStoreDirectory =
                confirmationStoreDirectory.toAbsolutePath().normalize();
        if (confirmationStoreDirectory.equals(localBackendDirectory)
                || confirmationStoreDirectory.startsWith(localBackendDirectory)
                || localBackendDirectory.startsWith(confirmationStoreDirectory)) {
            throw new IllegalArgumentException(
                    "M2.1 confirmation snapshots must be isolated from the Durable LocalBackend directory");
        }
        if (confirmationWaitTimeout == null
                || confirmationWaitTimeout.isZero()
                || confirmationWaitTimeout.isNegative()) {
            throw new IllegalArgumentException("confirmation wait timeout must be positive");
        }
        if (projectionPageSize <= 0 || parallelism <= 0) {
            throw new IllegalArgumentException(
                    "projection page size and parallelism must be positive");
        }
        leaseDuration = leaseDuration == null ? Duration.ofSeconds(30) : leaseDuration;
        if (leaseDuration.toMillis() < 100) {
            throw new IllegalArgumentException("lease duration must be >= 100ms");
        }
    }

    public AgentScopeBridgeConfig(
            Path localBackendDirectory,
            Path agentWorkspace,
            Path confirmationStoreDirectory,
            Duration confirmationWaitTimeout,
            int projectionPageSize,
            int parallelism,
            boolean autoStart) {
        this(localBackendDirectory, agentWorkspace, confirmationStoreDirectory, confirmationWaitTimeout,
                projectionPageSize, parallelism, autoStart, Duration.ofSeconds(30));
    }

    public static AgentScopeBridgeConfig standard(
            Path localBackendDirectory,
            Path agentWorkspace,
            Path confirmationStoreDirectory) {
        return new AgentScopeBridgeConfig(
                localBackendDirectory,
                agentWorkspace,
                confirmationStoreDirectory,
                Duration.ofSeconds(5),
                100,
                2,
                true);
    }
}
