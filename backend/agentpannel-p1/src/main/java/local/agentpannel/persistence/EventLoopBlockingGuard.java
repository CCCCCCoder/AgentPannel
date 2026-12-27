package local.agentpannel.persistence;

import java.util.concurrent.ConcurrentHashMap;

/** Fails fast if any JDBC read/write submission is attempted on a Reactor Netty EventLoop thread. */
public final class EventLoopBlockingGuard {
    private static final java.util.Set<String> OBSERVED_JDBC_THREADS = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private EventLoopBlockingGuard() {}

    public static void assertNotEventLoop() {
        String name = Thread.currentThread().getName();
        if (name != null && name.startsWith("reactor-http-nio-")) {
            throw new IllegalStateException("blocking JDBC operation on Reactor Netty EventLoop thread: " + name);
        }
        OBSERVED_JDBC_THREADS.add(String.valueOf(name));
    }

    public static java.util.Set<String> observedJdbcThreads() {
        return java.util.Set.copyOf(OBSERVED_JDBC_THREADS);
    }
}
