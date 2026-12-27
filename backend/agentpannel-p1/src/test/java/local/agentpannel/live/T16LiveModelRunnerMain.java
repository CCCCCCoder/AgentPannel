package local.agentpannel.live;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.ChatUsage;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ModelHttpException;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.durable.DurableTypes.Interaction;
import io.agentscope.durable.DurableTypes.RunView;
import io.agentscope.durable.DurableTypes.ToolExecutionView;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.TurnView;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import local.agentpannel.application.BusinessBatchValidator;
import local.agentpannel.application.CommandDispatcher;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.application.CreateTaskResult;
import local.agentpannel.application.StartupRecoveryCoordinator;
import local.agentpannel.application.TaskArtifactService;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskService;
import local.agentpannel.delivery.CredentialLeakScanner;
import local.agentpannel.delivery.DeterministicReportBuilder;
import local.agentpannel.delivery.ReportService;
import local.agentpannel.delivery.ReportVerificationGate;
import local.agentpannel.domain.TaskDisplayStatus;
import local.agentpannel.observation.ClientEventBroadcaster;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.observation.TaskFullSnapshot;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.BusinessSchemaMigrator;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.persistence.WorkspaceLock;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.ReviewDeliveryValidator;
import local.agentpannel.review.ThresholdSource;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.AgentScopeBridge;
import local.agentpannel.runtime.agentscope.AgentScopeBridgeConfig;
import local.agentpannel.runtime.agentscope.FrameworkEventBridgePump;
import local.agentpannel.runtime.agentscope.ModelRuntimeConfig;
import local.agentpannel.runtime.agentscope.OpenAiModelFactory;
import local.agentpannel.runtime.agentscope.ThresholdInteractionPolicy;
import local.agentpannel.task.InteractionConfirmationSnapshot;
import local.agentpannel.task.InteractionConfirmationState;
import local.agentpannel.task.TaskToolSurface;
import reactor.core.publisher.Flux;

/**
 * Offline-safe T16 real-model runner (test classpath only; never packaged into the Boot JAR).
 *
 * <p>Reads live endpoint settings exclusively from APP_MODEL_MODE / APP_MODEL_BASE_URL /
 * APP_MODEL_ID / APP_MODEL_API_KEY. Real API keys are never printed or written; only redacted
 * diagnostics and metadata-only model observations are archived.
 */
public final class T16LiveModelRunnerMain {
    public static final List<String> ALL_SCENARIOS = List.of("T16-A", "T16-B", "T16-C");
    static final ObjectMapper MAPPER =
            new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    private static final String OWNER_ID = "local-owner";
    private static final int SCENARIO_FAILURE_EXIT = 2;
    private static final int USAGE_ENV_FAILURE_EXIT = 3;

    public record Options(
            Path outDir,
            List<String> scenarios,
            int timeoutSeconds,
            boolean restartInT16b) {
        public Options {
            outDir = outDir.toAbsolutePath().normalize();
            scenarios = List.copyOf(scenarios);
            if (outDir.getParent() == null) {
                throw new IllegalArgumentException("--out-dir must not be a filesystem root");
            }
            if (timeoutSeconds <= 0) {
                throw new IllegalArgumentException("--timeout-seconds must be positive");
            }
        }

        public static Options parse(String[] args) {
            Path outDir = null;
            List<String> scenarios = ALL_SCENARIOS;
            int timeoutSeconds = 120;
            boolean restartInT16b = false;
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--out-dir" -> outDir = Path.of(requireNext(args, ++i, arg));
                    case "--scenarios" -> scenarios = parseScenarios(requireNext(args, ++i, arg));
                    case "--timeout-seconds" -> {
                        String raw = requireNext(args, ++i, arg);
                        try {
                            timeoutSeconds = Integer.parseInt(raw);
                        } catch (NumberFormatException e) {
                            throw new IllegalArgumentException("--timeout-seconds must be an integer");
                        }
                    }
                    case "--restart-in-t16b" -> {
                        String raw = requireNext(args, ++i, arg).toLowerCase(Locale.ROOT);
                        if (!"true".equals(raw) && !"false".equals(raw)) {
                            throw new IllegalArgumentException("--restart-in-t16b must be true or false");
                        }
                        restartInT16b = Boolean.parseBoolean(raw);
                    }
                    default -> throw new IllegalArgumentException("Unknown argument: " + arg);
                }
            }
            if (outDir == null) {
                throw new IllegalArgumentException("--out-dir is required");
            }
            return new Options(outDir, scenarios, timeoutSeconds, restartInT16b);
        }

        private static String requireNext(String[] args, int index, String name) {
            if (index >= args.length || args[index] == null || args[index].isBlank()) {
                throw new IllegalArgumentException(name + " requires a value");
            }
            return args[index];
        }

        static List<String> parseScenarios(String csv) {
            Set<String> ordered = new LinkedHashSet<>();
            for (String part : csv.split(",")) {
                String trimmed = part.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (!ALL_SCENARIOS.contains(trimmed)) {
                    throw new IllegalArgumentException("Unknown T16 scenario: " + trimmed);
                }
                ordered.add(trimmed);
            }
            if (ordered.isEmpty()) {
                throw new IllegalArgumentException("--scenarios must not be empty");
            }
            return ALL_SCENARIOS.stream().filter(ordered::contains).toList();
        }
    }

    /**
     * Read-only metadata observer wrapping OpenAiModelFactory.create(...). Normal streaming chunks
     * are delegated unchanged. Error signals are converted to credential-free exceptions because
     * DurableRuntime persists Throwable.getMessage() into turn.error inside durable.db.
     */
    public static final class T16LiveModelObserver implements Model {
        private final Model delegate;
        private final ModelRuntimeConfig config;
        private final CredentialLeakScanner scanner;
        private final List<Map<String, Object>> calls = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final Object rowLock = new Object();
        private final AtomicLong sequence;
        private volatile String lastErrorSummary;

        public T16LiveModelObserver(Model delegate, ModelRuntimeConfig config) {
            this(delegate, config, new AtomicLong());
        }

        public T16LiveModelObserver(Model delegate, ModelRuntimeConfig config, AtomicLong sequence) {
            this.delegate = delegate;
            this.config = config;
            this.sequence = sequence;
            this.scanner = new CredentialLeakScanner(true)
                    .registerToken(configuredApiKey())
                    .registerToken(System.getenv("APP_MODEL_API_KEY"));
        }

        private String configuredApiKey() {
            try {
                return config.requireApiKey();
            } catch (RuntimeException e) {
                return null;
            }
        }

        @Override
        public String getModelName() {
            return delegate.getModelName();
        }

        @Override
        public boolean observesProviderAttempts() {
            return true;
        }

        @Override
        public Flux<ChatResponse> stream(
                List<io.agentscope.core.message.Msg> messages,
                List<ToolSchema> tools,
                GenerateOptions options) {
            String observerCallId = "obs-model-" + sequence.incrementAndGet();
            return Flux.defer(() -> {
                long startMs = System.currentTimeMillis();
                long startNs = System.nanoTime();
                AtomicLong firstChunkMs = new AtomicLong(-1);
                StringBuilder text = new StringBuilder();
                Set<String> toolNames = java.util.concurrent.ConcurrentHashMap.newKeySet();
                List<ChatUsage> usages = new java.util.concurrent.CopyOnWriteArrayList<>();
                StringBuilder lastResponseId = new StringBuilder();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("modelCallId", observerCallId);
                row.put("responseId", null);
                row.put("startedAtMs", startMs);
                row.put("completedAtMs", null);
                row.put("firstTokenMs", "未知");
                row.put("durationMs", "未知");
                row.put("inputTokens", "未知");
                row.put("outputTokens", "未知");
                row.put("usageKnown", false);
                row.put("usageLabel", "未知");
                row.put("finishReason", null);
                row.put("errorSummary", null);
                row.put("outputExcerpt", "");
                row.put("toolCallNamesObserved", List.of());
                calls.add(row);

                return delegate.stream(messages, tools, options)
                        .doOnNext(chunk -> {
                            long elapsed = System.currentTimeMillis() - startMs;
                            firstChunkMs.compareAndSet(-1, elapsed);
                            if (chunk.getId() != null && !chunk.getId().isBlank()) {
                                lastResponseId.setLength(0);
                                lastResponseId.append(redact(chunk.getId()));
                            }
                            if (chunk.getUsage() != null) {
                                usages.add(chunk.getUsage());
                            }
                            if (chunk.getFinishReason() != null) {
                                row.put("finishReason", redact(chunk.getFinishReason()));
                            }
                            if (chunk.getContent() != null) {
                                for (var block : chunk.getContent()) {
                                    if (block instanceof TextBlock tb && tb.getText() != null) {
                                        text.append(tb.getText());
                                    } else if (block instanceof ToolUseBlock tub) {
                                        String name = tub.getName();
                                        if (name != null && !name.isBlank()
                                                && !name.startsWith("__")) {
                                            toolNames.add(redact(name));
                                        }
                                    }
                                }
                            }
                        })
                        .doOnComplete(() -> completeRow(
                                row, startNs, firstChunkMs, text, toolNames, usages, lastResponseId, null))
                        .onErrorResume(error -> {
                            String safeSummary = redactThrowable(error);
                            lastErrorSummary = safeSummary;
                            completeRow(row, startNs, firstChunkMs, text, toolNames, usages,
                                    lastResponseId, safeSummary);
                            return Flux.error(sanitizeError(error, safeSummary));
                        });
            });
        }

        public String lastErrorSummary() {
            return lastErrorSummary;
        }

        public List<Map<String, Object>> calls() {
            List<Map<String, Object>> copy = new ArrayList<>();
            synchronized (rowLock) {
                for (Map<String, Object> row : calls) {
                    copy.add(new LinkedHashMap<>(row));
                }
            }
            return copy;
        }

        private void completeRow(
                Map<String, Object> row,
                long startNs,
                AtomicLong firstChunkMs,
                StringBuilder text,
                Set<String> toolNames,
                List<ChatUsage> usages,
                StringBuilder responseId,
                String errorSummary) {
            synchronized (rowLock) {
                row.put("completedAtMs", System.currentTimeMillis());
                row.put("durationMs", Duration.ofNanos(System.nanoTime() - startNs).toMillis());
                if (firstChunkMs.get() >= 0) {
                    row.put("firstTokenMs", firstChunkMs.get());
                }
                if (!responseId.isEmpty()) {
                    row.put("responseId", responseId.toString());
                }
                row.put("toolCallNamesObserved", toolNames.stream().sorted().toList());
                row.put("outputExcerpt", excerpt(redact(text.toString()), 500));
                if (errorSummary != null) {
                    row.put("errorSummary", errorSummary);
                }
                if (!usages.isEmpty()) {
                    ChatUsage last = usages.getLast();
                    row.put("inputTokens", last.getInputTokens());
                    row.put("outputTokens", last.getOutputTokens());
                    row.put("usageKnown", true);
                    row.put("usageLabel", "KNOWN");
                }
            }
        }

        private String redact(String value) {
            return scanner.redact(config.redact(value));
        }

        private String redactThrowable(Throwable error) {
            String raw = error == null ? "unknown"
                    : (error.getMessage() != null && !error.getMessage().isBlank()
                            ? error.getMessage() : error.getClass().getSimpleName());
            Integer status = findHttpStatus(error);
            if (status != null && !raw.contains(String.valueOf(status))) {
                raw = "HTTP " + status + ": " + raw;
            }
            return excerpt(redact(raw), 800);
        }

        private Throwable sanitizeError(Throwable error, String safeSummary) {
            String message = safeSummary.isBlank() ? "model stream failed" : safeSummary;
            Integer status = findHttpStatus(error);
            if (status != null) {
                return new OpenAIStatusException("HTTP " + status + ": " + message, status);
            }
            if (error instanceof TimeoutException || error instanceof SocketTimeoutException
                    || containsCause(error, TimeoutException.class)) {
                return new TimeoutException(message);
            }
            if (error instanceof ConnectException || containsCause(error, ConnectException.class)) {
                return new ConnectException(message);
            }
            return new ModelStreamException(message);
        }

        private boolean containsCause(Throwable error, Class<?> type) {
            for (Throwable c = error; c != null; c = c.getCause()) {
                if (type.isInstance(c)) {
                    return true;
                }
                if (c == c.getCause()) {
                    break;
                }
            }
            return false;
        }
    }

    /** Preserves HTTP status semantics (non-retryable 4xx vs retryable 429/5xx) after redaction. */
    public static final class OpenAIStatusException extends RuntimeException
            implements ModelHttpException {
        private final int status;

        public OpenAIStatusException(String message, int status) {
            super(message);
            this.status = status;
        }

        @Override
        public Integer getStatusCode() {
            return status;
        }
    }

    public static final class ModelStreamException extends RuntimeException {
        public ModelStreamException(String message) {
            super(message);
        }
    }

    private static Integer findHttpStatus(Throwable error) {
        for (Throwable c = error; c != null; c = c.getCause()) {
            if (c instanceof ModelHttpException http && http.getStatusCode() != null) {
                return http.getStatusCode();
            }
            if (c instanceof io.agentscope.core.model.transport.HttpTransportException transport
                    && transport.getStatusCode() != null) {
                return transport.getStatusCode();
            }
            if (c == c.getCause()) {
                break;
            }
        }
        return null;
    }

    public static void main(String[] args) {
        int code = run(args);
        if (code != 0) {
            System.exit(code);
        }
    }

    /** Executes the runner without System.exit so JUnit can invoke it in-process. */
    public static int run(String[] args) {
        return runWithEnvironment(args, System.getenv());
    }

    /** Same contract with explicit environment map (used for in-process isolated env tests). */
    public static int runWithEnvironment(String[] args, Map<String, String> env) {
        Options options;
        try {
            options = Options.parse(args);
        } catch (RuntimeException e) {
            System.err.println("T16 argument error: " + e.getMessage());
            return 4;
        }
        if (!"live".equalsIgnoreCase(env.get("APP_MODEL_MODE"))) {
            System.err.println("T16 requires APP_MODEL_MODE=live in process environment");
            return USAGE_ENV_FAILURE_EXIT;
        }
        String baseUrl = blankToNull(env.get("APP_MODEL_BASE_URL"));
        String modelId = blankToNull(env.get("APP_MODEL_ID"));
        String apiKey = blankToNull(env.get("APP_MODEL_API_KEY"));
        if (baseUrl == null || modelId == null || apiKey == null) {
            System.err.println("APP_MODEL_BASE_URL, APP_MODEL_ID and APP_MODEL_API_KEY are required");
            return USAGE_ENV_FAILURE_EXIT;
        }

        prepareFreshOutDir(options.outDir());
        long totalStartMs = System.currentTimeMillis();
        CredentialLeakScanner globalScanner = new CredentialLeakScanner(false)
                .registerToken(apiKey)
                .registerToken(env.get("APP_MODEL_API_KEY"));

        List<Map<String, Object>> results = new ArrayList<>();
        for (String scenario : options.scenarios()) {
            Map<String, Object> result = runScenarioSafely(
                    scenario, options, baseUrl, modelId, apiKey, globalScanner);
            results.add(result);
            writeJson(options.outDir().resolve("scenarios/" + scenario + "-result.json"), result);
        }

        long totalElapsed = System.currentTimeMillis() - totalStartMs;
        Map<String, Object> usageSummary = summarizeAllUsage(results);
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("runner", "T16LiveModelRunnerMain");
        summary.put("modelConfig", configSummary(baseUrl, modelId, options.outDir(), apiKey));
        boolean remoteEndpoint = isRemoteModelEndpoint(baseUrl);
        summary.put("realModelEndpointTest", remoteEndpoint);
        summary.put("endpointKind", endpointKind(baseUrl));
        summary.put("requestedScenarios", options.scenarios());
        summary.put("restartInT16b", options.restartInT16b());
        summary.put("timeoutSeconds", options.timeoutSeconds());
        summary.put("totalDurationMs", totalElapsed);
        summary.put("scenarios", results);
        summary.put("usageSummary", usageSummary);

        Map<String, Object> scanReport;
        try {
            // Pre-write summary once so summary.json is included in the full X04 file scan.
            summary.put("x04LeakScan", Map.of(
                    "scannedFileCount", "pending-scan", "scannedSqliteTableCount", "pending-scan",
                    "hitCount", 0));
            writeJson(options.outDir().resolve("summary.json"), summary);
            scanReport = scanWorkspaceForLeaks(options.outDir(), globalScanner);
        } catch (Exception e) {
            scanReport = new LinkedHashMap<>();
            scanReport.put("scannedFileCount", 0);
            scanReport.put("scannedSqliteTableCount", 0);
            scanReport.put("hitCount", 1);
            scanReport.put("hits", List.of(Map.of(
                    "file", "x04-scanner-error",
                    "rules", List.of("SCANNER_EXCEPTION_" + e.getClass().getSimpleName()))));
        }
        writeJson(options.outDir().resolve("x04-leak-scan.json"), scanReport);
        summary.put("x04LeakScan", Map.of(
                "scannedFileCount", scanReport.get("scannedFileCount"),
                "scannedSqliteTableCount", scanReport.get("scannedSqliteTableCount"),
                "hitCount", scanReport.get("hitCount")));
        writeJson(options.outDir().resolve("summary.json"), summary);
        writeSha256Sums(options.outDir());

        boolean allPassed = results.stream()
                .allMatch(r -> "PASSED".equals(r.get("status")));
        int hitCount = ((Number) scanReport.get("hitCount")).intValue();
        return allPassed && hitCount == 0 ? 0 : SCENARIO_FAILURE_EXIT;
    }

    private static Map<String, Object> runScenarioSafely(
            String caseId,
            Options options,
            String baseUrl,
            String modelId,
            String apiKey,
            CredentialLeakScanner globalScanner) {
        long startMs = System.currentTimeMillis();
        Path ws = options.outDir().resolve("workspaces/" + caseId).toAbsolutePath().normalize();
        ModelRuntimeConfig scenarioConfig = ModelRuntimeConfig.fromValues(
                "live", baseUrl, modelId, ws.resolve("app-data").toString(), apiKey);
        ScenarioAccumulator acc = new ScenarioAccumulator(caseId);
        acc.baseUrl = baseUrl;
        RuntimeHandle[] holder = new RuntimeHandle[1];
        try {
            Model liveModel = OpenAiModelFactory.create(scenarioConfig);
            T16LiveModelObserver observer =
                    new T16LiveModelObserver(liveModel, scenarioConfig, acc.callSequence);
            // Closed by holder[0].close() in this method's finally block.
            @SuppressWarnings({"AutoCloseableResource", "resource"})
            RuntimeHandle opened = RuntimeHandle.open(ws, observer, globalScanner);
            holder[0] = opened;
            acc.restartConfig = scenarioConfig;
            switch (caseId) {
                case "T16-A" -> executeExplicitScenario(holder[0], acc, 2, options.timeoutSeconds());
                case "T16-B" -> executeT16B(holder, acc, options, ws, observer, globalScanner);
                case "T16-C" -> executeExplicitScenario(holder[0], acc, 4, options.timeoutSeconds());
                default -> throw new IllegalArgumentException("Unsupported scenario " + caseId);
            }
            populateTurnAndEvidence(holder[0], acc);
            verifyAndDeliver(holder[0], acc, caseId);
            acc.status = "PASSED";
            acc.attribution = "NONE";
        } catch (Throwable failure) {
            if (holder[0] != null) {
                populateTurnAndEvidenceQuietly(holder[0], acc);
            }
            acc.modelCalls = collectModelCalls(holder[0], acc);
            String raw = safeThrowableText(failure);
            if (holder[0] != null && holder[0].observer != null
                    && holder[0].observer.lastErrorSummary() != null
                    && (acc.turnError != null || isBlankMessage(failure))) {
                raw = raw + " | modelError=" + holder[0].observer.lastErrorSummary();
            }
            String summary = globalScanner.redact(scenarioConfig.redact(raw));
            acc.status = "FAILED";
            acc.attribution = classifyAttribution(failure, acc, summary);
            acc.errorSummary = excerpt(summary, 800);
            acc.failurePreservation = "首次失败现场完整保留：本目录为本次尝试新建隔离工作区，未覆盖任何历史结果；"
                    + "失败详情、Turn/Run、工具证据与模型观测均已记录到本 JSON 与工作区 SQLite。";
        } finally {
            acc.durationMs = System.currentTimeMillis() - startMs;
            acc.modelCalls = collectModelCalls(holder[0], acc);
            acc.usageSummary = summarizeObserverUsage(acc.modelCalls);
            if (holder[0] != null) {
                try {
                    holder[0].close();
                } catch (RuntimeException closeError) {
                    if ("PASSED".equals(acc.status)) {
                        acc.status = "FAILED";
                        acc.attribution = "FRAMEWORK_SCHEDULING";
                        acc.errorSummary = "运行时关闭异常: "
                                + globalScanner.redact(scenarioConfig.redact(safeThrowableText(closeError)));
                    }
                }
            }
            copyReportIfAvailable(options.outDir(), ws, acc, globalScanner, scenarioConfig);
        }
        acc.modelCalls = sanitizeMaps(acc.modelCalls, scenarioConfig, globalScanner);
        return acc.toJson(globalScanner, scenarioConfig);
    }

    private static List<Map<String, Object>> collectModelCalls(
            RuntimeHandle handle, ScenarioAccumulator acc) {
        List<Map<String, Object>> merged = new ArrayList<>();
        if (acc.preRestartModelCalls != null) {
            merged.addAll(acc.preRestartModelCalls);
        }
        if (handle != null && handle.observer != null) {
            merged.addAll(handle.observer.calls());
        }
        return merged;
    }

    private static void executeExplicitScenario(
            RuntimeHandle handle, ScenarioAccumulator acc, int threshold, int timeoutSec)
            throws Exception {
        String goal = threshold == 2
                ? "请核对批次 B01（版本 v1），已确认异常阈值为 2。先调用 lookup_batch 查询批次数据，"
                        + "再调用 check_batch 执行核对，最后基于工具结果简明总结异常清单。"
                : "请核对批次 B01（版本 v1），已确认异常阈值为 4。必须先调用 lookup_batch 查询数据，"
                        + "再调用 check_batch 执行核对，不可自行推测，最后如实汇总结果。";
        acc.requestId = newRequestId("t16-" + threshold + "-create");
        CreateTaskResult created = handle.tasks.createTask(new CreateTaskCommand(
                OWNER_ID, acc.requestId, "B01", "v1", threshold, goal, TaskToolSurface.REVIEW_ONLY));
        acc.taskId = created.taskId();
        TaskRecord record = taskRecord(handle, acc.taskId);
        acc.sessionId = record.sessionId();
        acc.threadId = record.threadId();
        handle.pump.track(acc.taskId);
        awaitTurnTerminal(handle, acc.taskId, timeoutSec);
        handle.reports.deliver(acc.taskId);
        handle.control.syncAndGetDisplay(acc.taskId);
        projectionSync(handle, acc.taskId);
    }

    private static void executeT16B(
            RuntimeHandle[] holder,
            ScenarioAccumulator acc,
            Options options,
            Path ws,
            T16LiveModelObserver firstObserver,
            CredentialLeakScanner scanner) throws Exception {
        RuntimeHandle handle = holder[0];
        String goal = "请核对批次 B01（版本 v1）并找出异常记录。当前未提供异常阈值，你必须先调用 ask_user "
                + "询问 threshold，等待用户确认后再使用 lookup_batch 和 check_batch 完成核对。";
        acc.requestId = newRequestId("t16b-create");
        CreateTaskResult created = handle.tasks.createTask(new CreateTaskCommand(
                OWNER_ID, acc.requestId, "B01", "v1", null, goal, TaskToolSurface.REVIEW_ONLY));
        acc.taskId = created.taskId();
        TaskRecord record = taskRecord(handle, acc.taskId);
        acc.sessionId = record.sessionId();
        acc.threadId = record.threadId();
        handle.pump.track(acc.taskId);

        long deadline = System.nanoTime() + Duration.ofSeconds(options.timeoutSeconds()).toNanos();
        awaitCondition(deadline, () -> {
            TaskControlService.TaskDisplayInfo info = handle.control.syncAndGetDisplay(acc.taskId);
            TaskFullSnapshot snap = handle.projection.readSnapshot(OWNER_ID, acc.taskId);
            List<Interaction> pending = handle.bridge.turn(acc.taskId).pendingInteractions();
            if (isTerminal(info.executionState().name())) {
                throw new AssertionError("Turn reached terminal state " + info.executionState()
                        + " before ask_user WAITING_INPUT; turn.error="
                        + safeTurnError(handle, acc.taskId));
            }
            if (info.displayStatus() == TaskDisplayStatus.WAITING_INPUT
                    && snap.pendingInteraction() != null && !pending.isEmpty()) {
                Interaction interaction = ThresholdInteractionPolicy.requireSingle(
                        handle.bridge.turn(acc.taskId).turnId(), pending);
                JsonNode args = interaction.call().path("arguments");
                if (!"ask_user".equals(interaction.call().path("name").asText())
                        || !"threshold".equals(args.path("field").asText())
                        || args.size() != 1) {
                    throw new AssertionError("Pending ask_user arguments not schema-only: " + args);
                }
                acc.interactionId = interaction.id();
                acc.pendingInteraction = new LinkedHashMap<>(snap.pendingInteraction());
                acc.pendingInteraction.put("name", "ask_user");
                return true;
            }
            return false;
        }, "T16-B WAITING_INPUT with pending ask_user");
        acc.waitingEnteredMs = System.currentTimeMillis();
        acc.initialTurnId = handle.control.getDisplayInfo(acc.taskId).turnId();
        acc.turnId = acc.initialTurnId;

        if (options.restartInT16b()) {
            acc.preRestartModelCalls = firstObserver.calls();
            handle.close();
            holder[0] = null;
        }
        reopenAfterRestartIfRequested(holder, acc, options, ws, scanner);

        RuntimeHandle active = holder[0];
        TaskControlService.TaskDisplayInfo current = active.control.getDisplayInfo(acc.taskId);
        if (!acc.initialTurnId.equals(current.turnId())) {
            throw new AssertionError("Original turnId changed across restart: "
                    + acc.initialTurnId + " -> " + current.turnId());
        }
        if (options.restartInT16b()) {
            TaskFullSnapshot restoredSnap = active.projection.readSnapshot(OWNER_ID, acc.taskId);
            if (restoredSnap.pendingInteraction() == null) {
                throw new AssertionError("Pending interaction form not restored after restart");
            }
            acc.restartVerification = Map.of(
                    "performed", true,
                    "pendingFormRestored", true,
                    "originalTurnIdPreserved", true);
        } else {
            acc.restartVerification = Map.of("performed", false);
        }

        acc.answerRequestId = newRequestId("t16b-answer");
        TaskControlService.ControlCommandResult answered = active.control.answerInteraction(
                OWNER_ID, acc.taskId, acc.answerRequestId, current.revision(), Map.of("threshold", 2));
        acc.manualIntervention = Map.of(
                "description", "回答 threshold=2",
                "answerRequestId", acc.answerRequestId,
                "commandState", answered.commandState(),
                "interactionId", acc.interactionId,
                "answeredAtMs", System.currentTimeMillis());

        awaitTurnTerminal(active, acc.taskId, options.timeoutSeconds());
        ReportService.ReportOutcome outcome = active.reports.deliver(acc.taskId);
        if (!outcome.delivered()) {
            throw new AssertionError("ReportService.deliver rejected T16-B after answer: "
                    + outcome.code() + " " + outcome.reason());
        }
        active.control.syncAndGetDisplay(acc.taskId);
        projectionSync(active, acc.taskId);
    }

    private static void reopenAfterRestartIfRequested(
            RuntimeHandle[] holder,
            ScenarioAccumulator acc,
            Options options,
            Path ws,
            CredentialLeakScanner scanner) {
        if (!options.restartInT16b()) {
            return;
        }
        ModelRuntimeConfig cfg = acc.restartConfig;
        Model liveModel = OpenAiModelFactory.create(cfg);
        T16LiveModelObserver restartedObserver =
                new T16LiveModelObserver(liveModel, cfg, acc.callSequence);
        // Closed via holder[0] in runScenarioSafely's finally block.
        @SuppressWarnings({"AutoCloseableResource", "resource"})
        RuntimeHandle reopened = RuntimeHandle.open(ws, restartedObserver, scanner);
        // Recovery via StartupRecoveryCoordinator inside RuntimeHandle.open, then explicitly verify
        // original Turn is still the active binding and pump tracks it.
        reopened.pump.track(acc.taskId);
        reopened.bridge.reconcileNow(acc.taskId);
        holder[0] = reopened;
    }

    static boolean isRemoteModelEndpoint(String baseUrl) {
        if (baseUrl == null || baseUrl.isBlank()) {
            return false;
        }
        URI uri;
        try {
            uri = URI.create(baseUrl.trim());
        } catch (IllegalArgumentException e) {
            return false;
        }
        String scheme = uri.getScheme();
        if (scheme == null || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))) {
            return false;
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            return false;
        }
        String normalized = host.toLowerCase(Locale.ROOT).replace("[", "").replace("]", "");
        normalized = normalized.replaceAll("\\.+$", "");
        if (normalized.equals("localhost") || normalized.endsWith(".localhost")) {
            return false;
        }
        boolean ipv4Literal = normalized.matches("\\d{1,3}(\\.\\d{1,3}){3}");
        boolean ipv6Literal = normalized.indexOf(':') >= 0;
        if (ipv4Literal || ipv6Literal) {
            try {
                InetAddress addr = InetAddress.getByName(normalized);
                return !(addr.isLoopbackAddress() || addr.isAnyLocalAddress() || addr.isLinkLocalAddress());
            } catch (Exception ignored) {
                return false;
            }
        }
        return true;
    }

    private static String endpointKind(String baseUrl) {
        return isRemoteModelEndpoint(baseUrl) ? "REMOTE_MODEL_ENDPOINT" : "LOOPBACK_OFFLINE_STUB";
    }

    private static String safeTurnError(RuntimeHandle handle, String taskId) {
        try {
            String err = handle.bridge.turn(taskId).status().error();
            return err == null ? "" : err;
        } catch (RuntimeException e) {
            return e.getClass().getSimpleName();
        }
    }

    private static void awaitTurnTerminal(RuntimeHandle handle, String taskId, int timeoutSec)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(timeoutSec).toNanos();
        awaitCondition(deadline, () -> {
            TurnStatus status = handle.bridge.turn(taskId).status().status();
            return status == TurnStatus.SUCCEEDED || status == TurnStatus.FAILED
                    || status == TurnStatus.CANCELLED || status == TurnStatus.CONVERTED;
        }, "Turn terminal state for " + taskId);
    }

    private static boolean isTerminal(String executionState) {
        return "SUCCEEDED".equals(executionState) || "FAILED".equals(executionState)
                || "CANCELED".equals(executionState);
    }

    private static void projectionSync(RuntimeHandle handle, String taskId) {
        try {
            handle.projection.syncFrameworkEvents(taskId);
        } catch (RuntimeException ignored) {
        }
    }

    @SuppressWarnings("BusyWait")
    private static void awaitCondition(
            long deadlineNs, java.util.function.BooleanSupplier condition, String label)
            throws Exception {
        Throwable last = null;
        while (System.nanoTime() < deadlineNs) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (AssertionError e) {
                throw e;
            } catch (Throwable t) {
                last = t;
            }
            Thread.sleep(120L);
        }
        TimeoutException timeout = new TimeoutException("Timed out waiting for " + label);
        if (last != null) {
            timeout.initCause(last);
        }
        throw timeout;
    }

    private static void populateTurnAndEvidenceQuietly(RuntimeHandle handle, ScenarioAccumulator acc) {
        try {
            populateTurnAndEvidence(handle, acc);
        } catch (RuntimeException ignored) {
        }
    }

    private static void populateTurnAndEvidence(RuntimeHandle handle, ScenarioAccumulator acc) {
        if (acc.taskId == null) {
            return;
        }
        try {
            handle.control.syncAndGetDisplay(acc.taskId);
        } catch (RuntimeException ignored) {
        }
        projectionSync(handle, acc.taskId);
        TaskRecord record = taskRecord(handle, acc.taskId);
        acc.sessionId = record.sessionId();
        if (record.threadId() != null) {
            acc.threadId = record.threadId();
        }
        acc.inputRevision = record.inputRevision();
        acc.definitionVersion = record.definitionVersion();
        acc.dataVersion = record.dataVersion();
        acc.taskRecord = record;
        try {
            TaskFullSnapshot snap = handle.projection.readSnapshot(OWNER_ID, acc.taskId);
            acc.displayStatus = snap.displayStatus();
            acc.deliveryState = snap.deliveryState();
            acc.executionState = snap.executionState();
            acc.confirmedThresholdFromSnapshot = snap.confirmedThreshold();
        } catch (RuntimeException e) {
            acc.displayStatus = safeDisplayStatus(handle, acc.taskId);
            acc.deliveryState = record.deliveryState();
            acc.executionState = record.executionState();
        }
        try {
            var turn = handle.bridge.turn(acc.taskId);
            TurnView view = turn.status();
            acc.turnId = view.turnId();
            acc.threadId = view.thread() != null ? view.thread().threadId() : acc.threadId;
            acc.turnStatus = view.status() != null ? view.status().name() : "UNKNOWN";
            acc.turnError = view.error();
            List<RunView> runs = turn.listRuns(null, 100).items();
            List<RunView> sorted = new ArrayList<>(runs);
            sorted.sort(java.util.Comparator.comparingLong(RunView::preparedAt));
            acc.runCount = sorted.size();
            acc.runIds = sorted.stream().map(RunView::runId).toList();
        } catch (RuntimeException ignored) {
        }
        try {
            List<ReviewDeliveryValidator.ToolEvidence> evidence =
                    handle.bridge.evidenceLedger().evidence(acc.taskId);
            List<Map<String, Object>> toolRows = new ArrayList<>();
            Set<String> callIds = new LinkedHashSet<>();
            Set<String> execIds = new LinkedHashSet<>();
            for (var item : evidence) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("toolCallId", item.toolCallId());
                row.put("name", item.name());
                row.put("state", item.state() != null ? item.state().name() : null);
                row.put("inputRevision", item.inputRevision());
                row.put("runId", item.executionContext() != null ? item.executionContext().runId() : null);
                row.put("turnId", item.executionContext() != null ? item.executionContext().turnId() : null);
                toolRows.add(row);
                callIds.add(item.toolCallId());
            }
            List<ToolExecutionView> toolViews = readAllToolViews(handle, acc.taskId);
            for (ToolExecutionView tv : toolViews) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("callId", tv.callId());
                row.put("executionId", tv.executionId());
                row.put("name", tv.name());
                row.put("status", tv.status() != null ? tv.status().name() : null);
                row.put("applied", tv.applied());
                row.put("reason", tv.reason());
                toolRows.add(row);
                if (tv.executionId() != null) {
                    execIds.add(tv.executionId());
                }
                if (tv.callId() != null) {
                    callIds.add(tv.callId());
                }
            }
            acc.toolEvidenceList = toolRows;
            acc.toolEvidenceCount = evidence.size();
            acc.toolCallIds = new ArrayList<>(callIds);
            acc.executionIds = new ArrayList<>(execIds);
            Map<String, Long> countsByName = new TreeMap<>();
            for (var item : evidence) {
                countsByName.merge(String.valueOf(item.name()), 1L, Long::sum);
            }
            acc.toolCallCountsByName = countsByName;
            boolean hasLookup = evidence.stream().anyMatch(
                    e -> "lookup_batch".equals(e.name())
                            && e.state() == ReviewDeliveryValidator.ToolState.SUCCESS);
            boolean hasCheck = evidence.stream().anyMatch(
                    e -> "check_batch".equals(e.name())
                            && e.state() == ReviewDeliveryValidator.ToolState.SUCCESS);
            acc.hasLookupEvidence = hasLookup;
            acc.hasCheckEvidence = hasCheck;
        } catch (RuntimeException ignored) {
        }
        try {
            var snapOpt = handle.bridge.confirmation(acc.taskId);
            snapOpt.ifPresent(cs ->
                    acc.confirmationState = cs.state() != null ? cs.state().name() : null);
            var reviewInput = snapOpt.map(InteractionConfirmationSnapshot::reviewInput).orElse(null);
            if (reviewInput != null) {
                acc.thresholdSource = reviewInput.thresholdSource().name();
                acc.confirmedThreshold = reviewInput.threshold();
            } else {
                acc.confirmedThreshold = record.explicitThreshold();
                acc.thresholdSource = record.explicitThreshold() != null
                        ? ThresholdSource.EXPLICIT_INPUT.name() : null;
            }
        } catch (RuntimeException ignored) {
        }
        if (acc.confirmedThreshold == null) {
            acc.confirmedThreshold = acc.confirmedThresholdFromSnapshot;
        }
        acc.inputRevision = record.inputRevision();
        acc.definitionVersion = record.definitionVersion();
        acc.dataVersion = record.dataVersion();
    }

    private static String safeDisplayStatus(RuntimeHandle handle, String taskId) {
        try {
            return handle.control.getDisplayInfo(taskId).displayStatus().name();
        } catch (RuntimeException e) {
            return "UNKNOWN";
        }
    }

    private static List<ToolExecutionView> readAllToolViews(RuntimeHandle handle, String taskId) {
        Map<String, ToolExecutionView> byId = new LinkedHashMap<>();
        try {
            var turn = handle.bridge.turn(taskId);
            String cursor = null;
            for (int page = 0; page < 20; page++) {
                var events = turn.listEvents(cursor, 200);
                for (var ev : events.events()) {
                    if ("tool.call.updated".equals(ev.type()) && ev.data() != null) {
                        String cid = ev.data().path("callId").asText("");
                        if (!cid.isEmpty()) {
                            ToolExecutionView view = turn.getToolCall(cid);
                            if (view != null) {
                                byId.put(cid, view);
                            }
                        }
                    }
                }
                cursor = events.cursor();
                if (cursor == null) {
                    break;
                }
            }
        } catch (RuntimeException ignored) {
        }
        return new ArrayList<>(byId.values());
    }

    private static void verifyAndDeliver(
            RuntimeHandle handle, ScenarioAccumulator acc, String caseId) {
        TaskRecord task = taskRecord(handle, acc.taskId);
        acc.taskRecord = task;
        TaskControlService.TaskDisplayInfo info = handle.control.syncAndGetDisplay(acc.taskId);
        acc.turnId = info.turnId();
        acc.displayStatus = info.displayStatus().name();
        acc.deliveryState = info.deliveryState().name();
        acc.executionState = info.executionState().name();

        if (!"SUCCEEDED".equals(acc.turnStatus) || info.executionState() != local.agentpannel.domain.ExecutionState.SUCCEEDED) {
            throw new AssertionError("Turn status not SUCCEEDED: turnStatus=" + acc.turnStatus
                    + ", executionState=" + info.executionState() + ", turnError=" + acc.turnError);
        }
        if (info.displayStatus() != TaskDisplayStatus.COMPLETED) {
            throw new AssertionError("displayStatus expected COMPLETED but was " + info.displayStatus());
        }

        ReportService.ReportOutcome outcome = handle.reports.deliver(acc.taskId);
        acc.deliveryOutcome = outcome;
        if (!outcome.delivered()) {
            throw new AssertionError("ReportService.deliver failed: " + outcome.code() + " " + outcome.reason());
        }
        handle.control.syncAndGetDisplay(acc.taskId);
        TaskFullSnapshot snap = handle.projection.readSnapshot(OWNER_ID, acc.taskId);
        acc.deliveryState = snap.deliveryState();
        acc.displayStatus = snap.displayStatus();
        acc.executionState = snap.executionState();
        if (!"DELIVERED".equals(acc.deliveryState) || !"COMPLETED".equals(acc.displayStatus)) {
            throw new AssertionError("After deliver, deliveryState=" + acc.deliveryState
                    + " displayStatus=" + acc.displayStatus);
        }

        boolean expectConfirmed = "T16-B".equals(caseId);
        if (expectConfirmed) {
            InteractionConfirmationSnapshot cs = handle.bridge.confirmation(acc.taskId).orElse(null);
            String source = cs != null && cs.reviewInput() != null
                    ? cs.reviewInput().thresholdSource().name() : acc.thresholdSource;
            Integer threshold = cs != null && cs.reviewInput() != null
                    ? cs.reviewInput().threshold() : acc.confirmedThreshold;
            acc.thresholdSource = source;
            acc.confirmedThreshold = threshold;
            if (!ThresholdSource.CONFIRMED_INTERACTION.name().equals(source)
                    || !Integer.valueOf(2).equals(threshold)) {
                throw new AssertionError("Expected CONFIRMED_INTERACTION threshold=2, got "
                        + source + " / " + threshold);
            }
            if (acc.initialTurnId == null || !acc.initialTurnId.equals(acc.turnId)) {
                throw new AssertionError("T16-B turnId changed: initial=" + acc.initialTurnId
                        + " final=" + acc.turnId);
            }
            if (acc.runCount < 2) {
                throw new AssertionError("T16-B runCount expected >= 2, got " + acc.runCount);
            }
        } else {
            acc.thresholdSource = ThresholdSource.EXPLICIT_INPUT.name();
            acc.confirmedThreshold = "T16-A".equals(caseId) ? 2 : 4;
        }

        List<ReviewDeliveryValidator.ToolEvidence> evidence =
                handle.bridge.evidenceLedger().evidence(acc.taskId);
        boolean hasLookup = evidence.stream().anyMatch(e -> "lookup_batch".equals(e.name()));
        boolean hasCheck = evidence.stream().anyMatch(e -> "check_batch".equals(e.name()));
        if (evidence.size() < 2 || !hasLookup || !hasCheck) {
            throw new MissingToolEvidenceException("Insufficient real tool evidence: count="
                    + evidence.size() + " lookup=" + hasLookup + " check=" + hasCheck);
        }
        acc.reviewEvidenceRows = readReviewEvidenceRows(handle.db, acc.taskId);
        if (acc.reviewEvidenceRows < 2) {
            throw new MissingToolEvidenceException("review_evidence rows < 2: " + acc.reviewEvidenceRows);
        }

        Path reportFile = handle.reports.publisher().targetFileFor(outcome.physicalName());
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(reportFile);
        } catch (IOException e) {
            throw new AssertionError("Published report not readable: " + reportFile, e);
        }
        String digest = DeterministicReportBuilder.sha256Hex(bytes);
        if (!digest.equals(outcome.digest())) {
            throw new AssertionError("Report SHA-256 mismatch: " + digest + " != " + outcome.digest());
        }
        acc.artifactId = outcome.artifactId();
        acc.artifactPhysicalName = outcome.physicalName();
        acc.artifactSha256 = digest;
        acc.artifactSize = bytes.length;
        acc.publishedReportPath = reportFile.toAbsolutePath().toString();

        String md = new String(bytes, StandardCharsets.UTF_8);
        acc.reportChecks = verifyReportMarkdown(md, caseId);
        if (!acc.reportChecks.passed) {
            throw new AssertionError("Report content verification failed: " + acc.reportChecks.failures);
        }

        ReportVerificationGate.GateDecision gateDecision = evaluateGateDirect(handle, task, evidence);
        acc.gateSevenChecks = Map.of(
                "allowed", gateDecision.allowed(),
                "failedCondition", gateDecision.failedCondition(),
                "code", gateDecision.code(),
                "reason", gateDecision.reason(),
                "allSevenPassed", gateDecision.allowed());
        if (!gateDecision.allowed()) {
            throw new AssertionError("ReportVerificationGate seven checks failed: "
                    + gateDecision.failedCondition() + " " + gateDecision.code());
        }
        // Re-deliver idempotency & digest stability check.
        ReportService.ReportOutcome again = handle.reports.deliver(acc.taskId);
        if (!again.delivered() || !digest.equals(again.digest())) {
            throw new AssertionError("Report re-delivery not idempotent / digest drifted");
        }
        acc.artifactSha256 = digest;
        acc.reportExcerpt = excerpt(md, 500);
    }

    @SuppressWarnings("SqlNoDataSourceInspection")
    private static int readReviewEvidenceRows(BusinessDatabase db, String taskId) {
        return db.readExecutor().query(c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT count(*) FROM review_evidence WHERE task_id=?")) {
                ps.setString(1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? rs.getInt(1) : 0;
                }
            } catch (Exception e) {
                return 0;
            }
        });
    }

    private record ReportChecks(boolean passed, List<String> failures, List<String> checks) {}

    private static ReportChecks verifyReportMarkdown(String md, String caseId) {
        List<String> checks = new ArrayList<>();
        List<String> failures = new ArrayList<>();
        java.util.function.BiConsumer<Boolean, String> check = (ok, name) -> {
            checks.add(name + "=" + (ok ? "PASS" : "FAIL"));
            if (!ok) failures.add(name);
        };
        check.accept(md.contains("B01"), "batchId-B01");
        check.accept(md.contains("v1"), "dataVersion-v1");
        check.accept(md.contains("扫描总数: 4 条") || md.contains("扫描 4 条"), "scanned-4");
        if ("T16-C".equals(caseId)) {
            check.accept(md.contains("threshold: 4"), "threshold-4");
            check.accept(md.contains("异常总数: 0 条") || md.contains("异常 0 条"), "anomaly-0");
            check.accept(!md.contains("| R03 |") && !md.contains("| R04 |"), "no-R03-R04-rows");
            check.accept(md.contains("无异常记录"), "explicit-zero-anomaly-text");
        } else {
            check.accept(md.contains("threshold: 2"), "threshold-2");
            check.accept(md.contains("异常总数: 2 条") || md.contains("异常 2 条"), "anomaly-2");
            check.accept(md.contains("R03") && md.contains("R04"), "contains-R03-R04");
            check.accept(md.contains("| R03 |") && md.contains("| R04 |"), "anomaly-rows-R03-R04");
        }
        check.accept(!md.contains("\r"), "utf8-lf-only");
        return new ReportChecks(failures.isEmpty(), failures, checks);
    }

    private static ReportVerificationGate.GateDecision evaluateGateDirect(
            RuntimeHandle handle, TaskRecord task, List<ReviewDeliveryValidator.ToolEvidence> evidence) {
        BatchDataset dataSource = BatchDataset.b01V1();
        boolean unknownPending = "UNKNOWN".equals(task.blockReason())
                || "NATIVE_TOOL_RECONCILIATION".equals(task.blockReason());
        local.agentpannel.review.ReviewInput input;
        local.agentpannel.review.ReviewInput frozen = null;
        String expectedRef = null;
        InteractionConfirmationSnapshot snap = handle.bridge.confirmation(task.taskId()).orElse(null);
        if (snap != null && snap.state() == InteractionConfirmationState.CONFIRMED
                && snap.reviewInput() != null) {
            input = snap.reviewInput();
            frozen = input;
            expectedRef = input.confirmationRef();
        } else {
            input = local.agentpannel.review.ReviewInput.explicit(
                    task.taskId(), task.inputRevision(), task.definitionVersion(),
                    task.batchId(), task.dataVersion(), task.explicitThreshold());
        }
        TurnView view = handle.bridge.turn(task.taskId()).status();
        return handle.reports.gate().evaluate(new ReportVerificationGate.Builder(
                        task.taskId(), task.turnId(), dataSource)
                .definitionVersion(task.definitionVersion())
                .inputRevision(task.inputRevision())
                .turnSucceeded(view.status() == TurnStatus.SUCCEEDED)
                .turnCancelled(view.cancellationRequested())
                .cancelFenceActive(!handle.bridge.hasExecutionPermission(task.taskId()))
                .reviewInput(input)
                .frozenConfirmationInput(frozen)
                .expectedConfirmationRef(expectedRef)
                .evidence(evidence)
                .executionResolver(toolCallId -> {
                    var tc = handle.bridge.turn(task.taskId()).getToolCall(toolCallId);
                    if (tc == null || tc.origin() == null) return null;
                    var run = handle.bridge.turn(task.taskId()).getRun(tc.origin().runId());
                    if (run == null) return null;
                    String appliedRun = tc.appliedAt() != null ? tc.appliedAt().runId() : null;
                    return new ReviewDeliveryValidator.ResolvedToolExecution(run.turnId(), run.runId(), appliedRun);
                })
                .unknownReconciliationPending(unknownPending)
                .build());
    }

    private static final class MissingToolEvidenceException extends AssertionError {
        MissingToolEvidenceException(String message) {
            super(message);
        }
    }

    private static String classifyAttribution(
            Throwable failure,
            ScenarioAccumulator acc,
            String summary) {
        String lower = summary.toLowerCase(Locale.ROOT);
        Integer httpStatus = findHttpStatus(failure);
        if (isTimeoutSummary(lower)) {
            return "TIMEOUT_OR_NETWORK";
        }
        if (httpStatus != null) {
            return "ENDPOINT_COMPATIBILITY";
        }
        // Turn SUCCEEDED without complete tool evidence is a model behavior issue, not a platform defect.
        if ("SUCCEEDED".equals(acc.turnStatus)
                && (!acc.hasLookupEvidence || !acc.hasCheckEvidence || acc.toolEvidenceCount < 2)) {
            if (acc.toolEvidenceCount > 0 || hasToolArgumentFailure(acc)) {
                return "MODEL_BAD_TOOL_ARGS";
            }
            return "MODEL_NO_TOOL_CALL";
        }
        if (failure instanceof MissingToolEvidenceException
                || lower.contains("insufficient real tool evidence")
                || lower.contains("review_evidence rows")) {
            return "MODEL_BAD_TOOL_ARGS";
        }
        if (acc.turnStatus != null && !"SUCCEEDED".equals(acc.turnStatus)) {
            if (lower.contains("openai") || lower.contains("sse") || lower.contains("http ")
                    || lower.contains("stream") || lower.contains("model")
                    || lower.contains("transport")) {
                return "ENDPOINT_COMPATIBILITY";
            }
            return "FRAMEWORK_SCHEDULING";
        }
        if (acc.toolEvidenceCount == 0 && acc.modelCalls.isEmpty()) {
            return "ENDPOINT_COMPATIBILITY";
        }
        if (failure instanceof IOException
                || containsCauseType(failure, SocketTimeoutException.class)
                || containsCauseType(failure, ConnectException.class)) {
            return "TIMEOUT_OR_NETWORK";
        }
        return "PLATFORM_DEFECT";
    }

    private static boolean hasToolArgumentFailure(ScenarioAccumulator acc) {
        for (Map<String, Object> row : acc.toolEvidenceList) {
            if (!"SUCCESS".equals(row.get("state")) && row.get("name") != null) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTimeoutSummary(String lower) {
        return lower.contains("timed out") || lower.contains("timeout") || lower.contains("超时");
    }

    private static boolean containsCauseType(Throwable t, Class<?> type) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (type.isInstance(c)) return true;
            if (c == c.getCause()) break;
        }
        return false;
    }

    @SuppressWarnings("ClassCanBeRecord")
    private static final class RuntimeHandle implements AutoCloseable {
        final Path workspace;
        final T16LiveModelObserver observer;
        final WorkspaceLock lock;
        final BusinessDatabase db;
        final AgentScopeBridge bridge;
        final TaskService tasks;
        final TaskControlService control;
        final DualCursorProjectionService projection;
        final ReportService reports;
        final TaskArtifactService artifacts;
        final FrameworkEventBridgePump pump;

        private RuntimeHandle(
                Path workspace,
                T16LiveModelObserver observer,
                WorkspaceLock lock,
                BusinessDatabase db,
                AgentScopeBridge bridge,
                TaskService tasks,
                TaskControlService control,
                DualCursorProjectionService projection,
                ReportService reports,
                TaskArtifactService artifacts,
                FrameworkEventBridgePump pump) {
            this.workspace = workspace;
            this.observer = observer;
            this.lock = lock;
            this.db = db;
            this.bridge = bridge;
            this.tasks = tasks;
            this.control = control;
            this.projection = projection;
            this.reports = reports;
            this.artifacts = artifacts;
            this.pump = pump;
        }

        static RuntimeHandle open(
                Path ws, T16LiveModelObserver model, CredentialLeakScanner scanner) {
            WorkspaceLock lock = null;
            BusinessDatabase db = null;
            AgentScopeBridge bridge = null;
            TaskService tasks = null;
            TaskControlService control = null;
            try {
                lock = WorkspaceLock.acquire(ws);
                db = BusinessDatabase.open(ws);
                db.migrate();
                BatchDataset dataSource = BatchDataset.b01V1();
                BusinessBatchValidator validator =
                        (batchId, requestedDataVersion) ->
                                dataSource.lookup(batchId, requestedDataVersion).dataVersion();
                AgentScopeBridgeConfig bridgeConfig = new AgentScopeBridgeConfig(
                        ws.resolve("durable"), ws.resolve("agent-workspace"), ws.resolve("app"),
                        Duration.ofSeconds(5), 100, 2, false);
                bridge = AgentScopeBridge.openSqlite(db, bridgeConfig, model, dataSource);
                bridge.setAvailableDefinitionVersions(Set.of(AgentDefinition.DEFINITION_VERSION));
                final AgentScopeBridge bridgeRef = bridge;
                control = new TaskControlService(db, bridge, new CommandDispatcher(8));
                tasks = new TaskService(db, bridge, dataSource, validator);
                ClientEventBroadcaster broadcaster = new ClientEventBroadcaster();
                DualCursorProjectionService projection = new DualCursorProjectionService(
                        db, bridge, broadcaster, System.getenv("APP_MODEL_API_KEY"));
                tasks.attachProjectionAndControl(projection, control);
                ReportService reports = new ReportService(
                        db, () -> bridgeRef, dataSource, tasks, scanner, false);
                TaskArtifactService artifacts = new TaskArtifactService(db, tasks, reports);
                StartupRecoveryCoordinator recovery = new StartupRecoveryCoordinator(
                        db, () -> bridgeRef, tasks, control);
                recovery.attachArtifactRecoveryHook(reports::recoverPendingOnStartup);
                recovery.recoverAll(lock.isValid(), BusinessSchemaMigrator.CURRENT_VERSION);
                FrameworkEventBridgePump pump = new FrameworkEventBridgePump(
                        projection, bridge, tasks, control, artifacts);
                for (TaskRecord task : tasks.listAllTasks()) {
                    if (task.turnId() != null) {
                        pump.track(task.taskId());
                    }
                }
                return new RuntimeHandle(
                        ws, model, lock, db, bridge, tasks, control, projection, reports, artifacts, pump);
            } catch (RuntimeException e) {
                if (control != null) control.close();
                if (tasks != null) tasks.close();
                if (bridge != null) bridge.close();
                if (db != null) db.close();
                if (lock != null) lock.close();
                throw e;
            }
        }

        @Override
        public void close() {
            try {
                pump.close();
            } catch (RuntimeException ignored) {
            }
            try {
                tasks.close();
            } catch (RuntimeException ignored) {
            }
            try {
                control.close();
            } catch (RuntimeException ignored) {
            }
            try {
                bridge.close();
            } catch (RuntimeException ignored) {
            }
            try {
                db.close();
            } catch (RuntimeException ignored) {
            }
            try {
                lock.close();
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static final class ScenarioAccumulator {
        final String caseId;
        String status = "FAILED";
        String attribution = "PLATFORM_DEFECT";
        String errorSummary;
        String failurePreservation;
        ModelRuntimeConfig restartConfig;
        String requestId;
        String answerRequestId;
        String taskId;
        String sessionId;
        String threadId = "main";
        String initialTurnId;
        String turnId;
        String interactionId;
        List<String> runIds = List.of();
        int runCount;
        String turnStatus = "UNKNOWN";
        String turnError;
        String executionState = "PENDING";
        String displayStatus = "ACCEPTED";
        String deliveryState = "NOT_READY";
        String thresholdSource;
        Integer confirmedThreshold;
        Integer confirmedThresholdFromSnapshot;
        String confirmationState;
        String inputRevision;
        String dataVersion = "v1";
        String definitionVersion;
        String artifactId;
        String artifactPhysicalName;
        String artifactSha256;
        long artifactSize;
        String publishedReportPath;
        String reportExcerpt;
        ReportService.ReportOutcome deliveryOutcome;
        TaskRecord taskRecord;
        Map<String, Object> pendingInteraction;
        Map<String, Object> manualIntervention;
        Map<String, Object> restartVerification;
        Map<String, Object> gateSevenChecks;
        ReportChecks reportChecks;
        long waitingEnteredMs;
        long durationMs;
        int reviewEvidenceRows;
        int toolEvidenceCount;
        boolean hasLookupEvidence;
        boolean hasCheckEvidence;
        String baseUrl;
        final AtomicLong callSequence = new AtomicLong();
        List<String> toolCallIds = List.of();
        List<String> executionIds = List.of();
        List<Map<String, Object>> toolEvidenceList = new ArrayList<>();
        Map<String, Long> toolCallCountsByName = new TreeMap<>();
        List<Map<String, Object>> modelCalls = List.of();
        List<Map<String, Object>> preRestartModelCalls;
        Map<String, Object> usageSummary = Map.of();

        ScenarioAccumulator(String caseId) {
            this.caseId = caseId;
        }

        Map<String, Object> toJson(CredentialLeakScanner scanner, ModelRuntimeConfig config) {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("caseId", caseId);
            map.put("status", status);
            map.put("attribution", attribution);
            map.put("errorSummary", errorSummary == null ? null : excerpt(errorSummary, 800));
            map.put("safeSummary", config.safeSummary());
            map.put("modelConfigSafeSummary", config.safeSummary());
            map.put("requestId", requestId);
            map.put("answerRequestId", answerRequestId);
            map.put("taskId", taskId);
            map.put("sessionId", sessionId);
            map.put("threadId", threadId);
            map.put("initialTurnId", initialTurnId);
            map.put("turnId", turnId);
            map.put("turnIdUnchanged", initialTurnId == null || initialTurnId.equals(turnId));
            map.put("runIds", runIds);
            map.put("runCount", runCount);
            map.put("interactionId", interactionId);
            map.put("toolCallIds", toolCallIds);
            map.put("executionIds", executionIds);
            List<String> platformExecutionRefs = new ArrayList<>();
            Set<String> seenPlatformRefs = new LinkedHashSet<>();
            for (Map<String, Object> row : toolEvidenceList) {
                Object tcId = row.get("toolCallId");
                if (tcId != null && !String.valueOf(tcId).isBlank()) {
                    Object runIdVal = row.get("runId");
                    String refRunId = runIdVal != null && !String.valueOf(runIdVal).isBlank()
                            ? String.valueOf(runIdVal) : "run-unbound";
                    String ref = "native:" + refRunId + ":" + tcId;
                    if (seenPlatformRefs.add(ref)) {
                        platformExecutionRefs.add(ref);
                    }
                }
            }
            map.put("platformExecutionRefs", platformExecutionRefs);
            map.put("frameworkExecutionIdNote", executionIds.isEmpty() && toolEvidenceCount > 0
                    ? "AgentScope v2.1.0-beta2 对非路由原生只读工具在 ToolExecutionView.executionId() 返回 null；"
                            + "独立执行引用见 platformExecutionRefs（native:<runId>:<toolCallId>）。"
                    : null);
            map.put("artifactId", artifactId);
            map.put("artifactPhysicalName", artifactPhysicalName);
            map.put("artifactSha256", artifactSha256);
            map.put("artifactSize", artifactSize);
            map.put("definitionVersion", definitionVersion);
            map.put("dataVersion", dataVersion);
            map.put("inputRevision", inputRevision);
            map.put("turnStatus", turnStatus);
            map.put("turnError", turnError == null ? null : excerpt(
                    scanner.redact(config.redact(turnError)), 800));
            map.put("executionState", executionState);
            map.put("displayStatus", displayStatus);
            map.put("deliveryState", deliveryState);
            map.put("thresholdSource", thresholdSource);
            map.put("confirmedThreshold", confirmedThreshold);
            map.put("confirmationState", confirmationState);
            map.put("toolEvidenceCount", toolEvidenceCount);
            map.put("reviewEvidenceRowCount", reviewEvidenceRows);
            map.put("hasLookupEvidence", hasLookupEvidence);
            map.put("hasCheckEvidence", hasCheckEvidence);
            map.put("toolCallCountsByName", toolCallCountsByName);
            map.put("toolEvidence", toolEvidenceList);
            map.put("modelCalls", modelCalls);
            map.put("usageSummary", usageSummary);
            map.put("totalUsage", usageSummary);
            map.put("costEstimate", "未知（模型单价未知）");
            map.put("pendingInteraction", pendingInteraction);
            map.put("manualIntervention", manualIntervention != null ? manualIntervention
                    : Map.of("performed", false, "description", "无（显式阈值，无人工确认）"));
            map.put("restartVerification", restartVerification);
            map.put("waitingEnteredMs", waitingEnteredMs == 0 ? "未进入等待" : waitingEnteredMs);
            map.put("durationMs", durationMs);
            map.put("outputExcerpt", reportExcerpt);
            map.put("reportChecks", reportChecks == null ? null : Map.of(
                    "passed", reportChecks.passed(),
                    "checks", reportChecks.checks(),
                    "failures", reportChecks.failures()));
            map.put("reportVerificationGateSevenChecks", gateSevenChecks);
            map.put("reportPath", publishedReportPath);
            map.put("archivedReportPath", "PASSED".equals(status)
                    ? "reports/" + caseId + "-report.md" : null);
            map.put("failurePreservation", failurePreservation != null
                    ? failurePreservation
                    : "场景通过；原始执行现场仍完整保留于 workspaces/" + caseId + "/。");
            map.put("realModelEndpointTest", isRemoteModelEndpoint(baseUrl));
            map.put("endpointKind", endpointKind(baseUrl));
            return map;
        }
    }

    private static Map<String, Object> configSummary(
            String baseUrl, String modelId, Path dataDir, String apiKey) {
        return ModelRuntimeConfig.fromValues(
                "live", baseUrl, modelId, dataDir.toString(), apiKey).safeSummary();
    }

    private static Map<String, Object> summarizeObserverUsage(List<Map<String, Object>> calls) {
        long known = 0;
        long unknown = 0;
        long inputSum = 0;
        long outputSum = 0;
        for (Map<String, Object> call : calls) {
            if (Boolean.TRUE.equals(call.get("usageKnown"))
                    && call.get("inputTokens") instanceof Number in
                    && call.get("outputTokens") instanceof Number out) {
                known++;
                inputSum += in.longValue();
                outputSum += out.longValue();
            } else {
                unknown++;
            }
        }
        boolean allKnown = unknown == 0 && known > 0;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("callCount", calls.size());
        m.put("knownCallCount", known);
        m.put("unknownCallCount", unknown);
        m.put("inputTokens", known == 0 ? "未知" : inputSum);
        m.put("outputTokens", known == 0 ? "未知" : outputSum);
        m.put("inputTokensDisplay", allKnown ? String.valueOf(inputSum)
                : (known == 0 ? "未知" : "部分已知合计 " + inputSum + "，含 " + unknown + " 次未知"));
        m.put("outputTokensDisplay", allKnown ? String.valueOf(outputSum)
                : (known == 0 ? "未知" : "部分已知合计 " + outputSum + "，含 " + unknown + " 次未知"));
        m.put("usageStatus", allKnown ? "KNOWN" : (known == 0 ? "UNKNOWN" : "PARTIAL"));
        m.put("usageLabel", allKnown ? "KNOWN" : "未知");
        m.put("cost", "未知");
        m.put("costLabel", "未知（单价未配置）");
        return m;
    }

    private static Map<String, Object> summarizeAllUsage(List<Map<String, Object>> results) {
        List<Map<String, Object>> allCalls = new ArrayList<>();
        for (Map<String, Object> r : results) {
            if (r.get("modelCalls") instanceof List<?> list) {
                for (Object item : list) {
                    if (item instanceof Map<?, ?> m) {
                        Map<String, Object> row = new LinkedHashMap<>();
                        for (var e : m.entrySet()) {
                            row.put(String.valueOf(e.getKey()), e.getValue());
                        }
                        allCalls.add(row);
                    }
                }
            }
        }
        return summarizeObserverUsage(allCalls);
    }

    private static void prepareFreshOutDir(Path outDir) {
        if (Files.exists(outDir)) {
            try (Stream<Path> stream = Files.list(outDir)) {
                if (stream.findAny().isPresent()) {
                    throw new IllegalStateException(
                            "Refusing to overwrite non-empty --out-dir (preserve first failure): " + outDir);
                }
            } catch (IOException e) {
                throw new IllegalStateException("Cannot inspect --out-dir: " + outDir, e);
            }
        }
        try {
            Files.createDirectories(outDir);
            Files.createDirectories(outDir.resolve("scenarios"));
            Files.createDirectories(outDir.resolve("reports"));
            Files.createDirectories(outDir.resolve("workspaces"));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot initialize --out-dir: " + outDir, e);
        }
    }

    private static void writeJson(Path path, Object value) {
        try {
            Files.createDirectories(path.getParent());
            byte[] bytes = MAPPER.writerWithDefaultPrettyPrinter().writeValueAsBytes(value);
            Files.write(path, bytes);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to write JSON " + path, e);
        }
    }

    private static void writeSha256Sums(Path outDir) {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(outDir)) {
            for (Path p : walk.filter(Files::isRegularFile).toList()) {
                if (!p.getFileName().toString().equals("SHA256SUMS.txt")) {
                    files.add(p);
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed walking out-dir for SHA256SUMS", e);
        }
        files.sort(java.util.Comparator.comparing(p ->
                outDir.relativize(p).toString().replace('\\', '/')));
        StringBuilder sb = new StringBuilder();
        for (Path p : files) {
            String rel = outDir.relativize(p).toString().replace('\\', '/');
            sb.append(sha256Hex(p)).append("  ").append(rel).append('\n');
        }
        try {
            Files.writeString(outDir.resolve("SHA256SUMS.txt"), sb.toString(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Failed writing SHA256SUMS.txt", e);
        }
    }

    private static String sha256Hex(Path file) {
        try {
            return DeterministicReportBuilder.sha256Hex(Files.readAllBytes(file));
        } catch (IOException e) {
            throw new IllegalStateException("SHA-256 read failed: " + file, e);
        }
    }

    private static void copyReportIfAvailable(
            Path outDir,
            Path ws,
            ScenarioAccumulator acc,
            CredentialLeakScanner scanner,
            ModelRuntimeConfig config) {
        try {
            String physical = acc.artifactPhysicalName;
            if (physical == null) {
                Path artifactDir = ws.resolve("artifacts");
                if (Files.isDirectory(artifactDir)) {
                    try (Stream<Path> s = Files.list(artifactDir)) {
                        Path found = s.filter(p -> Files.isRegularFile(p) && p.getFileName().toString().endsWith(".md"))
                                .sorted().findFirst().orElse(null);
                        if (found != null) {
                            physical = found.getFileName().toString();
                        }
                    }
                }
            }
            if (physical != null) {
                Path source = ws.resolve("artifacts").resolve(physical).normalize();
                if (source.startsWith(ws.resolve("artifacts").normalize()) && Files.isRegularFile(source)) {
                    byte[] raw = Files.readAllBytes(source);
                    String digest = DeterministicReportBuilder.sha256Hex(raw);
                    if (acc.artifactSha256 != null && !acc.artifactSha256.equals(digest)) {
                        return;
                    }
                    String text = scanner.redact(config.redact(new String(raw, StandardCharsets.UTF_8)));
                    Path dest = outDir.resolve("reports/" + acc.caseId + "-report.md");
                    Files.writeString(dest, text, StandardCharsets.UTF_8);
                    acc.artifactPhysicalName = physical;
                    acc.artifactSha256 = DeterministicReportBuilder.sha256Hex(
                            Files.readAllBytes(dest));
                }
            }
        } catch (Exception ignored) {
        }
    }

    private static Map<String, Object> scanWorkspaceForLeaks(
            Path outDir, CredentialLeakScanner scanner) throws Exception {
        List<Map<String, Object>> hits = new ArrayList<>();
        Set<Path> scannedFiles = new TreeSet<>(java.util.Comparator.comparing(Path::toString));

        Path scenariosDir = outDir.resolve("scenarios");
        if (Files.isDirectory(scenariosDir)) {
            try (Stream<Path> s = Files.list(scenariosDir)) {
                scannedFiles.addAll(
                        s.filter(p -> p.getFileName().toString().endsWith(".json")).toList());
            }
        }
        Path reportsDir = outDir.resolve("reports");
        if (Files.isDirectory(reportsDir)) {
            try (Stream<Path> s = Files.list(reportsDir)) {
                scannedFiles.addAll(
                        s.filter(p -> p.getFileName().toString().endsWith(".md")).toList());
            }
        }
        Path summaryFile = outDir.resolve("summary.json");
        if (Files.isRegularFile(summaryFile)) {
            scannedFiles.add(summaryFile);
        }
        Path workspaces = outDir.resolve("workspaces");
        if (Files.isDirectory(workspaces)) {
            try (Stream<Path> walk = Files.walk(workspaces)) {
                scannedFiles.addAll(walk.filter(Files::isRegularFile).toList());
            }
        }

        int sqliteTables = 0;
        int dbFiles = 0;
        for (Path file : scannedFiles) {
            if (file.toString().endsWith(".db") || file.toString().endsWith(".sqlite")
                    || file.toString().endsWith(".sqlite3")) {
                dbFiles++;
                sqliteTables += scanSqliteTextAndRaw(file, outDir, scanner, hits);
            } else {
                CredentialLeakScanner.ScanResult result = scanner.scanFile(file);
                if (!result.clean()) {
                    Map<String, Object> hit = new LinkedHashMap<>();
                    hit.put("file", outDir.relativize(file).toString().replace('\\', '/'));
                    hit.put("rules", result.findings().stream().map(
                            CredentialLeakScanner.Finding::ruleId).distinct().toList());
                    hits.add(hit);
                }
            }
        }

        Map<String, Object> report = new LinkedHashMap<>();
        report.put("ruleSummary", "registered APP_MODEL_API_KEY + literal + sk-token + bearer-token patterns");
        report.put("scannedFileCount", scannedFiles.size());
        report.put("scannedDatabaseFileCount", dbFiles);
        report.put("scannedSqliteTableCount", sqliteTables);
        report.put("hitCount", hits.size());
        report.put("hits", hits);
        report.put("clean", hits.isEmpty());
        return report;
    }

    @SuppressWarnings("SqlNoDataSourceInspection")
    private static int scanSqliteTextAndRaw(
            Path dbFile, Path outDir, CredentialLeakScanner scanner, List<Map<String, Object>> hits)
            throws Exception {
        int tables = 0;
        List<String> violations = new ArrayList<>();
        String url = "jdbc:sqlite:" + dbFile.toAbsolutePath() + "?open_mode=1";
        try (Connection conn = DriverManager.getConnection(url);
                Statement st = conn.createStatement()) {
            List<String> names = new ArrayList<>();
            try (ResultSet rs = st.executeQuery(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")) {
                while (rs.next()) {
                    names.add(rs.getString(1));
                }
            }
            for (String table : names) {
                tables++;
                String safeTable = table.replace("\"", "\"\"");
                try (ResultSet rs = st.executeQuery("SELECT * FROM \"" + safeTable + "\"")) {
                    int cols = rs.getMetaData().getColumnCount();
                    while (rs.next()) {
                        for (int col = 1; col <= cols; col++) {
                            String value = rs.getString(col);
                            if (value != null && !scanner.scan(value).clean()) {
                                violations.add("sqlite-table:" + table);
                            }
                        }
                    }
                }
            }
        }
        // Raw byte-string match across the entire database file too (catches non-UTF8/WAL remnants).
        CredentialLeakScanner.ScanResult raw = scanner.scanBytes(Files.readAllBytes(dbFile));
        if (!raw.clean()) {
            violations.add("sqlite-raw-bytes");
        }
        if (!violations.isEmpty()) {
            Map<String, Object> hit = new LinkedHashMap<>();
            hit.put("file", outDir.relativize(dbFile).toString().replace('\\', '/'));
            hit.put("rules", violations.stream().distinct().toList());
            hits.add(hit);
        }
        return tables;
    }

    private static List<Map<String, Object>> sanitizeMaps(
            List<Map<String, Object>> maps, ModelRuntimeConfig config, CredentialLeakScanner scanner) {
        String json;
        try {
            json = MAPPER.writeValueAsString(maps);
        } catch (IOException e) {
            return List.of();
        }
        String clean = scanner.redact(config.redact(json));
        try {
            return MAPPER.readValue(clean, new TypeReference<>() {});
        } catch (IOException e) {
            return List.of(Map.of("sanitizedError", "serialization failed"));
        }
    }

    private static TaskRecord taskRecord(RuntimeHandle handle, String taskId) {
        return handle.tasks.getTask(taskId).orElseThrow();
    }

    private static String newRequestId(String prefix) {
        return prefix + "-" + UUID.randomUUID();
    }

    private static String safeThrowableText(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause()) {
            sb.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage()).append(" | ");
            if (c == c.getCause()) break;
        }
        return sb.toString();
    }

    private static boolean isBlankMessage(Throwable t) {
        return t.getMessage() == null || t.getMessage().isBlank();
    }

    private static String excerpt(String text, int max) {
        if (text == null) return "";
        String single = text.replace('\r', ' ').replace('\n', ' ');
        return single.length() <= max ? single : single.substring(0, max);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }
}
