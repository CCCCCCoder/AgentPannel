package local.agentpannel.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import local.agentpannel.AgentPannelRuntimeConfiguration.AgentPannelRuntimeLifecycle;
import local.agentpannel.application.CreateTaskCommand;
import local.agentpannel.application.CreateTaskResult;
import local.agentpannel.application.TaskArtifactService;
import local.agentpannel.application.TaskControlService;
import local.agentpannel.application.TaskControlSupport;
import local.agentpannel.application.TaskService;
import local.agentpannel.observation.ClientEventRecord;
import local.agentpannel.observation.DualCursorProjectionService;
import local.agentpannel.observation.TaskFullSnapshot;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.CommandRecord;
import local.agentpannel.persistence.TaskCommandRepository;
import local.agentpannel.persistence.TaskRecord;
import local.agentpannel.review.BatchDataset;
import local.agentpannel.review.BatchLookup;
import local.agentpannel.review.ReviewException;
import local.agentpannel.runtime.agentscope.AgentDefinition;
import local.agentpannel.runtime.agentscope.FrameworkEventBridgePump;
import local.agentpannel.security.BootstrapSessionManager;
import local.agentpannel.security.LocalOriginPolicy;
import local.agentpannel.security.PrincipalProvider;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.InvalidCommandException;
import local.agentpannel.task.RevisionConflictException;
import local.agentpannel.task.SemanticValidationException;
import local.agentpannel.task.TaskNotFoundException;
import local.agentpannel.task.TaskToolSurface;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseCookie;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

@RestController
@RequestMapping("/api")
public class TaskApiController {
    private static final ObjectMapper CANONICAL_MAPPER =
            new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern REQUEST_ID_PATTERN = Pattern.compile("[A-Za-z0-9._:-]+");
    private static final Set<String> ALLOWED_ACTIONS = Set.of("pause", "resume", "cancel", "retrydelivery");

    private final LocalOriginPolicy originPolicy;
    private final BootstrapSessionManager sessions;
    private final PrincipalProvider principals;
    private final BusinessDatabase database;
    private final TaskService tasks;
    private final TaskControlService control;
    private final DualCursorProjectionService projection;
    private final TaskArtifactService artifacts;
    private final FrameworkEventBridgePump pump;
    private final AgentPannelRuntimeLifecycle lifecycle;
    private final TaskCommandRepository repository = new TaskCommandRepository();
    private final BatchDataset batchDataset = BatchDataset.b01V1();
    private final long heartbeatMs;

    public TaskApiController(
            LocalOriginPolicy originPolicy,
            BootstrapSessionManager sessions,
            PrincipalProvider principals,
            BusinessDatabase database,
            TaskService tasks,
            TaskControlService control,
            DualCursorProjectionService projection,
            TaskArtifactService artifacts,
            FrameworkEventBridgePump pump,
            AgentPannelRuntimeLifecycle lifecycle,
            @Value("${agentpannel.sse.heartbeat-ms:15000}") long heartbeatMs) {
        this.originPolicy = originPolicy;
        this.sessions = sessions;
        this.principals = principals;
        this.database = database;
        this.tasks = tasks;
        this.control = control;
        this.projection = projection;
        this.artifacts = artifacts;
        this.pump = pump;
        this.lifecycle = lifecycle;
        this.heartbeatMs = Math.max(500L, heartbeatMs);
    }

    @GetMapping("/bootstrap")
    public Mono<ResponseEntity<Map<String, Object>>> bootstrap(ServerHttpRequest request) {
        return Mono.fromCallable(() -> {
            LocalOriginPolicy.RequestSecurityContext ctx = WebRequestSecurityHelper.from(request);
            originPolicy.validateRequest(ctx);
            String existingSid = LocalOriginPolicy.extractSessionCookie(ctx.header("Cookie"));
            BootstrapSessionManager.LocalSession session = sessions.getOrCreateSession(existingSid);
            ResponseCookie cookie = ResponseCookie.from(BootstrapSessionManager.SESSION_COOKIE_NAME, session.sessionId())
                    .httpOnly(true).sameSite("Strict").path("/api").build();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("ownerId", principals.currentOwnerId());
            body.put("csrfToken", session.csrfToken());
            body.put("csrfHeader", BootstrapSessionManager.CSRF_HEADER_NAME);
            body.put("sessionCookie", BootstrapSessionManager.SESSION_COOKIE_NAME);
            body.put("capabilities", Map.of(
                    "sse", true,
                    "modelMode", lifecycle.modelMode(),
                    "definitionVersion", AgentDefinition.DEFINITION_VERSION));
            body.put("cursorSpec", Map.of("opaque", true, "headerPriority", "Last-Event-ID"));
            return ResponseEntity.ok()
                    .header(HttpHeaders.SET_COOKIE, cookie.toString())
                    .body(body);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @PostMapping("/tasks")
    public Mono<ResponseEntity<Map<String, Object>>> createTask(
            ServerHttpRequest request, @RequestBody(required = false) Map<String, Object> body) {
        return Mono.fromCallable(() -> {
            LocalOriginPolicy.RequestSecurityContext ctx = WebRequestSecurityHelper.from(request);
            String ownerId = originPolicy.validateWriteRequest(ctx, principals).ownerId();
            checkBodySize(body);

            // Step 2: structure (400)
            if (body == null) {
                throw new InvalidCommandException("request body is required");
            }
            String requestId = requireValidRequestId(body.get("requestId"));
            String batchId = requireNonBlankString(body.get("batchId"), "batchId");
            String goal = requireNonBlankString(body.get("goal"), "goal");
            Integer threshold = null;
            if (body.get("threshold") != null) {
                threshold = requireInteger(body.get("threshold"), "threshold");
            }

            // Step 4: same-key idempotency before semantic/batch checks (409 on mismatch, 202 replay)
            CommandRecord prior = database.readExecutor().query(
                    c -> repository.findCommand(c, ownerId, requestId).orElse(null));
            if (prior != null) {
                TaskRecord priorTask = tasks.getTask(prior.taskId()).orElse(null);
                boolean same = "CREATE_TASK".equals(prior.kind())
                        && priorTask != null
                        && Objects.equals(batchId, prior.targetId())
                        && Objects.equals(batchId, priorTask.batchId())
                        && Objects.equals(goal, priorTask.goal())
                        && Objects.equals(threshold, priorTask.explicitThreshold());
                if (!same) {
                    throw new CommandConflictException("requestId was already used with different parameters or target");
                }
                pump.track(priorTask.taskId());
                TaskFullSnapshot snap = readOwnedSnapshotWithSync(ownerId, priorTask.taskId(), priorTask);
                return ResponseEntity.status(HttpStatus.ACCEPTED)
                        .body(createResponse(requestId, priorTask.taskId(), prior.state(), snap, true));
            }

            // Step 7: threshold range (422) and T02-A batch existence (422 ENTRY_VALIDATION)
            if (threshold != null && (threshold < 0 || threshold > 10_000)) {
                throw new SemanticValidationException("threshold must be between 0 and 10000");
            }
            BatchLookup found;
            try {
                found = batchDataset.lookup(batchId, BatchDataset.B01_VERSION);
            } catch (ReviewException e) {
                if (e.code() == ReviewException.Code.NOT_FOUND) {
                    throw e;
                }
                throw e;
            }
            String dataVersion = found.dataVersion();

            CreateTaskResult created = tasks.createTask(new CreateTaskCommand(
                    ownerId, requestId, batchId, dataVersion, threshold, goal,
                    threshold == null ? TaskToolSurface.ASK_THRESHOLD : TaskToolSurface.REVIEW_ONLY));
            pump.track(created.taskId());
            pump.trigger(created.taskId());
            TaskRecord task = tasks.getTask(created.taskId()).orElse(null);
            TaskFullSnapshot snap = readOwnedSnapshotWithSync(ownerId, created.taskId(), task);
            CommandRecord freshCmd = database.readExecutor().query(
                    c -> repository.findCommand(c, ownerId, requestId).orElse(null));
            String commandState = freshCmd != null ? freshCmd.state() : created.commandState();
            return ResponseEntity.status(HttpStatus.ACCEPTED)
                    .body(createResponse(requestId, created.taskId(), commandState, snap, false));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/commands/{requestId}")
    public Mono<ResponseEntity<Map<String, Object>>> command(
            ServerHttpRequest request, @PathVariable("requestId") String requestId) {
        return Mono.fromCallable(() -> {
            originPolicy.validateRequest(WebRequestSecurityHelper.from(request));
            String ownerId = principals.currentOwnerId();
            CommandRecord cmd = database.readExecutor().query(
                    c -> repository.findCommand(c, ownerId, requestId).orElse(null));
            if (cmd == null) {
                throw TaskNotFoundException.generic();
            }
            TaskRecord task = tasks.getTask(cmd.taskId()).orElse(null);
            if (task == null || !ownerId.equals(task.ownerId())) {
                throw TaskNotFoundException.generic();
            }
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("requestId", cmd.requestId());
            out.put("taskId", cmd.taskId());
            out.put("kind", cmd.kind());
            out.put("state", cmd.state());
            out.put("resultRef", cmd.resultRef());
            out.put("snapshotUrl", "/api/tasks/" + cmd.taskId());
            out.put("createdAt", cmd.createdAt());
            out.put("updatedAt", cmd.updatedAt());
            return ResponseEntity.ok(out);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/tasks")
    public Mono<ResponseEntity<Map<String, Object>>> listTasks(
            ServerHttpRequest request,
            @RequestParam(name = "limit", required = false) String limitRaw,
            @RequestParam(name = "cursor", required = false) String cursor) {
        return Mono.fromCallable(() -> {
            originPolicy.validateRequest(WebRequestSecurityHelper.from(request));
            int limit = 20;
            if (limitRaw != null && !limitRaw.isBlank()) {
                try {
                    limit = Integer.parseInt(limitRaw);
                } catch (NumberFormatException e) {
                    throw new InvalidCommandException("limit must be an integer");
                }
                if (limit < 1 || limit > 100) {
                    throw new InvalidCommandException("limit must be between 1 and 100");
                }
            }
            String ownerId = principals.currentOwnerId();
            var page = projection.listTasks(ownerId, limit, cursor, true);
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("items", page.items());
            out.put("nextCursor", page.nextPageCursor());
            return ResponseEntity.ok(out);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/tasks/{id}")
    public Mono<ResponseEntity<TaskFullSnapshot>> snapshot(
            ServerHttpRequest request, @PathVariable("id") String taskId) {
        return Mono.fromCallable(() -> {
            originPolicy.validateRequest(WebRequestSecurityHelper.from(request));
            String ownerId = principals.currentOwnerId();
            TaskRecord task = ownedTask(ownerId, taskId);
            return ResponseEntity.ok(readOwnedSnapshotWithSync(ownerId, taskId, task));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping(value = "/tasks/{id}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Mono<ResponseEntity<Flux<ServerSentEvent<Object>>>> events(
            ServerHttpRequest request,
            @PathVariable("id") String taskId,
            @RequestParam(name = "after", required = false) String after) {
        return Mono.fromCallable(() -> {
            LocalOriginPolicy.RequestSecurityContext ctx = WebRequestSecurityHelper.from(request);
            originPolicy.validateRequest(ctx);
            String ownerId = principals.currentOwnerId();
            ownedTask(ownerId, taskId);
            String lastEventId = ctx.header("Last-Event-ID");
            String effectiveCursor = lastEventId != null && !lastEventId.isBlank() ? lastEventId : after;
            pump.track(taskId);
            try {
                pump.syncBlocking(taskId);
            } catch (RuntimeException ignored) {
            }
            final String cursor = effectiveCursor;
            DualCursorProjectionService.EventBatch check = readFirstEventBatch(ownerId, taskId, cursor);
            if (check.resyncRequired()) {
                TaskFullSnapshot snapshot = check.snapshot();
                TaskFullSnapshot latest = snapshot != null ? snapshot : projection.readSnapshot(ownerId, taskId);
                ServerSentEvent<Object> resync = ServerSentEvent.<Object>builder()
                        .id(latest.clientCursor())
                        .event("resync")
                        .data(map("reason", "CURSOR_EXPIRED",
                                "snapshotUrl", "/api/tasks/" + taskId,
                                "snapshot", latest))
                        .build();
                return ResponseEntity.ok()
                        .contentType(MediaType.TEXT_EVENT_STREAM)
                        .body(Flux.just(resync));
            }
            Flux<ServerSentEvent<Object>> body = buildEventFlux(ownerId, taskId, cursor);
            return ResponseEntity.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .header("Cache-Control", "no-cache")
                    .body(body);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @PostMapping("/tasks/{id}/inputs")
    public Mono<ResponseEntity<Map<String, Object>>> appendInput(
            ServerHttpRequest request,
            @PathVariable("id") String taskId,
            @RequestBody(required = false) Map<String, Object> body) {
        return Mono.fromCallable(() -> {
            LocalOriginPolicy.RequestSecurityContext ctx = WebRequestSecurityHelper.from(request);
            originPolicy.validateWriteRequest(ctx, principals);
            checkBodySize(body);
            if (body == null) {
                throw new InvalidCommandException("request body is required");
            }
            String requestId = requireValidRequestId(body.get("requestId"));
            Long observedRevision = body.get("observedRevision") == null
                    ? null : requireLong(body.get("observedRevision"), "observedRevision");
            Object textRaw = body.get("text");
            if (!(textRaw instanceof String text)) {
                throw new InvalidCommandException("text must be a string");
            }
            TaskRecord owned = ownedTask(principals.currentOwnerId(), taskId);
            CommandRecord prior = findCommand(principals.currentOwnerId(), requestId);
            if (prior != null) {
                boolean textMatches = prior.payloadRef() != null && readStoredPayload(prior.payloadRef())
                        .map(m -> Objects.equals(m.get("text"), text)).orElse(false);
                if (!"APPEND_INPUT".equals(prior.kind()) || !taskId.equals(prior.taskId()) || !textMatches) {
                    throw new CommandConflictException("requestId was already used for a different supplement");
                }
                return ResponseEntity.status(HttpStatus.ACCEPTED).body(commandAcceptedMap(prior, true));
            }
            if (observedRevision == null) {
                throw new InvalidCommandException("observedRevision is required for existing-task commands");
            }
            if (observedRevision.longValue() != owned.revision()) {
                throw new RevisionConflictException("stale observedRevision", owned.revision(), "/api/tasks/" + taskId);
            }
            if (text.isBlank()) {
                throw new SemanticValidationException("supplement text must be a non-blank string");
            }
            String lower = text.toLowerCase(java.util.Locale.ROOT);
            if (lower.contains("batchid") || text.contains("换批次") || text.contains("修改批次")
                    || lower.matches(".*(阈值改|把阈值|修改阈值|threshold\\s*[:=]).*")) {
                throw new SemanticValidationException("supplement cannot modify batchId or confirmed threshold");
            }
            TaskControlService.ControlCommandResult result = control.appendInput(
                    owned.ownerId(), taskId, requestId, observedRevision, text);
            pump.track(taskId);
            pump.trigger(taskId);
            return ResponseEntity.status(HttpStatus.ACCEPTED).body(controlResultMap(result, false));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @PostMapping("/tasks/{id}/interactions/{iid}/answers")
    public Mono<ResponseEntity<Map<String, Object>>> answerInteraction(
            ServerHttpRequest request,
            @PathVariable("id") String taskId,
            @PathVariable("iid") String interactionId,
            @RequestBody(required = false) Map<String, Object> body) {
        return Mono.fromCallable(() -> {
            LocalOriginPolicy.RequestSecurityContext ctx = WebRequestSecurityHelper.from(request);
            String ownerId = originPolicy.validateWriteRequest(ctx, principals).ownerId();
            checkBodySize(body);
            // Step 2: structure (400)
            if (body == null) {
                throw new InvalidCommandException("request body is required");
            }
            String requestId = requireValidRequestId(body.get("requestId"));
            String turnId = requireNonBlankString(body.get("turnId"), "turnId");
            Object answerRaw = body.get("answer");
            if (!(answerRaw instanceof Map<?, ?> answerMap)) {
                throw new InvalidCommandException("answer must be a JSON object");
            }
            Map<String, Object> answer = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : answerMap.entrySet()) {
                if (entry.getKey() instanceof String key) {
                    answer.put(key, entry.getValue());
                }
            }
            Object thresholdObj = answer.get("threshold");
            if (!(thresholdObj instanceof Integer || thresholdObj instanceof Long
                    || thresholdObj instanceof Short || thresholdObj instanceof Byte)) {
                throw new InvalidCommandException("answer.threshold must be an integer");
            }
            Long observedRevision = body.get("observedRevision") == null
                    ? null : requireLong(body.get("observedRevision"), "observedRevision");

            // Step 3: ownership of task AND interactionId belonging to task (404 BEFORE idempotency/semantic)
            TaskRecord owned = ownedTask(ownerId, taskId);
            Boolean interactionBelongs = database.readExecutor().query(c -> {
                try (var ps = c.prepareStatement("SELECT 1 FROM interaction WHERE task_id=? AND interaction_id=?")) {
                    ps.setString(1, taskId);
                    ps.setString(2, interactionId);
                    try (var rs = ps.executeQuery()) {
                        return rs.next();
                    }
                }
            });
            if (!Boolean.TRUE.equals(interactionBelongs)) {
                throw TaskNotFoundException.generic();
            }

            // Step 4: same-key idempotency (payloadHash excludes observedRevision)
            Map<String, Object> payloadForHash = new LinkedHashMap<>();
            payloadForHash.put("threshold", ((Number) thresholdObj).intValue());
            String hashWithInteraction = hashPayload("ANSWER_INTERACTION", payloadForHash, interactionId);
            String hashWithoutInteraction = hashPayload("ANSWER_INTERACTION", payloadForHash, null);
            String internalAnswerHash = internalAnswerHash(thresholdObj);
            CommandRecord prior = findCommand(ownerId, requestId);
            if (prior != null) {
                boolean targetMatches = interactionId.equals(prior.targetId())
                        || (taskId.equals(prior.targetId()) && interactionMatchesTurn(taskId, interactionId, owned.turnId()));
                boolean hashMatches = hashWithInteraction.equals(prior.payloadHash())
                        || hashWithoutInteraction.equals(prior.payloadHash())
                        || internalAnswerHash.equals(prior.payloadHash());
                if (!"ANSWER_INTERACTION".equals(prior.kind()) || !taskId.equals(prior.taskId())
                        || !targetMatches || !hashMatches) {
                    throw new CommandConflictException("requestId was already used with a different answer");
                }
                TaskControlService.ControlCommandResult replay =
                        control.answerInteraction(ownerId, taskId, requestId, null, Map.of("threshold", ((Number) thresholdObj).intValue()));
                return ResponseEntity.status(HttpStatus.ACCEPTED).body(controlResultMap(replay, true));
            }

            // Step 5: turnId & interaction binding (409)
            String boundTurn = database.readExecutor().query(c -> {
                try (var ps = c.prepareStatement("SELECT turn_id FROM interaction WHERE task_id=? AND interaction_id=?")) {
                    ps.setString(1, taskId);
                    ps.setString(2, interactionId);
                    try (var rs = ps.executeQuery()) {
                        return rs.next() ? rs.getString(1) : null;
                    }
                }
            });
            if (!turnId.equals(boundTurn) || owned.turnId() == null || !turnId.equals(owned.turnId())) {
                throw new CommandConflictException("turnId or interaction target does not match original Turn");
            }

            // Step 6: observedRevision (400 missing, 409 stale)
            if (observedRevision == null) {
                throw new InvalidCommandException("observedRevision is required for existing-task commands");
            }
            if (observedRevision.longValue() != owned.revision()) {
                throw new RevisionConflictException(
                        "stale observedRevision " + observedRevision + "; currentRevision=" + owned.revision(),
                        owned.revision(), "/api/tasks/" + taskId);
            }

            // Step 7: semantic (422, strict ThresholdAnswerSchema) before state/slot conflict (409)
            int threshold = TaskControlSupport.validateThresholdPayload(answer);
            if ("CANCELED".equals(owned.cancelStatus()) || "CANCELING".equals(owned.executionState())) {
                throw new CommandConflictException("cannot answer a cancelled task");
            }

            TaskControlService.ControlCommandResult result = control.answerInteraction(
                    ownerId, taskId, requestId, observedRevision, Map.of("threshold", threshold));
            pump.track(taskId);
            pump.trigger(taskId);
            return ResponseEntity.status(HttpStatus.ACCEPTED).body(controlResultMap(result, false));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @PostMapping("/tasks/{id}/actions")
    public Mono<ResponseEntity<Map<String, Object>>> action(
            ServerHttpRequest request,
            @PathVariable("id") String taskId,
            @RequestBody(required = false) Map<String, Object> body) {
        return Mono.fromCallable(() -> {
            LocalOriginPolicy.RequestSecurityContext ctx = WebRequestSecurityHelper.from(request);
            String ownerId = originPolicy.validateWriteRequest(ctx, principals).ownerId();
            checkBodySize(body);
            if (body == null) {
                throw new InvalidCommandException("request body is required");
            }
            String requestId = requireValidRequestId(body.get("requestId"));
            String actionRaw = requireNonBlankString(body.get("action"), "action");
            String kind = normalizeActionKind(actionRaw);
            Long observedRevision = body.get("observedRevision") == null
                    ? null : requireLong(body.get("observedRevision"), "observedRevision");

            TaskRecord owned = ownedTask(ownerId, taskId);
            String payloadHash = hashPayload(kind, Map.of(), taskId);
            CommandRecord prior = findCommand(ownerId, requestId);
            if (prior != null) {
                boolean hashOk = payloadHash.equals(prior.payloadHash())
                        || internalActionHash(kind, taskId).equals(prior.payloadHash());
                if (!kind.equals(prior.kind()) || !taskId.equals(prior.taskId()) || !hashOk) {
                    throw new CommandConflictException("requestId was already used with a different action");
                }
            } else {
                if (observedRevision == null) {
                    throw new InvalidCommandException("observedRevision is required for existing-task commands");
                }
                if (observedRevision.longValue() != owned.revision()) {
                    throw new RevisionConflictException("stale observedRevision", owned.revision(), "/api/tasks/" + taskId);
                }
            }

            if ("RETRY_DELIVERY".equals(kind)) {
                if (owned.turnId() == null) {
                    throw new CommandConflictException("task has no Turn to retry delivery");
                }
                if (prior != null) {
                    pump.track(taskId);
                    return ResponseEntity.status(HttpStatus.ACCEPTED).body(map(
                            "requestId", requestId,
                            "taskId", taskId,
                            "kind", kind,
                            "commandState", prior.state(),
                            "state", prior.state(),
                            "status", prior.state(),
                            "replayed", true,
                            "snapshotUrl", "/api/tasks/" + taskId));
                }
                local.agentpannel.delivery.ReportService reports = artifacts.reportService();
                local.agentpannel.delivery.ReportService.ReportOutcome retryOutcome =
                        reports != null ? reports.retryDelivery(taskId) : null;
                String state = retryOutcome != null && retryOutcome.delivered()
                        ? "APPLIED" : (retryOutcome != null && retryOutcome.conflict() ? "RECONCILING" : "ACCEPTED");
                String reason = retryOutcome != null ? retryOutcome.reason() : "delivery retry submitted";
                database.writer().submitInternal("http-retry-delivery-cmd", requestId, c -> {
                    if (repository.findCommand(c, ownerId, requestId).isEmpty()) {
                        long now = System.currentTimeMillis();
                        try (var ps = c.prepareStatement(
                                "INSERT INTO command(owner_id, request_id, task_id, kind, target_id, payload_hash, payload_ref, state, result_ref, created_at, updated_at) "
                                        + "VALUES (?,?,?, 'RETRY_DELIVERY', ?,?,?,?,?,?,?)")) {
                            ps.setString(1, ownerId);
                            ps.setString(2, requestId);
                            ps.setString(3, taskId);
                            ps.setString(4, taskId);
                            ps.setString(5, payloadHash);
                            ps.setString(6, "delivery-retry");
                            ps.setString(7, state);
                            ps.setString(8, reason);
                            ps.setLong(9, now);
                            ps.setLong(10, now);
                            ps.executeUpdate();
                        }
                    }
                    return null;
                });
                pump.track(taskId);
                pump.trigger(taskId);
                Map<String, Object> response = map(
                        "requestId", requestId,
                        "taskId", taskId,
                        "kind", kind,
                        "commandState", state,
                        "status", state,
                        "replayed", prior != null,
                        "snapshotUrl", "/api/tasks/" + taskId);
                if (retryOutcome != null) {
                    response.put("deliveryOutcome", retryOutcome);
                    if (retryOutcome.artifactId() != null) {
                        response.put("artifactId", retryOutcome.artifactId());
                    }
                }
                return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
            }

            TaskControlService.ControlCommandResult result = switch (kind) {
                case "PAUSE" -> control.pauseTask(ownerId, taskId, requestId, observedRevision);
                case "RESUME" -> control.resumeTask(ownerId, taskId, requestId, observedRevision);
                case "CANCEL" -> control.cancelTask(ownerId, taskId, requestId, observedRevision);
                default -> throw new InvalidCommandException("unsupported action");
            };
            pump.track(taskId);
            pump.trigger(taskId);
            return ResponseEntity.status(HttpStatus.ACCEPTED).body(controlResultMap(result, prior != null));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @GetMapping("/tasks/{id}/artifacts/{aid}")
    public Mono<ResponseEntity<byte[]>> downloadArtifact(
            ServerHttpRequest request,
            @PathVariable("id") String taskId,
            @PathVariable("aid") String artifactId) {
        return Mono.fromCallable(() -> {
            originPolicy.validateRequest(WebRequestSecurityHelper.from(request));
            String ownerId = principals.currentOwnerId();
            ownedTask(ownerId, taskId);
            TaskArtifactService.ArtifactDownload file = artifacts.readOwnedArtifact(ownerId, taskId, artifactId);
            return ResponseEntity.ok()
                    .header(HttpHeaders.CONTENT_TYPE, "text/markdown; charset=UTF-8")
                    .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + file.filename() + "\"")
                    .header("X-Content-SHA256", file.sha256())
                    .body(file.content());
        }).subscribeOn(Schedulers.boundedElastic());
    }

    // ================= Internal helpers (all invoked on boundedElastic or subscription worker) =================

    private DualCursorProjectionService.EventBatch readFirstEventBatch(String ownerId, String taskId, String cursor) {
        if (cursor == null || cursor.isBlank()) {
            return new DualCursorProjectionService.EventBatch(
                    List.of(), projection.readSnapshot(ownerId, taskId).clientCursor(), false, null);
        }
        try {
            return projection.readEventsAfter(ownerId, taskId, cursor, 1);
        } catch (RuntimeException error) {
            // Re-surface 404 if task vanished, otherwise propagate cursor error (400).
            throw error;
        }
    }

    private Flux<ServerSentEvent<Object>> buildEventFlux(String ownerId, String taskId, String afterCursor) {
        return Flux.<ServerSentEvent<Object>>create(sink -> {
            DualCursorProjectionService.CatchUpSubscription sub = projection.openCatchUpSubscription(
                    ownerId, taskId, afterCursor, record -> {
                        if (!sink.isCancelled()) {
                            sink.next(toSse(record));
                        }
                    });
            if (sub.resyncRequired()) {
                TaskFullSnapshot snap = sub.resyncSnapshot() != null
                        ? sub.resyncSnapshot() : projection.readSnapshot(ownerId, taskId);
                sink.next(ServerSentEvent.<Object>builder()
                        .id(snap.clientCursor())
                        .event("resync")
                        .data(map("reason", "CURSOR_EXPIRED",
                                "snapshotUrl", "/api/tasks/" + taskId, "snapshot", snap))
                        .build());
                sub.close();
                sink.complete();
                return;
            }
            reactor.core.Disposable interval = Flux.interval(Duration.ofMillis(heartbeatMs))
                    .onBackpressureDrop()
                    .subscribeOn(Schedulers.parallel())
                    .subscribe(tick -> {
                        if (!sink.isCancelled()) {
                            sink.next(ServerSentEvent.builder().comment("keepalive").build());
                        }
                    }, err -> sink.complete());
            sink.onDispose(() -> {
                interval.dispose();
                try {
                    sub.close();
                } catch (RuntimeException ignored) {
                }
            });
        }, reactor.core.publisher.FluxSink.OverflowStrategy.BUFFER)
                .publishOn(Schedulers.boundedElastic());
    }

    private static ServerSentEvent<Object> toSse(ClientEventRecord record) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("eventId", record.eventId());
        data.put("taskId", record.taskId());
        data.put("eventType", record.eventType());
        data.put("logicalMessageId", record.logicalMessageId());
        data.put("messageVersion", record.messageVersion());
        try {
            data.put("payload", MAPPER.readValue(record.payloadJson(), Object.class));
        } catch (Exception e) {
            data.put("payload", Map.of());
        }
        data.put("occurredAt", record.occurredAt());
        data.put("clientCursor", record.clientCursor());
        return ServerSentEvent.<Object>builder()
                .id(record.clientCursor())
                .event(record.eventType())
                .data(data)
                .build();
    }

    private TaskFullSnapshot readOwnedSnapshotWithSync(String ownerId, String taskId, TaskRecord knownTask) {
        TaskRecord task = knownTask != null ? knownTask : tasks.getTask(taskId).orElse(null);
        if (task == null || !ownerId.equals(task.ownerId())) {
            throw TaskNotFoundException.generic();
        }
        if (task.turnId() != null) {
            try {
                pump.track(taskId);
                pump.syncBlocking(taskId);
            } catch (RuntimeException ignored) {
            }
        }
        return projection.readSnapshot(ownerId, taskId);
    }

    private TaskRecord ownedTask(String ownerId, String taskId) {
        if (taskId == null || taskId.isBlank()) {
            throw TaskNotFoundException.generic();
        }
        TaskRecord task = tasks.getTask(taskId).orElse(null);
        if (task == null || !ownerId.equals(task.ownerId())) {
            throw TaskNotFoundException.generic();
        }
        return task;
    }

    private CommandRecord findCommand(String ownerId, String requestId) {
        return database.readExecutor().query(c -> repository.findCommand(c, ownerId, requestId).orElse(null));
    }

    private java.util.Optional<Map<String, Object>> readStoredPayload(String payloadRef) {
        try {
            java.nio.file.Path path = database.workspace().resolve(payloadRef).normalize();
            if (!path.startsWith(database.workspace().resolve("inputs")) || !java.nio.file.Files.isRegularFile(path)) {
                return java.util.Optional.empty();
            }
            Map<?, ?> raw = MAPPER.readValue(java.nio.file.Files.readString(path, java.nio.charset.StandardCharsets.UTF_8), Map.class);
            Map<String, Object> out = new LinkedHashMap<>();
            raw.forEach((k, v) -> out.put(String.valueOf(k), v));
            return java.util.Optional.of(out);
        } catch (Exception e) {
            return java.util.Optional.empty();
        }
    }

    private boolean interactionMatchesTurn(String taskId, String interactionId, String turnId) {
        if (turnId == null) {
            return false;
        }
        Boolean ok = database.readExecutor().query(c -> {
            try (var ps = c.prepareStatement("SELECT 1 FROM interaction WHERE task_id=? AND interaction_id=? AND turn_id=?")) {
                ps.setString(1, taskId);
                ps.setString(2, interactionId);
                ps.setString(3, turnId);
                try (var rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        });
        return Boolean.TRUE.equals(ok);
    }

    private static String internalAnswerHash(Object thresholdObj) throws Exception {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kind", "ANSWER_INTERACTION");
        m.put("payload", Map.of("threshold", ((Number) thresholdObj).intValue()));
        return sha256OfCanonical(m);
    }

    private static String internalActionHash(String kind, String taskId) throws Exception {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kind", kind);
        m.put("payload", Map.of());
        m.put("targetId", taskId);
        return sha256OfCanonical(m);
    }

    private static String hashPayload(String kind, Map<String, Object> payload, String targetId) throws Exception {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kind", kind);
        m.put("payload", payload);
        m.put("targetId", targetId);
        return sha256OfCanonical(m);
    }

    private static String sha256OfCanonical(Map<String, Object> canonical) throws Exception {
        byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                .digest(CANONICAL_MAPPER.writeValueAsBytes(canonical));
        return java.util.HexFormat.of().formatHex(digest);
    }

    private static String normalizeActionKind(String raw) {
        String normalized = raw.trim().toLowerCase(java.util.Locale.ROOT);
        return switch (normalized) {
            case "pause", "pause_task" -> "PAUSE";
            case "resume", "resume_task" -> "RESUME";
            case "cancel", "cancel_task" -> "CANCEL";
            case "retrydelivery", "retry_delivery", "retry-delivery" -> "RETRY_DELIVERY";
            default -> throw new InvalidCommandException("action must be pause, resume, cancel or retryDelivery");
        };
    }

    private static String requireValidRequestId(Object value) {
        if (!(value instanceof String s) || s.isBlank() || s.length() > 128 || !REQUEST_ID_PATTERN.matcher(s).matches()) {
            throw new InvalidCommandException("requestId is missing or malformed");
        }
        return s;
    }

    private static String requireNonBlankString(Object value, String field) {
        if (!(value instanceof String s) || s.isBlank() || s.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 65_536) {
            throw new InvalidCommandException(field + " is missing, blank or too large");
        }
        return s;
    }

    private static Integer requireInteger(Object value, String field) {
        if (value instanceof Integer i) {
            return i;
        }
        if (value instanceof Long l && l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) {
            return l.intValue();
        }
        throw new InvalidCommandException(field + " must be an integer");
    }

    private static Long requireLong(Object value, String field) {
        if (value instanceof Integer i) {
            return i.longValue();
        }
        if (value instanceof Long l) {
            return l;
        }
        throw new InvalidCommandException(field + " must be an integer");
    }

    private static void checkBodySize(Map<String, Object> body) {
        if (body == null) {
            return;
        }
        try {
            if (MAPPER.writeValueAsBytes(body).length > 65_536) {
                throw new InvalidCommandException("request body exceeds 64KB");
            }
        } catch (InvalidCommandException e) {
            throw e;
        } catch (Exception e) {
            throw new InvalidCommandException("request body could not be encoded");
        }
    }

    private static Map<String, Object> createResponse(
            String requestId, String taskId, String commandState, TaskFullSnapshot snap, boolean replayed) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("requestId", requestId);
        out.put("taskId", taskId);
        out.put("commandState", commandState);
        out.put("status", snap != null ? snap.displayStatus() : commandState);
        out.put("displayStatus", snap != null ? snap.displayStatus() : commandState);
        out.put("revision", snap != null ? snap.revision() : 1L);
        out.put("replayed", replayed);
        out.put("snapshotUrl", "/api/tasks/" + taskId);
        return out;
    }

    private static Map<String, Object> commandAcceptedMap(CommandRecord cmd, boolean replayed) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("requestId", cmd.requestId());
        out.put("taskId", cmd.taskId());
        out.put("kind", cmd.kind());
        out.put("commandState", cmd.state());
        out.put("state", cmd.state());
        out.put("replayed", replayed);
        out.put("snapshotUrl", "/api/tasks/" + cmd.taskId());
        return out;
    }

    private static Map<String, Object> controlResultMap(TaskControlService.ControlCommandResult result, boolean replayed) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("requestId", result.requestId());
        out.put("taskId", result.taskId());
        out.put("kind", result.kind());
        out.put("commandState", result.commandState());
        out.put("state", result.commandState());
        out.put("status", result.snapshot().displayStatus().name());
        out.put("displayStatus", result.snapshot().displayStatus().name());
        out.put("revision", result.snapshot().revision());
        out.put("replayed", replayed);
        out.put("snapshotUrl", "/api/tasks/" + result.taskId());
        return out;
    }

    private static Map<String, Object> map(Object... kv) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            result.put((String) kv[i], kv[i + 1]);
        }
        return result;
    }
}
