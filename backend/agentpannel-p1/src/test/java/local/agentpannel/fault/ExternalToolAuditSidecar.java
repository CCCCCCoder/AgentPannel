package local.agentpannel.fault;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import local.agentpannel.review.ReviewDeliveryValidator;

/**
 * Test-only external independent tool-call sidecar (docs/03 section 12.3). Lives outside the tested
 * workspace and never relies on product logs. Every appended JSONL record is immediately forced to
 * disk with FileChannel.force(true). Unreached lifecycle phases remain explicit JSON null.
 */
public final class ExternalToolAuditSidecar {
    public static final String CLOCK_DESCRIPTION =
            "UTC ISO-8601 instant precision=millis (java.time.Instant truncated to ChronoUnit.MILLIS)";
    public static final String READ_ONLY_EFFECT_SEMANTICS =
            "READ_ONLY_DATA_LOOKUP_OR_ACCEPTANCE_FACT_TIME_NOT_IRREVERSIBLE_WRITE";
    public static final String SIMULATED_WRITE_EFFECT_SEMANTICS =
            "OBSERVABLE_SIMULATED_EFFECT_COMMITTED_FACT_TIME";

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    private static final DateTimeFormatter UTC_MILLIS = DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);

    private final Path jsonlFile;
    private final Clock clock;
    private final long processId;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Map<String, Object>> latestByRecordId = new LinkedHashMap<>();
    private long sequence;

    public ExternalToolAuditSidecar(Path jsonlFile) {
        this(jsonlFile, Clock.systemUTC());
    }

    public ExternalToolAuditSidecar(Path jsonlFile, Clock clock) {
        this.jsonlFile = jsonlFile.toAbsolutePath().normalize();
        this.clock = Objects.requireNonNull(clock);
        this.processId = ProcessHandle.current().pid();
        this.lock.lock();
        try {
            if (Files.exists(this.jsonlFile)) {
                for (Map<String, Object> row : readRawLines(this.jsonlFile)) {
                    String rid = String.valueOf(row.get("recordId"));
                    latestByRecordId.put(rid, row);
                    Object seq = row.get("sequence");
                    if (seq instanceof Number n) {
                        sequence = Math.max(sequence, n.longValue());
                    }
                }
            } else {
                Files.createDirectories(this.jsonlFile.getParent());
                Files.createFile(this.jsonlFile);
            }
        } catch (IOException e) {
            throw new IllegalStateException("unable to initialize sidecar JSONL: " + jsonlFile, e);
        } finally {
            this.lock.unlock();
        }
    }

    public Path path() {
        return jsonlFile;
    }

    public String nowUtc() {
        return formatUtc(clock.instant());
    }

    public String effectSemantics(boolean simulatedExternalWrite) {
        return simulatedExternalWrite ? SIMULATED_WRITE_EFFECT_SEMANTICS : READ_ONLY_EFFECT_SEMANTICS;
    }

    public Map<String, Object> enter(
            String taskId, String turnId, String runId, String toolCallId, String executionId, int attempt,
            boolean simulatedExternalWrite) {
        String recordId = "side-" + UUID.randomUUID();
        Map<String, Object> record = baseRecord(
                recordId, taskId, turnId, runId, toolCallId, executionId, attempt, simulatedExternalWrite);
        record.put("event", "ENTERED");
        record.put("enteredAt", nowUtc());
        append(record);
        return record;
    }

    public Map<String, Object> effectCommitted(String recordId, boolean simulatedExternalWrite) {
        Map<String, Object> next = transition(recordId, "EFFECT_COMMITTED", simulatedExternalWrite);
        next.put("effectCommittedAt", nowUtc());
        append(next);
        return next;
    }

    public Map<String, Object> returned(String recordId, boolean simulatedExternalWrite) {
        Map<String, Object> next = transition(recordId, "RETURNED", simulatedExternalWrite);
        next.put("returnedAt", nowUtc());
        append(next);
        return next;
    }

    private Map<String, Object> transition(String recordId, String event, boolean simulatedExternalWrite) {
        Map<String, Object> prior = latestByRecordId.get(recordId);
        if (prior == null) {
            throw new IllegalArgumentException("unknown sidecar recordId: " + recordId);
        }
        Map<String, Object> next = new LinkedHashMap<>(prior);
        next.put("event", event);
        next.put("effectSemantics", effectSemantics(simulatedExternalWrite));
        return next;
    }

    private Map<String, Object> baseRecord(
            String recordId, String taskId, String turnId, String runId, String toolCallId,
            String executionId, int attempt, boolean simulatedExternalWrite) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("recordId", recordId);
        m.put("taskId", taskId);
        m.put("turnId", turnId);
        m.put("runId", runId);
        m.put("toolCallId", toolCallId);
        m.put("executionId", executionId);
        m.put("attempt", attempt);
        m.put("enteredAt", null);
        m.put("effectCommittedAt", null);
        m.put("returnedAt", null);
        m.put("effectSemantics", effectSemantics(simulatedExternalWrite));
        m.put("clockSpec", CLOCK_DESCRIPTION);
        m.put("processId", ProcessHandle.current().pid());
        return m;
    }

    private void append(Map<String, Object> record) {
        lock.lock();
        try {
            Map<String, Object> stamped = new LinkedHashMap<>(record);
            sequence++;
            stamped.put("sequence", sequence);
            stamped.put("recordedAt", nowUtc());
            byte[] line = (MAPPER.writeValueAsString(stamped) + "\n").getBytes(StandardCharsets.UTF_8);
            try (FileChannel channel = FileChannel.open(
                    jsonlFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                ByteBuffer buffer = ByteBuffer.wrap(line);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            latestByRecordId.put((String) stamped.get("recordId"), stamped);
        } catch (IOException e) {
            throw new IllegalStateException("unable to append+force sidecar JSONL", e);
        } finally {
            lock.unlock();
        }
    }

    public List<Map<String, Object>> currentStates() {
        lock.lock();
        try {
            List<Map<String, Object>> list = new ArrayList<>(latestByRecordId.values());
            list.sort(Comparator.comparing(r -> ((Number) r.get("sequence")).longValue()));
            List<Map<String, Object>> out = new ArrayList<>();
            for (Map<String, Object> r : list) {
                out.add(java.util.Collections.unmodifiableMap(new LinkedHashMap<>(r)));
            }
            return out;
        } finally {
            lock.unlock();
        }
    }

    public List<Map<String, Object>> readRawRecords() {
        return List.copyOf(readRawLines(jsonlFile));
    }

    private static List<Map<String, Object>> readRawLines(Path path) {
        if (!Files.exists(path)) {
            return List.of();
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isBlank()) {
                    rows.add(MAPPER.readValue(line, Map.class));
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("unable to read sidecar JSONL: " + path, e);
        }
        return rows;
    }

    public static List<Map<String, Object>> foldLatestByRecord(List<Map<String, Object>> rawRows) {
        Map<String, Map<String, Object>> byId = new LinkedHashMap<>();
        for (Map<String, Object> row : rawRows) {
            byId.put(String.valueOf(row.get("recordId")), row);
        }
        List<Map<String, Object>> result = new ArrayList<>(byId.values());
        result.sort(Comparator.comparing(r -> ((Number) r.get("sequence")).longValue()));
        return result;
    }

    public Map<String, Object> reconcile(
            String taskId,
            Collection<Map<String, Object>> frameworkToolCalls,
            List<ReviewDeliveryValidator.ToolEvidence> businessLedger) {
        List<String> requiredFields = List.of(
                "taskId", "turnId", "runId", "toolCallId", "executionId",
                "attempt", "enteredAt", "effectCommittedAt", "returnedAt", "processId");
        List<Map<String, Object>> raw = readRawRecords();
        for (Map<String, Object> row : raw) {
            for (String field : requiredFields) {
                if (!row.containsKey(field)) {
                    throw new AssertionError("sidecar row missing required field " + field + ": " + row);
                }
            }
        }
        List<Map<String, Object>> sideStates = foldLatestByRecord(raw).stream()
                .filter(r -> taskId == null || taskId.equals(r.get("taskId")))
                .toList();

        Map<String, Map<String, Object>> sideByToolCall = new TreeMap<>();
        for (Map<String, Object> r : sideStates) {
            sideByToolCall.put(String.valueOf(r.get("toolCallId")), r);
        }
        Map<String, Map<String, Object>> frameworkByCallId = new TreeMap<>();
        if (frameworkToolCalls != null) {
            for (Map<String, Object> fc : frameworkToolCalls) {
                Object cid = fc.get("callId");
                if (cid != null) {
                    frameworkByCallId.put(String.valueOf(cid), fc);
                }
            }
        }
        Map<String, ReviewDeliveryValidator.ToolEvidence> ledgerByCallId = new TreeMap<>();
        if (businessLedger != null) {
            for (ReviewDeliveryValidator.ToolEvidence ev : businessLedger) {
                ledgerByCallId.put(ev.toolCallId(), ev);
            }
        }

        Set<String> allIds = new LinkedHashSet<>();
        allIds.addAll(sideByToolCall.keySet());
        allIds.addAll(frameworkByCallId.keySet());
        allIds.addAll(ledgerByCallId.keySet());

        int sideEntered = sideByToolCall.size();
        long sideEffectCommitted = sideByToolCall.values().stream().filter(r -> r.get("effectCommittedAt") != null).count();
        long sideReturned = sideByToolCall.values().stream().filter(r -> r.get("returnedAt") != null).count();
        long frameworkObserved = frameworkByCallId.size();
        int ledgerCount = ledgerByCallId.size();

        List<String> returnedMissingInFramework = new ArrayList<>();
        for (Map<String, Object> s : sideByToolCall.values()) {
            if (s.get("returnedAt") != null && !frameworkByCallId.containsKey(String.valueOf(s.get("toolCallId")))) {
                returnedMissingInFramework.add(String.valueOf(s.get("toolCallId")));
            }
        }

        Map<String, Object> report = new LinkedHashMap<>();
        report.put("taskId", taskId);
        report.put("sidecarRawEventRows", raw.size());
        report.put("sidecarDistinctToolCalls", sideEntered);
        report.put("sidecarEffectCommittedCount", (int) sideEffectCommitted);
        report.put("sidecarReturnedCount", (int) sideReturned);
        report.put("frameworkToolCallCount", (int) frameworkObserved);
        report.put("businessReviewEvidenceCount", ledgerCount);
        report.put("sidecarToolCallIds", new ArrayList<>(sideByToolCall.keySet()));
        report.put("frameworkToolCallIds", new ArrayList<>(frameworkByCallId.keySet()));
        report.put("businessEvidenceToolCallIds", new ArrayList<>(ledgerByCallId.keySet()));
        Map<String, String> statuses = new TreeMap<>();
        for (Map.Entry<String, Map<String, Object>> e : frameworkByCallId.entrySet()) {
            statuses.put(e.getKey(), String.valueOf(e.getValue().get("status")));
        }
        report.put("frameworkToolCallStatuses", statuses);
        report.put("returnedSidecarCallsMissingInFramework", returnedMissingInFramework);
        report.put("allThreeSourcesToolIdsUnion", new ArrayList<>(allIds));
        return report;
    }

    private static String formatUtc(Instant instant) {
        return UTC_MILLIS.format(instant.truncatedTo(ChronoUnit.MILLIS));
    }
}
