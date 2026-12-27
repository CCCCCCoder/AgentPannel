package local.agentpannel.fault;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.ReentrantLock;
import local.agentpannel.review.ReviewException;

/**
 * Test-only irreversible external write fake (M4-A / T13). Lives strictly outside the tested
 * workspace. Query and idempotency are explicitly disabled: a second invocation always appends a
 * second durable ledger row and forces it to disk, never deduplicating by requestKey/callId.
 */
public final class T13FakeIrreversibleWriteService {
    public enum FaultMode {
        COMMIT_THEN_HANG_FOR_OS_KILL,
        COMMIT_THEN_DROP_RESPONSE_TIMEOUT
    }

    public record WriteOutcome(
            String sidecarRecordId,
            String enteredAt,
            String effectCommittedAt,
            String returnedAt,
            long ledgerCommitCount,
            String executionId) {}

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Path ledgerFile;
    private final ExternalToolAuditSidecar sidecar;
    private final FaultMode mode;
    private final Path checkpointMarkerDir;
    private final ReentrantLock lock = new ReentrantLock();
    private long sequence;

    public T13FakeIrreversibleWriteService(
            Path ledgerFile, ExternalToolAuditSidecar sidecar, FaultMode mode, Path checkpointMarkerDir) {
        this.ledgerFile = ledgerFile.toAbsolutePath().normalize();
        this.sidecar = sidecar;
        this.mode = mode;
        this.checkpointMarkerDir = checkpointMarkerDir;
        try {
            Files.createDirectories(this.ledgerFile.getParent());
            for (Map<String, Object> row : readLedgerRows()) {
                Object s = row.get("ledgerSequence");
                if (s instanceof Number n) sequence = Math.max(sequence, n.longValue());
            }
        } catch (IOException e) {
            throw new IllegalStateException("unable to init T13 fake write ledger", e);
        }
    }

    public Path ledgerFile() {
        return ledgerFile;
    }

    public FaultMode mode() {
        return mode;
    }

    public boolean querySupported() {
        return false;
    }

    public boolean idempotencySupported() {
        return false;
    }

    public List<Map<String, Object>> query(String requestKey) {
        throw new UnsupportedOperationException("query disabled by T13");
    }

    public long ledgerRowCount() {
        lock.lock();
        try {
            return readLedgerRows().size();
        } finally {
            lock.unlock();
        }
    }

    public WriteOutcome commitAndFailResponse(
            String taskId, String turnId, String runId, String toolCallId, String executionId, String payload) {
        return commitAndFailResponse(taskId, turnId, runId, toolCallId, executionId, payload, null);
    }

    public WriteOutcome commitAndFailResponse(
            String taskId, String turnId, String runId, String toolCallId, String executionId,
            String payload, Path externalMarkerFile) {
        String recordId;
        String effectCommittedAt;
        long committedCount;
        lock.lock();
        try {
            Map<String, Object> entered = sidecar.enter(
                    taskId, turnId, runId, toolCallId, executionId, 1, true);
            recordId = String.valueOf(entered.get("recordId"));

            // Irreversible external commit. No dedup by requestKey/toolCallId/payload.
            sequence++;
            Map<String, Object> ledgerRow = new LinkedHashMap<>();
            ledgerRow.put("ledgerSequence", sequence);
            ledgerRow.put("toolName", T13FakeWriteTool.TOOL_NAME);
            ledgerRow.put("taskId", taskId);
            ledgerRow.put("turnId", turnId);
            ledgerRow.put("runId", runId);
            ledgerRow.put("toolCallId", toolCallId);
            ledgerRow.put("executionId", executionId);
            ledgerRow.put("payload", payload);
            ledgerRow.put("committedAt", Instant.now().toString());
            ledgerRow.put("processId", ProcessHandle.current().pid());
            appendLedgerLineForced(ledgerRow);

            sidecar.effectCommitted(recordId, true);
            effectCommittedAt = null;
            for (Map<String, Object> r : sidecar.currentStates()) {
                if (recordId.equals(r.get("recordId"))) {
                    effectCommittedAt = (String) r.get("effectCommittedAt");
                }
            }
            committedCount = sequence;
        } finally {
            lock.unlock();
        }

        // Lock is released BEFORE hanging so observers in the same JVM never deadlock on service.lock.
        if (externalMarkerFile != null || mode == FaultMode.COMMIT_THEN_HANG_FOR_OS_KILL) {
            Path target = externalMarkerFile != null
                    ? externalMarkerFile
                    : checkpointMarkerDir.resolve("write-committed-" + committedCount + ".json");
            Map<String, Object> marker = new LinkedHashMap<>();
            marker.put("checkpoint", "T13_WRITE_COMMITTED_BEFORE_RETURN");
            marker.put("pid", ProcessHandle.current().pid());
            marker.put("taskId", taskId);
            marker.put("turnId", turnId);
            marker.put("runId", runId);
            marker.put("toolCallId", toolCallId);
            marker.put("executionId", executionId);
            marker.put("sidecarRecordId", recordId);
            marker.put("effectCommittedAt", effectCommittedAt);
            marker.put("returnedAt", null);
            marker.put("ledgerWriteCount", committedCount);
            marker.put("sidecarPath", sidecar.path().toString());
            marker.put("ledgerPath", ledgerFile.toString());
            try {
                ExternalCrashController.writeJsonForced(target, marker);
            } catch (IOException e) {
                throw new IllegalStateException("unable to force checkpoint marker", e);
            }
        }

        if (mode == FaultMode.COMMIT_THEN_HANG_FOR_OS_KILL) {
            System.out.println("T13_COMMITTED_HANGING_PID=" + ProcessHandle.current().pid());
            System.out.flush();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ReviewException(
                        ReviewException.Code.TOOL_TIMEOUT, "interrupted after irreversible commit", e);
            }
        }

        // COMMIT_THEN_DROP_RESPONSE_TIMEOUT: response is lost; sidecar returnedAt stays null.
        throw new ReviewException(
                ReviewException.Code.TOOL_TIMEOUT,
                "T13 simulated response loss after irreversible commit (sidecarRecordId=" + recordId + ")");
    }

    private void appendLedgerLineForced(Map<String, Object> row) {
        try {
            byte[] bytes = (MAPPER.writeValueAsString(row) + "\n").getBytes(StandardCharsets.UTF_8);
            try (FileChannel ch = FileChannel.open(
                    ledgerFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                ByteBuffer buf = ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) ch.write(buf);
                ch.force(true);
            }
        } catch (IOException e) {
            throw new IllegalStateException("unable to append+force T13 irreversible ledger", e);
        }
    }

    public List<Map<String, Object>> readLedgerRows() {
        List<Map<String, Object>> out = new ArrayList<>();
        if (!Files.exists(ledgerFile)) return out;
        try (BufferedReader reader = Files.newBufferedReader(ledgerFile, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isBlank()) {
                    out.add(MAPPER.readValue(line, Map.class));
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("unable to read T13 irreversible ledger", e);
        }
        return out;
    }
}
