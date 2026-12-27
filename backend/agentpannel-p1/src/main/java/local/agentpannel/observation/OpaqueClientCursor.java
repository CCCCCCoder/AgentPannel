package local.agentpannel.observation;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;

/** Opaque browser cursor ap1.&lt;base64url(v1|scopeHash16|seq)&gt;; never embeds framework cursors. */
public final class OpaqueClientCursor {
    public static final String PREFIX = "ap1.";
    private static final String SCOPE_DOMAIN = "ap1-cursor|";

    public enum Status {
        EMPTY,
        VALID,
        INVALID,
        EXPIRED
    }

    public record CursorValidationResult(Status status, long seq, String detail) {
        public boolean resyncRequired() {
            return status == Status.EXPIRED;
        }

        public static CursorValidationResult empty() {
            return new CursorValidationResult(Status.EMPTY, 0L, null);
        }

        public static CursorValidationResult valid(long seq) {
            return new CursorValidationResult(Status.VALID, seq, null);
        }

        public static CursorValidationResult expired(long seq, String detail) {
            return new CursorValidationResult(Status.EXPIRED, seq, detail);
        }

        static CursorValidationResult invalid(String detail) {
            return new CursorValidationResult(Status.INVALID, -1L, detail);
        }
    }

    private OpaqueClientCursor() {}

    public static String encode(String ownerId, String taskId, long seq) {
        if (seq < 0) {
            throw new IllegalArgumentException("seq must be >= 0");
        }
        String raw = "v1|" + scopeHash(ownerId, taskId) + "|" + seq;
        return PREFIX
                + Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    public static String scopeHash(String ownerId, String taskId) {
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(
                                    (SCOPE_DOMAIN + ownerId + "|" + taskId)
                                            .getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 8);
        } catch (Exception error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    }

    public static CursorValidationResult inspect(
            String ownerId,
            String taskId,
            String rawCursor,
            long minRetainedSeq,
            long maxCommittedSeq) {
        if (rawCursor == null || rawCursor.isBlank()) {
            return CursorValidationResult.empty();
        }
        if (!rawCursor.startsWith(PREFIX) || rawCursor.startsWith("session-events.")) {
            return CursorValidationResult.invalid("invalid cursor prefix");
        }
        String body = rawCursor.substring(PREFIX.length());
        if (body.isEmpty() || body.contains("=") || !body.matches("[A-Za-z0-9_-]+")) {
            return CursorValidationResult.invalid("malformed base64url cursor");
        }
        final String decoded;
        try {
            decoded = new String(Base64.getUrlDecoder().decode(body), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException error) {
            return CursorValidationResult.invalid("cursor base64 decode failed");
        }
        String[] parts = decoded.split("\\|", -1);
        if (parts.length != 3 || !"v1".equals(parts[0])) {
            return CursorValidationResult.invalid("unsupported cursor payload");
        }
        if (ownerId == null || taskId == null || !scopeHash(ownerId, taskId).equals(parts[1])) {
            return CursorValidationResult.invalid("cursor scope mismatch");
        }
        final long seq;
        try {
            if (!parts[2].matches("0|[1-9][0-9]*")) {
                return CursorValidationResult.invalid("negative or non-canonical seq");
            }
            seq = Long.parseLong(parts[2]);
        } catch (NumberFormatException error) {
            return CursorValidationResult.invalid("seq overflow");
        }
        if (seq < 0 || seq > maxCommittedSeq) {
            return CursorValidationResult.invalid("cursor seq ahead of committed watermark");
        }
        if (seq < minRetainedSeq) {
            return CursorValidationResult.expired(seq, "cursor older than retained floor");
        }
        return CursorValidationResult.valid(seq);
    }

    public static CursorValidationResult validate(
            String ownerId,
            String taskId,
            String rawCursor,
            long minRetainedSeq,
            long maxCommittedSeq) {
        CursorValidationResult result =
                inspect(ownerId, taskId, rawCursor, minRetainedSeq, maxCommittedSeq);
        if (result.status() == Status.INVALID) {
            throw new InvalidCursorException(result.detail());
        }
        return result;
    }
}
