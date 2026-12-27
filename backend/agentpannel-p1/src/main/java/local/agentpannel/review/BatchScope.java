package local.agentpannel.review;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

public record BatchScope(String batchId, String dataVersion) {
    public BatchScope {
        if (batchId == null || batchId.isBlank() || dataVersion == null || dataVersion.isBlank()) {
            throw new ReviewException(
                    ReviewException.Code.INVALID_INPUT, "批次标识和版本不能为空");
        }
    }

    public String inputRevision() {
        String canonical = "batch-scope|" + batchId + "|" + dataVersion;
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return "scope-sha256:" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }
}
