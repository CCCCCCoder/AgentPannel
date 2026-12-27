package local.agentpannel.runtime.agentscope;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.agentscope.core.model.ToolSchema;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class SchemaEvidence {
    private static final ObjectMapper MAPPER =
            new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);

    private SchemaEvidence() {}

    public record Captured(
            List<String> names, List<Map<String, Object>> schemas, String normalizedJson, String sha256) {}

    public static Captured from(List<ToolSchema> schemas) {
        List<Map<String, Object>> values =
                schemas == null
                        ? List.of()
                        : schemas.stream().map(SchemaEvidence::map).toList();
        String json = canonicalJson(values);
        return new Captured(
                values.stream().map(value -> (String) value.get("name")).toList(),
                List.copyOf(values),
                json,
                sha256(json));
    }

    public static String canonicalJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Unable to serialize normalized schema values", error);
        }
    }

    private static Map<String, Object> map(ToolSchema schema) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("name", schema.getName());
        value.put("description", schema.getDescription());
        value.put("parameters", schema.getParameters());
        value.put("strict", schema.getStrict());
        value.put("deferLoading", schema.getDeferLoading());
        return value;
    }

    private static String sha256(String value) {
        try {
            return HexFormat.of()
                    .formatHex(
                            MessageDigest.getInstance("SHA-256")
                                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }
}
