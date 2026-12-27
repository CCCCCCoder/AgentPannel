package local.agentpannel;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import local.agentpannel.observation.OpaqueClientCursor;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

/** Helpers for real Reactor Netty HTTP/SSE tests against a listening random port. */
final class HttpTestSupport {
    static final ObjectMapper MAPPER = new ObjectMapper();

    private HttpTestSupport() {}

    static WebTestClient webTestClient(int port) {
        return WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + port)
                .responseTimeout(Duration.ofSeconds(15))
                .build();
    }

    record ClientSession(String sid, String csrfToken, String cookieHeader, String host, String origin) {
        Map<String, String> writeHeaders() {
            Map<String, String> h = new HashMap<>();
            h.put("Host", host);
            h.put("Origin", origin);
            h.put("Cookie", cookieHeader);
            h.put("X-XSRF-TOKEN", csrfToken);
            h.put("Sec-Fetch-Site", "same-origin");
            return h;
        }

        Map<String, String> readHeaders() {
            Map<String, String> h = new HashMap<>();
            h.put("Host", host);
            h.put("Cookie", cookieHeader);
            h.put("Sec-Fetch-Site", "same-origin");
            return h;
        }
    }

    static ClientSession bootstrap(WebTestClient client, int port) {
        String host = "127.0.0.1:" + port;
        EntityExchangeResult<byte[]> result = client.get().uri("/api/bootstrap")
                .header("Host", host)
                .exchange()
                .expectStatus().isOk()
                .expectBody(byte[].class)
                .returnResult();
        List<String> setCookies = result.getResponseHeaders().get("Set-Cookie");
        String setCookie = setCookies != null && !setCookies.isEmpty() ? setCookies.get(0) : null;
        if (setCookie == null) {
            throw new AssertionError("bootstrap did not return Set-Cookie");
        }
        String sid = extractSid(setCookie);
        Map<String, Object> body = readMap(result.getResponseBody());
        String csrf = String.valueOf(body.get("csrfToken"));
        return new ClientSession(sid, csrf, "AP_P1_SID=" + sid, host, "http://" + host);
    }

    private static String extractSid(String setCookie) {
        for (String part : setCookie.split(";")) {
            String p = part.trim();
            if (p.startsWith("AP_P1_SID=")) {
                return p.substring("AP_P1_SID=".length());
            }
        }
        throw new AssertionError("Set-Cookie lacked AP_P1_SID: " + setCookie);
    }

    static Map<String, Object> readMap(byte[] bytes) {
        try {
            return MAPPER.readValue(bytes, Map.class);
        } catch (Exception e) {
            throw new AssertionError("failed to parse JSON: " + new String(bytes, StandardCharsets.UTF_8), e);
        }
    }

    static Map<String, Object> readMap(String json) {
        return readMap(json.getBytes(StandardCharsets.UTF_8));
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> mapOf(Object value) {
        return (Map<String, Object>) value;
    }

    static List<Object> listOf(Object value) {
        return value instanceof List<?> l ? new ArrayList<>(l) : new ArrayList<>();
    }

    static String str(Object v) {
        return v == null ? null : String.valueOf(v);
    }

    static long lng(Object v) {
        return ((Number) v).longValue();
    }

    static long cursorSeq(String cursor) {
        String body = cursor.substring("ap1.".length());
        String raw = new String(java.util.Base64.getUrlDecoder().decode(body), StandardCharsets.UTF_8);
        String[] parts = raw.split("\\|", -1);
        return Long.parseLong(parts[2]);
    }

    static String cursorForSeq(String scopeOwner, String taskId, long seq) {
        return OpaqueClientCursor.encode(scopeOwner, taskId, seq);
    }

    static void await(java.util.function.BooleanSupplier condition, String label, long timeoutMs) {
        long deadline = System.nanoTime() + Duration.ofMillis(timeoutMs).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + label);
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static void await(java.util.function.BooleanSupplier condition, String label) {
        await(condition, label, 40_000);
    }

    record RawSseEvent(String id, String event, String data) {}

    static final class RawSseConnection implements AutoCloseable {
        final HttpResponse<InputStream> response;
        private final BufferedReader reader;
        private final LinkedBlockingQueue<RawSseEvent> queue = new LinkedBlockingQueue<>();
        private final List<RawSseEvent> all = new CopyOnWriteArrayList<>();
        private final List<String> rawLines = new CopyOnWriteArrayList<>();
        private volatile boolean closed;

        RawSseConnection(HttpResponse<InputStream> response) {
            this.response = response;
            this.reader = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8));
            Thread pumpThread = new Thread(this::pumpLoop, "test-sse-reader");
            pumpThread.setDaemon(true);
            pumpThread.start();
        }

        private void pumpLoop() {
            try {
                String line;
                String id = null;
                String event = "message";
                StringBuilder data = new StringBuilder();
                while (!closed && (line = reader.readLine()) != null) {
                    rawLines.add(line);
                    if (line.isEmpty()) {
                        if (id != null || data.length() > 0 || !"message".equals(event)) {
                            RawSseEvent ev = new RawSseEvent(id, event, data.toString());
                            all.add(ev);
                            queue.offer(ev);
                        }
                        id = null;
                        event = "message";
                        data.setLength(0);
                    } else if (line.startsWith(":")) {
                        // comment / keepalive
                    } else if (line.startsWith("id:")) {
                        id = line.substring(3).trim();
                    } else if (line.startsWith("event:")) {
                        event = line.substring(6).trim();
                    } else if (line.startsWith("data:")) {
                        if (data.length() > 0) {
                            data.append('\n');
                        }
                        data.append(line.substring(5).trim());
                    }
                }
            } catch (Exception ignored) {
            } finally {
                queue.offer(new RawSseEvent("__EOF__", "__EOF__", ""));
            }
        }

        int statusCode() {
            return response.statusCode();
        }

        String header(String name) {
            return response.headers().firstValue(name).orElse(null);
        }

        List<RawSseEvent> events() {
            return new ArrayList<>(all);
        }

        List<String> rawLines() {
            return new ArrayList<>(rawLines);
        }

        RawSseEvent poll(Duration timeout) {
            try {
                return queue.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }

        @Override
        public void close() {
            closed = true;
            try {
                reader.close();
            } catch (Exception ignored) {
            }
            try {
                response.body().close();
            } catch (Exception ignored) {
            }
        }
    }

    static RawSseConnection openSse(
            int port, ClientSession session, String taskId, String querySuffix,
            String lastEventId) {
        return openSseUrl("http://127.0.0.1:" + port + "/api/tasks/" + taskId + "/events" + querySuffix,
                withLastEventId(session.readHeaders(), lastEventId));
    }

    private static Map<String, String> withLastEventId(Map<String, String> headers, String lastEventId) {
        Map<String, String> copy = new HashMap<>(headers);
        if (lastEventId != null) {
            copy.put("Last-Event-ID", lastEventId);
        }
        return copy;
    }

    static RawSseConnection openSseUrl(String fullUrl, Map<String, String> headers) {
        try {
            final java.net.HttpURLConnection conn = (java.net.HttpURLConnection) URI.create(fullUrl).toURL().openConnection();
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(0);
            conn.setRequestMethod("GET");
            conn.setRequestProperty("Accept", "text/event-stream");
            for (var entry : headers.entrySet()) {
                conn.setRequestProperty(entry.getKey(), entry.getValue());
            }
            final int status = conn.getResponseCode(); final URI requestUri = URI.create(fullUrl);
            InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
            if (stream == null) {
                stream = InputStream.nullInputStream();
            }
            final InputStream bodyStream = stream; HttpResponse<InputStream> adapter = new HttpResponse<>() {
                @Override public int statusCode() { return status; }
                @Override public HttpRequest request() { return null; }
                @Override public java.util.Optional<HttpResponse<InputStream>> previousResponse() { return java.util.Optional.empty(); }
                @Override public java.net.http.HttpHeaders headers() {
Map<String, List<String>> filtered = new HashMap<>();
                    conn.getHeaderFields().forEach((k, vals) -> { if (k != null && vals != null && !vals.isEmpty()) filtered.put(k, vals); });
                    return java.net.http.HttpHeaders.of(filtered, (k, v) -> true);
                }
                @Override public InputStream body() { return bodyStream; }
                @Override public java.util.Optional<javax.net.ssl.SSLSession> sslSession() { return java.util.Optional.empty(); }
                @Override public URI uri() { return requestUri; }
                @Override public HttpClient.Version version() { return HttpClient.Version.HTTP_1_1; }
            };
            return new RawSseConnection(adapter);
        } catch (Exception e) {
            throw new AssertionError("failed opening raw SSE URL: " + e.getMessage(), e);
        }
    }

    static org.springframework.test.web.reactive.server.WebTestClient.ResponseSpec getWithHeaders(
            WebTestClient client, String path, Map<String, String> headers) {
        var spec = client.get().uri(path);
        if (headers != null) {
            for (var entry : headers.entrySet()) {
                spec = spec.header(entry.getKey(), entry.getValue());
            }
        }
        return spec.exchange();
    }

    static org.springframework.test.web.reactive.server.WebTestClient.ResponseSpec postJson(
            WebTestClient client, String path, Map<String, String> headers, Object body) {
        var spec = client.post().uri(path).contentType(MediaType.APPLICATION_JSON);
        if (headers != null) {
            for (var entry : headers.entrySet()) {
                spec = spec.header(entry.getKey(), entry.getValue());
            }
        }
        return spec.bodyValue(body == null ? Map.of() : body).exchange();
    }

    static String bodyText(EntityExchangeResult<byte[]> result) {
        byte[] b = result.getResponseBody();
        return b == null ? "" : new String(b, StandardCharsets.UTF_8);
    }

    static Map<String, Object> createBody(String requestId, String batchId, String goal, Integer threshold) {
        Map<String, Object> body = new HashMap<>();
        body.put("requestId", requestId);
        body.put("batchId", batchId);
        body.put("goal", goal);
        if (threshold != null) {
            body.put("threshold", threshold);
        }
        return body;
    }
}