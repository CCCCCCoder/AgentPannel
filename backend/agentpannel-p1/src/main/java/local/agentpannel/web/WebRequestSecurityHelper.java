package local.agentpannel.web;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import local.agentpannel.security.BootstrapSessionManager;
import local.agentpannel.security.LocalOriginPolicy;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;

/** Builds LocalOriginPolicy.RequestSecurityContext from real WebFlux ServerHttpRequest. */
public final class WebRequestSecurityHelper {
    private WebRequestSecurityHelper() {}

    public static LocalOriginPolicy.RequestSecurityContext from(ServerHttpRequest request) {
        HttpHeaders httpHeaders = request.getHeaders();
        Map<String, String> headers = new LinkedHashMap<>();
        String host = httpHeaders.getFirst(HttpHeaders.HOST);
        if (host == null && httpHeaders.getHost() != null) {
            host = httpHeaders.getHost().toString();
        }
        if (host != null) {
            headers.put("Host", host);
        }
        putIfPresent(headers, "Origin", httpHeaders.getFirst(HttpHeaders.ORIGIN));
        putIfPresent(headers, "Sec-Fetch-Site", httpHeaders.getFirst("Sec-Fetch-Site"));
        String cookie = httpHeaders.getFirst(HttpHeaders.COOKIE);
        if (cookie == null && request.getCookies().containsKey(BootstrapSessionManager.SESSION_COOKIE_NAME)) {
            cookie = BootstrapSessionManager.SESSION_COOKIE_NAME + "="
                    + request.getCookies().getFirst(BootstrapSessionManager.SESSION_COOKIE_NAME).getValue();
        }
        putIfPresent(headers, "Cookie", cookie);
        putIfPresent(headers, BootstrapSessionManager.CSRF_HEADER_NAME,
                httpHeaders.getFirst(BootstrapSessionManager.CSRF_HEADER_NAME));
        putIfPresent(headers, "Last-Event-ID", httpHeaders.getFirst("Last-Event-ID"));
        Map<String, List<String>> query = new LinkedHashMap<>();
        request.getQueryParams().forEach((key, values) -> query.put(key, List.copyOf(values)));
        String method = request.getMethod() != null ? request.getMethod().name() : "GET";
        return new LocalOriginPolicy.RequestSecurityContext(
                method, request.getURI().getPath(), headers, request.getURI().getRawQuery(), query);
    }

    private static void putIfPresent(Map<String, String> target, String key, String value) {
        if (value != null) {
            target.put(key, value);
        }
    }
}
