package local.agentpannel.web;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.regex.Pattern;
import local.agentpannel.security.LocalOriginPolicy;
import local.agentpannel.security.SecurityForbiddenException;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/** Serves only the packaged P1 workbench entry and its hashed assets under /p1/. */
@RestController
public class P1StaticResourceController {
    private static final String P1_HTML_CLASSPATH = "static/p1/p1.html";
    private static final Pattern ASSET_NAME = Pattern.compile("[A-Za-z0-9._-]+");

    private final LocalOriginPolicy originPolicy;

    public P1StaticResourceController(LocalOriginPolicy originPolicy) {
        this.originPolicy = originPolicy;
    }

    @GetMapping("/")
    public ResponseEntity<Void> rootRedirect(ServerHttpRequest request) {
        requireAllowedHost(request);
        return ResponseEntity.status(HttpStatus.FOUND).location(java.net.URI.create("/p1/")).build();
    }

    @GetMapping("/p1")
    public ResponseEntity<Void> p1Redirect(ServerHttpRequest request) {
        requireAllowedHost(request);
        return ResponseEntity.status(HttpStatus.FOUND).location(java.net.URI.create("/p1/")).build();
    }

    @GetMapping({"/p1/", "/p1/p1.html"})
    public ResponseEntity<byte[]> indexHtml(ServerHttpRequest request) {
        requireAllowedHost(request);
        try {
            ClassPathResource resource = new ClassPathResource(P1_HTML_CLASSPATH);
            if (!resource.exists()) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
            }
            byte[] bytes = resource.getInputStream().readAllBytes();
            return ResponseEntity.ok()
                    .contentType(new MediaType(MediaType.TEXT_HTML, StandardCharsets.UTF_8))
                    .cacheControl(CacheControl.noCache())
                    .header("X-Content-Type-Options", "nosniff")
                    .body(bytes);
        } catch (IOException error) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
        }
    }

    @GetMapping("/p1/assets/{filename}")
    public ResponseEntity<byte[]> asset(ServerHttpRequest request, @PathVariable("filename") String filename) {
        requireAllowedHost(request);
        if (filename == null || !ASSET_NAME.matcher(filename).matches() || filename.contains("..")) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
        }
        MediaType contentType;
        String lower = filename.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".js")) {
            contentType = new MediaType("application", "javascript", StandardCharsets.UTF_8);
        } else if (lower.endsWith(".css")) {
            contentType = new MediaType("text", "css", StandardCharsets.UTF_8);
        } else {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
        }
        try {
            ClassPathResource resource = new ClassPathResource("static/p1/assets/" + filename);
            if (!resource.exists() || !resource.isReadable()) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
            }
            byte[] bytes = resource.getInputStream().readAllBytes();
            return ResponseEntity.ok()
                    .contentType(contentType)
                    .cacheControl(CacheControl.maxAge(java.time.Duration.ofDays(365)).cachePublic().immutable())
                    .header("X-Content-Type-Options", "nosniff")
                    .body(bytes);
        } catch (IOException error) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
        }
    }

    @GetMapping("/p1/**")
    public ResponseEntity<Void> unmatchedP1Path(ServerHttpRequest request) {
        requireAllowedHost(request);
        return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
    }

    private void requireAllowedHost(ServerHttpRequest request) {
        String host = request.getHeaders().getFirst(HttpHeaders.HOST);
        if (host == null) {
            host = request.getHeaders().getHost() != null ? request.getHeaders().getHost().toString() : null;
        }
        if (host == null || !originPolicy.allowedHost().equals(host)) {
            throw new SecurityForbiddenException("Host mismatch");
        }
    }
}
