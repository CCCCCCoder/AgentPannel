package local.agentpannel.web;

import java.util.LinkedHashMap;
import java.util.Map;
import local.agentpannel.observation.InvalidCursorException;
import local.agentpannel.persistence.WriteQueueFullException;
import local.agentpannel.review.ReviewException;
import local.agentpannel.security.SecurityForbiddenException;
import local.agentpannel.task.CommandConflictException;
import local.agentpannel.task.ConfirmationConflictException;
import local.agentpannel.task.InvalidCommandException;
import local.agentpannel.task.RevisionConflictException;
import local.agentpannel.task.SemanticValidationException;
import local.agentpannel.task.TaskNotFoundException;
import org.springframework.core.codec.DecodingException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ServerWebInputException;

@RestControllerAdvice
public class ApiExceptionHandler {
    @ExceptionHandler(SecurityForbiddenException.class)
    public ResponseEntity<Map<String, Object>> forbidden(SecurityForbiddenException error) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "FORBIDDEN", "error", "access forbidden"));
    }

    @ExceptionHandler({InvalidCommandException.class, InvalidCursorException.class,
            ServerWebInputException.class, DecodingException.class,
            org.springframework.http.converter.HttpMessageNotReadableException.class})
    public ResponseEntity<Map<String, Object>> badRequest(Exception error) {
        return ResponseEntity.badRequest()
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "BAD_REQUEST", "error", safeMessage(error, "bad request")));
    }

    @ExceptionHandler(TaskNotFoundException.class)
    public ResponseEntity<Map<String, Object>> notFound(TaskNotFoundException error) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "NOT_FOUND", "error", "resource not found"));
    }

    @ExceptionHandler(org.springframework.web.reactive.resource.NoResourceFoundException.class)
    public ResponseEntity<Map<String, Object>> noResourceFound(
            org.springframework.web.reactive.resource.NoResourceFoundException error) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "NOT_FOUND", "error", "resource not found"));
    }

    @ExceptionHandler(org.springframework.web.server.ResponseStatusException.class)
    public ResponseEntity<Map<String, Object>> responseStatus(
            org.springframework.web.server.ResponseStatusException error) {
        if (error.getStatusCode().value() == HttpStatus.NOT_FOUND.value()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                    .body(map("code", "NOT_FOUND", "error", "resource not found"));
        }
        return ResponseEntity.status(error.getStatusCode())
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "HTTP_" + error.getStatusCode().value(), "error", "request failed"));
    }

    @ExceptionHandler(RevisionConflictException.class)
    public ResponseEntity<Map<String, Object>> revisionConflict(RevisionConflictException error) {
        String snapshotUrl = error.snapshotPath() != null ? error.snapshotPath() : "/api/tasks";
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "REVISION_CONFLICT", "error", safeMessage(error, "revision conflict"),
                        "currentRevision", error.currentRevision(), "snapshotUrl", snapshotUrl));
    }

    @ExceptionHandler({CommandConflictException.class, ConfirmationConflictException.class})
    public ResponseEntity<Map<String, Object>> conflict(RuntimeException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "CONFLICT", "error", safeMessage(error, "conflict")));
    }

    @ExceptionHandler(SemanticValidationException.class)
    public ResponseEntity<Map<String, Object>> semantic(SemanticValidationException error) {
        return ResponseEntity.unprocessableEntity()
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "UNPROCESSABLE_ENTITY", "error", safeMessage(error, "unprocessable entity")));
    }

    @ExceptionHandler(WriteQueueFullException.class)
    public ResponseEntity<Map<String, Object>> writeQueueFull(WriteQueueFullException error) {
        String requestId = error.requestId();
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "1")
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "WRITE_QUEUE_FULL",
                        "error", safeMessage(error, "write queue full"),
                        "requestId", requestId,
                        "commandQueryUrl", "/api/commands/" + requestId,
                        "retriable", true));
    }

    @ExceptionHandler(ReviewException.class)
    public ResponseEntity<Map<String, Object>> review(ReviewException error) {
        if (error.code() == ReviewException.Code.NOT_FOUND) {
            return ResponseEntity.unprocessableEntity()
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "BATCH_NOT_FOUND", "stage", "ENTRY_VALIDATION",
                            "error", "requested batch was not found"));
        }
        return ResponseEntity.unprocessableEntity()
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "UNPROCESSABLE_ENTITY", "stage",
                        error.code() == ReviewException.Code.INVALID_INPUT ? "ENTRY_VALIDATION" : "EXECUTION",
                        "error", safeMessage(error, "review validation failed")));
    }

    @ExceptionHandler(local.agentpannel.application.TaskArtifactService.DeliveryArtifactConflictException.class)
    public ResponseEntity<Map<String, Object>> artifactConflict(
            local.agentpannel.application.TaskArtifactService.DeliveryArtifactConflictException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .body(map("code", "DELIVERY_CONFLICT", "error", safeMessage(error, "artifact unavailable")));
    }

    private static String safeMessage(Throwable error, String fallback) {
        String message = error.getMessage();
        if (message == null || message.isBlank()) {
            return fallback;
        }
        if (message.contains("session-events.") || message.contains("AP_P1_SID")) {
            return fallback;
        }
        return message.length() > 200 ? message.substring(0, 200) : message;
    }

    private static Map<String, Object> map(Object... kv) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            result.put((String) kv[i], kv[i + 1]);
        }
        return result;
    }
}
