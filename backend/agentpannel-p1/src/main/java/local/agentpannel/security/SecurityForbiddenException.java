package local.agentpannel.security;

/** HTTP 403 semantic for Host, Origin, session or CSRF rejection. */
public final class SecurityForbiddenException extends RuntimeException {
    public SecurityForbiddenException(String message) {
        super(message);
    }

    public int statusCode() {
        return 403;
    }
}
