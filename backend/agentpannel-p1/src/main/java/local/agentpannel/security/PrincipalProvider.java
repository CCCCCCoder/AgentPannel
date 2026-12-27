package local.agentpannel.security;

/** Supplies the trusted server-side principal. Implementations never read HTTP headers or cookies. */
@FunctionalInterface
public interface PrincipalProvider {
    String currentOwnerId();
}
