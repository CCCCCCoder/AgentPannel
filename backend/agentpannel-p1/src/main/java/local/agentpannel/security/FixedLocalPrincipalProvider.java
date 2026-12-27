package local.agentpannel.security;

/** Formal single-user principal; no profile, header, cookie or system-property switch. */
public final class FixedLocalPrincipalProvider implements PrincipalProvider {
    public static final String LOCAL_OWNER_ID = "local-owner";

    @Override
    public String currentOwnerId() {
        return LOCAL_OWNER_ID;
    }
}
