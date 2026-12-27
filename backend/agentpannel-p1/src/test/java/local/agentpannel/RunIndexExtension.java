package local.agentpannel;

import org.junit.jupiter.api.extension.BeforeTestExecutionCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;

public final class RunIndexExtension
        implements BeforeTestExecutionCallback, TestWatcher {
    @Override
    public void beforeTestExecution(ExtensionContext context) {
        EvidenceSupport.recordTestStarted(key(context));
    }

    @Override
    public void testSuccessful(ExtensionContext context) {
        EvidenceSupport.recordTestResult(key(context), "passed", null);
    }

    @Override
    public void testFailed(ExtensionContext context, Throwable cause) {
        EvidenceSupport.recordTestResult(key(context), "failed", cause);
    }

    @Override
    public void testAborted(ExtensionContext context, Throwable cause) {
        EvidenceSupport.recordTestResult(key(context), "aborted", cause);
    }

    @Override
    public void testDisabled(ExtensionContext context, java.util.Optional<String> reason) {
        EvidenceSupport.recordTestResult(
                key(context),
                "skipped",
                reason.map(IllegalStateException::new).orElse(null));
    }

    private static String key(ExtensionContext context) {
        String className =
                context.getTestClass().map(Class::getName).orElse("unknown-class");
        return className + "#" + context.getDisplayName();
    }
}
