package local.agentpannel;

import java.nio.file.Path;
import java.util.List;
import local.agentpannel.persistence.BusinessDatabase;
import local.agentpannel.persistence.BusinessProjectionConsumer;

/**
 * Test-only child JVM: persists events 4 and 5 inside an open transaction and halts before COMMIT.
 * Never packaged in the main JAR.
 */
public final class ProjectionCrashChildMain {
    public static void main(String[] args) {
        Path workspace = Path.of(args[0]);
        try (BusinessDatabase db = BusinessDatabase.open(workspace)) {
            db.migrate();
            db.writer().submitInternal("projection-uncommitted-batch", "crash-before-cursor-commit", c -> {
                c.createStatement().executeUpdate(
                        "INSERT INTO execution_record(task_id, source_event_id, type, occurred_at, framework_cursor, created_at) "
                                + "VALUES ('task-proj','ev-uncommitted-4','turn.progress',400,4,400) ON CONFLICT DO NOTHING");
                c.createStatement().executeUpdate(
                        "INSERT INTO execution_record(task_id, source_event_id, type, occurred_at, framework_cursor, created_at) "
                                + "VALUES ('task-proj','ev-uncommitted-5','turn.progress',500,5,500) ON CONFLICT DO NOTHING");
                System.out.println("BATCH_WRITTEN_BEFORE_COMMIT_CURSOR=3");
                System.out.flush();
                Runtime.getRuntime().halt(98);
                return null;
            });
        }
    }
}
