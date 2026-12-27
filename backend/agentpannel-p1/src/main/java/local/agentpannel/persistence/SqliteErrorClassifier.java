package local.agentpannel.persistence;

import java.sql.SQLException;
import java.util.Locale;
import org.sqlite.SQLiteException;
import org.sqlite.SQLiteErrorCode;

public final class SqliteErrorClassifier {
    public enum Category {
        BUSY,
        LOCKED,
        CONSTRAINT,
        OTHER
    }

    public record Classification(
            Category category,
            int errorCode,
            int extendedErrorCode,
            boolean retriableByBackoff,
            boolean deterministicConflict,
            String sqlContext) {}

    private SqliteErrorClassifier() {}

    public static Category categoryOf(Throwable error) {
        for (Throwable cursor = error; cursor != null; cursor = cursor.getCause()) {
            if (cursor instanceof SQLiteException sqliteException) {
                return categoryOfCode(sqliteException.getResultCode());
            }
            if (cursor instanceof SQLException sqlException) {
                Category mapped = fromMessage(sqlException.getMessage());
                if (mapped != null) {
                    return mapped;
                }
            }
        }
        return Category.OTHER;
    }

    public static Classification classify(Throwable error, String sqlContext) {
        Category category = categoryOf(error);
        int code = -1;
        int extended = -1;
        for (Throwable cursor = error; cursor != null; cursor = cursor.getCause()) {
            if (cursor instanceof SQLiteException sqliteException) {
                SQLiteErrorCode result = sqliteException.getResultCode();
                extended = result.code;
                code = extended & 0xFF;
                break;
            }
        }
        boolean retry =
                category == Category.BUSY
                        && (code == -1 || code == SQLiteErrorCode.SQLITE_BUSY.code);
        return new Classification(
                category,
                code,
                extended,
                retry,
                category == Category.CONSTRAINT,
                sqlContext == null ? "" : sqlContext);
    }

    public static Category categoryOfCode(SQLiteErrorCode resultCode) {
        if (resultCode == null) {
            return Category.OTHER;
        }
        int primary = resultCode.code & 0xFF;
        if (primary == SQLiteErrorCode.SQLITE_BUSY.code) {
            return Category.BUSY;
        }
        if (primary == SQLiteErrorCode.SQLITE_LOCKED.code) {
            return Category.LOCKED;
        }
        if (primary == SQLiteErrorCode.SQLITE_CONSTRAINT.code) {
            return Category.CONSTRAINT;
        }
        return Category.OTHER;
    }

    private static Category fromMessage(String message) {
        if (message == null) {
            return null;
        }
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains("[sqlite_busy") || lower.contains("database is locked")) {
            return Category.BUSY;
        }
        if (lower.contains("[sqlite_locked")) {
            return Category.LOCKED;
        }
        if (lower.contains("[sqlite_constraint")) {
            return Category.CONSTRAINT;
        }
        return null;
    }
}
