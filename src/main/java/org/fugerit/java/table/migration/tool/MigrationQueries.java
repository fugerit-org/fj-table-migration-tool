package org.fugerit.java.table.migration.tool;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Centralized SQL identifier validation, dynamic SQL builders, and default demo schema
 * constants for the table migration tool.
 *
 * <p>
 * Runtime column resolution and destination {@code INSERT} statement generation are driven
 * dynamically by the configured source {@code SELECT} query metadata and the records flowing
 * through the pipeline. The {@code TABLE_SOURCE}, {@code TABLE_HISTORY}, and
 * {@code REQUIRED_COLUMNS} constants are provided as defaults for the bundled demo schema
 * ({@code sql/schema.sql}).
 * </p>
 */
public final class MigrationQueries {

    private static final Pattern VALID_TABLE_NAME = Pattern
            .compile("^[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?$");

    private static final Pattern VALID_COLUMN_NAME = Pattern
            .compile("^[A-Za-z_][A-Za-z0-9_]*$");

    public static final String TABLE_SOURCE = "APP_DATA.OPERATION_LOG";
    public static final String TABLE_HISTORY = "APP_DATA.OPERATION_LOG_HISTORY";
    public static final String DEFAULT_DELETE_KEY = "id";

    /**
     * Default column list for the bundled demo schema ({@code sql/schema.sql}).
     */
    public static final List<String> REQUIRED_COLUMNS = Collections.unmodifiableList(Arrays.asList(
            "ID", "EXTERNAL_OP_ID", "TRANSACTION_ID", "START_TIME", "END_TIME",
            "TENANT_ID", "OUTCOME_CODE", "HTTP_URL", "HTTP_METHOD", "HTTP_STATUS",
            "USERNAME", "NOTES", "ERROR_MESSAGE", "ARCHIVE_MODE", "APP_NAME",
            "LIB_VERSION", "SERVICE_VERSION", "OPERATION_TYPE_ID"));

    public static final String HISTORY_COLUMNS = String.join(", ", REQUIRED_COLUMNS);

    public static final String SELECT_SOURCE_SQL = "SELECT " + HISTORY_COLUMNS + " FROM " + TABLE_SOURCE;

    public static final String INSERT_HISTORY_SQL = buildInsertSql(TABLE_HISTORY, REQUIRED_COLUMNS);

    public static final String DELETE_SOURCE_SQL = buildDeleteSql(TABLE_SOURCE, DEFAULT_DELETE_KEY);

    public static final int COL_ID = 1;
    public static final int COL_EXTERNAL_OP_ID = 2;
    public static final int COL_TRANSACTION_ID = 3;
    public static final int COL_START_TIME = 4;
    public static final int COL_END_TIME = 5;
    public static final int COL_TENANT_ID = 6;
    public static final int COL_OUTCOME_CODE = 7;
    public static final int COL_HTTP_URL = 8;
    public static final int COL_HTTP_METHOD = 9;
    public static final int COL_HTTP_STATUS = 10;
    public static final int COL_USERNAME = 11;
    public static final int COL_NOTES = 12;
    public static final int COL_ERROR_MESSAGE = 13;
    public static final int COL_ARCHIVE_MODE = 14;
    public static final int COL_APP_NAME = 15;
    public static final int COL_LIB_VERSION = 16;
    public static final int COL_SERVICE_VERSION = 17;
    public static final int COL_OPERATION_TYPE_ID = 18;

    private MigrationQueries() {
    }

    /**
     * Validates a SQL table identifier (optional schema prefix plus table name).
     */
    public static String validateTableName(String tableName) {
        if (tableName == null || !VALID_TABLE_NAME.matcher(tableName.trim()).matches()) {
            throw new IllegalArgumentException("Invalid table name: " + tableName);
        }
        return tableName.trim();
    }

    /**
     * Validates a SQL column identifier.
     */
    public static String validateColumnName(String columnName) {
        if (columnName == null || !VALID_COLUMN_NAME.matcher(columnName.trim()).matches()) {
            throw new IllegalArgumentException("Invalid column name: " + columnName);
        }
        return columnName.trim();
    }

    /**
     * Builds a parameterized INSERT statement targeting the given validated table name
     * using the default demo schema columns.
     */
    public static String buildInsertSql(String targetTable) {
        return buildInsertSql(targetTable, REQUIRED_COLUMNS);
    }

    /**
     * Builds a parameterized INSERT statement targeting the given validated table name
     * for the supplied list of validated column names.
     */
    public static String buildInsertSql(String targetTable, List<String> columns) {
        String safeTargetTable = validateTableName(targetTable);
        if (columns == null || columns.isEmpty()) {
            throw new IllegalArgumentException("columns must not be null or empty");
        }
        List<String> safeColumns = new ArrayList<>(columns.size());
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            safeColumns.add(validateColumnName(columns.get(i)).toUpperCase(Locale.ROOT));
            if (i > 0) {
                placeholders.append(", ");
            }
            placeholders.append('?');
        }
        return "INSERT INTO " + safeTargetTable + " (" + String.join(", ", safeColumns) + ") "
                + "VALUES (" + placeholders + ")";
    }

    /**
     * Builds a parameterized DELETE statement for {@link #TABLE_SOURCE} using the given key column.
     */
    public static String buildDeleteSql(String deleteKeyColumn) {
        return buildDeleteSql(TABLE_SOURCE, deleteKeyColumn);
    }

    /**
     * Builds a parameterized DELETE statement targeting the given validated source table and key column.
     */
    public static String buildDeleteSql(String sourceTable, String deleteKeyColumn) {
        String safeSourceTable = validateTableName(sourceTable);
        String safeColumn = validateColumnName(deleteKeyColumn).toUpperCase(Locale.ROOT);
        return "DELETE FROM " + safeSourceTable + " WHERE " + safeColumn + " = ?";
    }

    /**
     * Attempts to extract the source table identifier from the top-level {@code FROM} clause
     * of a {@code SELECT} query, ignoring nested parentheses and single-quoted string literals.
     * Returns {@code null} if no simple table identifier can be determined.
     */
    public static String extractSourceTable(String sourceQuery) {
        if (sourceQuery == null || sourceQuery.trim().isEmpty()) {
            return null;
        }
        int fromEnd = findTopLevelFromEnd(sourceQuery);
        if (fromEnd < 0) {
            return null;
        }
        String token = readNextIdentifierToken(sourceQuery, fromEnd);
        return (token != null && VALID_TABLE_NAME.matcher(token).matches()) ? token : null;
    }

    private static int findTopLevelFromEnd(String sql) {
        int depth = 0;
        boolean inQuote = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (c == '\'') {
                inQuote = !inQuote;
            } else if (!inQuote) {
                if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth = Math.max(0, depth - 1);
                } else if (depth == 0 && isFromKeywordAt(sql, i)) {
                    return i + 4;
                }
            }
        }
        return -1;
    }

    private static boolean isFromKeywordAt(String sql, int index) {
        if (!sql.regionMatches(true, index, "FROM", 0, 4)) {
            return false;
        }
        boolean validBefore = (index == 0) || !isSqlIdentChar(sql.charAt(index - 1));
        boolean validAfter = (index + 4 < sql.length()) && Character.isWhitespace(sql.charAt(index + 4));
        return validBefore && validAfter;
    }

    private static String readNextIdentifierToken(String sql, int start) {
        int pos = start;
        while (pos < sql.length() && Character.isWhitespace(sql.charAt(pos))) {
            pos++;
        }
        int tokenStart = pos;
        while (pos < sql.length() && (isSqlIdentChar(sql.charAt(pos)) || sql.charAt(pos) == '.')) {
            pos++;
        }
        return pos > tokenStart ? sql.substring(tokenStart, pos) : null;
    }

    private static boolean isSqlIdentChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }

}
