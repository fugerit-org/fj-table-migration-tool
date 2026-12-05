package org.fugerit.java.table.migration.tool;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Centralized SQL statements, column definitions, and SQL identifier validation for the
 * table history migration.
 * All statements use standard ANSI SQL and parameterized placeholders so they run without
 * modification on both H2 (Oracle compatibility mode) and Oracle Database.
 */
public final class MigrationQueries {

    private static final Pattern VALID_TABLE_NAME = Pattern
            .compile("^[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?$");

    private static final Pattern VALID_COLUMN_NAME = Pattern
            .compile("^[A-Za-z_][A-Za-z0-9_]*$");

    public static final String TABLE_SOURCE = "APP_DATA.OPERATION_LOG";
    public static final String TABLE_HISTORY = "APP_DATA.OPERATION_LOG_HISTORY";
    public static final String DEFAULT_DELETE_KEY = "id";

    public static final List<String> REQUIRED_COLUMNS = Collections.unmodifiableList(Arrays.asList(
            "ID", "EXTERNAL_OP_ID", "TRANSACTION_ID", "START_TIME", "END_TIME",
            "TENANT_ID", "OUTCOME_CODE", "HTTP_URL", "HTTP_METHOD", "HTTP_STATUS",
            "USERNAME", "NOTES", "ERROR_MESSAGE", "ARCHIVE_MODE", "APP_NAME",
            "LIB_VERSION", "SERVICE_VERSION", "OPERATION_TYPE_ID"));

    public static final String HISTORY_COLUMNS = String.join(", ", REQUIRED_COLUMNS);

    public static final String SELECT_SOURCE_SQL = "SELECT " + HISTORY_COLUMNS + " FROM " + TABLE_SOURCE;

    public static final String INSERT_HISTORY_SQL = buildInsertSql(TABLE_HISTORY);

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
     * Builds the parameterized INSERT statement targeting the given validated table name.
     */
    public static String buildInsertSql(String targetTable) {
        String safeTargetTable = validateTableName(targetTable);
        return "INSERT INTO " + safeTargetTable + " (" + HISTORY_COLUMNS + ") "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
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

}
