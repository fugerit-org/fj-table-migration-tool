package org.fugerit.java.table.migration.tool;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.fugerit.java.table.migration.tool.pipeline.MigrationRecord;

/**
 * Helper responsible for metadata-based column resolution, null-safe JDBC extraction
 * into {@link MigrationRecord} instances, and {@link PreparedStatement} binding
 * regardless of column ordering in custom source queries.
 */
public final class JdbcBindingHelper {

    private static final Set<String> REQUIRED_COLUMN_SET = Collections.unmodifiableSet(
            new HashSet<>(MigrationQueries.REQUIRED_COLUMNS));

    private JdbcBindingHelper() {
    }

    /**
     * Resolved 1-based {@link ResultSet} column positions for required target columns
     * and any additional columns projected by the source query (such as custom deletion keys).
     */
    public static final class ColumnMapping {

        private final int[] requiredIndexes;
        private final Map<String, Integer> extraColumns;

        ColumnMapping(int[] requiredIndexes, Map<String, Integer> extraColumns) {
            this.requiredIndexes = requiredIndexes;
            this.extraColumns = Collections.unmodifiableMap(extraColumns);
        }

        int indexFor(int colConstant) {
            return requiredIndexes[colConstant - 1];
        }

        Map<String, Integer> getExtraColumns() {
            return extraColumns;
        }

    }

    /**
     * Resolves 1-based {@link ResultSet} column indexes for all required target columns
     * and optionally validates that a custom key column is also present.
     */
    public static ColumnMapping resolveColumnMapping(ResultSetMetaData metaData, String requiredKeyColumn)
            throws SQLException {
        Map<String, Integer> availableColumns = extractColumnMap(metaData);
        List<String> requiredColumns = MigrationQueries.REQUIRED_COLUMNS;
        int[] resolved = new int[requiredColumns.size()];
        for (int i = 0; i < requiredColumns.size(); i++) {
            String colName = requiredColumns.get(i);
            Integer rsIndex = availableColumns.get(colName);
            if (rsIndex == null) {
                throw new SQLException("Configured source query is missing required column: " + colName);
            }
            resolved[i] = rsIndex;
        }
        validateRequiredKeyColumn(availableColumns, requiredKeyColumn);
        Map<String, Integer> extras = extractExtraColumns(availableColumns);
        return new ColumnMapping(resolved, extras);
    }

    /**
     * Extracts the current {@link ResultSet} row into an immutable {@link MigrationRecord}.
     */
    public static MigrationRecord readRecord(ResultSet rs, ColumnMapping mapping) throws SQLException {
        MigrationRecord.Builder builder = MigrationRecord.builder()
                .put("ID", rs.getBigDecimal(mapping.indexFor(MigrationQueries.COL_ID)))
                .put("EXTERNAL_OP_ID", rs.getString(mapping.indexFor(MigrationQueries.COL_EXTERNAL_OP_ID)))
                .put("TRANSACTION_ID", rs.getString(mapping.indexFor(MigrationQueries.COL_TRANSACTION_ID)))
                .put("START_TIME", rs.getTimestamp(mapping.indexFor(MigrationQueries.COL_START_TIME)))
                .put("END_TIME", rs.getTimestamp(mapping.indexFor(MigrationQueries.COL_END_TIME)))
                .put("TENANT_ID", readNullableLong(rs, mapping.indexFor(MigrationQueries.COL_TENANT_ID)))
                .put("OUTCOME_CODE", readNullableInt(rs, mapping.indexFor(MigrationQueries.COL_OUTCOME_CODE)))
                .put("HTTP_URL", rs.getString(mapping.indexFor(MigrationQueries.COL_HTTP_URL)))
                .put("HTTP_METHOD", rs.getString(mapping.indexFor(MigrationQueries.COL_HTTP_METHOD)))
                .put("HTTP_STATUS", readNullableInt(rs, mapping.indexFor(MigrationQueries.COL_HTTP_STATUS)))
                .put("USERNAME", rs.getString(mapping.indexFor(MigrationQueries.COL_USERNAME)))
                .put("NOTES", rs.getString(mapping.indexFor(MigrationQueries.COL_NOTES)))
                .put("ERROR_MESSAGE", rs.getString(mapping.indexFor(MigrationQueries.COL_ERROR_MESSAGE)))
                .put("ARCHIVE_MODE", readNullableInt(rs, mapping.indexFor(MigrationQueries.COL_ARCHIVE_MODE)))
                .put("APP_NAME", rs.getString(mapping.indexFor(MigrationQueries.COL_APP_NAME)))
                .put("LIB_VERSION", rs.getString(mapping.indexFor(MigrationQueries.COL_LIB_VERSION)))
                .put("SERVICE_VERSION", rs.getString(mapping.indexFor(MigrationQueries.COL_SERVICE_VERSION)))
                .put("OPERATION_TYPE_ID",
                        readNullableLong(rs, mapping.indexFor(MigrationQueries.COL_OPERATION_TYPE_ID)));
        for (Map.Entry<String, Integer> extra : mapping.getExtraColumns().entrySet()) {
            builder.put(extra.getKey(), rs.getObject(extra.getValue()));
        }
        return builder.build();
    }

    /**
     * Binds all required target columns from the given {@link MigrationRecord} onto the destination INSERT statement.
     */
    public static void bindInsert(MigrationRecord record, PreparedStatement insertPs) throws SQLException {
        setNullableBigDecimal(insertPs, MigrationQueries.COL_ID, toBigDecimal(record.get("ID")));
        setNullableString(insertPs, MigrationQueries.COL_EXTERNAL_OP_ID, toStringValue(record.get("EXTERNAL_OP_ID")));
        setNullableString(insertPs, MigrationQueries.COL_TRANSACTION_ID, toStringValue(record.get("TRANSACTION_ID")));
        setNullableTimestamp(insertPs, MigrationQueries.COL_START_TIME, (Timestamp) record.get("START_TIME"));
        setNullableTimestamp(insertPs, MigrationQueries.COL_END_TIME, (Timestamp) record.get("END_TIME"));
        setNullableLong(insertPs, MigrationQueries.COL_TENANT_ID, toLong(record.get("TENANT_ID")));
        setNullableInt(insertPs, MigrationQueries.COL_OUTCOME_CODE, toInteger(record.get("OUTCOME_CODE")));
        setNullableString(insertPs, MigrationQueries.COL_HTTP_URL, toStringValue(record.get("HTTP_URL")));
        setNullableString(insertPs, MigrationQueries.COL_HTTP_METHOD, toStringValue(record.get("HTTP_METHOD")));
        setNullableInt(insertPs, MigrationQueries.COL_HTTP_STATUS, toInteger(record.get("HTTP_STATUS")));
        setNullableString(insertPs, MigrationQueries.COL_USERNAME, toStringValue(record.get("USERNAME")));
        setNullableString(insertPs, MigrationQueries.COL_NOTES, toStringValue(record.get("NOTES")));
        setNullableString(insertPs, MigrationQueries.COL_ERROR_MESSAGE, toStringValue(record.get("ERROR_MESSAGE")));
        setNullableInt(insertPs, MigrationQueries.COL_ARCHIVE_MODE, toInteger(record.get("ARCHIVE_MODE")));
        setNullableString(insertPs, MigrationQueries.COL_APP_NAME, toStringValue(record.get("APP_NAME")));
        setNullableString(insertPs, MigrationQueries.COL_LIB_VERSION, toStringValue(record.get("LIB_VERSION")));
        setNullableString(insertPs, MigrationQueries.COL_SERVICE_VERSION,
                toStringValue(record.get("SERVICE_VERSION")));
        setNullableLong(insertPs, MigrationQueries.COL_OPERATION_TYPE_ID, toLong(record.get("OPERATION_TYPE_ID")));
    }

    /**
     * Binds a generic key parameter value onto a {@link PreparedStatement} with type-aware JDBC setters.
     */
    public static void bindValue(PreparedStatement ps, int targetIndex, Object value) throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, Types.VARCHAR);
        } else if (value instanceof BigDecimal) {
            ps.setBigDecimal(targetIndex, (BigDecimal) value);
        } else if (value instanceof String) {
            ps.setString(targetIndex, (String) value);
        } else if (value instanceof Long) {
            ps.setLong(targetIndex, (Long) value);
        } else if (value instanceof Integer) {
            ps.setInt(targetIndex, (Integer) value);
        } else if (value instanceof Timestamp) {
            ps.setTimestamp(targetIndex, (Timestamp) value);
        } else {
            ps.setObject(targetIndex, value);
        }
    }

    private static void validateRequiredKeyColumn(Map<String, Integer> availableColumns, String requiredKeyColumn)
            throws SQLException {
        if (requiredKeyColumn == null || requiredKeyColumn.trim().isEmpty()) {
            return;
        }
        String normalizedKey = requiredKeyColumn.trim().toUpperCase(Locale.ROOT);
        if (!availableColumns.containsKey(normalizedKey)) {
            throw new SQLException(
                    "Configured source query is missing required delete key column: " + requiredKeyColumn);
        }
    }

    private static Map<String, Integer> extractExtraColumns(Map<String, Integer> availableColumns) {
        Map<String, Integer> extras = new LinkedHashMap<>();
        for (Map.Entry<String, Integer> entry : availableColumns.entrySet()) {
            if (!REQUIRED_COLUMN_SET.contains(entry.getKey())) {
                extras.put(entry.getKey(), entry.getValue());
            }
        }
        return extras;
    }

    private static Map<String, Integer> extractColumnMap(ResultSetMetaData metaData) throws SQLException {
        int columnCount = metaData.getColumnCount();
        Map<String, Integer> map = new HashMap<>(columnCount * 2);
        for (int i = 1; i <= columnCount; i++) {
            String label = metaData.getColumnLabel(i);
            if (label != null && !label.trim().isEmpty()) {
                map.put(label.trim().toUpperCase(Locale.ROOT), i);
            }
            String name = metaData.getColumnName(i);
            if (name != null && !name.trim().isEmpty()) {
                map.putIfAbsent(name.trim().toUpperCase(Locale.ROOT), i);
            }
        }
        return map;
    }

    private static Long readNullableLong(ResultSet rs, int index) throws SQLException {
        long value = rs.getLong(index);
        return rs.wasNull() ? null : value;
    }

    private static Integer readNullableInt(ResultSet rs, int index) throws SQLException {
        int value = rs.getInt(index);
        return rs.wasNull() ? null : value;
    }

    private static BigDecimal toBigDecimal(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof BigDecimal) {
            return (BigDecimal) value;
        }
        if (value instanceof Number) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        return new BigDecimal(value.toString());
    }

    private static Long toLong(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        return Long.valueOf(value.toString());
    }

    private static Integer toInteger(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        return Integer.valueOf(value.toString());
    }

    private static String toStringValue(Object value) {
        return value == null ? null : value.toString();
    }

    private static void setNullableBigDecimal(PreparedStatement ps, int targetIndex, BigDecimal value)
            throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, Types.NUMERIC);
        } else {
            ps.setBigDecimal(targetIndex, value);
        }
    }

    private static void setNullableString(PreparedStatement ps, int targetIndex, String value)
            throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, Types.VARCHAR);
        } else {
            ps.setString(targetIndex, value);
        }
    }

    private static void setNullableTimestamp(PreparedStatement ps, int targetIndex, Timestamp value)
            throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, Types.TIMESTAMP);
        } else {
            ps.setTimestamp(targetIndex, value);
        }
    }

    private static void setNullableLong(PreparedStatement ps, int targetIndex, Long value)
            throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, Types.NUMERIC);
        } else {
            ps.setLong(targetIndex, value);
        }
    }

    private static void setNullableInt(PreparedStatement ps, int targetIndex, Integer value)
            throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, Types.NUMERIC);
        } else {
            ps.setInt(targetIndex, value);
        }
    }

}
