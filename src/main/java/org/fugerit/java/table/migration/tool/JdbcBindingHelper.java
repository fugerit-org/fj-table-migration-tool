package org.fugerit.java.table.migration.tool;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Helper responsible for metadata-based column resolution, null-safe JDBC extraction,
 * and PreparedStatement binding regardless of column ordering in custom source queries.
 */
final class JdbcBindingHelper {

    private JdbcBindingHelper() {
    }

    /**
     * Resolves 1-based {@link ResultSet} column indexes for all required target columns.
     * Validates upfront that {@code ID} and every column required by the target table
     * are present in the configured source query.
     */
    static int[] resolveColumnIndexes(ResultSetMetaData metaData) throws SQLException {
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
        return resolved;
    }

    static BigDecimal bindInsertAndReturnId(ResultSet rs, int[] srcIdx, PreparedStatement insertPs)
            throws SQLException {
        BigDecimal id = rs.getBigDecimal(srcIdx[MigrationQueries.COL_ID - 1]);
        setNullableBigDecimal(insertPs, MigrationQueries.COL_ID, id);
        copyString(rs, srcIdx[MigrationQueries.COL_EXTERNAL_OP_ID - 1], insertPs,
                MigrationQueries.COL_EXTERNAL_OP_ID);
        copyString(rs, srcIdx[MigrationQueries.COL_TRANSACTION_ID - 1], insertPs,
                MigrationQueries.COL_TRANSACTION_ID);
        copyTimestamp(rs, srcIdx[MigrationQueries.COL_START_TIME - 1], insertPs, MigrationQueries.COL_START_TIME);
        copyTimestamp(rs, srcIdx[MigrationQueries.COL_END_TIME - 1], insertPs, MigrationQueries.COL_END_TIME);
        copyLong(rs, srcIdx[MigrationQueries.COL_TENANT_ID - 1], insertPs, MigrationQueries.COL_TENANT_ID);
        copyInt(rs, srcIdx[MigrationQueries.COL_OUTCOME_CODE - 1], insertPs, MigrationQueries.COL_OUTCOME_CODE);
        copyString(rs, srcIdx[MigrationQueries.COL_HTTP_URL - 1], insertPs, MigrationQueries.COL_HTTP_URL);
        copyString(rs, srcIdx[MigrationQueries.COL_HTTP_METHOD - 1], insertPs, MigrationQueries.COL_HTTP_METHOD);
        copyInt(rs, srcIdx[MigrationQueries.COL_HTTP_STATUS - 1], insertPs, MigrationQueries.COL_HTTP_STATUS);
        copyString(rs, srcIdx[MigrationQueries.COL_USERNAME - 1], insertPs, MigrationQueries.COL_USERNAME);
        copyString(rs, srcIdx[MigrationQueries.COL_NOTES - 1], insertPs, MigrationQueries.COL_NOTES);
        copyString(rs, srcIdx[MigrationQueries.COL_ERROR_MESSAGE - 1], insertPs,
                MigrationQueries.COL_ERROR_MESSAGE);
        copyInt(rs, srcIdx[MigrationQueries.COL_ARCHIVE_MODE - 1], insertPs, MigrationQueries.COL_ARCHIVE_MODE);
        copyString(rs, srcIdx[MigrationQueries.COL_APP_NAME - 1], insertPs, MigrationQueries.COL_APP_NAME);
        copyString(rs, srcIdx[MigrationQueries.COL_LIB_VERSION - 1], insertPs, MigrationQueries.COL_LIB_VERSION);
        copyString(rs, srcIdx[MigrationQueries.COL_SERVICE_VERSION - 1], insertPs,
                MigrationQueries.COL_SERVICE_VERSION);
        copyLong(rs, srcIdx[MigrationQueries.COL_OPERATION_TYPE_ID - 1], insertPs,
                MigrationQueries.COL_OPERATION_TYPE_ID);
        return id;
    }

    static void bindDelete(PreparedStatement deletePs, BigDecimal id) throws SQLException {
        setNullableBigDecimal(deletePs, 1, id);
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

    private static void setNullableBigDecimal(PreparedStatement ps, int targetIndex, BigDecimal value)
            throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, Types.NUMERIC);
        } else {
            ps.setBigDecimal(targetIndex, value);
        }
    }

    private static void copyString(ResultSet rs, int sourceIndex, PreparedStatement ps, int targetIndex)
            throws SQLException {
        String value = rs.getString(sourceIndex);
        if (value == null) {
            ps.setNull(targetIndex, Types.VARCHAR);
        } else {
            ps.setString(targetIndex, value);
        }
    }

    private static void copyTimestamp(ResultSet rs, int sourceIndex, PreparedStatement ps, int targetIndex)
            throws SQLException {
        Timestamp value = rs.getTimestamp(sourceIndex);
        if (value == null) {
            ps.setNull(targetIndex, Types.TIMESTAMP);
        } else {
            ps.setTimestamp(targetIndex, value);
        }
    }

    private static void copyLong(ResultSet rs, int sourceIndex, PreparedStatement ps, int targetIndex)
            throws SQLException {
        long value = rs.getLong(sourceIndex);
        if (rs.wasNull()) {
            ps.setNull(targetIndex, Types.NUMERIC);
        } else {
            ps.setLong(targetIndex, value);
        }
    }

    private static void copyInt(ResultSet rs, int sourceIndex, PreparedStatement ps, int targetIndex)
            throws SQLException {
        int value = rs.getInt(sourceIndex);
        if (rs.wasNull()) {
            ps.setNull(targetIndex, Types.NUMERIC);
        } else {
            ps.setInt(targetIndex, value);
        }
    }

}
