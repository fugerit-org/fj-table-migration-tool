package org.fugerit.java.table.migration.tool;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.fugerit.java.table.migration.tool.pipeline.MigrationRecord;

/**
 * Helper responsible for dynamic {@link ResultSetMetaData}-driven column resolution,
 * null-safe JDBC extraction into {@link MigrationRecord} instances, and
 * {@link PreparedStatement} binding for any configured source query.
 */
public final class JdbcBindingHelper {

    private JdbcBindingHelper() {
    }

    /**
     * Metadata descriptor for a single column projected by the configured source query.
     */
    public static final class ColumnDescriptor {

        private final String name;
        private final int index;
        private final int sqlType;
        private final int precision;
        private final int scale;

        ColumnDescriptor(String name, int index, int sqlType, int precision, int scale) {
            this.name = name;
            this.index = index;
            this.sqlType = sqlType;
            this.precision = precision;
            this.scale = scale;
        }

        public String getName() {
            return name;
        }

        public int getIndex() {
            return index;
        }

        public int getSqlType() {
            return sqlType;
        }

        public int getPrecision() {
            return precision;
        }

        public int getScale() {
            return scale;
        }

    }

    /**
     * Ordered column metadata discovered directly from the source query's {@link ResultSetMetaData}.
     */
    public static final class ColumnMapping {

        private final List<ColumnDescriptor> columns;
        private final Map<String, Integer> sqlTypes;

        ColumnMapping(List<ColumnDescriptor> columns, Map<String, Integer> sqlTypes) {
            this.columns = Collections.unmodifiableList(columns);
            this.sqlTypes = Collections.unmodifiableMap(sqlTypes);
        }

        public List<ColumnDescriptor> getColumns() {
            return columns;
        }

        public Map<String, Integer> getSqlTypes() {
            return sqlTypes;
        }

    }

    /**
     * Resolves all projected columns dynamically from {@link ResultSetMetaData} and validates
     * that any required deletion key column is present in the source query.
     */
    public static ColumnMapping resolveColumnMapping(ResultSetMetaData metaData, String requiredKeyColumn)
            throws SQLException {
        int columnCount = metaData.getColumnCount();
        if (columnCount <= 0) {
            throw new SQLException("Configured source query returned no columns");
        }
        List<ColumnDescriptor> columns = new ArrayList<>(columnCount);
        Map<String, Integer> sqlTypes = new LinkedHashMap<>();
        for (int i = 1; i <= columnCount; i++) {
            String colName = resolveColumnName(metaData, i);
            int sqlType = metaData.getColumnType(i);
            int precision = metaData.getPrecision(i);
            int scale = metaData.getScale(i);
            columns.add(new ColumnDescriptor(colName, i, sqlType, precision, scale));
            sqlTypes.put(colName, sqlType);
        }
        validateRequiredKeyColumn(sqlTypes, requiredKeyColumn);
        return new ColumnMapping(columns, sqlTypes);
    }

    /**
     * Extracts all columns of the current {@link ResultSet} row into an immutable {@link MigrationRecord}.
     */
    public static MigrationRecord readRecord(ResultSet rs, ColumnMapping mapping) throws SQLException {
        MigrationRecord.Builder builder = MigrationRecord.builder();
        for (ColumnDescriptor column : mapping.getColumns()) {
            builder.put(column.getName(), readColumnValue(rs, column));
        }
        return builder.build();
    }

    /**
     * Binds the specified columns from {@code record} onto the destination INSERT {@link PreparedStatement}.
     */
    public static void bindInsert(MigrationRecord record, List<String> targetColumns,
            Map<String, Integer> sqlTypes, PreparedStatement insertPs) throws SQLException {
        for (int i = 0; i < targetColumns.size(); i++) {
            String columnName = targetColumns.get(i);
            int sqlType = resolveSqlType(sqlTypes, columnName);
            bindValue(insertPs, i + 1, record.get(columnName), sqlType);
        }
    }

    /**
     * Binds a generic parameter value onto a {@link PreparedStatement} with type-aware JDBC setters.
     */
    public static void bindValue(PreparedStatement ps, int targetIndex, Object value) throws SQLException {
        bindValue(ps, targetIndex, value, Types.VARCHAR);
    }

    /**
     * Binds a parameter value onto a {@link PreparedStatement}, using {@code sqlType} for null values.
     */
    public static void bindValue(PreparedStatement ps, int targetIndex, Object value, int sqlType)
            throws SQLException {
        if (value == null) {
            ps.setNull(targetIndex, sqlType);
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
        } else if (value instanceof Date) {
            ps.setDate(targetIndex, (Date) value);
        } else if (value instanceof Boolean) {
            ps.setBoolean(targetIndex, (Boolean) value);
        } else {
            ps.setObject(targetIndex, value);
        }
    }

    private static String resolveColumnName(ResultSetMetaData metaData, int index) throws SQLException {
        String label = metaData.getColumnLabel(index);
        String raw = (label != null && !label.trim().isEmpty()) ? label : metaData.getColumnName(index);
        if (raw == null || raw.trim().isEmpty()) {
            throw new SQLException("Source query column at index " + index + " has no column name or label");
        }
        return raw.trim().toUpperCase(Locale.ROOT);
    }

    private static void validateRequiredKeyColumn(Map<String, Integer> availableColumns, String requiredKeyColumn)
            throws SQLException {
        if (requiredKeyColumn == null || requiredKeyColumn.trim().isEmpty()) {
            return;
        }
        String normalizedKey = requiredKeyColumn.trim().toUpperCase(Locale.ROOT);
        if (!availableColumns.containsKey(normalizedKey)) {
            throw new SQLException(
                    "Configured source query is missing required delete key column: " + normalizedKey);
        }
    }

    private static Object readColumnValue(ResultSet rs, ColumnDescriptor column) throws SQLException {
        int index = column.getIndex();
        switch (column.getSqlType()) {
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE:
            case Types.DATE:
                return rs.getTimestamp(index);
            case Types.NUMERIC:
            case Types.DECIMAL:
                return readNumericValue(rs, index, column.getPrecision(), column.getScale());
            case Types.BIGINT:
                return readNullableLong(rs, index);
            case Types.INTEGER:
            case Types.SMALLINT:
            case Types.TINYINT:
                return readNullableInt(rs, index);
            case Types.VARCHAR:
            case Types.NVARCHAR:
            case Types.CHAR:
            case Types.NCHAR:
            case Types.LONGVARCHAR:
            case Types.LONGNVARCHAR:
            case Types.CLOB:
            case Types.NCLOB:
                return rs.getString(index);
            default:
                return rs.getObject(index);
        }
    }

    private static Object readNumericValue(ResultSet rs, int index, int precision, int scale) throws SQLException {
        if (scale == 0 && precision > 0 && precision <= 9) {
            return readNullableInt(rs, index);
        }
        if (scale == 0 && precision > 9 && precision <= 18) {
            return readNullableLong(rs, index);
        }
        return rs.getBigDecimal(index);
    }

    private static Long readNullableLong(ResultSet rs, int index) throws SQLException {
        long value = rs.getLong(index);
        return rs.wasNull() ? null : value;
    }

    private static Integer readNullableInt(ResultSet rs, int index) throws SQLException {
        int value = rs.getInt(index);
        return rs.wasNull() ? null : value;
    }

    private static int resolveSqlType(Map<String, Integer> sqlTypes, String columnName) {
        if (sqlTypes == null) {
            return Types.VARCHAR;
        }
        Integer type = sqlTypes.get(columnName);
        return type != null ? type : Types.VARCHAR;
    }

}
