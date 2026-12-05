package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.fugerit.java.table.migration.tool.JdbcBindingHelper;
import org.fugerit.java.table.migration.tool.MigrationQueries;

/**
 * JDBC {@link RecordWriter} that inserts destination {@link MigrationRecord}s into the
 * configured target table. Target columns and the {@code INSERT} statement are derived
 * dynamically from the incoming record (or an explicitly supplied column list), supporting
 * both batched and immediate single-record execution.
 */
public final class JdbcBatchRecordWriter implements RecordWriter {

    private final String targetTable;
    private final List<String> configuredColumns;
    private List<String> activeColumns;
    private String activeInsertSql;
    private Connection preparedConnection;
    private PreparedStatement insertStatement;
    private int pendingBatchCount;

    public JdbcBatchRecordWriter(String targetTable) {
        this(targetTable, null);
    }

    public JdbcBatchRecordWriter(String targetTable, List<String> targetColumns) {
        this.targetTable = MigrationQueries.validateTableName(targetTable);
        this.configuredColumns = targetColumns == null ? null : normalizeColumns(targetColumns);
    }

    @Override
    public void write(MigrationRecord destinationRecord, RecordPipelineContext context) throws SQLException {
        Objects.requireNonNull(destinationRecord, "destinationRecord must not be null");
        Objects.requireNonNull(context, "context must not be null");
        List<String> columns = resolveColumns(destinationRecord);
        PreparedStatement ps = ensurePreparedStatement(context.getDestinationConnection(), columns);
        JdbcBindingHelper.bindInsert(destinationRecord, activeColumns, context.getColumnTypes(), ps);
        if (context.isBatchMode()) {
            ps.addBatch();
            pendingBatchCount++;
        } else {
            int updated = ps.executeUpdate();
            if (updated <= 0) {
                throw new SQLException("Destination INSERT did not affect any rows in " + targetTable);
            }
        }
    }

    @Override
    public void flushBatch(int expectedCount, long batchNumber, RecordPipelineContext context) throws SQLException {
        if (insertStatement == null || pendingBatchCount == 0) {
            return;
        }
        int countToValidate = pendingBatchCount;
        pendingBatchCount = 0;
        int[] counts = insertStatement.executeBatch();
        BatchCountValidator.validate(counts, countToValidate, "INSERT", batchNumber);
    }

    @Override
    public void close() throws SQLException {
        pendingBatchCount = 0;
        preparedConnection = null;
        activeColumns = null;
        activeInsertSql = null;
        if (insertStatement != null) {
            PreparedStatement toClose = insertStatement;
            insertStatement = null;
            toClose.close();
        }
    }

    public String getTargetTable() {
        return targetTable;
    }

    public String getInsertSql() {
        return activeInsertSql;
    }

    private List<String> resolveColumns(MigrationRecord destinationRecord) throws SQLException {
        if (configuredColumns != null) {
            return configuredColumns;
        }
        if (destinationRecord.asMap().isEmpty()) {
            throw new SQLException("Destination record has no columns to insert into " + targetTable);
        }
        return new ArrayList<>(destinationRecord.asMap().keySet());
    }

    private PreparedStatement ensurePreparedStatement(Connection connection, List<String> columns)
            throws SQLException {
        if (connection == null) {
            throw new SQLException("Destination connection must not be null");
        }
        if (insertStatement == null || preparedConnection != connection || !columns.equals(activeColumns)) {
            if (pendingBatchCount > 0) {
                throw new SQLException("Cannot change destination column layout while a batch is pending");
            }
            close();
            activeColumns = Collections.unmodifiableList(new ArrayList<>(columns));
            activeInsertSql = MigrationQueries.buildInsertSql(targetTable, activeColumns);
            insertStatement = connection.prepareStatement(activeInsertSql);
            preparedConnection = connection;
        }
        return insertStatement;
    }

    private static List<String> normalizeColumns(List<String> columns) {
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("targetColumns must not be empty");
        }
        List<String> normalized = new ArrayList<>(columns.size());
        for (String col : columns) {
            normalized.add(MigrationRecord.normalizeKey(MigrationQueries.validateColumnName(col)));
        }
        return Collections.unmodifiableList(normalized);
    }

}
