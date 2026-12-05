package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Objects;
import org.fugerit.java.table.migration.tool.JdbcBindingHelper;
import org.fugerit.java.table.migration.tool.MigrationQueries;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Post-processing {@link RecordFilter} that deletes the source record once the pipeline
 * successfully processes that record. The deletion key column is configurable and defaults
 * to {@value MigrationQueries#DEFAULT_DELETE_KEY}.
 */
public final class DeleteSourceRecordFilter implements RecordFilter {

    private static final Logger LOGGER = LoggerFactory.getLogger(DeleteSourceRecordFilter.class);

    private final String sourceTable;
    private final String deleteKey;
    private final String deleteSql;
    private Connection preparedConnection;
    private PreparedStatement deleteStatement;
    private int pendingBatchCount;

    public DeleteSourceRecordFilter() {
        this(MigrationQueries.TABLE_SOURCE, MigrationQueries.DEFAULT_DELETE_KEY);
    }

    public DeleteSourceRecordFilter(String deleteKey) {
        this(MigrationQueries.TABLE_SOURCE, deleteKey);
    }

    public DeleteSourceRecordFilter(String sourceTable, String deleteKey) {
        this.sourceTable = MigrationQueries.validateTableName(
                sourceTable == null || sourceTable.trim().isEmpty() ? MigrationQueries.TABLE_SOURCE : sourceTable);
        String resolvedKey = deleteKey == null || deleteKey.trim().isEmpty()
                ? MigrationQueries.DEFAULT_DELETE_KEY
                : deleteKey;
        this.deleteKey = MigrationQueries.validateColumnName(resolvedKey);
        this.deleteSql = MigrationQueries.buildDeleteSql(this.sourceTable, this.deleteKey);
        LOGGER.info("deleteKey : {}, deleteSql : {}", this.deleteKey, this.deleteSql);
    }

    @Override
    public RecordStatus doFilter(MigrationRecord sourceRecord, RecordPipelineContext context, RecordFilterChain chain)
            throws SQLException {
        Objects.requireNonNull(sourceRecord, "sourceRecord must not be null");
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(chain, "chain must not be null");
        RecordStatus status = chain.proceed(sourceRecord, context);
        if (status == RecordStatus.PROCESSED) {
            deleteSourceRecord(sourceRecord, context);
        }
        return status;
    }

    @Override
    public void flushBatch(int expectedCount, long batchNumber, RecordPipelineContext context) throws SQLException {
        if (deleteStatement == null || pendingBatchCount == 0) {
            return;
        }
        int countToValidate = pendingBatchCount;
        pendingBatchCount = 0;
        int[] counts = deleteStatement.executeBatch();
        BatchCountValidator.validate(counts, countToValidate, "DELETE", batchNumber);
    }

    @Override
    public void close() throws SQLException {
        pendingBatchCount = 0;
        preparedConnection = null;
        if (deleteStatement != null) {
            PreparedStatement toClose = deleteStatement;
            deleteStatement = null;
            toClose.close();
        }
    }

    public String getSourceTable() {
        return sourceTable;
    }

    public String getDeleteKey() {
        return deleteKey;
    }

    public String getDeleteSql() {
        return deleteSql;
    }

    private void deleteSourceRecord(MigrationRecord sourceRecord, RecordPipelineContext context) throws SQLException {
        if (!sourceRecord.containsColumn(deleteKey)) {
            throw new SQLException("Source record is missing configured delete key column: " + deleteKey);
        }
        Object keyValue = sourceRecord.get(deleteKey);
        if (keyValue == null) {
            throw new SQLException("Configured delete key column has null value: " + deleteKey);
        }
        PreparedStatement ps = ensurePreparedStatement(context.getSourceWriteConnection());
        JdbcBindingHelper.bindValue(ps, 1, keyValue);
        if (context.isBatchMode()) {
            ps.addBatch();
            pendingBatchCount++;
        } else {
            int deleted = ps.executeUpdate();
            if (deleted <= 0) {
                throw new SQLException(String.format(
                        "Source DELETE affected 0 rows in %s for %s=%s", sourceTable, deleteKey, keyValue));
            }
        }
    }

    private PreparedStatement ensurePreparedStatement(Connection connection) throws SQLException {
        if (connection == null) {
            throw new SQLException("Source write connection must not be null for deletion");
        }
        if (deleteStatement == null || preparedConnection != connection) {
            close();
            deleteStatement = connection.prepareStatement(deleteSql);
            preparedConnection = connection;
        }
        return deleteStatement;
    }

}
