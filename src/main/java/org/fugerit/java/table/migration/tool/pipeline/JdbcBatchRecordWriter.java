package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Objects;
import org.fugerit.java.table.migration.tool.JdbcBindingHelper;
import org.fugerit.java.table.migration.tool.MigrationQueries;

/**
 * JDBC {@link RecordWriter} that inserts destination {@link MigrationRecord}s into the
 * configured target table, supporting both batched and immediate single-record execution.
 */
public final class JdbcBatchRecordWriter implements RecordWriter {

    private final String targetTable;
    private final String insertSql;
    private Connection preparedConnection;
    private PreparedStatement insertStatement;
    private int pendingBatchCount;

    public JdbcBatchRecordWriter(String targetTable) {
        this.targetTable = MigrationQueries.validateTableName(targetTable);
        this.insertSql = MigrationQueries.buildInsertSql(this.targetTable);
    }

    @Override
    public void write(MigrationRecord destinationRecord, RecordPipelineContext context) throws SQLException {
        Objects.requireNonNull(destinationRecord, "destinationRecord must not be null");
        Objects.requireNonNull(context, "context must not be null");
        PreparedStatement ps = ensurePreparedStatement(context.getDestinationConnection());
        JdbcBindingHelper.bindInsert(destinationRecord, ps);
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
        return insertSql;
    }

    private PreparedStatement ensurePreparedStatement(Connection connection) throws SQLException {
        if (connection == null) {
            throw new SQLException("Destination connection must not be null");
        }
        if (insertStatement == null || preparedConnection != connection) {
            close();
            insertStatement = connection.prepareStatement(insertSql);
            preparedConnection = connection;
        }
        return insertStatement;
    }

}
