package org.fugerit.java.table.migration.tool;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.dao.DAOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Transactional, streaming batch migration service that copies rows selected by the
 * configured source query into the configured target history table and deletes
 * successfully migrated rows from {@code APP_DATA.OPERATION_LOG} by {@code ID}.
 *
 * <p>
 * Obtains connections from Fugerit {@link ConnectionFactory}, using a dedicated read
 * connection with configurable {@code fetchSize} to avoid loading the entire result set
 * into heap memory, and a separate transactional write connection ({@code autoCommit = false})
 * that commits only after both batch INSERT and batch DELETE succeed.
 * </p>
 */
public class TableMigrationService {

    private static final Logger LOGGER = LoggerFactory.getLogger(TableMigrationService.class);

    public static final long DEFAULT_PROGRESS_LOG_INTERVAL = 100_000L;

    private final MigrationConfig config;
    private final ConnectionFactory connectionFactory;
    private final long progressLogInterval;

    public TableMigrationService(MigrationConfig config) throws DAOException {
        this(config, Objects.requireNonNull(config, "config must not be null").createConnectionFactory());
    }

    public TableMigrationService(MigrationConfig config, ConnectionFactory connectionFactory) {
        this(config, connectionFactory, DEFAULT_PROGRESS_LOG_INTERVAL);
    }

    TableMigrationService(MigrationConfig config, ConnectionFactory connectionFactory,
            long progressLogInterval) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.connectionFactory = Objects.requireNonNull(connectionFactory, "connectionFactory must not be null");
        if (progressLogInterval <= 0L) {
            throw new IllegalArgumentException("progressLogInterval must be greater than zero: " + progressLogInterval);
        }
        this.progressLogInterval = progressLogInterval;
    }

    public MigrationResult migrate() throws SQLException, DAOException {
        long startNanos = System.nanoTime();
        String insertSql = MigrationQueries.buildInsertSql(config.getTargetTable());
        LOGGER.info("Starting migration to {} (batchSize={}, fetchSize={})",
                config.getTargetTable(), config.getBatchSize(), config.getFetchSize());
        LOGGER.debug("Using source query: {}", config.getSourceQuery());

        long migratedRecords = 0L;
        long committedBatches = 0L;
        long nextProgressThreshold = progressLogInterval;

        try (Connection readConn = openConnectionWithManualCommit();
                Connection writeConn = openConnectionWithManualCommit();
                PreparedStatement selectPs = prepareSelectStatement(readConn);
                PreparedStatement insertPs = writeConn.prepareStatement(insertSql);
                PreparedStatement deletePs = writeConn.prepareStatement(MigrationQueries.DELETE_SOURCE_SQL);
                ResultSet rs = selectPs.executeQuery()) {

            int[] sourceIndexes = JdbcBindingHelper.resolveColumnIndexes(rs.getMetaData());
            int currentBatchCount = 0;
            while (rs.next()) {
                enqueueRow(rs, sourceIndexes, insertPs, deletePs);
                currentBatchCount++;
                if (currentBatchCount >= config.getBatchSize()) {
                    executeAndCommitBatch(writeConn, insertPs, deletePs, currentBatchCount, committedBatches + 1);
                    migratedRecords += currentBatchCount;
                    committedBatches++;
                    currentBatchCount = 0;
                    nextProgressThreshold = logProgressIfNeeded(migratedRecords, committedBatches, startNanos,
                            nextProgressThreshold);
                }
            }

            if (currentBatchCount > 0) {
                executeAndCommitBatch(writeConn, insertPs, deletePs, currentBatchCount, committedBatches + 1);
                migratedRecords += currentBatchCount;
                committedBatches++;
                logProgressIfNeeded(migratedRecords, committedBatches, startNanos, nextProgressThreshold);
            }
        }

        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        MigrationResult result = new MigrationResult(migratedRecords, committedBatches, elapsedMillis);
        LOGGER.info("Migration completed: {}", result);
        return result;
    }

    private long logProgressIfNeeded(long migratedRecords, long committedBatches, long startNanos,
            long nextProgressThreshold) {
        if (migratedRecords < nextProgressThreshold) {
            return nextProgressThreshold;
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        long recordsPerSecond = elapsedMillis > 0L ? (migratedRecords * 1000L) / elapsedMillis : migratedRecords;
        LOGGER.info("Migration progress: {} records migrated ({} batches committed, elapsed {} ms, ~{} rec/s)",
                migratedRecords, committedBatches, elapsedMillis, recordsPerSecond);
        return ((migratedRecords / progressLogInterval) + 1L) * progressLogInterval;
    }

    private Connection openConnectionWithManualCommit() throws DAOException, SQLException {
        Connection conn = connectionFactory.getConnection();
        try {
            conn.setAutoCommit(false);
            return conn;
        } catch (SQLException ex) {
            closeQuietly(conn, ex);
            throw ex;
        }
    }

    private PreparedStatement prepareSelectStatement(Connection readConn) throws SQLException {
        PreparedStatement selectPs = readConn.prepareStatement(
                config.getSourceQuery(),
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY);
        selectPs.setFetchSize(config.getFetchSize());
        return selectPs;
    }

    private void enqueueRow(ResultSet rs, int[] sourceIndexes, PreparedStatement insertPs, PreparedStatement deletePs)
            throws SQLException {
        BigDecimal id = JdbcBindingHelper.bindInsertAndReturnId(rs, sourceIndexes, insertPs);
        insertPs.addBatch();
        JdbcBindingHelper.bindDelete(deletePs, id);
        deletePs.addBatch();
    }

    private void executeAndCommitBatch(Connection writeConn, PreparedStatement insertPs, PreparedStatement deletePs,
            int expectedCount, long batchNumber) throws SQLException {
        try {
            int[] insertCounts = insertPs.executeBatch();
            validateBatchCounts(insertCounts, expectedCount, "INSERT", batchNumber);

            int[] deleteCounts = deletePs.executeBatch();
            validateBatchCounts(deleteCounts, expectedCount, "DELETE", batchNumber);

            writeConn.commit();
            LOGGER.debug("Committed batch #{} ({} records)", batchNumber, expectedCount);
        } catch (SQLException | RuntimeException ex) {
            LOGGER.error("Batch #{} failed ({} records). Executing rollback.", batchNumber, expectedCount, ex);
            rollbackQuietly(writeConn, ex);
            throw ex;
        }
    }

    private void validateBatchCounts(int[] counts, int expectedCount, String operation, long batchNumber)
            throws SQLException {
        if (counts == null || counts.length != expectedCount) {
            throw new SQLException(String.format(
                    "Batch #%d %s count mismatch: expected %d, got %d",
                    batchNumber, operation, expectedCount, counts == null ? 0 : counts.length));
        }
        for (int i = 0; i < counts.length; i++) {
            int count = counts[i];
            if (count == Statement.EXECUTE_FAILED || count == 0) {
                throw new SQLException(String.format(
                        "Batch #%d %s failed at item index %d (updateCount=%d)",
                        batchNumber, operation, i, count));
            }
        }
    }

    private void rollbackQuietly(Connection conn, Throwable primaryException) {
        try {
            conn.rollback();
            LOGGER.info("Rollback completed successfully.");
        } catch (SQLException rollbackEx) {
            primaryException.addSuppressed(rollbackEx);
            LOGGER.error("Failed to rollback transaction", rollbackEx);
        }
    }

    private void closeQuietly(Connection conn, Throwable primaryException) {
        try {
            conn.close();
        } catch (SQLException closeEx) {
            primaryException.addSuppressed(closeEx);
            LOGGER.error("Failed to close JDBC connection", closeEx);
        }
    }

}
