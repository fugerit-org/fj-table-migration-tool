package org.fugerit.java.table.migration.tool;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.pipeline.DeleteSourceRecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.JdbcBatchRecordWriter;
import org.fugerit.java.table.migration.tool.pipeline.MigrationRecord;
import org.fugerit.java.table.migration.tool.pipeline.RecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.RecordPipeline;
import org.fugerit.java.table.migration.tool.pipeline.RecordPipelineContext;
import org.fugerit.java.table.migration.tool.pipeline.RecordStatus;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkFieldRecordFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Transactional, streaming batch migration service that reads rows selected by the configured
 * source query and processes each record through a {@link RecordPipeline}.
 *
 * <p>
 * Supports either a shared {@link ConnectionFactory} (single transactional write connection for
 * atomic INSERT + post-processing DELETE) or decoupled source and destination
 * {@link ConnectionFactory} instances. When no destination factory is provided, the source
 * factory is used for both reading and writing.
 * </p>
 */
public class TableMigrationService {

    private static final Logger LOGGER = LoggerFactory.getLogger(TableMigrationService.class);

    public static final long DEFAULT_PROGRESS_LOG_INTERVAL = MigrationConfig.DEFAULT_BATCH_ECHO;

    private final MigrationConfig config;
    private final ConnectionFactory sourceConnectionFactory;
    private final ConnectionFactory destinationConnectionFactory;
    private final RecordPipeline pipeline;
    private final long progressLogInterval;

    public TableMigrationService(MigrationConfig config) {
        this.config = requireConfig(config);
        this.sourceConnectionFactory = null;
        this.destinationConnectionFactory = null;
        this.pipeline = buildDefaultPipeline(this.config);
        this.progressLogInterval = this.config.getBatchEcho();
    }

    public TableMigrationService(MigrationConfig config, ConnectionFactory connectionFactory) {
        this(config, connectionFactory, null, null);
    }

    public TableMigrationService(MigrationConfig config, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory) {
        this(config, sourceConnectionFactory, destinationConnectionFactory, null);
    }

    public TableMigrationService(MigrationConfig config, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory, RecordPipeline pipeline) {
        this(config, sourceConnectionFactory, destinationConnectionFactory, pipeline,
                requireConfig(config).getBatchEcho());
    }

    TableMigrationService(MigrationConfig config, ConnectionFactory connectionFactory,
            long progressLogInterval) {
        this(config, connectionFactory, null, null, progressLogInterval);
    }

    TableMigrationService(MigrationConfig config, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory, RecordPipeline pipeline,
            long progressLogInterval) {
        this.config = requireConfig(config);
        this.sourceConnectionFactory = Objects.requireNonNull(sourceConnectionFactory,
                "sourceConnectionFactory must not be null");
        this.destinationConnectionFactory = destinationConnectionFactory != null
                ? destinationConnectionFactory
                : this.sourceConnectionFactory;
        this.pipeline = pipeline != null ? pipeline : buildDefaultPipeline(this.config);
        if (progressLogInterval < 0L) {
            throw new IllegalArgumentException(
                    "progressLogInterval must be greater than or equal to zero: " + progressLogInterval);
        }
        this.progressLogInterval = progressLogInterval;
    }

    /**
     * Builds the default {@link RecordPipeline} from the supplied {@link MigrationConfig}:
     * a {@link JdbcBatchRecordWriter} targeting {@link MigrationConfig#getTargetTable()},
     * an optional post-processing {@link DeleteSourceRecordFilter} when
     * {@link MigrationConfig#isDeleteEnabled()} is {@code true}, and an optional pre-processing
     * {@link ShrinkFieldRecordFilter} when {@link MigrationConfig#isShrinkEnabled()} is {@code true}.
     */
    public static RecordPipeline buildDefaultPipeline(MigrationConfig config) {
        requireConfig(config);
        RecordPipeline.Builder builder = RecordPipeline.builder()
                .writer(new JdbcBatchRecordWriter(config.getTargetTable()));
        if (config.isDeleteEnabled()) {
            builder.addFilter(new DeleteSourceRecordFilter(config.getSourceTable(), config.getDeleteKey()));
        }
        if (config.isShrinkEnabled()) {
            builder.addFilter(new ShrinkFieldRecordFilter(config.getShrinkConfig()));
        }
        return builder.build();
    }

    public MigrationResult migrate() throws SQLException, DAOException {
        if (sourceConnectionFactory == null) {
            try (ConnectionFactoryCloseable managedSource = config.createConnectionFactory();
                    ConnectionFactoryCloseable managedDest = config.hasDestinationDataSource()
                            ? config.createDestinationConnectionFactory()
                            : null) {
                return migrateWithFactories(managedSource, managedDest != null ? managedDest : managedSource);
            } catch (SQLException | DAOException | RuntimeException ex) {
                throw ex;
            } catch (Exception ex) {
                throw new DAOException("Failed to close managed ConnectionFactory", ex);
            }
        }
        return migrateWithFactories(sourceConnectionFactory, destinationConnectionFactory);
    }

    private MigrationResult migrateWithFactories(ConnectionFactory sourceFactory,
            ConnectionFactory destinationFactory) throws SQLException, DAOException {
        long startNanos = System.nanoTime();
        boolean sharedDataSource = (sourceFactory == destinationFactory);
        logMigrationStart(sharedDataSource);

        try (Connection readConn = openConnectionWithManualCommit(sourceFactory);
                Connection destWriteConn = openConnectionWithManualCommit(destinationFactory);
                Connection extraSourceWriteConn = sharedDataSource
                        ? null
                        : openConnectionWithManualCommit(sourceFactory);
                RecordPipeline activePipeline = this.pipeline) {

            Connection sourceWriteConn = sharedDataSource ? destWriteConn : extraSourceWriteConn;
            MigrationResult result = executeMigrationCycles(
                    readConn, activePipeline, destWriteConn, sourceWriteConn, startNanos);
            LOGGER.info("Migration completed: {}", result);
            return result;
        }
    }

    private void logMigrationStart(boolean sharedDataSource) {
        LOGGER.info(
                "Starting migration from {} to {} (batchSize={}, batchEcho={}, fetchSize={}, readQueryRepeat={}, readChunkSize={}, sharedDataSource={}, deleteEnabled={}, deleteKey={}, shrinkEnabled={})",
                config.getSourceTable(), config.getTargetTable(), config.getBatchSize(), progressLogInterval,
                config.getFetchSize(), config.isReadQueryRepeat(), config.getReadChunkSize(), sharedDataSource,
                config.isDeleteEnabled(), config.getDeleteKey(), config.isShrinkEnabled());
        if (config.isReadQueryRepeat() && !config.isDeleteEnabled()) {
            LOGGER.warn(
                    "db.read.query.repeat=true with db.delete.enabled=false: repeated queries without source deletion "
                            + "require a self-filtering WHERE clause in db.source.query to avoid an infinite loop.");
        }
        LOGGER.debug("Using source query: {}", config.getSourceQuery());
    }

    private MigrationResult executeMigrationCycles(Connection readConn, RecordPipeline activePipeline,
            Connection destWriteConn, Connection sourceWriteConn, long startNanos) throws SQLException {
        String requiredKeyColumn = resolveRequiredDeleteKey(activePipeline);
        MigrationProgress progress = new MigrationProgress(startNanos, progressLogInterval);
        if (config.isReadQueryRepeat()) {
            executeRepeatedQueryCycles(readConn, activePipeline, destWriteConn, sourceWriteConn, requiredKeyColumn,
                    progress);
        } else {
            executeSingleQueryCycle(readConn, activePipeline, destWriteConn, sourceWriteConn, requiredKeyColumn,
                    progress, false);
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new MigrationResult(progress.migratedRecords, progress.committedBatches, elapsedMillis);
    }

    private void executeRepeatedQueryCycles(Connection readConn, RecordPipeline activePipeline,
            Connection destWriteConn, Connection sourceWriteConn, String requiredKeyColumn,
            MigrationProgress progress) throws SQLException {
        long cycle = 0L;
        while (true) {
            cycle++;
            ChunkOutcome outcome = executeSingleQueryCycle(readConn, activePipeline, destWriteConn, sourceWriteConn,
                    requiredKeyColumn, progress, true);
            releaseReadSnapshot(readConn);
            LOGGER.debug("Completed query cycle #{} (rowsRead={}, rowsProcessed={}, totalMigrated={})",
                    cycle, outcome.rowsRead, outcome.rowsProcessed, progress.migratedRecords);
            if (outcome.rowsRead == 0L) {
                break;
            }
            if (outcome.rowsProcessed == 0L) {
                LOGGER.warn(
                        "Query cycle #{} read {} rows but 0 were processed; stopping repeated query loop to avoid an infinite loop.",
                        cycle, outcome.rowsRead);
                break;
            }
        }
    }

    private ChunkOutcome executeSingleQueryCycle(Connection readConn, RecordPipeline activePipeline,
            Connection destWriteConn, Connection sourceWriteConn, String requiredKeyColumn,
            MigrationProgress progress, boolean applyChunkLimit) throws SQLException {
        try (PreparedStatement selectPs = prepareSourceStatement(readConn, applyChunkLimit);
                ResultSet rs = selectPs.executeQuery()) {
            return streamResultSet(rs, activePipeline, destWriteConn, sourceWriteConn, requiredKeyColumn, progress);
        }
    }

    private PreparedStatement prepareSourceStatement(Connection readConn, boolean applyChunkLimit) throws SQLException {
        PreparedStatement selectPs = readConn.prepareStatement(
                config.getSourceQuery(),
                ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY);
        try {
            selectPs.setFetchSize(config.getFetchSize());
            if (applyChunkLimit) {
                selectPs.setMaxRows(config.getReadChunkSize());
            }
            return selectPs;
        } catch (SQLException | RuntimeException ex) {
            closeStatementQuietly(selectPs, ex);
            throw ex;
        }
    }

    private ChunkOutcome streamResultSet(ResultSet rs, RecordPipeline activePipeline,
            Connection destWriteConn, Connection sourceWriteConn, String requiredKeyColumn,
            MigrationProgress progress) throws SQLException {
        JdbcBindingHelper.ColumnMapping columnMapping = JdbcBindingHelper.resolveColumnMapping(
                rs.getMetaData(), requiredKeyColumn);
        RecordPipelineContext context = RecordPipelineContext.builder()
                .config(config)
                .destinationConnection(destWriteConn)
                .sourceWriteConnection(sourceWriteConn)
                .columnTypes(columnMapping.getSqlTypes())
                .batchMode(true)
                .build();

        long rowsRead = 0L;
        long rowsProcessed = 0L;
        int currentBatchCount = 0;
        while (rs.next()) {
            rowsRead++;
            MigrationRecord sourceRecord = JdbcBindingHelper.readRecord(rs, columnMapping);
            RecordStatus status = activePipeline.process(sourceRecord, context);
            if (status == RecordStatus.PROCESSED) {
                rowsProcessed++;
                currentBatchCount++;
                if (currentBatchCount >= config.getBatchSize()) {
                    commitBatchAndTrackProgress(activePipeline, context, currentBatchCount, progress);
                    currentBatchCount = 0;
                }
            }
        }
        if (currentBatchCount > 0) {
            commitBatchAndTrackProgress(activePipeline, context, currentBatchCount, progress);
        }
        return new ChunkOutcome(rowsRead, rowsProcessed);
    }

    private void commitBatchAndTrackProgress(RecordPipeline activePipeline, RecordPipelineContext context,
            int batchCount, MigrationProgress progress) throws SQLException {
        flushAndCommitBatch(activePipeline, context, batchCount, progress.committedBatches + 1L);
        progress.migratedRecords += batchCount;
        progress.committedBatches++;
        progress.nextProgressThreshold = logProgressIfNeeded(
                progress.migratedRecords, progress.committedBatches, progress.startNanos,
                progress.nextProgressThreshold);
    }

    private void releaseReadSnapshot(Connection readConn) throws SQLException {
        if (!readConn.getAutoCommit()) {
            readConn.rollback();
        }
    }

    private void closeStatementQuietly(PreparedStatement stmt, Throwable primaryException) {
        try {
            stmt.close();
        } catch (SQLException closeEx) {
            primaryException.addSuppressed(closeEx);
            LOGGER.error("Failed to close JDBC PreparedStatement", closeEx);
        }
    }

    private String resolveRequiredDeleteKey(RecordPipeline activePipeline) {
        for (RecordFilter filter : activePipeline.getFilters()) {
            if (filter instanceof DeleteSourceRecordFilter) {
                return ((DeleteSourceRecordFilter) filter).getDeleteKey();
            }
        }
        return null;
    }

    private long logProgressIfNeeded(long migratedRecords, long committedBatches, long startNanos,
            long nextProgressThreshold) {
        if (progressLogInterval <= 0L || migratedRecords < nextProgressThreshold) {
            return nextProgressThreshold;
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        long recordsPerSecond = elapsedMillis > 0L ? (migratedRecords * 1000L) / elapsedMillis : migratedRecords;
        reportProgress(migratedRecords, committedBatches, elapsedMillis, recordsPerSecond);
        return ((migratedRecords / progressLogInterval) + 1L) * progressLogInterval;
    }

    void reportProgress(long migratedRecords, long committedBatches, long elapsedMillis, long recordsPerSecond) {
        LOGGER.info("Migration progress: {} records migrated ({} batches committed, elapsed {} ms, ~{} rec/s)",
                migratedRecords, committedBatches, elapsedMillis, recordsPerSecond);
    }

    private Connection openConnectionWithManualCommit(ConnectionFactory factory) throws DAOException, SQLException {
        Connection conn = factory.getConnection();
        try {
            conn.setAutoCommit(false);
            return conn;
        } catch (SQLException ex) {
            closeQuietly(conn, ex);
            throw ex;
        }
    }

    private void flushAndCommitBatch(RecordPipeline activePipeline, RecordPipelineContext context,
            int expectedCount, long batchNumber) throws SQLException {
        Connection destConn = context.getDestinationConnection();
        Connection sourceConn = context.getSourceWriteConnection();
        boolean shared = context.isSharedDataSource();
        boolean destCommitted = false;
        try {
            activePipeline.flushBatch(expectedCount, batchNumber, context);
            destConn.commit();
            destCommitted = true;
            if (!shared) {
                sourceConn.commit();
            }
            LOGGER.debug("Committed batch #{} ({} records)", batchNumber, expectedCount);
        } catch (SQLException | RuntimeException ex) {
            LOGGER.error("Batch #{} failed ({} records). Executing rollback.", batchNumber, expectedCount);
            rollbackBatch(destConn, sourceConn, shared, destCommitted, ex);
            throw ex;
        }
    }

    private void rollbackBatch(Connection destConn, Connection sourceConn, boolean shared,
            boolean destCommitted, Throwable primaryException) {
        if (!destCommitted) {
            rollbackQuietly(destConn, primaryException);
        }
        if (!shared) {
            rollbackQuietly(sourceConn, primaryException);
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

    private static MigrationConfig requireConfig(MigrationConfig config) {
        return Objects.requireNonNull(config, "config must not be null");
    }

    private static final class MigrationProgress {

        private final long startNanos;
        private long migratedRecords;
        private long committedBatches;
        private long nextProgressThreshold;

        private MigrationProgress(long startNanos, long initialProgressThreshold) {
            this.startNanos = startNanos;
            this.nextProgressThreshold = initialProgressThreshold;
        }

    }

    private static final class ChunkOutcome {

        private final long rowsRead;
        private final long rowsProcessed;

        private ChunkOutcome(long rowsRead, long rowsProcessed) {
            this.rowsRead = rowsRead;
            this.rowsProcessed = rowsProcessed;
        }

    }

}
