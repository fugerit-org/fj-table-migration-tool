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
        LOGGER.info(
                "Starting migration from {} to {} (batchSize={}, batchEcho={}, fetchSize={}, sharedDataSource={}, deleteEnabled={}, deleteKey={}, shrinkEnabled={})",
                config.getSourceTable(), config.getTargetTable(), config.getBatchSize(), progressLogInterval,
                config.getFetchSize(), sharedDataSource, config.isDeleteEnabled(), config.getDeleteKey(),
                config.isShrinkEnabled());
        LOGGER.debug("Using source query: {}", config.getSourceQuery());

        try (Connection readConn = openConnectionWithManualCommit(sourceFactory);
                Connection destWriteConn = openConnectionWithManualCommit(destinationFactory);
                Connection extraSourceWriteConn = sharedDataSource
                        ? null
                        : openConnectionWithManualCommit(sourceFactory);
                PreparedStatement selectPs = readConn.prepareStatement(
                        config.getSourceQuery(),
                        ResultSet.TYPE_FORWARD_ONLY,
                        ResultSet.CONCUR_READ_ONLY);
                RecordPipeline activePipeline = this.pipeline) {

            Connection sourceWriteConn = sharedDataSource ? destWriteConn : extraSourceWriteConn;
            selectPs.setFetchSize(config.getFetchSize());
            MigrationResult result = streamAndProcess(
                    selectPs, activePipeline, destWriteConn, sourceWriteConn, startNanos);
            LOGGER.info("Migration completed: {}", result);
            return result;
        }
    }

    private MigrationResult streamAndProcess(PreparedStatement selectPs, RecordPipeline activePipeline,
            Connection destWriteConn, Connection sourceWriteConn, long startNanos) throws SQLException {
        long migratedRecords = 0L;
        long committedBatches = 0L;
        long nextProgressThreshold = progressLogInterval;
        String requiredKeyColumn = resolveRequiredDeleteKey(activePipeline);

        try (ResultSet rs = selectPs.executeQuery()) {
            JdbcBindingHelper.ColumnMapping columnMapping = JdbcBindingHelper.resolveColumnMapping(
                    rs.getMetaData(), requiredKeyColumn);
            RecordPipelineContext context = RecordPipelineContext.builder()
                    .config(config)
                    .destinationConnection(destWriteConn)
                    .sourceWriteConnection(sourceWriteConn)
                    .columnTypes(columnMapping.getSqlTypes())
                    .batchMode(true)
                    .build();

            int currentBatchCount = 0;
            while (rs.next()) {
                MigrationRecord sourceRecord = JdbcBindingHelper.readRecord(rs, columnMapping);
                RecordStatus status = activePipeline.process(sourceRecord, context);
                if (status == RecordStatus.PROCESSED) {
                    currentBatchCount++;
                    if (currentBatchCount >= config.getBatchSize()) {
                        flushAndCommitBatch(activePipeline, context, currentBatchCount, committedBatches + 1);
                        migratedRecords += currentBatchCount;
                        committedBatches++;
                        currentBatchCount = 0;
                        nextProgressThreshold = logProgressIfNeeded(migratedRecords, committedBatches, startNanos,
                                nextProgressThreshold);
                    }
                }
            }

            if (currentBatchCount > 0) {
                flushAndCommitBatch(activePipeline, context, currentBatchCount, committedBatches + 1);
                migratedRecords += currentBatchCount;
                committedBatches++;
                logProgressIfNeeded(migratedRecords, committedBatches, startNanos, nextProgressThreshold);
            }
        }

        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new MigrationResult(migratedRecords, committedBatches, elapsedMillis);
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

}
