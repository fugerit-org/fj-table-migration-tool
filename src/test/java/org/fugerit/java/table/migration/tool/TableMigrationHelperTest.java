package org.fugerit.java.table.migration.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.core.db.metadata.DataBaseInfo;
import org.fugerit.java.table.migration.tool.pipeline.DeleteSourceRecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.JdbcBatchRecordWriter;
import org.fugerit.java.table.migration.tool.pipeline.RecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.RecordPipeline;
import org.fugerit.java.table.migration.tool.pipeline.RecordStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TableMigrationHelperTest {

    private ConnectionFactoryCloseable createRawH2Factory(String prefix) throws DAOException {
        String dbName = prefix + "_" + UUID.randomUUID().toString().replace("-", "");
        Properties props = new Properties();
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE, ConnectionFactoryImpl.PROP_CF_MODE_DC);
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV, "org.h2.Driver");
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL,
                "jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1");
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR, "sa");
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD, "");
        return ConnectionFactoryImpl.wrap(ConnectionFactoryImpl.newInstance(props));
    }

    private long countRows(ConnectionFactory cf, String tableName) throws SQLException, DAOException {
        try (Connection conn = cf.getConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    @Test
    void shouldMigrateWithPropertiesAndSharedExternalFactoryIgnoringInternalDatasourceProps() throws Exception {
        try (ConnectionFactoryCloseable rawCf = createRawH2Factory("helper_shared")) {
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            TrackingConnectionFactory externalFactory = new TrackingConnectionFactory(rawCf);

            // Intentionally include an invalid/incomplete internal datasource property (DS without ds name)
            // to prove internal datasource settings are never parsed when an external factory is supplied.
            Properties props = new Properties();
            props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE, ConnectionFactoryImpl.PROP_CF_MODE_DS);
            props.setProperty(MigrationConfig.PROP_BATCH_SIZE, "2");
            props.setProperty(MigrationConfig.PROP_FETCH_SIZE, "2");

            MigrationResult result = TableMigrationHelper.migrate(props, externalFactory);

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(2L, result.getCommittedBatches());
            assertEquals(0L, countRows(rawCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(rawCf, MigrationQueries.TABLE_HISTORY));

            assertFalse(externalFactory.isClosed(), "External ConnectionFactory must never be closed");
            assertFalse(externalFactory.isReleased(), "External ConnectionFactory must never be released");
            assertTrue(externalFactory.getOpenedConnections() >= 2);
            assertEquals(0, externalFactory.getActiveConnections(), "All borrowed JDBC connections must be closed");
        }
    }

    @Test
    void shouldMigrateWithPropertiesAndDualExternalFactoriesIncludingShrinkFilter() throws Exception {
        String sourceTable = "APP_DATA.EXT_SRC";
        String targetTable = "APP_DATA.EXT_DEST";
        String sourceQuery = "SELECT ID, PAYLOAD FROM " + sourceTable;

        try (ConnectionFactoryCloseable rawSource = createRawH2Factory("helper_dual_src");
                ConnectionFactoryCloseable rawDest = createRawH2Factory("helper_dual_dest")) {
            try (Connection conn = rawSource.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE SCHEMA IF NOT EXISTS APP_DATA");
                stmt.execute("CREATE TABLE " + sourceTable + " (ID NUMBER(10,0) PRIMARY KEY, PAYLOAD CLOB)");
                stmt.execute("INSERT INTO " + sourceTable + " VALUES (1, '0123456789_TRUNCATED')");
                stmt.execute("INSERT INTO " + sourceTable + " VALUES (2, 'SHORT')");
            }
            try (Connection conn = rawDest.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE SCHEMA IF NOT EXISTS APP_DATA");
                stmt.execute("CREATE TABLE " + targetTable + " (ID NUMBER(10,0) PRIMARY KEY, PAYLOAD VARCHAR2(10))");
            }

            TrackingConnectionFactory sourceFactory = new TrackingConnectionFactory(rawSource);
            TrackingConnectionFactory destFactory = new TrackingConnectionFactory(rawDest);

            Properties props = new Properties();
            props.setProperty(MigrationConfig.PROP_SOURCE_QUERY, sourceQuery);
            props.setProperty(MigrationConfig.PROP_TARGET_TABLE, targetTable);
            props.setProperty(MigrationConfig.PROP_DELETE_ENABLED, "false");
            props.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
            props.setProperty(MigrationConfig.PROP_SHRINK_FIELDS, "payload");
            props.setProperty(MigrationConfig.PROP_SHRINK_SIZE, "10");
            props.setProperty(MigrationConfig.PROP_SHRINK_MODE, "cut");
            props.setProperty(MigrationConfig.PROP_BATCH_SIZE, "1");

            MigrationResult result = TableMigrationHelper.migrate(props, sourceFactory, destFactory);

            assertEquals(2L, result.getMigratedRecords());
            assertEquals(2L, result.getCommittedBatches());
            assertEquals(2L, countRows(rawSource, sourceTable));
            assertEquals(2L, countRows(rawDest, targetTable));

            try (Connection conn = rawDest.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT ID, PAYLOAD FROM " + targetTable + " ORDER BY ID");
                    ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals("0123456789", rs.getString(2));
                assertTrue(rs.next());
                assertEquals("SHORT", rs.getString(2));
            }

            assertFalse(sourceFactory.isClosed());
            assertFalse(sourceFactory.isReleased());
            assertEquals(0, sourceFactory.getActiveConnections());
            assertFalse(destFactory.isClosed());
            assertFalse(destFactory.isReleased());
            assertEquals(0, destFactory.getActiveConnections());
        }
    }

    @Test
    void shouldMigrateFromInputStreamFileAndPathWithoutClosingCallerStream(@TempDir Path tempDir) throws Exception {
        String propertiesContent = "db.batch.size=2\n"
                + "db.fetch.size=2\n"
                + "db.source.query=" + MigrationQueries.SELECT_SOURCE_SQL + " WHERE HTTP_STATUS = 200\n";

        // 1. InputStream (shared factory) - caller stream must stay open
        try (ConnectionFactoryCloseable rawCf = createRawH2Factory("helper_stream_shared")) {
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            TrackingConnectionFactory factory = new TrackingConnectionFactory(rawCf);
            AtomicBoolean streamClosed = new AtomicBoolean(false);
            try (InputStream stream = trackingInputStream(propertiesContent, streamClosed)) {
                MigrationResult result = TableMigrationHelper.migrate(stream, factory);
                assertEquals(2L, result.getMigratedRecords());
                assertFalse(streamClosed.get(), "Caller-owned InputStream must not be closed");
            }
            assertFalse(factory.isClosed());
        }

        // 2. InputStream (dual factories)
        try (ConnectionFactoryCloseable rawSrc = createRawH2Factory("helper_stream_src");
                ConnectionFactoryCloseable rawDest = createRawH2Factory("helper_stream_dest")) {
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawDest, TableMigrationApp.SCHEMA_SCRIPT);
            AtomicBoolean streamClosed = new AtomicBoolean(false);
            try (InputStream stream = trackingInputStream(propertiesContent, streamClosed)) {
                MigrationResult result = TableMigrationHelper.migrate(stream, rawSrc, rawDest);
                assertEquals(2L, result.getMigratedRecords());
                assertEquals(1L, countRows(rawSrc, MigrationQueries.TABLE_SOURCE));
                assertEquals(2L, countRows(rawDest, MigrationQueries.TABLE_HISTORY));
                assertFalse(streamClosed.get());
            }
        }

        Path configPath = tempDir.resolve("embedded-migration.properties");
        Files.write(configPath, propertiesContent.getBytes(StandardCharsets.UTF_8));
        File configFile = configPath.toFile();

        // 3. File (shared & dual)
        try (ConnectionFactoryCloseable rawCf = createRawH2Factory("helper_file_shared")) {
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            MigrationResult result = TableMigrationHelper.migrate(configFile, rawCf);
            assertEquals(2L, result.getMigratedRecords());
        }
        try (ConnectionFactoryCloseable rawSrc = createRawH2Factory("helper_file_src");
                ConnectionFactoryCloseable rawDest = createRawH2Factory("helper_file_dest")) {
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawDest, TableMigrationApp.SCHEMA_SCRIPT);
            MigrationResult result = TableMigrationHelper.migrate(configFile, rawSrc, rawDest);
            assertEquals(2L, result.getMigratedRecords());
            assertEquals(2L, countRows(rawDest, MigrationQueries.TABLE_HISTORY));
        }

        // 4. Path (shared & dual)
        try (ConnectionFactoryCloseable rawCf = createRawH2Factory("helper_path_shared")) {
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            MigrationResult result = TableMigrationHelper.migrate(configPath, rawCf);
            assertEquals(2L, result.getMigratedRecords());
        }
        try (ConnectionFactoryCloseable rawSrc = createRawH2Factory("helper_path_src");
                ConnectionFactoryCloseable rawDest = createRawH2Factory("helper_path_dest")) {
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawDest, TableMigrationApp.SCHEMA_SCRIPT);
            MigrationResult result = TableMigrationHelper.migrate(configPath, rawSrc, rawDest);
            assertEquals(2L, result.getMigratedRecords());
            assertEquals(2L, countRows(rawDest, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldMigrateWithExternalMigrationConfigAndCustomPipeline() throws Exception {
        MigrationConfig externalConfig = MigrationConfig.builder()
                .externalConnectionFactories()
                .sourceQuery(MigrationQueries.SELECT_SOURCE_SQL)
                .targetTable(MigrationQueries.TABLE_HISTORY)
                .batchSize(2)
                .fetchSize(2)
                .build();

        assertFalse(externalConfig.hasSourceDataSource());
        assertFalse(externalConfig.hasDestinationDataSource());
        assertNull(externalConfig.getSourceDataSource());
        assertNull(externalConfig.getDestinationDataSource());
        assertNull(externalConfig.getCfMode());
        assertNull(externalConfig.getJdbcUrl());
        assertNull(externalConfig.getUsername());
        assertNull(externalConfig.getPassword());
        assertNull(externalConfig.getDriverClassName());
        assertNull(externalConfig.getDataSourceName());
        assertNull(externalConfig.getPooled());

        assertThrows(IllegalStateException.class, externalConfig::createConnectionFactory);
        assertThrows(IllegalStateException.class, externalConfig::createDestinationConnectionFactory);
        assertThrows(IllegalStateException.class, externalConfig::toConnectionFactoryProperties);
        assertThrows(IllegalStateException.class, externalConfig::toDestinationConnectionFactoryProperties);
        assertThrows(IllegalStateException.class, () -> TableMigrationHelper.migrate(externalConfig));

        try (ConnectionFactoryCloseable rawSrc = createRawH2Factory("helper_pipe_src");
                ConnectionFactoryCloseable rawDest = createRawH2Factory("helper_pipe_dest")) {
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawDest, TableMigrationApp.SCHEMA_SCRIPT);

            RecordFilter onlyStatus422 = (rec, ctx, chain) -> {
                Integer status = (Integer) rec.get("HTTP_STATUS");
                if (status == null || status != 422) {
                    return RecordStatus.SKIPPED;
                }
                return chain.proceed(rec, ctx);
            };
            RecordPipeline customPipeline = RecordPipeline.builder()
                    .addFilter(onlyStatus422)
                    .addFilter(new DeleteSourceRecordFilter(externalConfig.getSourceTable(),
                            externalConfig.getDeleteKey()))
                    .writer(new JdbcBatchRecordWriter(externalConfig.getTargetTable()))
                    .build();

            MigrationResult result = TableMigrationHelper.migrate(externalConfig, rawSrc, rawDest, customPipeline);

            assertEquals(1L, result.getMigratedRecords());
            assertEquals(2L, countRows(rawSrc, MigrationQueries.TABLE_SOURCE));
            assertEquals(1L, countRows(rawDest, MigrationQueries.TABLE_HISTORY));
        }

        // Exercise MigrationConfig + shared external ConnectionFactory overload
        try (ConnectionFactoryCloseable rawCf = createRawH2Factory("helper_cfg_shared")) {
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            MigrationResult result = TableMigrationHelper.migrate(externalConfig, rawCf);
            assertEquals(3L, result.getMigratedRecords());
            assertEquals(0L, countRows(rawCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(rawCf, MigrationQueries.TABLE_HISTORY));
        }

        // Also exercise Properties + custom RecordPipeline overload
        try (ConnectionFactoryCloseable rawCf = createRawH2Factory("helper_props_pipe")) {
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            Properties props = new Properties();
            props.setProperty(MigrationConfig.PROP_BATCH_SIZE, "2");
            RecordPipeline noDeletePipeline = RecordPipeline.builder()
                    .writer(new JdbcBatchRecordWriter(MigrationQueries.TABLE_HISTORY))
                    .build();

            MigrationResult result = TableMigrationHelper.migrate(props, rawCf, null, noDeletePipeline);
            assertEquals(3L, result.getMigratedRecords());
            assertEquals(3L, countRows(rawCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(rawCf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldMigrateWithSelfManagedConfigAndDelegateFromAppWithoutDemoInit() throws Exception {
        String dbName = "helper_managed_" + UUID.randomUUID().toString().replace("-", "");
        MigrationConfig config = MigrationConfig.builder()
                .jdbcUrl("jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .username("sa")
                .password("")
                .driverClassName("org.h2.Driver")
                .batchSize(2)
                .fetchSize(2)
                .build();
        assertTrue(config.hasSourceDataSource());

        try (ConnectionFactoryCloseable cf = config.createConnectionFactory()) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            MigrationResult helperResult = TableMigrationHelper.migrate(config);
            assertEquals(3L, helperResult.getMigratedRecords());
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_HISTORY));

            // Re-run via TableMigrationApp.execute(config, false) to verify thin delegation on empty source
            MigrationResult appResult = TableMigrationApp.execute(config, false);
            assertEquals(0L, appResult.getMigratedRecords());
            assertEquals(0L, appResult.getCommittedBatches());
        }
    }

    @Test
    void shouldPropagateSqlExceptionAndPreserveExternalFactoriesOnFailure() throws Exception {
        try (ConnectionFactoryCloseable rawSrc = createRawH2Factory("helper_err_src");
                ConnectionFactoryCloseable rawDest = createRawH2Factory("helper_err_dest")) {
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(rawSrc, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            // Destination schema intentionally NOT created to trigger SQLException on INSERT

            TrackingConnectionFactory sourceFactory = new TrackingConnectionFactory(rawSrc);
            TrackingConnectionFactory destFactory = new TrackingConnectionFactory(rawDest);

            Properties props = new Properties();
            props.setProperty(MigrationConfig.PROP_TARGET_TABLE, "APP_DATA.NON_EXISTENT_HISTORY");

            assertThrows(SQLException.class,
                    () -> TableMigrationHelper.migrate(props, sourceFactory, destFactory));

            assertFalse(sourceFactory.isClosed(), "External source factory must not be closed on error");
            assertFalse(sourceFactory.isReleased(), "External source factory must not be released on error");
            assertEquals(0, sourceFactory.getActiveConnections());
            assertFalse(destFactory.isClosed(), "External destination factory must not be closed on error");
            assertFalse(destFactory.isReleased(), "External destination factory must not be released on error");
            assertEquals(0, destFactory.getActiveConnections());
            assertEquals(3L, countRows(rawSrc, MigrationQueries.TABLE_SOURCE));
        }
    }

    @Test
    void shouldPropagateDaoExceptionFromExternalConnectionFactory() {
        ConnectionFactory failingFactory = new ConnectionFactoryImpl() {
            @Override
            public Connection getConnection() throws DAOException {
                throw new DAOException("Simulated connection pool exhaustion");
            }
        };
        Properties props = new Properties();

        DAOException ex = assertThrows(DAOException.class,
                () -> TableMigrationHelper.migrate(props, failingFactory));
        assertTrue(ex.getMessage().contains("Simulated connection pool exhaustion"));
    }

    @Test
    void shouldPropagateIoExceptionAndRejectNullArguments(@TempDir Path tempDir) {
        Path missingPath = tempDir.resolve("does-not-exist.properties");
        File missingFile = missingPath.toFile();
        ConnectionFactory dummyFactory = new ConnectionFactoryImpl() {
            @Override
            public Connection getConnection() throws DAOException {
                throw new DAOException("Should not be called");
            }
        };

        assertThrows(IOException.class, () -> TableMigrationHelper.migrate(missingPath, dummyFactory));
        assertThrows(IOException.class, () -> TableMigrationHelper.migrate(missingFile, dummyFactory));

        MigrationConfig externalConfig = MigrationConfig.builder().externalConnectionFactories().build();
        assertThrows(NullPointerException.class, () -> TableMigrationHelper.migrate(null));
        assertThrows(NullPointerException.class, () -> TableMigrationHelper.migrate(externalConfig, null));
        assertThrows(NullPointerException.class, () -> TableMigrationHelper.migrate((Properties) null, dummyFactory));
        assertThrows(NullPointerException.class, () -> TableMigrationHelper.migrate((InputStream) null, dummyFactory));
        assertThrows(NullPointerException.class, () -> TableMigrationHelper.migrate((File) null, dummyFactory));
        assertThrows(NullPointerException.class, () -> TableMigrationHelper.migrate((Path) null, dummyFactory));
    }

    @Test
    void shouldSupportAdditionalMigrationConfigLoadersFromPropertiesFileAndStream(@TempDir Path tempDir)
            throws Exception {
        Properties props = new Properties();
        props.setProperty(MigrationConfig.PROP_DB_URL, "jdbc:h2:mem:cfg_props_test;MODE=Oracle;DB_CLOSE_DELAY=-1");
        props.setProperty(MigrationConfig.PROP_TARGET_TABLE, "APP_DATA.CUSTOM_HIST");
        props.setProperty(MigrationConfig.PROP_BATCH_SIZE, "42");
        props.setProperty(MigrationConfig.PROP_BATCH_ECHO, "100000");

        MigrationConfig fromProps = MigrationConfig.fromProperties(props);
        assertTrue(fromProps.hasSourceDataSource());
        assertEquals("APP_DATA.CUSTOM_HIST", fromProps.getTargetTable());
        assertEquals(42, fromProps.getBatchSize());
        assertEquals(100000L, fromProps.getBatchEcho());
        assertTrue(fromProps.isBatchEchoEnabled());

        Path configFile = tempDir.resolve("standalone.properties");
        String content = "db.target.table=APP_DATA.FILE_HIST\ndb.batch.size=77\n";
        Files.write(configFile, content.getBytes(StandardCharsets.UTF_8));

        MigrationConfig fromFile = MigrationConfig.loadFromFile(configFile.toFile(), null);
        assertEquals("APP_DATA.FILE_HIST", fromFile.getTargetTable());
        assertEquals(77, fromFile.getBatchSize());

        AtomicBoolean streamClosed = new AtomicBoolean(false);
        try (InputStream stream = trackingInputStream(content, streamClosed)) {
            MigrationConfig fromStream = MigrationConfig.loadFromStream(stream, null);
            assertEquals("APP_DATA.FILE_HIST", fromStream.getTargetTable());
            assertEquals(77, fromStream.getBatchSize());
            assertFalse(streamClosed.get(), "loadFromStream must not close caller-owned stream");
        }
    }

    private static InputStream trackingInputStream(String content, AtomicBoolean closedFlag) {
        return new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)) {
            @Override
            public void close() throws IOException {
                closedFlag.set(true);
                super.close();
            }
        };
    }

    /**
     * Decorator around an external {@link ConnectionFactoryCloseable} that records whether
     * {@link #close()} or {@link #release()} is invoked, as well as tracking borrowed JDBC
     * {@link Connection} lifecycle.
     */
    private static final class TrackingConnectionFactory implements ConnectionFactoryCloseable {

        private final ConnectionFactoryCloseable delegate;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicBoolean released = new AtomicBoolean(false);
        private final AtomicInteger openedConnections = new AtomicInteger(0);
        private final AtomicInteger activeConnections = new AtomicInteger(0);

        private TrackingConnectionFactory(ConnectionFactoryCloseable delegate) {
            this.delegate = delegate;
        }

        @Override
        public Connection getConnection() throws DAOException {
            Connection realConn = delegate.getConnection();
            openedConnections.incrementAndGet();
            activeConnections.incrementAndGet();
            AtomicBoolean connClosed = new AtomicBoolean(false);
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[] { Connection.class },
                    (proxy, method, args) -> {
                        if ("close".equals(method.getName()) && connClosed.compareAndSet(false, true)) {
                            activeConnections.decrementAndGet();
                        }
                        try {
                            return method.invoke(realConn, args);
                        } catch (InvocationTargetException ex) {
                            throw ex.getTargetException();
                        }
                    });
        }

        @Override
        public DataBaseInfo getDataBaseInfo() throws DAOException {
            return delegate.getDataBaseInfo();
        }

        @Override
        public void release() throws DAOException {
            released.set(true);
            delegate.release();
        }

        @Override
        public void close() throws Exception {
            closed.set(true);
            delegate.close();
        }

        boolean isClosed() {
            return closed.get();
        }

        boolean isReleased() {
            return released.get();
        }

        int getOpenedConnections() {
            return openedConnections.get();
        }

        int getActiveConnections() {
            return activeConnections.get();
        }

    }

}
