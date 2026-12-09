package org.fugerit.java.table.migration.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.pipeline.DeleteSourceRecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.JdbcBatchRecordWriter;
import org.fugerit.java.table.migration.tool.pipeline.RecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.RecordPipeline;
import org.fugerit.java.table.migration.tool.pipeline.RecordStatus;
import org.fugerit.java.table.migration.tool.pipeline.RecordTransformer;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkMode;
import org.junit.jupiter.api.Test;

class TableMigrationServiceTest {

    private MigrationConfig.Builder newIsolatedConfigBuilder(int batchSize, int fetchSize) {
        String dbName = "migration_test_" + UUID.randomUUID().toString().replace("-", "");
        return MigrationConfig.builder()
                .cfMode(ConnectionFactoryImpl.PROP_CF_MODE_DC)
                .jdbcUrl("jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .username("sa")
                .password("")
                .driverClassName("org.h2.Driver")
                .batchSize(batchSize)
                .fetchSize(fetchSize);
    }

    private MigrationConfig newIsolatedConfig(int batchSize, int fetchSize) {
        return newIsolatedConfigBuilder(batchSize, fetchSize).build();
    }

    private ConnectionFactoryCloseable createH2ConnectionFactory(MigrationConfig config) throws DAOException {
        Properties props = new Properties();
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE, ConnectionFactoryImpl.PROP_CF_MODE_DC);
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV, config.getDriverClassName());
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL, config.getJdbcUrl());
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR, config.getUsername());
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD, config.getPassword());
        return ConnectionFactoryImpl.wrap(ConnectionFactoryImpl.newInstance(props));
    }

    @Test
    void shouldMigrateSampleDataWithAllColumnsAndNullsPreserved() throws Exception {
        MigrationConfig config = newIsolatedConfig(500, 500);
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_HISTORY));

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(1L, result.getCommittedBatches());
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_HISTORY));

            try (Connection conn = cf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT " + MigrationQueries.HISTORY_COLUMNS + " FROM " + MigrationQueries.TABLE_HISTORY
                                    + " ORDER BY ID");
                    ResultSet rs = ps.executeQuery()) {

                assertTrue(rs.next());
                assertEquals(new BigDecimal("10000000000000000001"), rs.getBigDecimal(MigrationQueries.COL_ID));
                assertEquals("EXT-OP-001", rs.getString(MigrationQueries.COL_EXTERNAL_OP_ID));
                assertEquals("TXN-2026-0001", rs.getString(MigrationQueries.COL_TRANSACTION_ID));
                assertEquals(Timestamp.valueOf("2026-01-10 08:15:30"), rs.getTimestamp(MigrationQueries.COL_START_TIME));
                assertEquals(Timestamp.valueOf("2026-01-10 08:15:32"), rs.getTimestamp(MigrationQueries.COL_END_TIME));
                assertEquals(58091L, rs.getLong(MigrationQueries.COL_TENANT_ID));
                assertEquals(0, rs.getInt(MigrationQueries.COL_OUTCOME_CODE));
                assertEquals("https://api.example.com/v1/orders/create",
                        rs.getString(MigrationQueries.COL_HTTP_URL));
                assertEquals("POST", rs.getString(MigrationQueries.COL_HTTP_METHOD));
                assertEquals(200, rs.getInt(MigrationQueries.COL_HTTP_STATUS));
                assertEquals("operator.1", rs.getString(MigrationQueries.COL_USERNAME));
                assertEquals("Order created successfully", rs.getString(MigrationQueries.COL_NOTES));
                assertNull(rs.getString(MigrationQueries.COL_ERROR_MESSAGE));
                assertEquals(1, rs.getInt(MigrationQueries.COL_ARCHIVE_MODE));
                assertEquals("DEMO-WEB-CLIENT", rs.getString(MigrationQueries.COL_APP_NAME));
                assertEquals("2.4.1", rs.getString(MigrationQueries.COL_LIB_VERSION));
                assertEquals("1.8.0", rs.getString(MigrationQueries.COL_SERVICE_VERSION));
                assertEquals(1001L, rs.getLong(MigrationQueries.COL_OPERATION_TYPE_ID));

                assertTrue(rs.next());
                assertEquals(new BigDecimal("10000000000000000002"), rs.getBigDecimal(MigrationQueries.COL_ID));
                assertEquals(3000000001L, rs.getLong(MigrationQueries.COL_TENANT_ID));
                assertEquals("ERR_VALIDATION_FAILED", rs.getString(MigrationQueries.COL_ERROR_MESSAGE));
                assertEquals(3000000099L, rs.getLong(MigrationQueries.COL_OPERATION_TYPE_ID));

                assertTrue(rs.next());
                assertEquals(new BigDecimal("10000000000000000003"), rs.getBigDecimal(MigrationQueries.COL_ID));
                assertNull(rs.getString(MigrationQueries.COL_EXTERNAL_OP_ID));
                assertNull(rs.getString(MigrationQueries.COL_TRANSACTION_ID));
                assertNull(rs.getObject(MigrationQueries.COL_TENANT_ID));
                assertNull(rs.getObject(MigrationQueries.COL_OUTCOME_CODE));
                assertNull(rs.getString(MigrationQueries.COL_USERNAME));
                assertNull(rs.getString(MigrationQueries.COL_NOTES));
                assertNull(rs.getString(MigrationQueries.COL_ERROR_MESSAGE));
                assertNull(rs.getObject(MigrationQueries.COL_ARCHIVE_MODE));
                assertNull(rs.getString(MigrationQueries.COL_APP_NAME));
                assertNull(rs.getString(MigrationQueries.COL_LIB_VERSION));
                assertNull(rs.getString(MigrationQueries.COL_SERVICE_VERSION));
                assertNull(rs.getObject(MigrationQueries.COL_OPERATION_TYPE_ID));
            }
        }
    }

    @Test
    void shouldMigrateBetweenDistinctSourceAndDestinationDataSources() throws Exception {
        MigrationConfig sourceConfig = newIsolatedConfig(2, 2);
        MigrationConfig destConfig = newIsolatedConfig(2, 2);
        try (ConnectionFactoryCloseable sourceCf = createH2ConnectionFactory(sourceConfig);
                ConnectionFactoryCloseable destCf = createH2ConnectionFactory(destConfig)) {
            SqlScriptRunner.executeClasspathScript(sourceCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(sourceCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(destCf, TableMigrationApp.SCHEMA_SCRIPT);

            TableMigrationService service = new TableMigrationService(sourceConfig, sourceCf, destCf);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(2L, result.getCommittedBatches());
            assertEquals(0L, countRows(sourceCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(sourceCf, MigrationQueries.TABLE_HISTORY));
            assertEquals(3L, countRows(destCf, MigrationQueries.TABLE_HISTORY));
            assertEquals(0L, countRows(destCf, MigrationQueries.TABLE_SOURCE));
        }
    }

    @Test
    void shouldDefaultDestinationToSourceWhenDestinationFactoryIsNull() throws Exception {
        MigrationConfig config = newIsolatedConfig(500, 500);
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            TableMigrationService service = new TableMigrationService(config, cf, null);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(1L, result.getCommittedBatches());
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldManageConnectionFactoriesWithTryWithResourcesWhenUsingConfigOnlyConstructor() throws Exception {
        String sourceDb = "managed_cf_src_" + UUID.randomUUID().toString().replace("-", "");
        String destDb = "managed_cf_dest_" + UUID.randomUUID().toString().replace("-", "");
        DataSourceConfig destDataSource = DataSourceConfig.builder()
                .jdbcUrl("jdbc:h2:mem:" + destDb + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .build();
        MigrationConfig config = MigrationConfig.builder()
                .jdbcUrl("jdbc:h2:mem:" + sourceDb + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .destinationDataSource(destDataSource)
                .batchSize(2)
                .fetchSize(2)
                .build();

        try (ConnectionFactoryCloseable srcCf = config.createConnectionFactory();
                ConnectionFactoryCloseable destCf = config.createDestinationConnectionFactory()) {
            SqlScriptRunner.executeClasspathScript(srcCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(srcCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(destCf, TableMigrationApp.SCHEMA_SCRIPT);

            TableMigrationService service = new TableMigrationService(config);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(2L, result.getCommittedBatches());
            assertEquals(0L, countRows(srcCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(destCf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldApplyCustomFilterAndTransformerInMigrationPipeline() throws Exception {
        MigrationConfig sourceConfig = newIsolatedConfig(2, 2);
        MigrationConfig destConfig = newIsolatedConfig(2, 2);
        try (ConnectionFactoryCloseable sourceCf = createH2ConnectionFactory(sourceConfig);
                ConnectionFactoryCloseable destCf = createH2ConnectionFactory(destConfig)) {
            SqlScriptRunner.executeClasspathScript(sourceCf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(sourceCf, TableMigrationApp.SAMPLE_DATA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(destCf, TableMigrationApp.SCHEMA_SCRIPT);

            RecordFilter onlyHttp200 = (record, ctx, chain) -> {
                Integer status = (Integer) record.get("HTTP_STATUS");
                if (status == null || status != 200) {
                    return RecordStatus.SKIPPED;
                }
                return chain.proceed(record, ctx);
            };
            RecordTransformer annotateTransformer = (record, ctx) -> record
                    .withColumn("ARCHIVE_MODE", 9)
                    .withColumn("NOTES", "migrated:" + record.get("NOTES"));

            RecordPipeline customPipeline = RecordPipeline.builder()
                    .addFilter(onlyHttp200)
                    .addFilter(new DeleteSourceRecordFilter(sourceConfig.getSourceTable(), sourceConfig.getDeleteKey()))
                    .addTransformer(annotateTransformer)
                    .writer(new JdbcBatchRecordWriter(sourceConfig.getTargetTable()))
                    .build();

            TableMigrationService service = new TableMigrationService(sourceConfig, sourceCf, destCf, customPipeline);
            MigrationResult result = service.migrate();

            assertEquals(2L, result.getMigratedRecords());
            assertEquals(1L, result.getCommittedBatches());
            assertEquals(1L, countRows(sourceCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(2L, countRows(destCf, MigrationQueries.TABLE_HISTORY));

            Set<BigDecimal> remainingIds = fetchIds(sourceCf, MigrationQueries.TABLE_SOURCE);
            assertTrue(remainingIds.contains(new BigDecimal("10000000000000000002")));

            try (Connection conn = destCf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT ARCHIVE_MODE, NOTES FROM " + MigrationQueries.TABLE_HISTORY + " ORDER BY ID");
                    ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(9, rs.getInt(1));
                assertEquals("migrated:Order created successfully", rs.getString(2));
                assertTrue(rs.next());
                assertEquals(9, rs.getInt(1));
                assertEquals("migrated:null", rs.getString(2));
            }
        }
    }

    @Test
    void shouldDeleteSourceRecordsUsingCustomDeleteKey() throws Exception {
        String nonNullExtIdQuery = MigrationQueries.SELECT_SOURCE_SQL + " WHERE EXTERNAL_OP_ID IS NOT NULL";
        MigrationConfig config = newIsolatedConfigBuilder(500, 500)
                .sourceQuery(nonNullExtIdQuery)
                .deleteKey("EXTERNAL_OP_ID")
                .build();
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(2L, result.getMigratedRecords());
            assertEquals(1L, result.getCommittedBatches());
            assertEquals(1L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(2L, countRows(cf, MigrationQueries.TABLE_HISTORY));

            Set<BigDecimal> remainingSourceIds = fetchIds(cf, MigrationQueries.TABLE_SOURCE);
            assertTrue(remainingSourceIds.contains(new BigDecimal("10000000000000000003")));
        }
    }

    @Test
    void shouldDeleteSourceRecordsUsingExtraCustomKeyColumnNotInTargetTable() throws Exception {
        String queryWithExtraKey = "SELECT " + MigrationQueries.HISTORY_COLUMNS + ", CUSTOM_KEY FROM "
                + MigrationQueries.TABLE_SOURCE;
        MigrationConfig config = newIsolatedConfigBuilder(2, 2)
                .sourceQuery(queryWithExtraKey)
                .deleteKey("CUSTOM_KEY")
                .build();
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            try (Connection conn = cf.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE " + MigrationQueries.TABLE_SOURCE + " ADD COLUMN CUSTOM_KEY VARCHAR2(64)");
                stmt.execute("UPDATE " + MigrationQueries.TABLE_SOURCE
                        + " SET CUSTOM_KEY = 'K-' || CAST(ID AS VARCHAR(30))");
            }

            RecordPipeline pipeline = RecordPipeline.builder()
                    .addFilter(new DeleteSourceRecordFilter(config.getSourceTable(), config.getDeleteKey()))
                    .addTransformer((record, ctx) -> record.withoutColumn("CUSTOM_KEY"))
                    .writer(new JdbcBatchRecordWriter(config.getTargetTable()))
                    .build();

            TableMigrationService service = new TableMigrationService(config, cf, null, pipeline);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(2L, result.getCommittedBatches());
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldMigrateArbitraryCustomTableSchemaDrivenBySourceQuery() throws Exception {
        String sourceTable = "APP_DATA.CUSTOM_ORDERS";
        String targetTable = "APP_DATA.CUSTOM_ORDERS_ARCHIVE";
        String sourceQuery = "SELECT ORDER_CODE, AMOUNT, CREATED_AT, STATUS FROM " + sourceTable;

        // Notice db.source.table is NOT set explicitly; it must be inferred from db.source.query
        // and APP_DATA.OPERATION_LOG does not even exist in this database.
        MigrationConfig config = newIsolatedConfigBuilder(2, 2)
                .sourceQuery(sourceQuery)
                .targetTable(targetTable)
                .deleteKey("ORDER_CODE")
                .build();
        assertEquals(sourceTable, config.getSourceTable());
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            try (Connection conn = cf.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE SCHEMA IF NOT EXISTS APP_DATA");
                stmt.execute("CREATE TABLE " + sourceTable
                        + " (ORDER_CODE VARCHAR2(50) PRIMARY KEY, AMOUNT NUMBER(12,2), CREATED_AT DATE, STATUS NUMBER(4,0))");
                stmt.execute("CREATE TABLE " + targetTable
                        + " (ORDER_CODE VARCHAR2(50) PRIMARY KEY, AMOUNT NUMBER(12,2), CREATED_AT DATE, STATUS NUMBER(4,0))");
                stmt.execute("INSERT INTO " + sourceTable
                        + " VALUES ('ORD-1', 99.50, TIMESTAMP '2026-01-01 10:00:00', 1)");
                stmt.execute("INSERT INTO " + sourceTable
                        + " VALUES ('ORD-2', NULL, TIMESTAMP '2026-01-02 12:30:00', 2)");
            }

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(2L, result.getMigratedRecords());
            assertEquals(1L, result.getCommittedBatches());
            assertEquals(0L, countRows(cf, sourceTable));
            assertEquals(2L, countRows(cf, targetTable));

            try (Connection conn = cf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT ORDER_CODE, AMOUNT, CREATED_AT, STATUS FROM " + targetTable
                                    + " ORDER BY ORDER_CODE");
                    ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals("ORD-1", rs.getString(1));
                assertEquals(new BigDecimal("99.50"), rs.getBigDecimal(2));
                assertEquals(Timestamp.valueOf("2026-01-01 10:00:00"), rs.getTimestamp(3));
                assertEquals(1, rs.getInt(4));

                assertTrue(rs.next());
                assertEquals("ORD-2", rs.getString(1));
                assertNull(rs.getBigDecimal(2));
                assertEquals(Timestamp.valueOf("2026-01-02 12:30:00"), rs.getTimestamp(3));
                assertEquals(2, rs.getInt(4));
            }
        }
    }

    @Test
    void shouldShrinkClobColumnsIntoVarcharTargetUsingCutMode() throws Exception {
        String sourceTable = "APP_DATA.CLOB_EVENTS";
        String targetTable = "APP_DATA.CLOB_EVENTS_ARCHIVE";
        String sourceQuery = "SELECT ID, REQUEST_BODY, RESPONSE_BODY, FULL_NOTE FROM " + sourceTable;

        MigrationConfig config = newIsolatedConfigBuilder(2, 2)
                .sourceQuery(sourceQuery)
                .targetTable(targetTable)
                .shrinkEnabled(true)
                .shrinkFields(" request_body , RESPONSE_BODY ")
                .shrinkSize(10)
                .shrinkMode(ShrinkMode.CUT)
                .build();

        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            setupClobShrinkTables(cf, sourceTable, targetTable, 10);

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(0L, countRows(cf, sourceTable));
            assertEquals(3L, countRows(cf, targetTable));

            try (Connection conn = cf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT ID, REQUEST_BODY, RESPONSE_BODY, FULL_NOTE FROM " + targetTable + " ORDER BY ID");
                    ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
                assertEquals("0123456789", rs.getString(2));
                assertEquals("EXACT10CHR", rs.getString(3));
                assertEquals("UNTOUCHED_COLUMN_LONGER_THAN_TEN", rs.getString(4));

                assertTrue(rs.next());
                assertEquals(2L, rs.getLong(1));
                assertEquals("SHORT", rs.getString(2));
                assertEquals("ABCDEFGHIJ", rs.getString(3));
                assertEquals("KEEP_FULL_NOTE_2", rs.getString(4));

                assertTrue(rs.next());
                assertEquals(3L, rs.getLong(1));
                assertNull(rs.getString(2));
                assertNull(rs.getString(3));
                assertEquals("KEEP_FULL_NOTE_3", rs.getString(4));
            }
        }
    }

    @Test
    void shouldShrinkClobColumnsIntoVarcharTargetUsingIgnoreMode() throws Exception {
        String sourceTable = "APP_DATA.CLOB_EVENTS_IGN";
        String targetTable = "APP_DATA.CLOB_EVENTS_IGN_ARCHIVE";
        String sourceQuery = "SELECT ID, REQUEST_BODY, RESPONSE_BODY, FULL_NOTE FROM " + sourceTable;

        Properties overrides = new Properties();
        String dbName = "shrink_ign_" + UUID.randomUUID().toString().replace("-", "");
        overrides.setProperty(MigrationConfig.PROP_DB_URL, "jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1");
        overrides.setProperty(MigrationConfig.PROP_SOURCE_QUERY, sourceQuery);
        overrides.setProperty(MigrationConfig.PROP_TARGET_TABLE, targetTable);
        overrides.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "1");
        overrides.setProperty(MigrationConfig.PROP_SHRINK_FIELDS, "request_body,response_body");
        overrides.setProperty(MigrationConfig.PROP_SHRINK_SIZE, "10");
        overrides.setProperty(MigrationConfig.PROP_SHRINK_MODE, "ignore");

        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);

        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            setupClobShrinkTables(cf, sourceTable, targetTable, 10);

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(0L, countRows(cf, sourceTable));
            assertEquals(3L, countRows(cf, targetTable));

            try (Connection conn = cf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT ID, REQUEST_BODY, RESPONSE_BODY, FULL_NOTE FROM " + targetTable + " ORDER BY ID");
                    ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
                assertNull(rs.getString(2));
                assertEquals("EXACT10CHR", rs.getString(3));
                assertEquals("UNTOUCHED_COLUMN_LONGER_THAN_TEN", rs.getString(4));

                assertTrue(rs.next());
                assertEquals(2L, rs.getLong(1));
                assertEquals("SHORT", rs.getString(2));
                assertNull(rs.getString(3));
                assertEquals("KEEP_FULL_NOTE_2", rs.getString(4));

                assertTrue(rs.next());
                assertEquals(3L, rs.getLong(1));
                assertNull(rs.getString(2));
                assertNull(rs.getString(3));
                assertEquals("KEEP_FULL_NOTE_3", rs.getString(4));
            }
        }
    }

    @Test
    void shouldShrinkClobColumnsUsingIgnoreModeWithCustomMessage() throws Exception {
        String sourceTable = "APP_DATA.CLOB_EVENTS_IGN_MSG";
        String targetTable = "APP_DATA.CLOB_EVENTS_IGN_MSG_ARCHIVE";
        String sourceQuery = "SELECT ID, REQUEST_BODY, RESPONSE_BODY, FULL_NOTE FROM " + sourceTable;
        String ignoreMessage = "#ignored because size too big";

        Properties overrides = new Properties();
        String dbName = "shrink_ign_msg_" + UUID.randomUUID().toString().replace("-", "");
        overrides.setProperty(MigrationConfig.PROP_DB_URL, "jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1");
        overrides.setProperty(MigrationConfig.PROP_SOURCE_QUERY, sourceQuery);
        overrides.setProperty(MigrationConfig.PROP_TARGET_TABLE, targetTable);
        overrides.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
        overrides.setProperty(MigrationConfig.PROP_SHRINK_FIELDS, "request_body,response_body");
        overrides.setProperty(MigrationConfig.PROP_SHRINK_SIZE, "10");
        overrides.setProperty(MigrationConfig.PROP_SHRINK_MODE, "ignore");
        overrides.setProperty(MigrationConfig.PROP_SHRINK_IGNORE_MESSAGE, ignoreMessage);

        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);

        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            setupClobShrinkTables(cf, sourceTable, targetTable, 64);

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(0L, countRows(cf, sourceTable));
            assertEquals(3L, countRows(cf, targetTable));

            try (Connection conn = cf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT ID, REQUEST_BODY, RESPONSE_BODY, FULL_NOTE FROM " + targetTable + " ORDER BY ID");
                    ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
                assertEquals(ignoreMessage, rs.getString(2));
                assertEquals("EXACT10CHR", rs.getString(3));
                assertEquals("UNTOUCHED_COLUMN_LONGER_THAN_TEN", rs.getString(4));

                assertTrue(rs.next());
                assertEquals(2L, rs.getLong(1));
                assertEquals("SHORT", rs.getString(2));
                assertEquals(ignoreMessage, rs.getString(3));
                assertEquals("KEEP_FULL_NOTE_2", rs.getString(4));

                assertTrue(rs.next());
                assertEquals(3L, rs.getLong(1));
                assertNull(rs.getString(2));
                assertNull(rs.getString(3));
                assertEquals("KEEP_FULL_NOTE_3", rs.getString(4));
            }
        }
    }

    @Test
    void shouldShrinkMultiByteClobColumnsByUtf8BytesByDefault() throws Exception {
        String sourceTable = "APP_DATA.CLOB_UTF8_SRC";
        String targetTable = "APP_DATA.CLOB_UTF8_DEST";
        String sourceQuery = "SELECT ID, REQUEST_BODY, RESPONSE_BODY FROM " + sourceTable;

        // Notice db.shrink.unit is NOT set -> must default to UTF-8 bytes
        MigrationConfig config = newIsolatedConfigBuilder(2, 2)
                .sourceQuery(sourceQuery)
                .targetTable(targetTable)
                .shrinkEnabled(true)
                .shrinkFields("request_body,response_body")
                .shrinkSize(8)
                .shrinkMode(ShrinkMode.CUT)
                .build();

        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            try (Connection conn = cf.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE SCHEMA IF NOT EXISTS APP_DATA");
                stmt.execute("CREATE TABLE " + sourceTable
                        + " (ID NUMBER(10,0) PRIMARY KEY, REQUEST_BODY CLOB, RESPONSE_BODY CLOB)");
                stmt.execute("CREATE TABLE " + targetTable
                        + " (ID NUMBER(10,0) PRIMARY KEY, REQUEST_BODY VARCHAR2(8), RESPONSE_BODY VARCHAR2(8))");
                try (PreparedStatement ins = conn.prepareStatement("INSERT INTO " + sourceTable + " VALUES (?, ?, ?)")) {
                    // Row 1: 5 accented chars (10 UTF-8 bytes) and 3x 3-byte euro signs (9 UTF-8 bytes)
                    ins.setLong(1, 1L);
                    ins.setString(2, "\u00E8\u00E0\u00E8\u00E0\u00E8");
                    ins.setString(3, "\u20AC\u20AC\u20AC");
                    ins.executeUpdate();
                    // Row 2: 5 ASCII + 4-byte emoji (9 UTF-8 bytes) -> retreats to 5 ASCII bytes
                    ins.setLong(1, 2L);
                    ins.setString(2, "HELLO\uD83D\uDE00");
                    ins.setString(3, null);
                    ins.executeUpdate();
                }
            }

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(2L, result.getMigratedRecords());
            assertEquals(0L, countRows(cf, sourceTable));
            assertEquals(2L, countRows(cf, targetTable));

            try (Connection conn = cf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT ID, REQUEST_BODY, RESPONSE_BODY FROM " + targetTable + " ORDER BY ID");
                    ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(1L, rs.getLong(1));
                assertEquals("\u00E8\u00E0\u00E8\u00E0", rs.getString(2));
                assertTrue(rs.getString(2).getBytes(StandardCharsets.UTF_8).length <= 8);
                assertEquals("\u20AC\u20AC", rs.getString(3));
                assertTrue(rs.getString(3).getBytes(StandardCharsets.UTF_8).length <= 8);

                assertTrue(rs.next());
                assertEquals(2L, rs.getLong(1));
                assertEquals("HELLO", rs.getString(2));
                assertNull(rs.getString(3));
            }
        }
    }

    private void setupClobShrinkTables(ConnectionFactory cf, String sourceTable, String targetTable,
            int targetVarcharLength) throws SQLException, DAOException {
        try (Connection conn = cf.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE SCHEMA IF NOT EXISTS APP_DATA");
            stmt.execute("CREATE TABLE " + sourceTable
                    + " (ID NUMBER(10,0) PRIMARY KEY, REQUEST_BODY CLOB, RESPONSE_BODY CLOB, FULL_NOTE VARCHAR2(100))");
            stmt.execute("CREATE TABLE " + targetTable
                    + " (ID NUMBER(10,0) PRIMARY KEY, REQUEST_BODY VARCHAR2(" + targetVarcharLength
                    + "), RESPONSE_BODY VARCHAR2(" + targetVarcharLength + "), FULL_NOTE VARCHAR2(100))");
            stmt.execute("INSERT INTO " + sourceTable
                    + " VALUES (1, '0123456789_OVERFLOW_PAYLOAD', 'EXACT10CHR', 'UNTOUCHED_COLUMN_LONGER_THAN_TEN')");
            stmt.execute("INSERT INTO " + sourceTable
                    + " VALUES (2, 'SHORT', 'ABCDEFGHIJKLMN', 'KEEP_FULL_NOTE_2')");
            stmt.execute("INSERT INTO " + sourceTable
                    + " VALUES (3, NULL, '', 'KEEP_FULL_NOTE_3')");
        }
    }

    @Test
    void shouldFailFastWhenConfiguredCustomDeleteKeyMissingFromSourceQuery() throws Exception {
        MigrationConfig config = newIsolatedConfigBuilder(500, 500)
                .deleteKey("CUSTOM_MISSING_KEY")
                .build();
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            TableMigrationService service = new TableMigrationService(config, cf);
            SQLException ex = assertThrows(SQLException.class, service::migrate);
            assertTrue(ex.getMessage().contains("CUSTOM_MISSING_KEY"));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldPreserveSourceRecordsWhenDeleteIsDisabled() throws Exception {
        MigrationConfig config = newIsolatedConfigBuilder(500, 500)
                .deleteEnabled(false)
                .build();
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(3L, result.getMigratedRecords());
            assertEquals(1L, result.getCommittedBatches());
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldRollbackBothConnectionsWhenDeleteFailsWithDistinctDataSources() throws Exception {
        MigrationConfig sourceConfig = newIsolatedConfig(5, 5);
        MigrationConfig destConfig = newIsolatedConfig(5, 5);
        try (ConnectionFactoryCloseable baseSourceCf = createH2ConnectionFactory(sourceConfig);
                ConnectionFactoryCloseable destCf = createH2ConnectionFactory(destConfig)) {
            SqlScriptRunner.executeClasspathScript(baseSourceCf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(baseSourceCf, 12, false);
            SqlScriptRunner.executeClasspathScript(destCf, TableMigrationApp.SCHEMA_SCRIPT);

            AtomicInteger sourceConnCounter = new AtomicInteger(0);
            AtomicInteger deleteBatchAttempts = new AtomicInteger(0);
            ConnectionFactory faultInjectingSourceCf = new ConnectionFactoryImpl() {
                @Override
                public Connection getConnection() throws DAOException {
                    Connection realConn = baseSourceCf.getConnection();
                    if (sourceConnCounter.incrementAndGet() == 2) {
                        return wrapWriteConnectionToFailOnSecondDeleteBatch(realConn, deleteBatchAttempts);
                    }
                    return realConn;
                }
            };

            TableMigrationService service = new TableMigrationService(sourceConfig, faultInjectingSourceCf, destCf);
            SQLException ex = assertThrows(SQLException.class, service::migrate);
            assertTrue(ex.getMessage().contains("Simulated DELETE batch failure"));

            assertEquals(7L, countRows(baseSourceCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(5L, countRows(destCf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldMigrateOnlyFilteredRowsUsingCustomSourceQueryAndCustomTargetTable() throws Exception {
        String customTarget = "APP_DATA.OPERATION_LOG_HISTORY_ARCHIVE";
        String filteredQuery = "SELECT TRANSACTION_ID, ID, EXTERNAL_OP_ID, START_TIME, END_TIME, "
                + "TENANT_ID, OUTCOME_CODE, HTTP_URL, HTTP_METHOD, HTTP_STATUS, USERNAME, NOTES, ERROR_MESSAGE, "
                + "ARCHIVE_MODE, APP_NAME, LIB_VERSION, SERVICE_VERSION, OPERATION_TYPE_ID "
                + "FROM APP_DATA.OPERATION_LOG WHERE END_TIME < TIMESTAMP '2026-01-11 00:00:00'";

        MigrationConfig config = newIsolatedConfigBuilder(500, 500)
                .sourceQuery(filteredQuery)
                .targetTable(customTarget)
                .build();
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            try (Connection conn = cf.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE " + customTarget + " AS SELECT * FROM " + MigrationQueries.TABLE_HISTORY
                        + " WHERE 1 = 0");
            }

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(2L, result.getMigratedRecords());
            assertEquals(1L, result.getCommittedBatches());
            assertEquals(1L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_HISTORY));
            assertEquals(2L, countRows(cf, customTarget));

            Set<BigDecimal> remainingSourceIds = fetchIds(cf, MigrationQueries.TABLE_SOURCE);
            Set<BigDecimal> archivedIds = fetchIds(cf, customTarget);
            assertTrue(remainingSourceIds.contains(new BigDecimal("10000000000000000003")));
            assertTrue(archivedIds.contains(new BigDecimal("10000000000000000001")));
            assertTrue(archivedIds.contains(new BigDecimal("10000000000000000002")));
            assertFalse(archivedIds.contains(new BigDecimal("10000000000000000003")));
        }
    }

    @Test
    void shouldFailFastWhenCustomSourceQueryOmitsRequiredIdColumn() throws Exception {
        String invalidQuery = "SELECT EXTERNAL_OP_ID, TRANSACTION_ID FROM APP_DATA.OPERATION_LOG";
        MigrationConfig config = newIsolatedConfigBuilder(500, 500)
                .sourceQuery(invalidQuery)
                .build();
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            TableMigrationService service = new TableMigrationService(config, cf);
            SQLException ex = assertThrows(SQLException.class, service::migrate);
            assertTrue(ex.getMessage().contains("ID"));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldFailWhenConfiguredDriverClassDoesNotExist() {
        MigrationConfig config = newIsolatedConfigBuilder(500, 500)
                .driverClassName("com.example.NonExistentJdbcDriver")
                .build();

        assertThrows(DAOException.class, config::createConnectionFactory);
    }

    @Test
    void shouldMigrateMultipleBatchesAndIgnoreExtraSourceColumns() throws Exception {
        MigrationConfig config = newIsolatedConfig(500, 200);
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);

            try (Connection conn = cf.getConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE " + MigrationQueries.TABLE_SOURCE + " ADD COLUMN EXTRA_PAYLOAD VARCHAR2(200)");
            }

            int totalRows = 1234;
            insertSyntheticRows(cf, totalRows, true);
            assertEquals(totalRows, countRows(cf, MigrationQueries.TABLE_SOURCE));

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(totalRows, result.getMigratedRecords());
            assertEquals(3L, result.getCommittedBatches());
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(totalRows, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldDisableProgressLoggingByDefaultAndRejectNegativeInterval() throws Exception {
        assertEquals(0L, TableMigrationService.DEFAULT_PROGRESS_LOG_INTERVAL);

        MigrationConfig config = newIsolatedConfig(300, 200);
        assertEquals(0L, config.getBatchEcho());
        assertFalse(config.isBatchEchoEnabled());
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            assertThrows(IllegalArgumentException.class, () -> new TableMigrationService(config, cf, -100L));

            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            int totalRows = 1234;
            insertSyntheticRows(cf, totalRows, false);

            List<Long> reportedCounts = new ArrayList<>();
            TableMigrationService service = new TableMigrationService(config, cf) {
                @Override
                void reportProgress(long migratedRecords, long committedBatches, long elapsedMillis,
                        long recordsPerSecond) {
                    reportedCounts.add(migratedRecords);
                    super.reportProgress(migratedRecords, committedBatches, elapsedMillis, recordsPerSecond);
                }
            };
            MigrationResult result = service.migrate();

            assertEquals(totalRows, result.getMigratedRecords());
            assertEquals(5L, result.getCommittedBatches());
            assertTrue(reportedCounts.isEmpty(), "Progress logging should be disabled by default");
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(totalRows, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldLogProgressAtConfiguredBatchEchoInterval() throws Exception {
        MigrationConfig config = newIsolatedConfigBuilder(300, 200)
                .batchEcho(500L)
                .build();
        assertEquals(500L, config.getBatchEcho());
        assertTrue(config.isBatchEchoEnabled());
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            int totalRows = 1234;
            insertSyntheticRows(cf, totalRows, false);

            List<Long> reportedCounts = new ArrayList<>();
            TableMigrationService service = new TableMigrationService(config, cf) {
                @Override
                void reportProgress(long migratedRecords, long committedBatches, long elapsedMillis,
                        long recordsPerSecond) {
                    reportedCounts.add(migratedRecords);
                    super.reportProgress(migratedRecords, committedBatches, elapsedMillis, recordsPerSecond);
                }
            };
            MigrationResult result = service.migrate();

            assertEquals(totalRows, result.getMigratedRecords());
            assertEquals(5L, result.getCommittedBatches());
            assertEquals(Arrays.asList(600L, 1200L), reportedCounts);
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(totalRows, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }

        MigrationConfig zeroEchoConfig = newIsolatedConfigBuilder(300, 200).batchEcho(0L).build();
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(zeroEchoConfig)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            TableMigrationService disabledService = new TableMigrationService(zeroEchoConfig, cf, 0L);
            assertEquals(0L, disabledService.migrate().getMigratedRecords());
        }
    }

    @Test
    void shouldHandleEmptySourceTable() throws Exception {
        MigrationConfig config = newIsolatedConfig(500, 500);
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);

            TableMigrationService service = new TableMigrationService(config, cf);
            MigrationResult result = service.migrate();

            assertEquals(0L, result.getMigratedRecords());
            assertEquals(0L, result.getCommittedBatches());
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldRollbackFailedBatchOnInsertConstraintViolation() throws Exception {
        MigrationConfig config = newIsolatedConfig(5, 5);
        try (ConnectionFactoryCloseable cf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(cf, 12, false);

            try (Connection conn = cf.getConnection();
                    PreparedStatement ps = conn.prepareStatement(MigrationQueries.INSERT_HISTORY_SQL)) {
                bindSyntheticRow(ps, 8, false);
                ps.executeUpdate();
            }

            TableMigrationService service = new TableMigrationService(config, cf);
            assertThrows(SQLException.class, service::migrate);

            Set<BigDecimal> sourceIds = fetchIds(cf, MigrationQueries.TABLE_SOURCE);
            Set<BigDecimal> historyIds = fetchIds(cf, MigrationQueries.TABLE_HISTORY);

            assertEquals(7, sourceIds.size());
            assertEquals(6, historyIds.size());

            Set<BigDecimal> intersection = new HashSet<>(sourceIds);
            intersection.retainAll(historyIds);
            assertEquals(1, intersection.size());
            assertTrue(intersection.contains(BigDecimal.valueOf(8)));
        }
    }

    @Test
    void shouldAtomicallyRollbackInsertAndDeleteOnSimulatedDeleteFailure() throws Exception {
        MigrationConfig config = newIsolatedConfig(5, 5);
        try (ConnectionFactoryCloseable baseCf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(baseCf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(baseCf, 12, false);

            AtomicInteger connectionCounter = new AtomicInteger(0);
            AtomicInteger deleteBatchAttempts = new AtomicInteger(0);
            ConnectionFactory faultInjectingCf = new ConnectionFactoryImpl() {
                @Override
                public Connection getConnection() throws DAOException {
                    Connection realConn = baseCf.getConnection();
                    if (connectionCounter.incrementAndGet() == 2) {
                        return wrapWriteConnectionToFailOnSecondDeleteBatch(realConn, deleteBatchAttempts);
                    }
                    return realConn;
                }
            };

            TableMigrationService service = new TableMigrationService(config, faultInjectingCf);
            SQLException ex = assertThrows(SQLException.class, service::migrate);
            assertTrue(ex.getMessage().contains("Simulated DELETE batch failure"));

            Set<BigDecimal> sourceIds = fetchIds(baseCf, MigrationQueries.TABLE_SOURCE);
            Set<BigDecimal> historyIds = fetchIds(baseCf, MigrationQueries.TABLE_HISTORY);

            assertEquals(7, sourceIds.size());
            assertEquals(5, historyIds.size());

            Set<BigDecimal> overlap = new HashSet<>(sourceIds);
            overlap.retainAll(historyIds);
            assertTrue(overlap.isEmpty(), "No ID should exist in both SOURCE and HISTORY after rollback");

            Set<BigDecimal> union = new HashSet<>(sourceIds);
            union.addAll(historyIds);
            assertEquals(12, union.size(), "All 12 IDs must be preserved across SOURCE and HISTORY");
        }
    }

    @Test
    void shouldAcceptOracleStyleSuccessNoInfoBatchCounts() throws Exception {
        MigrationConfig config = newIsolatedConfig(4, 4);
        try (ConnectionFactoryCloseable baseCf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(baseCf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(baseCf, 10, false);

            AtomicInteger connectionCounter = new AtomicInteger(0);
            ConnectionFactory oracleBatchSimCf = new ConnectionFactoryImpl() {
                @Override
                public Connection getConnection() throws DAOException {
                    Connection realConn = baseCf.getConnection();
                    if (connectionCounter.incrementAndGet() == 2) {
                        return wrapWriteConnectionWithSuccessNoInfo(realConn);
                    }
                    return realConn;
                }
            };

            TableMigrationService service = new TableMigrationService(config, oracleBatchSimCf);
            MigrationResult result = service.migrate();

            assertEquals(10L, result.getMigratedRecords());
            assertEquals(3L, result.getCommittedBatches());
            assertEquals(0L, countRows(baseCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(10L, countRows(baseCf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldExecuteSingleForwardOnlyQueryPassWhenReadQueryRepeatIsDisabled() throws Exception {
        MigrationConfig config = newIsolatedConfigBuilder(5, 50).build();
        assertFalse(config.isReadQueryRepeat());
        assertEquals(MigrationConfig.DEFAULT_READ_CHUNK_SIZE, config.getReadChunkSize());

        try (ConnectionFactoryCloseable baseCf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(baseCf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(baseCf, 13, false);

            ReadCursorSpy spy = new ReadCursorSpy();
            ConnectionFactory spyingCf = wrapFirstConnectionWithReadSpy(baseCf, spy);

            TableMigrationService service = new TableMigrationService(config, spyingCf);
            MigrationResult result = service.migrate();

            assertEquals(13L, result.getMigratedRecords());
            assertEquals(3L, result.getCommittedBatches());
            assertEquals(0L, countRows(baseCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(13L, countRows(baseCf, MigrationQueries.TABLE_HISTORY));
            assertEquals(1, spy.prepareCalls);
            assertEquals(1, spy.executeQueryCalls);
            assertEquals(1, spy.closedStatements);
            assertEquals(1, spy.closedResultSets);
            assertEquals(Collections.singletonList(ResultSet.TYPE_FORWARD_ONLY), spy.resultSetTypes);
            assertEquals(Collections.singletonList(ResultSet.CONCUR_READ_ONLY), spy.resultSetConcurrencies);
            assertEquals(Collections.singletonList(50), spy.fetchSizes);
            assertTrue(spy.maxRowsValues.isEmpty(), "setMaxRows must not be invoked when repeat mode is disabled");
            assertEquals(Collections.singletonList(13), spy.rowsPerCycle);
        }
    }

    @Test
    void shouldMigrateInRepeatedQueryChunksAndStopCleanlyOnEmptyCheck() throws Exception {
        MigrationConfig config = newIsolatedConfigBuilder(3, 50)
                .readQueryRepeat(true)
                .readChunkSize(5)
                .deleteEnabled(true)
                .build();
        assertTrue(config.isReadQueryRepeat());
        assertEquals(5, config.getReadChunkSize());

        try (ConnectionFactoryCloseable baseCf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(baseCf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(baseCf, 13, false);

            ReadCursorSpy spy = new ReadCursorSpy();
            ConnectionFactory spyingCf = wrapFirstConnectionWithReadSpy(baseCf, spy);

            TableMigrationService service = new TableMigrationService(config, spyingCf);
            MigrationResult result = service.migrate();

            assertEquals(13L, result.getMigratedRecords());
            assertEquals(0L, countRows(baseCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(13L, countRows(baseCf, MigrationQueries.TABLE_HISTORY));

            // 13 rows with chunk size 5 -> 3 non-empty cycles (5 + 5 + 3) + 4th empty termination check (0)
            assertEquals(4, spy.prepareCalls);
            assertEquals(4, spy.executeQueryCalls);
            assertEquals(4, spy.closedStatements);
            assertEquals(4, spy.closedResultSets);
            assertEquals(Arrays.asList(5, 5, 3, 0), spy.rowsPerCycle);
            assertEquals(Arrays.asList(5, 5, 5, 5), spy.maxRowsValues);
            assertEquals(Arrays.asList(50, 50, 50, 50), spy.fetchSizes);
            assertEquals(Arrays.asList(
                    ResultSet.TYPE_FORWARD_ONLY, ResultSet.TYPE_FORWARD_ONLY,
                    ResultSet.TYPE_FORWARD_ONLY, ResultSet.TYPE_FORWARD_ONLY), spy.resultSetTypes);
            assertEquals(Arrays.asList(
                    ResultSet.CONCUR_READ_ONLY, ResultSet.CONCUR_READ_ONLY,
                    ResultSet.CONCUR_READ_ONLY, ResultSet.CONCUR_READ_ONLY), spy.resultSetConcurrencies);
        }
    }

    @Test
    void shouldOverrideDefaultChunkSizeFromPropertiesAndGuardRepeatWithoutDelete() throws Exception {
        String dbName = "chunk_override_" + UUID.randomUUID().toString().replace("-", "");
        Properties overrides = new Properties();
        overrides.setProperty(MigrationConfig.PROP_DB_URL, "jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1");
        overrides.setProperty(MigrationConfig.PROP_BATCH_SIZE, "4");
        overrides.setProperty(MigrationConfig.PROP_FETCH_SIZE, "25");
        overrides.setProperty(MigrationConfig.PROP_READ_QUERY_REPEAT, "true");
        overrides.setProperty(MigrationConfig.PROP_READ_CHUNK_SIZE, "4");

        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);
        assertTrue(config.isReadQueryRepeat());
        assertEquals(4, config.getReadChunkSize());

        try (ConnectionFactoryCloseable baseCf = createH2ConnectionFactory(config)) {
            SqlScriptRunner.executeClasspathScript(baseCf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(baseCf, 10, false);

            ReadCursorSpy spy = new ReadCursorSpy();
            ConnectionFactory spyingCf = wrapFirstConnectionWithReadSpy(baseCf, spy);

            TableMigrationService service = new TableMigrationService(config, spyingCf);
            MigrationResult result = service.migrate();

            assertEquals(10L, result.getMigratedRecords());
            assertEquals(0L, countRows(baseCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(10L, countRows(baseCf, MigrationQueries.TABLE_HISTORY));
            assertEquals(Arrays.asList(4, 4, 2, 0), spy.rowsPerCycle);
            assertEquals(Arrays.asList(4, 4, 4, 4), spy.maxRowsValues);
        }

        // Guard test: repeat=true with deleteEnabled=false and all rows skipped must stop after 1 cycle
        MigrationConfig noDeleteRepeat = newIsolatedConfigBuilder(5, 25)
                .deleteEnabled(false)
                .readQueryRepeat(true)
                .readChunkSize(5)
                .build();
        try (ConnectionFactoryCloseable baseCf = createH2ConnectionFactory(noDeleteRepeat)) {
            SqlScriptRunner.executeClasspathScript(baseCf, TableMigrationApp.SCHEMA_SCRIPT);
            insertSyntheticRows(baseCf, 3, false);

            ReadCursorSpy spy = new ReadCursorSpy();
            ConnectionFactory spyingCf = wrapFirstConnectionWithReadSpy(baseCf, spy);
            RecordPipeline skipAllPipeline = RecordPipeline.builder()
                    .addFilter((rec, ctx, chain) -> RecordStatus.SKIPPED)
                    .writer(new JdbcBatchRecordWriter(noDeleteRepeat.getTargetTable()))
                    .build();

            TableMigrationService service = new TableMigrationService(noDeleteRepeat, spyingCf, null, skipAllPipeline);
            MigrationResult result = service.migrate();

            assertEquals(0L, result.getMigratedRecords());
            assertEquals(1, spy.executeQueryCalls);
            assertEquals(Collections.singletonList(3), spy.rowsPerCycle);
            assertEquals(3L, countRows(baseCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(baseCf, MigrationQueries.TABLE_HISTORY));
        }
    }

    private void insertSyntheticRows(ConnectionFactory cf, int count, boolean includeExtraPayload)
            throws SQLException, DAOException {
        String sql = includeExtraPayload
                ? "INSERT INTO " + MigrationQueries.TABLE_SOURCE + " (" + MigrationQueries.HISTORY_COLUMNS
                        + ", EXTRA_PAYLOAD) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                : "INSERT INTO " + MigrationQueries.TABLE_SOURCE + " (" + MigrationQueries.HISTORY_COLUMNS
                        + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        try (Connection conn = cf.getConnection(); PreparedStatement ps = conn.prepareStatement(sql)) {
            conn.setAutoCommit(false);
            for (int i = 1; i <= count; i++) {
                bindSyntheticRow(ps, i, includeExtraPayload);
                ps.addBatch();
                if (i % 500 == 0) {
                    ps.executeBatch();
                }
            }
            ps.executeBatch();
            conn.commit();
        }
    }

    private void bindSyntheticRow(PreparedStatement ps, int index, boolean includeExtraPayload) throws SQLException {
        ps.setBigDecimal(MigrationQueries.COL_ID, BigDecimal.valueOf(index));
        ps.setString(MigrationQueries.COL_EXTERNAL_OP_ID, "OP-" + index);
        ps.setString(MigrationQueries.COL_TRANSACTION_ID, "TXN-" + index);
        ps.setTimestamp(MigrationQueries.COL_START_TIME, Timestamp.valueOf("2026-02-01 10:00:00"));
        ps.setTimestamp(MigrationQueries.COL_END_TIME, Timestamp.valueOf("2026-02-01 10:00:01"));
        ps.setLong(MigrationQueries.COL_TENANT_ID, 10000L + index);
        ps.setInt(MigrationQueries.COL_OUTCOME_CODE, 0);
        ps.setString(MigrationQueries.COL_HTTP_URL, "https://api.example.com/v1/operations/" + index);
        ps.setString(MigrationQueries.COL_HTTP_METHOD, "POST");
        ps.setInt(MigrationQueries.COL_HTTP_STATUS, 200);
        ps.setString(MigrationQueries.COL_USERNAME, "user-" + index);
        ps.setString(MigrationQueries.COL_NOTES, "note-" + index);
        ps.setString(MigrationQueries.COL_ERROR_MESSAGE, null);
        ps.setInt(MigrationQueries.COL_ARCHIVE_MODE, 1);
        ps.setString(MigrationQueries.COL_APP_NAME, "DEMO-APP");
        ps.setString(MigrationQueries.COL_LIB_VERSION, "1.0.0");
        ps.setString(MigrationQueries.COL_SERVICE_VERSION, "1.0.0");
        ps.setLong(MigrationQueries.COL_OPERATION_TYPE_ID, 20000L + index);
        if (includeExtraPayload) {
            ps.setString(19, "EXTRA_PAYLOAD_" + index);
        }
    }

    private long countRows(ConnectionFactory cf, String tableName) throws SQLException, DAOException {
        try (Connection conn = cf.getConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    private Set<BigDecimal> fetchIds(ConnectionFactory cf, String tableName) throws SQLException, DAOException {
        Set<BigDecimal> ids = new HashSet<>();
        try (Connection conn = cf.getConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT ID FROM " + tableName)) {
            while (rs.next()) {
                ids.add(rs.getBigDecimal(1));
            }
        }
        return ids;
    }

    private Connection wrapWriteConnectionToFailOnSecondDeleteBatch(Connection target,
            AtomicInteger deleteBatchAttempts) {
        InvocationHandler connHandler = (proxy, method, args) -> {
            Object result = invokeUnwrapping(method, target, args);
            if ("prepareStatement".equals(method.getName()) && args != null && args.length > 0
                    && MigrationQueries.DELETE_SOURCE_SQL.equals(args[0])) {
                PreparedStatement realPs = (PreparedStatement) result;
                return wrapPreparedStatement((psProxy, psMethod, psArgs) -> {
                    if ("executeBatch".equals(psMethod.getName()) && deleteBatchAttempts.incrementAndGet() == 2) {
                        throw new SQLException("Simulated DELETE batch failure on batch #2");
                    }
                    return invokeUnwrapping(psMethod, realPs, psArgs);
                });
            }
            return result;
        };
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] { Connection.class }, connHandler);
    }

    private Connection wrapWriteConnectionWithSuccessNoInfo(Connection target) {
        InvocationHandler connHandler = (proxy, method, args) -> {
            Object result = invokeUnwrapping(method, target, args);
            if ("prepareStatement".equals(method.getName()) && result instanceof PreparedStatement) {
                PreparedStatement realPs = (PreparedStatement) result;
                return wrapPreparedStatement((psProxy, psMethod, psArgs) -> {
                    Object psResult = invokeUnwrapping(psMethod, realPs, psArgs);
                    if ("executeBatch".equals(psMethod.getName()) && psResult instanceof int[]) {
                        int[] counts = (int[]) psResult;
                        int[] oracleCounts = new int[counts.length];
                        for (int i = 0; i < counts.length; i++) {
                            oracleCounts[i] = Statement.SUCCESS_NO_INFO;
                        }
                        return oracleCounts;
                    }
                    return psResult;
                });
            }
            return result;
        };
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] { Connection.class }, connHandler);
    }

    private PreparedStatement wrapPreparedStatement(InvocationHandler handler) {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(), new Class<?>[] { PreparedStatement.class }, handler);
    }

    private ConnectionFactory wrapFirstConnectionWithReadSpy(ConnectionFactory baseCf, ReadCursorSpy spy) {
        AtomicInteger connCounter = new AtomicInteger(0);
        return new ConnectionFactoryImpl() {
            @Override
            public Connection getConnection() throws DAOException {
                Connection realConn = baseCf.getConnection();
                if (connCounter.incrementAndGet() == 1) {
                    return wrapReadConnectionWithSpy(realConn, spy);
                }
                return realConn;
            }
        };
    }

    private Connection wrapReadConnectionWithSpy(Connection target, ReadCursorSpy spy) {
        InvocationHandler connHandler = (proxy, method, args) -> {
            Object result = invokeUnwrapping(method, target, args);
            if ("prepareStatement".equals(method.getName()) && result instanceof PreparedStatement) {
                spy.prepareCalls++;
                if (args != null && args.length >= 3 && args[1] instanceof Integer && args[2] instanceof Integer) {
                    spy.resultSetTypes.add((Integer) args[1]);
                    spy.resultSetConcurrencies.add((Integer) args[2]);
                }
                PreparedStatement realPs = (PreparedStatement) result;
                return wrapPreparedStatement((psProxy, psMethod, psArgs) -> {
                    if ("setFetchSize".equals(psMethod.getName()) && psArgs != null && psArgs.length == 1) {
                        spy.fetchSizes.add((Integer) psArgs[0]);
                    } else if ("setMaxRows".equals(psMethod.getName()) && psArgs != null && psArgs.length == 1) {
                        spy.maxRowsValues.add((Integer) psArgs[0]);
                    } else if ("close".equals(psMethod.getName())) {
                        spy.closedStatements++;
                    }
                    Object psResult = invokeUnwrapping(psMethod, realPs, psArgs);
                    if ("executeQuery".equals(psMethod.getName()) && psResult instanceof ResultSet) {
                        spy.executeQueryCalls++;
                        int cycleIdx = spy.rowsPerCycle.size();
                        spy.rowsPerCycle.add(0);
                        ResultSet realRs = (ResultSet) psResult;
                        return Proxy.newProxyInstance(
                                ResultSet.class.getClassLoader(),
                                new Class<?>[] { ResultSet.class },
                                (rsProxy, rsMethod, rsArgs) -> {
                                    if ("close".equals(rsMethod.getName())) {
                                        spy.closedResultSets++;
                                    }
                                    Object rsResult = invokeUnwrapping(rsMethod, realRs, rsArgs);
                                    if ("next".equals(rsMethod.getName()) && Boolean.TRUE.equals(rsResult)) {
                                        spy.rowsPerCycle.set(cycleIdx, spy.rowsPerCycle.get(cycleIdx) + 1);
                                    }
                                    return rsResult;
                                });
                    }
                    return psResult;
                });
            }
            return result;
        };
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] { Connection.class }, connHandler);
    }

    private Object invokeUnwrapping(Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException ex) {
            throw ex.getTargetException();
        }
    }

    private static final class ReadCursorSpy {

        private int prepareCalls;
        private int executeQueryCalls;
        private int closedStatements;
        private int closedResultSets;
        private final List<Integer> resultSetTypes = new ArrayList<>();
        private final List<Integer> resultSetConcurrencies = new ArrayList<>();
        private final List<Integer> fetchSizes = new ArrayList<>();
        private final List<Integer> maxRowsValues = new ArrayList<>();
        private final List<Integer> rowsPerCycle = new ArrayList<>();

    }

}
