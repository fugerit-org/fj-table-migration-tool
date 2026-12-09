package org.fugerit.java.table.migration.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Properties;
import org.fugerit.java.core.cli.ArgUtils;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkMode;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MigrationConfigTest {

    @Test
    void shouldLoadDefaultsFromClasspathAndBuildConnectionFactoryProperties() throws Exception {
        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, new Properties());

        assertEquals(ConnectionFactoryImpl.PROP_CF_MODE_DC, config.getCfMode());
        assertEquals(MigrationConfig.DEFAULT_H2_URL, config.getJdbcUrl());
        assertEquals("sa", config.getUsername());
        assertEquals("", config.getPassword());
        assertEquals("org.h2.Driver", config.getDriverClassName());
        assertEquals(MigrationQueries.SELECT_SOURCE_SQL, config.getSourceQuery());
        assertEquals(MigrationQueries.TABLE_SOURCE, config.getSourceTable());
        assertEquals(MigrationQueries.TABLE_HISTORY, config.getTargetTable());
        assertEquals("id", config.getDeleteKey());
        assertTrue(config.isDeleteEnabled());
        assertFalse(config.isShrinkEnabled());
        assertTrue(config.getShrinkFields().isEmpty());
        assertEquals(MigrationConfig.DEFAULT_SHRINK_SIZE, config.getShrinkSize());
        assertEquals(ShrinkMode.CUT, config.getShrinkMode());
        assertEquals(ShrinkUnit.BYTES, config.getShrinkUnit());
        assertEquals(StandardCharsets.UTF_8, config.getShrinkCharset());
        assertNull(config.getShrinkIgnoreMessage());
        assertEquals(ShrinkConfig.disabled(), config.getShrinkConfig());
        assertFalse(config.hasDestinationDataSource());
        assertNull(config.getDestinationDataSource());
        assertEquals(500, config.getBatchSize());
        assertEquals(0L, config.getBatchEcho());
        assertFalse(config.isBatchEchoEnabled());
        assertEquals(500, config.getFetchSize());
        assertFalse(config.isReadQueryRepeat());
        assertEquals(MigrationConfig.DEFAULT_READ_CHUNK_SIZE, config.getReadChunkSize());
        assertEquals(10000, config.getReadChunkSize());

        Properties cfProps = config.toConnectionFactoryProperties();
        assertEquals("DC", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE));
        assertEquals("org.h2.Driver", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV));
        assertEquals(MigrationConfig.DEFAULT_H2_URL, cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL));
        assertEquals("sa", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR));
        assertEquals("", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD));
        assertEquals(cfProps, config.toDestinationConnectionFactoryProperties());

        try (ConnectionFactoryCloseable cf = config.createConnectionFactory();
                Connection conn = cf.getConnection();
                ConnectionFactoryCloseable destCf = config.createDestinationConnectionFactory();
                Connection destConn = destCf.getConnection()) {
            assertNotNull(conn);
            assertNotNull(destConn);
        }
    }

    @Test
    void shouldApplyNativeFugeritPropertyOverrides() throws Exception {
        String customQuery = MigrationQueries.SELECT_SOURCE_SQL + " WHERE HTTP_STATUS = 200";
        Properties overrides = new Properties();
        overrides.setProperty(ConnectionFactoryImpl.PROP_CF_MODE, ConnectionFactoryImpl.PROP_CF_MODE_DC);
        overrides.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL, "jdbc:oracle:thin:@//localhost:1521/ORCL");
        overrides.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR, "APP_DATA");
        overrides.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD, "pwd");
        overrides.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV, "oracle.jdbc.OracleDriver");
        overrides.setProperty(ConnectionFactoryImpl.PROP_CF_EXT_POOLED, "true");
        overrides.setProperty(MigrationConfig.PROP_SOURCE_QUERY, customQuery);
        overrides.setProperty(MigrationConfig.PROP_SOURCE_TABLE, "APP_DATA.OPERATION_LOG_CUSTOM");
        overrides.setProperty(MigrationConfig.PROP_TARGET_TABLE, "APP_DATA.OPERATION_LOG_HISTORY_2026");
        overrides.setProperty(MigrationConfig.PROP_DELETE_KEY, "EXTERNAL_OP_ID");
        overrides.setProperty(MigrationConfig.PROP_DELETE_ENABLED, "false");
        overrides.setProperty(MigrationConfig.PROP_BATCH_SIZE, "1000");
        overrides.setProperty(MigrationConfig.PROP_BATCH_ECHO, "100000");
        overrides.setProperty(MigrationConfig.PROP_FETCH_SIZE, "250");
        overrides.setProperty(MigrationConfig.PROP_READ_QUERY_REPEAT, "true");
        overrides.setProperty(MigrationConfig.PROP_READ_CHUNK_SIZE, "2500");

        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);

        assertEquals("jdbc:oracle:thin:@//localhost:1521/ORCL", config.getJdbcUrl());
        assertEquals("APP_DATA", config.getUsername());
        assertEquals("pwd", config.getPassword());
        assertEquals("oracle.jdbc.OracleDriver", config.getDriverClassName());
        assertEquals("true", config.getPooled());
        assertEquals(customQuery, config.getSourceQuery());
        assertEquals("APP_DATA.OPERATION_LOG_CUSTOM", config.getSourceTable());
        assertEquals("APP_DATA.OPERATION_LOG_HISTORY_2026", config.getTargetTable());
        assertEquals("EXTERNAL_OP_ID", config.getDeleteKey());
        assertFalse(config.isDeleteEnabled());
        assertEquals(1000, config.getBatchSize());
        assertEquals(100000L, config.getBatchEcho());
        assertTrue(config.isBatchEchoEnabled());
        assertEquals(250, config.getFetchSize());
        assertTrue(config.isReadQueryRepeat());
        assertEquals(2500, config.getReadChunkSize());
    }

    @Test
    void shouldResolveShrinkPropertiesWithTrueOneFalseZeroUnitCharsetAndFieldNormalization() throws Exception {
        Properties enabledWithTrue = new Properties();
        enabledWithTrue.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
        enabledWithTrue.setProperty(MigrationConfig.PROP_SHRINK_FIELDS, " request_body ,  RESPONSE_BODY , , notes ");
        enabledWithTrue.setProperty(MigrationConfig.PROP_SHRINK_SIZE, "1024");
        enabledWithTrue.setProperty(MigrationConfig.PROP_SHRINK_MODE, "ignore");
        enabledWithTrue.setProperty(MigrationConfig.PROP_SHRINK_IGNORE_MESSAGE, " #ignored because size too big ");
        enabledWithTrue.setProperty(MigrationConfig.PROP_SHRINK_UNIT, "chars");
        enabledWithTrue.setProperty(MigrationConfig.PROP_SHRINK_CHARSET, "ISO-8859-1");

        MigrationConfig cfgTrue = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, enabledWithTrue);
        assertTrue(cfgTrue.isShrinkEnabled());
        assertEquals(new LinkedHashSet<>(Arrays.asList("REQUEST_BODY", "RESPONSE_BODY", "NOTES")),
                cfgTrue.getShrinkFields());
        assertEquals(1024, cfgTrue.getShrinkSize());
        assertEquals(ShrinkMode.IGNORE, cfgTrue.getShrinkMode());
        assertEquals("#ignored because size too big", cfgTrue.getShrinkIgnoreMessage());
        assertEquals(ShrinkUnit.CHARS, cfgTrue.getShrinkUnit());
        assertEquals(StandardCharsets.ISO_8859_1, cfgTrue.getShrinkCharset());

        Properties enabledWithOne = new Properties();
        enabledWithOne.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "1");
        enabledWithOne.setProperty(MigrationConfig.PROP_SHRINK_FIELDS, "request_body");
        enabledWithOne.setProperty(MigrationConfig.PROP_SHRINK_IGNORE_MESSAGE, "   ");
        MigrationConfig cfgOne = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, enabledWithOne);
        assertTrue(cfgOne.isShrinkEnabled());
        assertEquals(MigrationConfig.DEFAULT_SHRINK_SIZE, cfgOne.getShrinkSize());
        assertEquals(ShrinkMode.CUT, cfgOne.getShrinkMode());
        assertEquals(ShrinkUnit.BYTES, cfgOne.getShrinkUnit());
        assertEquals(StandardCharsets.UTF_8, cfgOne.getShrinkCharset());
        assertNull(cfgOne.getShrinkIgnoreMessage());

        Properties disabledWithZero = new Properties();
        disabledWithZero.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "0");
        MigrationConfig cfgZero = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, disabledWithZero);
        assertFalse(cfgZero.isShrinkEnabled());

        ShrinkConfig sc1 = ShrinkConfig.builder()
                .enabled(true)
                .fields(Arrays.asList("request_body", "response_body"))
                .maxSize(512)
                .mode("IGNORE")
                .ignoreMessage("#ignored because size too big")
                .unit("byte")
                .charset("utf-8")
                .build();
        ShrinkConfig sc2 = ShrinkConfig.builder()
                .enabled(true)
                .fields("REQUEST_BODY, RESPONSE_BODY")
                .maxSize(512)
                .mode(ShrinkMode.IGNORE)
                .ignoreMessage(" #ignored because size too big ")
                .unit(ShrinkUnit.BYTES)
                .charset(StandardCharsets.UTF_8)
                .build();
        ShrinkConfig sc3 = ShrinkConfig.builder()
                .enabled(true)
                .fields("REQUEST_BODY, RESPONSE_BODY")
                .maxSize(512)
                .mode(ShrinkMode.IGNORE)
                .ignoreMessage("#ignored because size too big")
                .unit(ShrinkUnit.CHARS)
                .charset(StandardCharsets.ISO_8859_1)
                .build();
        assertEquals(sc1, sc2);
        assertEquals(sc1.hashCode(), sc2.hashCode());
        assertNotEquals(sc1, sc3);
        assertTrue(sc1.toString().contains("#ignored because size too big"));
        assertTrue(sc1.toString().contains("unit=BYTES"));
        assertTrue(sc1.toString().contains("charset=UTF-8"));
    }

    @Test
    void shouldRejectInvalidShrinkConfigurationValues() {
        ShrinkConfig.Builder zeroSizeBuilder = ShrinkConfig.builder().maxSize(0);
        assertThrows(IllegalArgumentException.class, zeroSizeBuilder::build);

        ShrinkConfig.Builder negativeSizeBuilder = ShrinkConfig.builder().maxSize(-10);
        assertThrows(IllegalArgumentException.class, negativeSizeBuilder::build);

        Properties invalidModeProps = new Properties();
        invalidModeProps.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
        invalidModeProps.setProperty(MigrationConfig.PROP_SHRINK_MODE, "unsupported");
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.fromProperties(new Properties(), invalidModeProps));

        Properties invalidSizeProps = new Properties();
        invalidSizeProps.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
        invalidSizeProps.setProperty(MigrationConfig.PROP_SHRINK_SIZE, "0");
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.fromProperties(new Properties(), invalidSizeProps));

        Properties invalidUnitProps = new Properties();
        invalidUnitProps.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
        invalidUnitProps.setProperty(MigrationConfig.PROP_SHRINK_UNIT, "words");
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.fromProperties(new Properties(), invalidUnitProps));

        Properties invalidCharsetProps = new Properties();
        invalidCharsetProps.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
        invalidCharsetProps.setProperty(MigrationConfig.PROP_SHRINK_CHARSET, "INVALID-CHARSET-XYZ");
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.fromProperties(new Properties(), invalidCharsetProps));
    }

    @Test
    void shouldResolveOptionalDistinctDestinationDataSourceFromProperties() throws Exception {
        Properties overrides = new Properties();
        overrides.setProperty(MigrationConfig.PROP_DB_URL, "jdbc:h2:mem:src_cfg_db;MODE=Oracle;DB_CLOSE_DELAY=-1");
        overrides.setProperty(MigrationConfig.PROP_DEST_DB_URL,
                "jdbc:h2:mem:dest_cfg_db;MODE=Oracle;DB_CLOSE_DELAY=-1");
        overrides.setProperty(MigrationConfig.PROP_DEST_DB_USERNAME, "dest_user");
        overrides.setProperty(MigrationConfig.PROP_DEST_DB_PASSWORD, "dest_pwd");
        overrides.setProperty(MigrationConfig.PROP_DEST_DB_DRIVER, "org.h2.Driver");
        overrides.setProperty(MigrationConfig.PROP_DEST_POOLED, "false");

        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);

        assertTrue(config.hasDestinationDataSource());
        assertNotNull(config.getDestinationDataSource());
        assertNotEquals(config.getSourceDataSource(), config.getDestinationDataSource());
        assertEquals("jdbc:h2:mem:dest_cfg_db;MODE=Oracle;DB_CLOSE_DELAY=-1",
                config.getDestinationDataSource().getJdbcUrl());
        assertEquals("dest_user", config.getDestinationDataSource().getUsername());
        assertEquals("dest_pwd", config.getDestinationDataSource().getPassword());
        assertEquals("false", config.getDestinationDataSource().getPooled());

        Properties destProps = config.toDestinationConnectionFactoryProperties();
        assertEquals("jdbc:h2:mem:dest_cfg_db;MODE=Oracle;DB_CLOSE_DELAY=-1",
                destProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL));
        assertEquals("dest_user", destProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR));
    }

    @Test
    void shouldSupportDataSourceConfigJndiModeAndEquality() {
        DataSourceConfig ds1 = DataSourceConfig.builder()
                .cfMode(ConnectionFactoryImpl.PROP_CF_MODE_DS)
                .dataSourceName("java:comp/env/jdbc/ArchiveDS")
                .build();
        DataSourceConfig ds2 = DataSourceConfig.builder()
                .cfMode(ConnectionFactoryImpl.PROP_CF_MODE_DS)
                .dataSourceName("java:comp/env/jdbc/ArchiveDS")
                .build();

        assertEquals(ds1, ds2);
        assertEquals(ds1.hashCode(), ds2.hashCode());
        assertEquals("java:comp/env/jdbc/ArchiveDS",
                ds1.toConnectionFactoryProperties().getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DS_NAME));
        assertThrows(IllegalArgumentException.class,
                () -> DataSourceConfig.builder().cfMode(ConnectionFactoryImpl.PROP_CF_MODE_DS).build());
    }

    @Test
    void shouldMapShorthandDbAliasesToConnectionFactoryProperties() throws Exception {
        Properties overrides = new Properties();
        overrides.setProperty(MigrationConfig.PROP_DB_URL, "jdbc:oracle:thin:@//db:1521/ORCLPDB1");
        overrides.setProperty(MigrationConfig.PROP_DB_USERNAME, "APP_USER");
        overrides.setProperty(MigrationConfig.PROP_DB_PASSWORD, "secret");
        overrides.setProperty(MigrationConfig.PROP_DB_DRIVER, "oracle.jdbc.OracleDriver");

        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);

        Properties cfProps = config.toConnectionFactoryProperties();
        assertEquals("jdbc:oracle:thin:@//db:1521/ORCLPDB1",
                cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL));
        assertEquals("APP_USER", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR));
        assertEquals("secret", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD));
        assertEquals("oracle.jdbc.OracleDriver", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV));
    }

    @Test
    void shouldLoadFromExternalPropertiesFileWithOverrides(@TempDir Path tempDir) throws Exception {
        Path externalFile = tempDir.resolve("custom.properties");
        String content = "db-cf-mode=DC\n"
                + "db.target.table=APP_DATA.HISTORY_ARCHIVE\n"
                + "db.batch.size=250\n"
                + "db.source.query=" + MigrationQueries.SELECT_SOURCE_SQL + " WHERE OUTCOME_CODE = 0\n";
        Files.write(externalFile, content.getBytes(StandardCharsets.UTF_8));

        Properties overrides = new Properties();
        overrides.setProperty(MigrationConfig.PROP_BATCH_SIZE, "750");

        MigrationConfig config = MigrationConfig.loadFromFile(externalFile, overrides);

        assertEquals("APP_DATA.HISTORY_ARCHIVE", config.getTargetTable());
        assertEquals(750, config.getBatchSize());
        assertEquals(MigrationQueries.SELECT_SOURCE_SQL + " WHERE OUTCOME_CODE = 0", config.getSourceQuery());
    }

    @Test
    void shouldLoadFromArgUtilsParamsWithPrecedence(@TempDir Path tempDir) throws Exception {
        Path externalFile = tempDir.resolve("cli.properties");
        String content = "db.target.table=APP_DATA.HISTORY_ARCHIVE\n"
                + "db.batch.size=250\n"
                + "db.batch.echo=50000\n"
                + "db.fetch.size=125\n";
        Files.write(externalFile, content.getBytes(StandardCharsets.UTF_8));

        Properties params = ArgUtils.getArgs(new String[] {
                ArgUtils.getArgString(MigrationConfig.ARG_CONFIG), externalFile.toAbsolutePath().toString(),
                ArgUtils.getArgString(MigrationConfig.PROP_BATCH_SIZE), "300",
                ArgUtils.getArgString(MigrationConfig.PROP_BATCH_ECHO), "100000"
        });
        Properties systemProps = new Properties();
        systemProps.setProperty(MigrationConfig.PROP_FETCH_SIZE, "600");

        MigrationConfig config = MigrationConfig.load(params, systemProps);

        assertEquals("APP_DATA.HISTORY_ARCHIVE", config.getTargetTable());
        assertEquals(300, config.getBatchSize());
        assertEquals(100000L, config.getBatchEcho());
        assertTrue(config.isBatchEchoEnabled());
        assertEquals(600, config.getFetchSize());
    }

    @Test
    void shouldSupportExplicitlyDisabledAndBlankBatchEcho() throws Exception {
        Properties zeroProps = new Properties();
        zeroProps.setProperty(MigrationConfig.PROP_BATCH_ECHO, "0");
        MigrationConfig zeroConfig = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, zeroProps);
        assertEquals(0L, zeroConfig.getBatchEcho());
        assertFalse(zeroConfig.isBatchEchoEnabled());

        Properties blankProps = new Properties();
        blankProps.setProperty(MigrationConfig.PROP_BATCH_ECHO, "   ");
        MigrationConfig blankConfig = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, blankProps);
        assertEquals(0L, blankConfig.getBatchEcho());
        assertFalse(blankConfig.isBatchEchoEnabled());
    }

    @Test
    void shouldRejectInvalidConfigurationValues() {
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().batchSize(0).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().batchSize(-10).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().batchEcho(-1L).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().fetchSize(0).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().readChunkSize(0).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().readChunkSize(-100).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().jdbcUrl("  ").build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().driverClassName("  ").build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().sourceQuery("  ").build());
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.builder().sourceQuery("DELETE FROM APP_DATA.OPERATION_LOG").build());
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.builder().targetTable("APP_DATA.HISTORY; DROP TABLE X").build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().targetTable("").build());
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.builder().sourceTable("APP_DATA.LOG; DROP TABLE X").build());
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.builder().deleteKey("ID; DROP TABLE X").build());

        Properties negativeEcho = new Properties();
        negativeEcho.setProperty(MigrationConfig.PROP_BATCH_ECHO, "-5");
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.fromProperties(new Properties(), negativeEcho));

        Properties invalidChunkSize = new Properties();
        invalidChunkSize.setProperty(MigrationConfig.PROP_READ_CHUNK_SIZE, "0");
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.fromProperties(new Properties(), invalidChunkSize));
    }

    @Test
    void shouldInferSourceTableFromSourceQueryUnlessExplicitlyOverridden() throws Exception {
        Properties overrides = new Properties();
        overrides.setProperty(MigrationConfig.PROP_SOURCE_QUERY,
                "SELECT ID, EXTRACT(YEAR FROM START_TIME) AS YR FROM MY_SCHEMA.MY_EVENTS e WHERE e.STATUS = 1");
        overrides.setProperty(MigrationConfig.PROP_TARGET_TABLE, "MY_SCHEMA.MY_EVENTS_HISTORY");

        MigrationConfig inferred = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);
        assertEquals("MY_SCHEMA.MY_EVENTS", inferred.getSourceTable());

        overrides.setProperty(MigrationConfig.PROP_SOURCE_TABLE, "MY_SCHEMA.EXPLICIT_SOURCE");
        MigrationConfig explicit = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);
        assertEquals("MY_SCHEMA.EXPLICIT_SOURCE", explicit.getSourceTable());

        assertEquals("REAL_SCHEMA.REAL_TABLE", MigrationQueries.extractSourceTable(
                "SELECT 'FROM FAKE_TABLE' AS TXT, FROM_DATE, ID FROM REAL_SCHEMA.REAL_TABLE"));
        assertNull(MigrationQueries.extractSourceTable("SELECT * FROM (SELECT ID FROM SUB_TABLE)"));
    }

}
