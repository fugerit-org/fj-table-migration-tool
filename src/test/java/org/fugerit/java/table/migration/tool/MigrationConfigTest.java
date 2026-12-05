package org.fugerit.java.table.migration.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.Properties;
import org.fugerit.java.core.cli.ArgUtils;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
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
        assertEquals(MigrationQueries.TABLE_HISTORY, config.getTargetTable());
        assertEquals(500, config.getBatchSize());
        assertEquals(500, config.getFetchSize());

        Properties cfProps = config.toConnectionFactoryProperties();
        assertEquals("DC", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE));
        assertEquals("org.h2.Driver", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV));
        assertEquals(MigrationConfig.DEFAULT_H2_URL, cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL));
        assertEquals("sa", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR));
        assertEquals("", cfProps.getProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD));

        try (ConnectionFactoryCloseable cf = config.createConnectionFactory();
                Connection conn = cf.getConnection()) {
            assertNotNull(conn);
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
        overrides.setProperty(MigrationConfig.PROP_TARGET_TABLE, "APP_DATA.OPERATION_LOG_HISTORY_2026");
        overrides.setProperty(MigrationConfig.PROP_BATCH_SIZE, "1000");
        overrides.setProperty(MigrationConfig.PROP_FETCH_SIZE, "250");

        MigrationConfig config = MigrationConfig.loadFromClasspath(
                MigrationConfig.DEFAULT_PROPERTIES_RESOURCE, overrides);

        assertEquals("jdbc:oracle:thin:@//localhost:1521/ORCL", config.getJdbcUrl());
        assertEquals("APP_DATA", config.getUsername());
        assertEquals("pwd", config.getPassword());
        assertEquals("oracle.jdbc.OracleDriver", config.getDriverClassName());
        assertEquals("true", config.getPooled());
        assertEquals(customQuery, config.getSourceQuery());
        assertEquals("APP_DATA.OPERATION_LOG_HISTORY_2026", config.getTargetTable());
        assertEquals(1000, config.getBatchSize());
        assertEquals(250, config.getFetchSize());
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
                + "db.fetch.size=125\n";
        Files.write(externalFile, content.getBytes(StandardCharsets.UTF_8));

        Properties params = ArgUtils.getArgs(new String[] {
                ArgUtils.getArgString(MigrationConfig.ARG_CONFIG), externalFile.toAbsolutePath().toString(),
                ArgUtils.getArgString(MigrationConfig.PROP_BATCH_SIZE), "300"
        });
        Properties systemProps = new Properties();
        systemProps.setProperty(MigrationConfig.PROP_FETCH_SIZE, "600");

        MigrationConfig config = MigrationConfig.load(params, systemProps);

        assertEquals("APP_DATA.HISTORY_ARCHIVE", config.getTargetTable());
        assertEquals(300, config.getBatchSize());
        assertEquals(600, config.getFetchSize());
    }

    @Test
    void shouldRejectInvalidConfigurationValues() {
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().batchSize(0).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().batchSize(-10).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().fetchSize(0).build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().jdbcUrl("  ").build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().driverClassName("  ").build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().sourceQuery("  ").build());
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.builder().sourceQuery("DELETE FROM APP_DATA.OPERATION_LOG").build());
        assertThrows(IllegalArgumentException.class,
                () -> MigrationConfig.builder().targetTable("APP_DATA.HISTORY; DROP TABLE X").build());
        assertThrows(IllegalArgumentException.class, () -> MigrationConfig.builder().targetTable("").build());
    }

}
