package org.fugerit.java.table.migration.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Properties;
import java.util.UUID;
import org.fugerit.java.core.cli.ArgUtils;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
import org.fugerit.java.core.lang.helpers.BooleanUtils;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TableMigrationAppTest {

    @Test
    void shouldDisplayHelpAndReturnZeroWithoutTouchingDatabase() {
        Properties brokenDbSystemProps = new Properties();
        brokenDbSystemProps.setProperty(ConnectionFactoryImpl.PROP_CF_MODE, ConnectionFactoryImpl.PROP_CF_MODE_DS);

        String[][] helpInvocations = new String[][] {
                new String[] { "--help" },
                new String[] { "-h" },
                new String[] { "help" },
                new String[] { "--config", "/nonexistent.properties", "--help" },
                new String[] { "--unknown", "-h" }
        };

        for (String[] args : helpInvocations) {
            CliRunCapture capture = runCli(args, brokenDbSystemProps);
            assertEquals(TableMigrationApp.EXIT_OK, capture.exitCode);
            assertTrue(capture.err.isEmpty(), "Expected empty stderr for help flag");
            assertTrue(capture.out.contains("Usage: jbang fj-table-migration-tool@fugerit-org [options]"));
            assertTrue(capture.out.contains("java -jar fj-table-migration-tool.jar [options]"));
            assertTrue(capture.out.contains("-c, --config <file>"));
            assertTrue(capture.out.contains("-h, --help"));
            assertTrue(capture.out.contains("-v, --version"));
            assertTrue(capture.out.contains("db.source.query"));
            assertTrue(capture.out.contains("db.target.table"));
            assertTrue(capture.out.contains("db.batch.echo"));
            assertTrue(capture.out.contains("db.read.query.repeat"));
            assertTrue(capture.out.contains("db.read.chunk.size"));
            assertTrue(capture.out.contains("db.delete.enabled"));
            assertTrue(capture.out.contains("db.delete.key"));
            assertTrue(capture.out.contains("db.shrink.enabled"));
            assertTrue(capture.out.contains("db.shrink.fields"));
            assertTrue(capture.out.contains("db.shrink.size"));
            assertTrue(capture.out.contains("db.shrink.unit"));
            assertTrue(capture.out.contains("db.shrink.charset"));
            assertTrue(capture.out.contains("db.shrink.mode"));
        }
    }

    @Test
    void shouldDisplayVersionAndReturnZeroWithoutTouchingDatabase() {
        Properties brokenDbSystemProps = new Properties();
        brokenDbSystemProps.setProperty(ConnectionFactoryImpl.PROP_CF_MODE, ConnectionFactoryImpl.PROP_CF_MODE_DS);

        for (String flag : new String[] { "-v", "--version" }) {
            CliRunCapture capture = runCli(new String[] { flag }, brokenDbSystemProps);
            assertEquals(TableMigrationApp.EXIT_OK, capture.exitCode);
            assertTrue(capture.err.isEmpty());
            assertTrue(capture.out.startsWith("fj-table-migration-tool "));
        }
    }

    @Test
    void shouldFailWithUsageMessageWhenArgumentsAreMissingOrInvalid() {
        String[][] invalidInvocations = new String[][] {
                new String[0],
                new String[] { "--unknown" },
                new String[] { "-x" },
                new String[] { "unexpected-arg" },
                new String[] { "--config" },
                new String[] { "-c" },
                new String[] { "--config", "--init-demo" },
                new String[] { "--config=" },
                new String[] { "--param-file" },
                new String[] { "--db.batch.size" },
                new String[] { "--db.batch.echo" },
                new String[] { "--db.read.query.repeat" },
                new String[] { "--db.read.chunk.size" },
                new String[] { "--db.shrink.unit" },
                new String[] { "--db.shrink.charset" },
                new String[] { "--init-demo=maybe" },
                new String[] { "   " }
        };

        for (String[] args : invalidInvocations) {
            CliRunCapture capture = runCli(args, new Properties());
            assertEquals(TableMigrationApp.EXIT_ERROR, capture.exitCode);
            assertTrue(capture.out.isEmpty(), "Expected empty stdout on CLI error");
            assertTrue(capture.err.contains("Error:"));
            assertTrue(capture.err.contains("Usage: jbang fj-table-migration-tool@fugerit-org [options]"));
        }
    }

    @Test
    void shouldFailWithUsageMessageWhenConfigFileMissingOrPropertyInvalid(@TempDir Path tempDir) {
        Path missingFile = tempDir.resolve("missing.properties");
        CliRunCapture missingCapture = runCli(
                new String[] { "--config", missingFile.toAbsolutePath().toString() }, new Properties());
        assertEquals(TableMigrationApp.EXIT_ERROR, missingCapture.exitCode);
        assertTrue(missingCapture.err.contains("Error:"));
        assertTrue(missingCapture.err.contains("Usage:"));

        CliRunCapture badBatchCapture = runCli(
                new String[] { "--db.batch.size", "not-a-number", "--init-demo" }, new Properties());
        assertEquals(TableMigrationApp.EXIT_ERROR, badBatchCapture.exitCode);
        assertTrue(badBatchCapture.err.contains("Error:"));
        assertTrue(badBatchCapture.err.contains("Usage:"));

        CliRunCapture negativeEchoCapture = runCli(
                new String[] { "--db.batch.echo=-10", "--init-demo" }, new Properties());
        assertEquals(TableMigrationApp.EXIT_ERROR, negativeEchoCapture.exitCode);
        assertTrue(negativeEchoCapture.err.contains("Error:"));
        assertTrue(negativeEchoCapture.err.contains("Usage:"));

        CliRunCapture badShrinkUnitCapture = runCli(
                new String[] { "--db.shrink.unit=invalid", "--init-demo" }, new Properties());
        assertEquals(TableMigrationApp.EXIT_ERROR, badShrinkUnitCapture.exitCode);
        assertTrue(badShrinkUnitCapture.err.contains("Error:"));
        assertTrue(badShrinkUnitCapture.err.contains("Usage:"));

        CliRunCapture badChunkSizeCapture = runCli(
                new String[] { "--db.read.chunk.size=0", "--init-demo" }, new Properties());
        assertEquals(TableMigrationApp.EXIT_ERROR, badChunkSizeCapture.exitCode);
        assertTrue(badChunkSizeCapture.err.contains("Error:"));
        assertTrue(badChunkSizeCapture.err.contains("Usage:"));
    }

    @Test
    void shouldRunCliSuccessfullyWithShortConfigAliasAndEqualsSyntax(@TempDir Path tempDir) throws Exception {
        String dbName1 = "migration_cli_short_" + UUID.randomUUID().toString().replace("-", "");
        Path configFile1 = tempDir.resolve("short.properties");
        String content1 = "db-cf-mode=DC\n"
                + "db-mode-dc-drv=org.h2.Driver\n"
                + "db-mode-dc-url=jdbc:h2:mem:" + dbName1 + ";MODE=Oracle;DB_CLOSE_DELAY=-1\n"
                + "db-mode-dc-usr=sa\n"
                + "db-mode-dc-pwd=\n"
                + "db.batch.size=2\n";
        Files.write(configFile1, content1.getBytes(StandardCharsets.UTF_8));

        CliRunCapture capture1 = runCli(
                new String[] { "-c", configFile1.toAbsolutePath().toString(), "--init-demo" }, new Properties());
        assertEquals(TableMigrationApp.EXIT_OK, capture1.exitCode);
        assertTrue(capture1.err.isEmpty());

        MigrationConfig resolved = TableMigrationApp.resolveConfig(
                new String[] { "-c", configFile1.toAbsolutePath().toString() });
        assertEquals(2, resolved.getBatchSize());

        String dbName2 = "migration_cli_eq_" + UUID.randomUUID().toString().replace("-", "");
        Path configFile2 = tempDir.resolve("eq.properties");
        String content2 = "db-cf-mode=DC\n"
                + "db-mode-dc-drv=org.h2.Driver\n"
                + "db-mode-dc-url=jdbc:h2:mem:" + dbName2 + ";MODE=Oracle;DB_CLOSE_DELAY=-1\n"
                + "db-mode-dc-usr=sa\n"
                + "db-mode-dc-pwd=\n";
        Files.write(configFile2, content2.getBytes(StandardCharsets.UTF_8));

        CliRunCapture capture2 = runCli(
                new String[] { "--config=" + configFile2.toAbsolutePath(), "--init-demo=true",
                        "--db.batch.size=2", "--db.batch.echo=2",
                        "--db.read.query.repeat=true", "--db.read.chunk.size=2",
                        "--db.shrink.unit=chars", "--db.shrink.charset=ISO-8859-1" },
                new Properties());
        assertEquals(TableMigrationApp.EXIT_OK, capture2.exitCode);
        assertTrue(capture2.err.isEmpty());
    }

    @Test
    void shouldRunCliWithEmptyArgsWhenSystemPropertiesProvideConfiguration(@TempDir Path tempDir) throws Exception {
        String dbName = "migration_cli_sysprop_" + UUID.randomUUID().toString().replace("-", "");
        String jdbcUrl = "jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1";
        Path configFile = tempDir.resolve("sysprop.properties");
        String content = "db-mode-dc-url=" + jdbcUrl + "\n";
        Files.write(configFile, content.getBytes(StandardCharsets.UTF_8));

        MigrationConfig setupCfg = MigrationConfig.builder().jdbcUrl(jdbcUrl).build();
        try (ConnectionFactoryCloseable cf = setupCfg.createConnectionFactory()) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            Properties sysProps = new Properties();
            sysProps.setProperty(MigrationConfig.PROP_CONFIG_FILE, configFile.toAbsolutePath().toString());
            CliRunCapture capture = runCli(new String[0], sysProps);

            assertEquals(TableMigrationApp.EXIT_OK, capture.exitCode, capture.err);
            assertEquals(0L, countRows(cf, MigrationQueries.TABLE_SOURCE));
            assertEquals(3L, countRows(cf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldReturnNonZeroExitCodeWhenMigrationFailsAtRuntime() {
        String dbName = "migration_cli_runtime_err_" + UUID.randomUUID().toString().replace("-", "");
        CliRunCapture capture = runCli(
                new String[] { "--db.url", "jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1" },
                new Properties());
        assertEquals(TableMigrationApp.EXIT_ERROR, capture.exitCode);
        assertTrue(capture.err.contains("Error:"));
    }

    @Test
    void shouldExecuteStandaloneDemoMigrationEndToEnd() throws Exception {
        String dbName = "migration_app_test_" + UUID.randomUUID().toString().replace("-", "");
        MigrationConfig config = MigrationConfig.builder()
                .jdbcUrl("jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .username("sa")
                .password("")
                .driverClassName("org.h2.Driver")
                .batchSize(2)
                .fetchSize(2)
                .build();

        MigrationResult result = TableMigrationApp.execute(config, true);

        assertEquals(3L, result.getMigratedRecords());
        assertEquals(2L, result.getCommittedBatches());
    }

    @Test
    void shouldExecuteEndToEndMigrationWithDistinctDestinationDataSource() throws Exception {
        String sourceDb = "migration_app_src_" + UUID.randomUUID().toString().replace("-", "");
        String destDb = "migration_app_dest_" + UUID.randomUUID().toString().replace("-", "");
        DataSourceConfig destConfig = DataSourceConfig.builder()
                .jdbcUrl("jdbc:h2:mem:" + destDb + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .username("sa")
                .password("")
                .driverClassName("org.h2.Driver")
                .build();
        MigrationConfig config = MigrationConfig.builder()
                .jdbcUrl("jdbc:h2:mem:" + sourceDb + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .destinationDataSource(destConfig)
                .batchSize(2)
                .fetchSize(2)
                .build();

        MigrationResult result = TableMigrationApp.execute(config, true);

        assertEquals(3L, result.getMigratedRecords());
        assertEquals(2L, result.getCommittedBatches());

        try (ConnectionFactoryCloseable srcCf = config.createConnectionFactory();
                ConnectionFactoryCloseable destCf = config.createDestinationConnectionFactory()) {
            assertEquals(0L, countRows(srcCf, MigrationQueries.TABLE_SOURCE));
            assertEquals(0L, countRows(srcCf, MigrationQueries.TABLE_HISTORY));
            assertEquals(3L, countRows(destCf, MigrationQueries.TABLE_HISTORY));
        }
    }

    @Test
    void shouldResolveExternalConfigFromConfigCliArgument(@TempDir Path tempDir) throws Exception {
        String dbName = "migration_cli_test_" + UUID.randomUUID().toString().replace("-", "");
        Path configFile = tempDir.resolve("migration.properties");
        String content = "db-cf-mode=DC\n"
                + "db-mode-dc-drv=org.h2.Driver\n"
                + "db-mode-dc-url=jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1\n"
                + "db-mode-dc-usr=sa\n"
                + "db-mode-dc-pwd=\n"
                + "db.batch.size=2\n"
                + "db.source.query=" + MigrationQueries.SELECT_SOURCE_SQL + " WHERE HTTP_STATUS = 200\n";
        Files.write(configFile, content.getBytes(StandardCharsets.UTF_8));

        MigrationConfig config = TableMigrationApp.resolveConfig(
                new String[] { ArgUtils.getArgString(TableMigrationApp.ARG_CONFIG),
                        configFile.toAbsolutePath().toString() });
        MigrationResult result = TableMigrationApp.execute(config, true);

        assertEquals(2L, result.getMigratedRecords());
        assertEquals(1L, result.getCommittedBatches());
    }

    @Test
    void shouldResolveConfigFromArgUtilsParamFileAndInitDemoFlag(@TempDir Path tempDir) throws Exception {
        String dbName = "migration_param_file_test_" + UUID.randomUUID().toString().replace("-", "");
        Path paramFile = tempDir.resolve("params.properties");
        String content = "db-cf-mode=DC\n"
                + "db-mode-dc-drv=org.h2.Driver\n"
                + "db-mode-dc-url=jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1\n"
                + "db-mode-dc-usr=sa\n"
                + "db-mode-dc-pwd=\n"
                + "db.batch.size=2\n"
                + "db.source.query=" + MigrationQueries.SELECT_SOURCE_SQL + " WHERE HTTP_STATUS = 200\n";
        Files.write(paramFile, content.getBytes(StandardCharsets.UTF_8));

        String[] args = new String[] {
                ArgUtils.getArgString(ArgUtils.ARG_PARAM_FILE), paramFile.toAbsolutePath().toString(),
                ArgUtils.getArgString(TableMigrationApp.ARG_INIT_DEMO)
        };
        Properties params = ArgUtils.getArgs(args);
        assertTrue(BooleanUtils.isTrue(params.getProperty(TableMigrationApp.ARG_INIT_DEMO)));

        MigrationConfig config = TableMigrationApp.resolveConfig(params);
        MigrationResult result = TableMigrationApp.execute(config, true);

        assertEquals(2L, result.getMigratedRecords());
        assertEquals(1L, result.getCommittedBatches());
    }

    @Test
    void shouldResolveDirectCliPropertyOverridesViaArgUtils() throws Exception {
        String dbName = "migration_direct_cli_test_" + UUID.randomUUID().toString().replace("-", "");
        String[] args = new String[] {
                ArgUtils.getArgString(MigrationConfig.PROP_DB_URL),
                "jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1",
                ArgUtils.getArgString(MigrationConfig.PROP_BATCH_SIZE), "2",
                ArgUtils.getArgString(MigrationConfig.PROP_BATCH_ECHO), "100000",
                ArgUtils.getArgString(MigrationConfig.PROP_READ_QUERY_REPEAT), "true",
                ArgUtils.getArgString(MigrationConfig.PROP_READ_CHUNK_SIZE), "250",
                ArgUtils.getArgString(MigrationConfig.PROP_SHRINK_UNIT), "chars",
                ArgUtils.getArgString(MigrationConfig.PROP_SHRINK_CHARSET), "ISO-8859-1",
                ArgUtils.getArgString(MigrationConfig.PROP_SOURCE_QUERY),
                MigrationQueries.SELECT_SOURCE_SQL + " WHERE HTTP_STATUS = 422"
        };
        Properties params = ArgUtils.getArgs(args);
        assertFalse(BooleanUtils.isTrue(params.getProperty(TableMigrationApp.ARG_INIT_DEMO)));

        MigrationConfig config = TableMigrationApp.resolveConfig(params);
        MigrationResult result = TableMigrationApp.execute(config, true);

        assertEquals(2, config.getBatchSize());
        assertEquals(100000L, config.getBatchEcho());
        assertTrue(config.isReadQueryRepeat());
        assertEquals(250, config.getReadChunkSize());
        assertEquals(ShrinkUnit.CHARS, config.getShrinkUnit());
        assertEquals(StandardCharsets.ISO_8859_1, config.getShrinkCharset());
        assertEquals(1L, result.getMigratedRecords());
        assertEquals(1L, result.getCommittedBatches());
    }

    private CliRunCapture runCli(String[] args, Properties systemProperties) {
        ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
        ByteArrayOutputStream errBuf = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream outStream = new PrintStream(outBuf, true, StandardCharsets.UTF_8.name());
                PrintStream errStream = new PrintStream(errBuf, true, StandardCharsets.UTF_8.name())) {
            exitCode = TableMigrationApp.run(args, systemProperties, outStream, errStream);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
        return new CliRunCapture(
                exitCode,
                new String(outBuf.toByteArray(), StandardCharsets.UTF_8),
                new String(errBuf.toByteArray(), StandardCharsets.UTF_8));
    }

    private long countRows(ConnectionFactoryCloseable cf, String tableName) throws Exception {
        try (Connection conn = cf.getConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    private static final class CliRunCapture {

        private final int exitCode;
        private final String out;
        private final String err;

        private CliRunCapture(int exitCode, String out, String err) {
            this.exitCode = exitCode;
            this.out = out;
            this.err = err;
        }

    }

}
