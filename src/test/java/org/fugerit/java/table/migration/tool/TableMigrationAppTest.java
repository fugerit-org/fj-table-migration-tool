package org.fugerit.java.table.migration.tool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.UUID;
import org.fugerit.java.core.cli.ArgUtils;
import org.fugerit.java.core.lang.helpers.BooleanUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TableMigrationAppTest {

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
                ArgUtils.getArgString(MigrationConfig.PROP_SOURCE_QUERY),
                MigrationQueries.SELECT_SOURCE_SQL + " WHERE HTTP_STATUS = 422"
        };
        Properties params = ArgUtils.getArgs(args);
        assertFalse(BooleanUtils.isTrue(params.getProperty(TableMigrationApp.ARG_INIT_DEMO)));

        MigrationConfig config = TableMigrationApp.resolveConfig(params);
        MigrationResult result = TableMigrationApp.execute(config, true);

        assertEquals(2, config.getBatchSize());
        assertEquals(1L, result.getMigratedRecords());
        assertEquals(1L, result.getCommittedBatches());
    }

}
