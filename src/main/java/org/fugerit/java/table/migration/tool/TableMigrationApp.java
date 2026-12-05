package org.fugerit.java.table.migration.tool;

import java.io.IOException;
import java.util.Properties;
import org.fugerit.java.core.cli.ArgUtils;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.dao.DAORuntimeException;
import org.fugerit.java.core.lang.helpers.BooleanUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Standalone CLI entry point for running the table history migration batch task.
 *
 * <p>
 * Acts as a thin CLI wrapper around {@link TableMigrationHelper}, handling command-line argument
 * parsing ({@link ArgUtils}), optional demo schema initialization ({@code --init-demo}), and
 * process exit codes. For embedded library usage inside external Java applications, invoke
 * {@link TableMigrationHelper} or {@link TableMigrationService} directly.
 * </p>
 */
public final class TableMigrationApp {

    private static final Logger LOGGER = LoggerFactory.getLogger(TableMigrationApp.class);

    public static final String SCHEMA_SCRIPT = "sql/schema.sql";
    public static final String SAMPLE_DATA_SCRIPT = "sql/sample-data.sql";
    public static final String ARG_INIT_DEMO = "init-demo";
    public static final String ARG_CONFIG = MigrationConfig.ARG_CONFIG;

    private TableMigrationApp() {
    }

    public static void main(String[] args) {
        try {
            Properties params = ArgUtils.getArgs(args);
            MigrationConfig config = resolveConfig(params);
            boolean initDemo = BooleanUtils.isTrue(params.getProperty(ARG_INIT_DEMO));
            MigrationResult result = execute(config, initDemo);
            LOGGER.info("Batch execution finished successfully: {}", result);
        } catch (Exception ex) {
            LOGGER.error("Batch execution failed", ex);
            System.exit(1);
        }
    }

    public static MigrationConfig resolveConfig(String[] args) throws IOException {
        return resolveConfig(ArgUtils.getArgs(args));
    }

    public static MigrationConfig resolveConfig(Properties params) throws IOException {
        if (params != null) {
            String configPath = params.getProperty(ARG_CONFIG);
            if (configPath != null && !configPath.trim().isEmpty()) {
                LOGGER.info("Loading configuration from external file: {}", configPath.trim());
            } else if (params.getProperty(ArgUtils.ARG_PARAM_FILE) != null) {
                LOGGER.info("Loaded configuration from param-file: {}", params.getProperty(ArgUtils.ARG_PARAM_FILE));
            }
        }
        return MigrationConfig.load(params);
    }

    public static MigrationResult execute(MigrationConfig config, boolean initDemoData) {
        if (!initDemoData) {
            return DAORuntimeException.get(() -> TableMigrationHelper.migrate(config));
        }
        return DAORuntimeException.get(() -> executeWithDemoInitialization(config));
    }

    private static MigrationResult executeWithDemoInitialization(MigrationConfig config) throws Exception {
        try (ConnectionFactoryCloseable sourceFactory = config.createConnectionFactory();
                ConnectionFactoryCloseable destinationFactory = config.hasDestinationDataSource()
                        ? config.createDestinationConnectionFactory()
                        : null) {
            LOGGER.info("Initializing demo schema and sample data");
            SqlScriptRunner.executeClasspathScript(sourceFactory, SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(sourceFactory, SAMPLE_DATA_SCRIPT);
            if (destinationFactory != null) {
                SqlScriptRunner.executeClasspathScript(destinationFactory, SCHEMA_SCRIPT);
            }
            return TableMigrationHelper.migrate(config, sourceFactory, destinationFactory);
        }
    }

}
