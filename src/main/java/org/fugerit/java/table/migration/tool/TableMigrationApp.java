package org.fugerit.java.table.migration.tool;

import java.io.IOException;
import java.io.PrintStream;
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
 * Acts as a thin CLI wrapper around {@link TableMigrationHelper}, handling CLI flags
 * ({@code -h}/{@code --help}, {@code -v}/{@code --version}, {@code -c}/{@code --config},
 * {@code --param-file}, {@code --init-demo}), command-line argument parsing ({@link ArgUtils}),
 * optional demo schema initialization, and process exit codes. For embedded library usage inside
 * external Java applications, invoke {@link TableMigrationHelper} or {@link TableMigrationService}
 * directly.
 * </p>
 */
public final class TableMigrationApp {

    private static final Logger LOGGER = LoggerFactory.getLogger(TableMigrationApp.class);

    public static final int EXIT_OK = 0;
    public static final int EXIT_ERROR = 1;

    public static final String SCHEMA_SCRIPT = "sql/schema.sql";
    public static final String SAMPLE_DATA_SCRIPT = "sql/sample-data.sql";
    public static final String ARG_INIT_DEMO = "init-demo";
    public static final String ARG_CONFIG = MigrationConfig.ARG_CONFIG;

    private TableMigrationApp() {
    }

    public static void main(String[] args) {
        int exitCode = run(args, System.getProperties(), System.out, System.err);
        if (exitCode != EXIT_OK) {
            System.exit(exitCode);
        }
    }

    /**
     * Executes the CLI command and returns a process exit code ({@code 0} on success/help/version,
     * non-zero on validation or execution failure) without invoking {@link System#exit(int)}.
     */
    public static int run(String[] args, PrintStream out, PrintStream err) {
        return run(args, System.getProperties(), out, err);
    }

    static int run(String[] args, Properties systemProperties, PrintStream out, PrintStream err) {
        TableMigrationCli.ParsedArgs parsed = TableMigrationCli.parse(args, systemProperties);
        switch (parsed.getAction()) {
            case HELP:
                out.println(TableMigrationCli.formatHelpText());
                return EXIT_OK;
            case VERSION:
                out.println(TableMigrationCli.formatVersionText());
                return EXIT_OK;
            case ERROR:
                printCliError(err, parsed.getErrorMessage());
                return EXIT_ERROR;
            case RUN:
            default:
                return executeCliMigration(parsed.getNormalizedArgs(), systemProperties, err);
        }
    }

    public static MigrationConfig resolveConfig(String[] args) throws IOException {
        String[] normalizedArgs = TableMigrationCli.normalizeForResolveConfig(args);
        return resolveConfig(ArgUtils.getArgs(normalizedArgs));
    }

    public static MigrationConfig resolveConfig(Properties params) throws IOException {
        return resolveConfig(params, System.getProperties());
    }

    static MigrationConfig resolveConfig(Properties params, Properties systemProperties) throws IOException {
        if (params != null) {
            String configPath = params.getProperty(ARG_CONFIG);
            if (configPath != null && !configPath.trim().isEmpty()) {
                LOGGER.info("Loading configuration from external file: {}", configPath.trim());
            } else if (params.getProperty(ArgUtils.ARG_PARAM_FILE) != null) {
                LOGGER.info("Loaded configuration from param-file: {}", params.getProperty(ArgUtils.ARG_PARAM_FILE));
            }
        }
        return MigrationConfig.load(params, systemProperties);
    }

    public static MigrationResult execute(MigrationConfig config, boolean initDemoData) {
        if (!initDemoData) {
            return DAORuntimeException.get(() -> TableMigrationHelper.migrate(config));
        }
        return DAORuntimeException.get(() -> executeWithDemoInitialization(config));
    }

    private static int executeCliMigration(String[] normalizedArgs, Properties systemProperties, PrintStream err) {
        try {
            Properties params = ArgUtils.getArgs(normalizedArgs);
            MigrationConfig config = resolveConfig(params, systemProperties);
            boolean initDemo = BooleanUtils.isTrue(params.getProperty(ARG_INIT_DEMO));
            MigrationResult result = execute(config, initDemo);
            LOGGER.info("Batch execution finished successfully: {}", result);
            return EXIT_OK;
        } catch (IllegalArgumentException | IOException ex) {
            LOGGER.error("Invalid configuration or arguments: {}", ex.getMessage());
            printCliError(err, ex.getMessage());
            return EXIT_ERROR;
        } catch (Exception ex) {
            LOGGER.error("Batch execution failed", ex);
            err.println("Error: " + ex.getMessage());
            return EXIT_ERROR;
        }
    }

    private static void printCliError(PrintStream err, String message) {
        err.println("Error: " + message);
        err.println();
        err.println(TableMigrationCli.formatUsageText());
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
