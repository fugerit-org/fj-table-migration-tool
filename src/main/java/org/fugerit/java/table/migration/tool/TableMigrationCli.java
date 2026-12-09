package org.fugerit.java.table.migration.tool;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import org.fugerit.java.core.cli.ArgUtils;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;

/**
 * Lightweight, zero-dependency CLI argument parser and help/version formatter for
 * {@link TableMigrationApp}.
 *
 * <p>
 * Kept separate from {@link TableMigrationHelper} and {@link TableMigrationService} so the
 * embeddable library API remains completely decoupled from standalone CLI concerns.
 * </p>
 */
final class TableMigrationCli {

    static final String TOOL_NAME = "fj-table-migration-tool";
    static final String POM_PROPERTIES_PATH = "META-INF/maven/org.fugerit.java/fj-table-migration-tool/pom.properties";
    static final String FALLBACK_VERSION = "dev";

    static final String OPT_HELP_SHORT = "-h";
    static final String OPT_HELP_LONG = "--help";
    static final String CMD_HELP = "help";
    static final String OPT_VERSION_SHORT = "-v";
    static final String OPT_VERSION_LONG = "--version";
    static final String OPT_CONFIG_SHORT = "-c";
    static final String OPT_CONFIG_LONG = "--" + MigrationConfig.ARG_CONFIG;
    static final String OPT_PARAM_FILE = "--" + ArgUtils.ARG_PARAM_FILE;
    static final String OPT_INIT_DEMO = "--" + TableMigrationApp.ARG_INIT_DEMO;

    private static final String NL = System.lineSeparator();

    private static final Set<String> KNOWN_PROPERTY_OPTIONS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            ConnectionFactoryImpl.PROP_CF_MODE,
            ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV,
            ConnectionFactoryImpl.PROP_CF_MODE_DC_URL,
            ConnectionFactoryImpl.PROP_CF_MODE_DC_USR,
            ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD,
            ConnectionFactoryImpl.PROP_CF_EXT_POOLED,
            ConnectionFactoryImpl.PROP_CF_MODE_DS_NAME,
            MigrationConfig.PROP_CONFIG_FILE,
            MigrationConfig.PROP_DB_URL,
            MigrationConfig.PROP_DB_USERNAME,
            MigrationConfig.PROP_DB_PASSWORD,
            MigrationConfig.PROP_DB_DRIVER,
            MigrationConfig.PROP_DEST_CF_MODE,
            MigrationConfig.PROP_DEST_DB_URL,
            MigrationConfig.PROP_DEST_DB_USERNAME,
            MigrationConfig.PROP_DEST_DB_PASSWORD,
            MigrationConfig.PROP_DEST_DB_DRIVER,
            MigrationConfig.PROP_DEST_DS_NAME,
            MigrationConfig.PROP_DEST_POOLED,
            MigrationConfig.PROP_SOURCE_QUERY,
            MigrationConfig.PROP_SOURCE_TABLE,
            MigrationConfig.PROP_TARGET_TABLE,
            MigrationConfig.PROP_DELETE_KEY,
            MigrationConfig.PROP_DELETE_ENABLED,
            MigrationConfig.PROP_SHRINK_ENABLED,
            MigrationConfig.PROP_SHRINK_FIELDS,
            MigrationConfig.PROP_SHRINK_SIZE,
            MigrationConfig.PROP_SHRINK_UNIT,
            MigrationConfig.PROP_SHRINK_CHARSET,
            MigrationConfig.PROP_SHRINK_MODE,
            MigrationConfig.PROP_SHRINK_IGNORE_MESSAGE,
            MigrationConfig.PROP_BATCH_SIZE,
            MigrationConfig.PROP_BATCH_ECHO,
            MigrationConfig.PROP_FETCH_SIZE,
            MigrationConfig.PROP_READ_QUERY_REPEAT,
            MigrationConfig.PROP_READ_CHUNK_SIZE)));

    private static final Set<String> SYSTEM_CONFIG_KEYS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            MigrationConfig.PROP_CONFIG_FILE,
            MigrationConfig.PROP_DB_URL,
            ConnectionFactoryImpl.PROP_CF_MODE_DC_URL,
            ConnectionFactoryImpl.PROP_CF_MODE_DS_NAME)));

    private TableMigrationCli() {
    }

    enum Action {
        RUN,
        HELP,
        VERSION,
        ERROR
    }

    static final class ParsedArgs {

        private final Action action;
        private final String[] normalizedArgs;
        private final String errorMessage;

        private ParsedArgs(Action action, String[] normalizedArgs, String errorMessage) {
            this.action = action;
            this.normalizedArgs = normalizedArgs;
            this.errorMessage = errorMessage;
        }

        static ParsedArgs help() {
            return new ParsedArgs(Action.HELP, new String[0], null);
        }

        static ParsedArgs version() {
            return new ParsedArgs(Action.VERSION, new String[0], null);
        }

        static ParsedArgs run(List<String> normalized) {
            return new ParsedArgs(Action.RUN, normalized.toArray(new String[0]), null);
        }

        static ParsedArgs error(String message) {
            return new ParsedArgs(Action.ERROR, new String[0], message);
        }

        Action getAction() {
            return action;
        }

        String[] getNormalizedArgs() {
            return normalizedArgs.clone();
        }

        String getErrorMessage() {
            return errorMessage;
        }

    }

    static ParsedArgs parse(String[] args, Properties systemProperties) {
        if (args == null || args.length == 0) {
            if (hasSystemConfig(systemProperties)) {
                return ParsedArgs.run(Collections.emptyList());
            }
            return ParsedArgs.error(
                    "Missing required configuration. Provide -c/--config <file>, --param-file <file>, or --init-demo.");
        }
        if (containsHelpFlag(args)) {
            return ParsedArgs.help();
        }
        if (containsVersionFlag(args)) {
            return ParsedArgs.version();
        }
        return parseTokens(args);
    }

    static String[] normalizeForResolveConfig(String[] args) {
        if (args == null || args.length == 0) {
            return new String[0];
        }
        ParsedArgs parsed = parseTokens(args);
        if (parsed.getAction() == Action.RUN) {
            return parsed.getNormalizedArgs();
        }
        return args.clone();
    }

    private static ParsedArgs parseTokens(String[] args) {
        List<String> normalized = new ArrayList<>();
        int index = 0;
        while (index < args.length) {
            String token = args[index];
            if (CMD_HELP.equalsIgnoreCase(token)) {
                return ParsedArgs.help();
            }
            int nextIndex = parseSingleToken(args, index, normalized);
            if (nextIndex < 0) {
                return ParsedArgs.error(buildTokenError(args, index));
            }
            index = nextIndex;
        }
        return ParsedArgs.run(normalized);
    }

    private static int parseSingleToken(String[] args, int index, List<String> normalized) {
        String rawToken = args[index];
        if (rawToken == null || rawToken.trim().isEmpty()) {
            return -1;
        }
        int eqPos = rawToken.indexOf('=');
        String opt = eqPos > 0 ? rawToken.substring(0, eqPos) : rawToken;
        String inlineValue = eqPos > 0 ? rawToken.substring(eqPos + 1) : null;

        if (OPT_CONFIG_SHORT.equals(opt) || OPT_CONFIG_LONG.equals(opt)) {
            return consumeFileOption(OPT_CONFIG_LONG, inlineValue, args, index, normalized);
        }
        if (OPT_PARAM_FILE.equals(opt)) {
            return consumeFileOption(OPT_PARAM_FILE, inlineValue, args, index, normalized);
        }
        if (OPT_INIT_DEMO.equals(opt)) {
            return consumeInitDemoFlag(inlineValue, args, index, normalized);
        }
        if (opt.startsWith(ArgUtils.ARG_PREFIX) && KNOWN_PROPERTY_OPTIONS.contains(opt.substring(2))) {
            return consumePropertyOption(opt, inlineValue, args, index, normalized);
        }
        return -1;
    }

    private static int consumeFileOption(String targetOption, String inlineValue, String[] args, int index,
            List<String> normalized) {
        if (inlineValue != null) {
            if (inlineValue.trim().isEmpty()) {
                return -1;
            }
            normalized.add(targetOption);
            normalized.add(inlineValue);
            return index + 1;
        }
        if (index + 1 >= args.length || isMissingFileValue(args[index + 1])) {
            return -1;
        }
        normalized.add(targetOption);
        normalized.add(args[index + 1]);
        return index + 2;
    }

    private static int consumeInitDemoFlag(String inlineValue, String[] args, int index,
            List<String> normalized) {
        if (inlineValue != null) {
            if (!isBooleanLiteral(inlineValue)) {
                return -1;
            }
            normalized.add(OPT_INIT_DEMO);
            normalized.add(inlineValue);
            return index + 1;
        }
        normalized.add(OPT_INIT_DEMO);
        if (index + 1 < args.length && isBooleanLiteral(args[index + 1])) {
            normalized.add(args[index + 1]);
            return index + 2;
        }
        return index + 1;
    }

    private static int consumePropertyOption(String targetOption, String inlineValue, String[] args, int index,
            List<String> normalized) {
        if (inlineValue != null) {
            normalized.add(targetOption);
            normalized.add(inlineValue);
            return index + 1;
        }
        if (index + 1 >= args.length || args[index + 1] == null) {
            return -1;
        }
        normalized.add(targetOption);
        normalized.add(args[index + 1]);
        return index + 2;
    }

    private static String buildTokenError(String[] args, int index) {
        String rawToken = args[index];
        if (rawToken == null || rawToken.trim().isEmpty()) {
            return "Empty argument is not allowed.";
        }
        int eqPos = rawToken.indexOf('=');
        String opt = eqPos > 0 ? rawToken.substring(0, eqPos) : rawToken;
        if (OPT_CONFIG_SHORT.equals(opt) || OPT_CONFIG_LONG.equals(opt) || OPT_PARAM_FILE.equals(opt)) {
            return "Option " + opt + " requires a file path.";
        }
        if (OPT_INIT_DEMO.equals(opt)) {
            return "Option " + opt + " expects a boolean value (true/false).";
        }
        if (opt.startsWith(ArgUtils.ARG_PREFIX) && KNOWN_PROPERTY_OPTIONS.contains(opt.substring(2))) {
            return "Option " + opt + " requires a value.";
        }
        if (opt.startsWith("-")) {
            return "Unknown option: " + opt;
        }
        return "Unexpected argument: " + rawToken;
    }

    private static boolean containsHelpFlag(String[] args) {
        for (String arg : args) {
            if (OPT_HELP_SHORT.equals(arg) || OPT_HELP_LONG.equals(arg)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsVersionFlag(String[] args) {
        for (String arg : args) {
            if (OPT_VERSION_SHORT.equals(arg) || OPT_VERSION_LONG.equals(arg)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasSystemConfig(Properties systemProperties) {
        if (systemProperties == null) {
            return false;
        }
        for (String key : SYSTEM_CONFIG_KEYS) {
            String value = systemProperties.getProperty(key);
            if (value != null && !value.trim().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isMissingFileValue(String value) {
        return value == null || value.trim().isEmpty() || value.startsWith("-");
    }

    private static boolean isBooleanLiteral(String value) {
        return "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value)
                || "1".equals(value) || "0".equals(value);
    }

    static String resolveVersion() {
        String mavenVersion = readVersionFromPomProperties();
        if (mavenVersion != null) {
            return mavenVersion;
        }
        Package pkg = TableMigrationApp.class.getPackage();
        if (pkg != null && pkg.getImplementationVersion() != null
                && !pkg.getImplementationVersion().trim().isEmpty()) {
            return pkg.getImplementationVersion().trim();
        }
        return FALLBACK_VERSION;
    }

    private static String readVersionFromPomProperties() {
        ClassLoader classLoader = TableMigrationApp.class.getClassLoader();
        if (classLoader == null) {
            return null;
        }
        try (InputStream in = classLoader.getResourceAsStream(POM_PROPERTIES_PATH)) {
            if (in == null) {
                return null;
            }
            Properties props = new Properties();
            props.load(in);
            String version = props.getProperty("version");
            return (version != null && !version.trim().isEmpty()) ? version.trim() : null;
        } catch (IOException ex) {
            return null;
        }
    }

    static String formatVersionText() {
        return TOOL_NAME + " " + resolveVersion();
    }

    static String formatUsageText() {
        return "Usage: jbang " + TOOL_NAME + "@fugerit-org [options]" + NL
                + "       java -jar " + TOOL_NAME + ".jar [options]" + NL
                + NL
                + "Options:" + NL
                + "  -c, --config <file>     Path to the migration configuration properties file" + NL
                + "      --param-file <file> Path to an ArgUtils parameter properties file" + NL
                + "      --init-demo         Initialize local H2 demo schema and sample data before migrating" + NL
                + "  -h, --help              Show this help message and exit" + NL
                + "  -v, --version           Print version information and exit";
    }

    static String formatHelpText() {
        return formatVersionText() + NL
                + "Transactional JDBC table migration tool with configurable record processing pipeline." + NL
                + NL
                + formatUsageText() + NL
                + NL
                + "Examples:" + NL
                + "  jbang " + TOOL_NAME + "@fugerit-org --config migration.properties" + NL
                + "  java -jar " + TOOL_NAME + ".jar -c migration.properties" + NL
                + "  java -jar " + TOOL_NAME + ".jar --init-demo" + NL
                + "  java -jar " + TOOL_NAME + ".jar --config migration.properties --db.batch.size 1000" + NL
                + NL
                + "Key Configuration Properties (in properties file, --<key> <value>, or -D<key>=<value>):" + NL
                + "  Datasource (source):" + NL
                + "    db-cf-mode                    ConnectionFactory mode: DC (default), DS, DS2" + NL
                + "    db-mode-dc-drv / db.driver    JDBC driver class name" + NL
                + "    db-mode-dc-url / db.url       JDBC connection URL" + NL
                + "    db-mode-dc-usr / db.username  Database username" + NL
                + "    db-mode-dc-pwd / db.password  Database password" + NL
                + "    db-mode-ds-name               JNDI DataSource name (for DS/DS2 modes)" + NL
                + "    db-ext-pooled                 Enable DBCP2 pooling (true/false)" + NL
                + "  Datasource (optional separate destination; defaults to source if omitted):" + NL
                + "    db.dest.cf.mode, db.dest.driver, db.dest.url, db.dest.username," + NL
                + "    db.dest.password, db.dest.ds.name, db.dest.pooled" + NL
                + "  Table Mapping & Batching:" + NL
                + "    db.source.query               Source SELECT statement driving migrated columns" + NL
                + "    db.source.table               Source table for DELETE (inferred from query if omitted)" + NL
                + "    db.target.table               Destination table (TABLE or SCHEMA.TABLE)" + NL
                + "    db.batch.size                 Records per transactional batch (default: 500)" + NL
                + "    db.batch.echo                 Log progress every N migrated records (0 = disabled, default: 0)" + NL
                + "    db.fetch.size                 JDBC ResultSet fetch size (default: 500)" + NL
                + "    db.read.query.repeat          Repeat source query in chunks to avoid ORA-01555 (default: false)" + NL
                + "    db.read.chunk.size            Max rows per repeated query cycle (default: 10000)" + NL
                + "  Pipeline Filters:" + NL
                + "    db.delete.enabled             Delete migrated rows from source (default: true)" + NL
                + "    db.delete.key                 Key column for source DELETE (default: id)" + NL
                + "    db.shrink.enabled             Enable CLOB/text shrink filter (true/1, default: false)" + NL
                + "    db.shrink.fields              Comma-separated column names to shrink" + NL
                + "    db.shrink.size                Max allowed length in configured unit (default: 2048)" + NL
                + "    db.shrink.unit                Length unit: bytes (default) or chars" + NL
                + "    db.shrink.charset             Charset used when unit=bytes (default: UTF-8)" + NL
                + "    db.shrink.mode                Overflow strategy: cut (default) or ignore" + NL
                + "    db.shrink.mode.ignore.message Optional placeholder when mode=ignore triggers";
    }

}
