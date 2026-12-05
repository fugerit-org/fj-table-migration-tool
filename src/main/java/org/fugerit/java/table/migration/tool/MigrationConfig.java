package org.fugerit.java.table.migration.tool;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
import org.fugerit.java.core.db.dao.DAOException;

/**
 * Immutable configuration holding Fugerit {@link ConnectionFactory} parameters,
 * custom source query, target table name, and batching settings.
 */
public final class MigrationConfig {

    public static final String DEFAULT_PROPERTIES_RESOURCE = "application.properties";

    public static final String ARG_CONFIG = "config";
    public static final String PROP_CONFIG_FILE = "db.config";
    public static final String PROP_DB_URL = "db.url";
    public static final String PROP_DB_USERNAME = "db.username";
    public static final String PROP_DB_PASSWORD = "db.password";
    public static final String PROP_DB_DRIVER = "db.driver";
    public static final String PROP_SOURCE_QUERY = "db.source.query";
    public static final String PROP_TARGET_TABLE = "db.target.table";
    public static final String PROP_BATCH_SIZE = "db.batch.size";
    public static final String PROP_FETCH_SIZE = "db.fetch.size";

    public static final String DEFAULT_CF_MODE = ConnectionFactoryImpl.PROP_CF_MODE_DC;
    public static final String DEFAULT_H2_URL = "jdbc:h2:mem:migration_db;MODE=Oracle;DB_CLOSE_DELAY=-1";
    public static final String DEFAULT_USERNAME = "sa";
    public static final String DEFAULT_DRIVER = "org.h2.Driver";
    public static final String DEFAULT_SOURCE_QUERY = MigrationQueries.SELECT_SOURCE_SQL;
    public static final String DEFAULT_TARGET_TABLE = MigrationQueries.TABLE_HISTORY;
    public static final int DEFAULT_BATCH_SIZE = 500;
    public static final int DEFAULT_FETCH_SIZE = 500;

    private final String cfMode;
    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String driverClassName;
    private final String dataSourceName;
    private final String pooled;
    private final String sourceQuery;
    private final String targetTable;
    private final int batchSize;
    private final int fetchSize;

    private MigrationConfig(Builder builder) {
        this.cfMode = requireNonEmpty(builder.cfMode, "cfMode");
        this.dataSourceName = normalizeOptional(builder.dataSourceName);
        this.pooled = normalizeOptional(builder.pooled);
        if (ConnectionFactoryImpl.PROP_CF_MODE_DC.equalsIgnoreCase(this.cfMode)) {
            this.jdbcUrl = requireNonEmpty(builder.jdbcUrl, "jdbcUrl");
            this.driverClassName = requireNonEmpty(builder.driverClassName, "driverClassName");
        } else {
            this.jdbcUrl = normalizeOptional(builder.jdbcUrl);
            this.driverClassName = normalizeOptional(builder.driverClassName);
            requireNonEmpty(this.dataSourceName, "dataSourceName");
        }
        this.username = Objects.requireNonNull(builder.username, "username must not be null");
        this.password = Objects.requireNonNull(builder.password, "password must not be null");
        this.sourceQuery = validateSourceQuery(builder.sourceQuery);
        this.targetTable = MigrationQueries.validateTableName(builder.targetTable);
        this.batchSize = requirePositive(builder.batchSize, "batchSize");
        this.fetchSize = requirePositive(builder.fetchSize, "fetchSize");
    }

    public static Builder builder() {
        return new Builder();
    }

    public static MigrationConfig loadDefault() throws IOException {
        return load(null, System.getProperties());
    }

    /**
     * Loads configuration from CLI parameters (such as those returned by
     * {@link org.fugerit.java.core.cli.ArgUtils#getArgs(String[])}), merging with classpath defaults,
     * an optional external config file ({@code --config} or {@code db.config}), and JVM system properties.
     */
    public static MigrationConfig load(Properties params) throws IOException {
        return load(params, System.getProperties());
    }

    public static MigrationConfig load(Properties params, Properties systemProperties) throws IOException {
        Properties overrides = mergeProperties(params, systemProperties);
        String configPath = firstNonEmpty(
                getTrimmedProperty(params, ARG_CONFIG),
                getTrimmedProperty(params, PROP_CONFIG_FILE),
                getTrimmedProperty(systemProperties, PROP_CONFIG_FILE));
        if (configPath != null) {
            return loadFromFile(Paths.get(configPath), overrides);
        }
        return loadFromClasspath(DEFAULT_PROPERTIES_RESOURCE, overrides);
    }

    public static MigrationConfig loadFromFile(Path configPath, Properties overrides) throws IOException {
        Objects.requireNonNull(configPath, "configPath must not be null");
        Properties base = loadClasspathProperties(DEFAULT_PROPERTIES_RESOURCE);
        try (InputStream in = Files.newInputStream(configPath)) {
            base.load(in);
        }
        return fromProperties(base, overrides);
    }

    public static MigrationConfig loadFromClasspath(String resourcePath, Properties overrides) throws IOException {
        Properties base = loadClasspathProperties(resourcePath);
        return fromProperties(base, overrides);
    }

    public static MigrationConfig fromProperties(Properties base, Properties overrides) {
        String mode = resolveString(base, overrides, ConnectionFactoryImpl.PROP_CF_MODE, DEFAULT_CF_MODE);
        String url = resolveWithAlias(base, overrides, ConnectionFactoryImpl.PROP_CF_MODE_DC_URL, PROP_DB_URL,
                DEFAULT_H2_URL);
        String user = resolveWithAlias(base, overrides, ConnectionFactoryImpl.PROP_CF_MODE_DC_USR, PROP_DB_USERNAME,
                DEFAULT_USERNAME);
        String pass = resolveWithAlias(base, overrides, ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD, PROP_DB_PASSWORD,
                "");
        String driver = resolveWithAlias(base, overrides, ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV, PROP_DB_DRIVER,
                DEFAULT_DRIVER);
        String dsName = resolveString(base, overrides, ConnectionFactoryImpl.PROP_CF_MODE_DS_NAME, null);
        String extPooled = resolveString(base, overrides, ConnectionFactoryImpl.PROP_CF_EXT_POOLED, null);
        String query = resolveString(base, overrides, PROP_SOURCE_QUERY, DEFAULT_SOURCE_QUERY);
        String target = resolveString(base, overrides, PROP_TARGET_TABLE, DEFAULT_TARGET_TABLE);
        int batch = resolveInt(base, overrides, PROP_BATCH_SIZE, DEFAULT_BATCH_SIZE);
        int fetch = resolveInt(base, overrides, PROP_FETCH_SIZE, DEFAULT_FETCH_SIZE);
        return builder()
                .cfMode(mode)
                .jdbcUrl(url)
                .username(user)
                .password(pass)
                .driverClassName(driver)
                .dataSourceName(dsName)
                .pooled(extPooled)
                .sourceQuery(query)
                .targetTable(target)
                .batchSize(batch)
                .fetchSize(fetch)
                .build();
    }

    /**
     * Converts this configuration into the {@link Properties} format expected by
     * {@link ConnectionFactoryImpl#newInstance(Properties)}.
     */
    public Properties toConnectionFactoryProperties() {
        Properties props = new Properties();
        props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE, cfMode);
        if (ConnectionFactoryImpl.PROP_CF_MODE_DC.equalsIgnoreCase(cfMode)) {
            props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_DRV, driverClassName);
            props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_URL, jdbcUrl);
            props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_USR, username);
            props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DC_PWD, password);
            if (pooled != null) {
                props.setProperty(ConnectionFactoryImpl.PROP_CF_EXT_POOLED, pooled);
            }
        } else if (dataSourceName != null) {
            props.setProperty(ConnectionFactoryImpl.PROP_CF_MODE_DS_NAME, dataSourceName);
        }
        return props;
    }

    /**
     * Creates a closeable Fugerit {@link ConnectionFactoryCloseable} initialized from this configuration.
     */
    public ConnectionFactoryCloseable createConnectionFactory() throws DAOException {
        return ConnectionFactoryImpl.wrap(ConnectionFactoryImpl.newInstance(toConnectionFactoryProperties()));
    }

    public String getCfMode() {
        return cfMode;
    }

    public String getJdbcUrl() {
        return jdbcUrl;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public String getDriverClassName() {
        return driverClassName;
    }

    public String getDataSourceName() {
        return dataSourceName;
    }

    public String getPooled() {
        return pooled;
    }

    public String getSourceQuery() {
        return sourceQuery;
    }

    public String getTargetTable() {
        return targetTable;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public int getFetchSize() {
        return fetchSize;
    }

    private static Properties mergeProperties(Properties baseOverrides, Properties topOverrides) {
        Properties merged = new Properties();
        copyStringProperties(baseOverrides, merged);
        copyStringProperties(topOverrides, merged);
        return merged;
    }

    private static void copyStringProperties(Properties source, Properties target) {
        if (source == null) {
            return;
        }
        for (String name : source.stringPropertyNames()) {
            String value = source.getProperty(name);
            if (value != null) {
                target.setProperty(name, value);
            }
        }
    }

    private static String getTrimmedProperty(Properties props, String key) {
        if (props == null) {
            return null;
        }
        return normalizeOptional(props.getProperty(key));
    }

    private static String firstNonEmpty(String... values) {
        for (String value : values) {
            if (value != null && !value.isEmpty()) {
                return value;
            }
        }
        return null;
    }

    private static Properties loadClasspathProperties(String resourcePath) throws IOException {
        Properties props = new Properties();
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        if (classLoader == null) {
            classLoader = MigrationConfig.class.getClassLoader();
        }
        try (InputStream in = classLoader.getResourceAsStream(resourcePath)) {
            if (in != null) {
                props.load(in);
            }
        }
        return props;
    }

    private static String resolveWithAlias(Properties base, Properties overrides, String primaryKey, String aliasKey,
            String defaultValue) {
        String fromOverrides = firstNonNull(overrides, primaryKey, aliasKey);
        if (fromOverrides != null) {
            return fromOverrides;
        }
        String fromBase = firstNonNull(base, primaryKey, aliasKey);
        return fromBase != null ? fromBase : defaultValue;
    }

    private static String firstNonNull(Properties props, String firstKey, String secondKey) {
        if (props == null) {
            return null;
        }
        String first = props.getProperty(firstKey);
        return first != null ? first : props.getProperty(secondKey);
    }

    private static String resolveString(Properties base, Properties overrides, String key, String defaultValue) {
        if (overrides != null && overrides.getProperty(key) != null) {
            return overrides.getProperty(key);
        }
        if (base != null && base.getProperty(key) != null) {
            return base.getProperty(key);
        }
        return defaultValue;
    }

    private static int resolveInt(Properties base, Properties overrides, String key, int defaultValue) {
        String raw = resolveString(base, overrides, key, null);
        if (raw == null || raw.trim().isEmpty()) {
            return defaultValue;
        }
        return Integer.parseInt(raw.trim());
    }

    private static String normalizeOptional(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        return value.trim();
    }

    private static String requireNonEmpty(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be null or empty");
        }
        return value.trim();
    }

    private static String validateSourceQuery(String query) {
        String normalized = requireNonEmpty(query, "sourceQuery");
        String upper = normalized.toUpperCase(Locale.ROOT);
        if (!upper.startsWith("SELECT ") && !upper.startsWith("SELECT\t") && !upper.startsWith("SELECT\n")
                && !upper.startsWith("WITH ")) {
            throw new IllegalArgumentException("sourceQuery must be a SELECT statement");
        }
        return normalized;
    }

    private static int requirePositive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be greater than zero: " + value);
        }
        return value;
    }

    public static final class Builder {

        private String cfMode = DEFAULT_CF_MODE;
        private String jdbcUrl = DEFAULT_H2_URL;
        private String username = DEFAULT_USERNAME;
        private String password = "";
        private String driverClassName = DEFAULT_DRIVER;
        private String dataSourceName;
        private String pooled;
        private String sourceQuery = DEFAULT_SOURCE_QUERY;
        private String targetTable = DEFAULT_TARGET_TABLE;
        private int batchSize = DEFAULT_BATCH_SIZE;
        private int fetchSize = DEFAULT_FETCH_SIZE;

        private Builder() {
        }

        public Builder cfMode(String cfMode) {
            this.cfMode = cfMode;
            return this;
        }

        public Builder jdbcUrl(String jdbcUrl) {
            this.jdbcUrl = jdbcUrl;
            return this;
        }

        public Builder username(String username) {
            this.username = username;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        public Builder driverClassName(String driverClassName) {
            this.driverClassName = driverClassName;
            return this;
        }

        public Builder dataSourceName(String dataSourceName) {
            this.dataSourceName = dataSourceName;
            return this;
        }

        public Builder pooled(String pooled) {
            this.pooled = pooled;
            return this;
        }

        public Builder sourceQuery(String sourceQuery) {
            this.sourceQuery = sourceQuery;
            return this;
        }

        public Builder targetTable(String targetTable) {
            this.targetTable = targetTable;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder fetchSize(int fetchSize) {
            this.fetchSize = fetchSize;
            return this;
        }

        public MigrationConfig build() {
            return new MigrationConfig(this);
        }

    }

}
