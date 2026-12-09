package org.fugerit.java.table.migration.tool;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collection;
import java.util.Collections;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkMode;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkUnit;

/**
 * Immutable configuration holding optional Fugerit {@link ConnectionFactory} parameters for source
 * and destination data sources, custom source query, target table name, deletion key, optional
 * shrink filter settings, and batching settings.
 *
 * <p>
 * When embedding the migration engine in an external Java application with pre-existing
 * {@link ConnectionFactory} instances, use {@link #forExternalConnectionFactory(Properties)} (or its
 * {@link InputStream}/{@link Path}/{@link File} overloads) or
 * {@link Builder#externalConnectionFactories()} to parse only migration/pipeline settings without
 * parsing or validating internal datasource properties.
 * </p>
 */
public final class MigrationConfig {

    public static final String DEFAULT_PROPERTIES_RESOURCE = "application.properties";

    public static final String ARG_CONFIG = "config";
    public static final String PROP_CONFIG_FILE = "db.config";
    public static final String PROP_DB_URL = "db.url";
    public static final String PROP_DB_USERNAME = "db.username";
    public static final String PROP_DB_PASSWORD = "db.password";
    public static final String PROP_DB_DRIVER = "db.driver";
    public static final String PROP_DEST_CF_MODE = "db.dest.cf.mode";
    public static final String PROP_DEST_DB_URL = "db.dest.url";
    public static final String PROP_DEST_DB_USERNAME = "db.dest.username";
    public static final String PROP_DEST_DB_PASSWORD = "db.dest.password";
    public static final String PROP_DEST_DB_DRIVER = "db.dest.driver";
    public static final String PROP_DEST_DS_NAME = "db.dest.ds.name";
    public static final String PROP_DEST_POOLED = "db.dest.pooled";
    public static final String PROP_SOURCE_QUERY = "db.source.query";
    public static final String PROP_SOURCE_TABLE = "db.source.table";
    public static final String PROP_TARGET_TABLE = "db.target.table";
    public static final String PROP_DELETE_KEY = "db.delete.key";
    public static final String PROP_DELETE_ENABLED = "db.delete.enabled";
    public static final String PROP_SHRINK_ENABLED = "db.shrink.enabled";
    public static final String PROP_SHRINK_FIELDS = "db.shrink.fields";
    public static final String PROP_SHRINK_SIZE = "db.shrink.size";
    public static final String PROP_SHRINK_MODE = "db.shrink.mode";
    public static final String PROP_SHRINK_IGNORE_MESSAGE = "db.shrink.mode.ignore.message";
    public static final String PROP_SHRINK_UNIT = "db.shrink.unit";
    public static final String PROP_SHRINK_CHARSET = "db.shrink.charset";
    public static final String PROP_BATCH_SIZE = "db.batch.size";
    public static final String PROP_BATCH_ECHO = "db.batch.echo";
    public static final String PROP_FETCH_SIZE = "db.fetch.size";
    public static final String PROP_READ_QUERY_REPEAT = "db.read.query.repeat";
    public static final String PROP_READ_CHUNK_SIZE = "db.read.chunk.size";

    public static final String DEFAULT_CF_MODE = ConnectionFactoryImpl.PROP_CF_MODE_DC;
    public static final String DEFAULT_H2_URL = "jdbc:h2:mem:migration_db;MODE=Oracle;DB_CLOSE_DELAY=-1";
    public static final String DEFAULT_USERNAME = "sa";
    public static final String DEFAULT_DRIVER = "org.h2.Driver";
    public static final String DEFAULT_SOURCE_QUERY = MigrationQueries.SELECT_SOURCE_SQL;
    public static final String DEFAULT_SOURCE_TABLE = MigrationQueries.TABLE_SOURCE;
    public static final String DEFAULT_TARGET_TABLE = MigrationQueries.TABLE_HISTORY;
    public static final String DEFAULT_DELETE_KEY = MigrationQueries.DEFAULT_DELETE_KEY;
    public static final boolean DEFAULT_DELETE_ENABLED = true;
    public static final boolean DEFAULT_SHRINK_ENABLED = ShrinkConfig.DEFAULT_ENABLED;
    public static final int DEFAULT_SHRINK_SIZE = ShrinkConfig.DEFAULT_SIZE;
    public static final ShrinkMode DEFAULT_SHRINK_MODE = ShrinkConfig.DEFAULT_MODE;
    public static final ShrinkUnit DEFAULT_SHRINK_UNIT = ShrinkConfig.DEFAULT_UNIT;
    public static final Charset DEFAULT_SHRINK_CHARSET = ShrinkConfig.DEFAULT_CHARSET;
    public static final int DEFAULT_BATCH_SIZE = 500;
    public static final long DEFAULT_BATCH_ECHO = 0L;
    public static final int DEFAULT_FETCH_SIZE = 500;
    public static final boolean DEFAULT_READ_QUERY_REPEAT = false;
    public static final int DEFAULT_READ_CHUNK_SIZE = 10000;

    private static final String MSG_NO_SOURCE_DATASOURCE = "No internal datasource configured; supply an external ConnectionFactory";

    private final DataSourceConfig sourceDataSource;
    private final DataSourceConfig destinationDataSource;
    private final String sourceQuery;
    private final String sourceTable;
    private final String targetTable;
    private final String deleteKey;
    private final boolean deleteEnabled;
    private final ShrinkConfig shrinkConfig;
    private final int batchSize;
    private final long batchEcho;
    private final int fetchSize;
    private final boolean readQueryRepeat;
    private final int readChunkSize;

    private MigrationConfig(Builder builder) {
        this.sourceDataSource = builder.externalDataSources ? null : builder.buildSourceDataSource();
        this.destinationDataSource = builder.externalDataSources ? null : builder.destinationDataSource;
        this.sourceQuery = validateSourceQuery(builder.sourceQuery);
        this.sourceTable = resolveSourceTable(builder.sourceTable, builder.sourceTableExplicit, this.sourceQuery);
        this.targetTable = MigrationQueries.validateTableName(builder.targetTable);
        this.deleteKey = MigrationQueries.validateColumnName(resolveDeleteKey(builder.deleteKey));
        this.deleteEnabled = builder.deleteEnabled;
        this.shrinkConfig = builder.buildShrinkConfig();
        this.batchSize = requirePositive(builder.batchSize, "batchSize");
        this.batchEcho = requireNonNegative(builder.batchEcho, "batchEcho");
        this.fetchSize = requirePositive(builder.fetchSize, "fetchSize");
        this.readQueryRepeat = builder.readQueryRepeat;
        this.readChunkSize = requirePositive(builder.readChunkSize, "readChunkSize");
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

    public static MigrationConfig loadFromFile(File configFile, Properties overrides) throws IOException {
        Objects.requireNonNull(configFile, "configFile must not be null");
        return loadFromFile(configFile.toPath(), overrides);
    }

    public static MigrationConfig loadFromFile(Path configPath, Properties overrides) throws IOException {
        Objects.requireNonNull(configPath, "configPath must not be null");
        try (InputStream in = Files.newInputStream(configPath)) {
            return loadFromStream(in, overrides);
        }
    }

    /**
     * Loads configuration from an {@link InputStream} (without closing the caller-owned stream),
     * merging on top of classpath defaults and applying optional overrides.
     */
    public static MigrationConfig loadFromStream(InputStream configStream, Properties overrides) throws IOException {
        Objects.requireNonNull(configStream, "configStream must not be null");
        Properties base = loadClasspathProperties(DEFAULT_PROPERTIES_RESOURCE);
        base.load(configStream);
        return fromProperties(base, overrides);
    }

    public static MigrationConfig loadFromClasspath(String resourcePath, Properties overrides) throws IOException {
        Properties base = loadClasspathProperties(resourcePath);
        return fromProperties(base, overrides);
    }

    public static MigrationConfig fromProperties(Properties properties) {
        Objects.requireNonNull(properties, "properties must not be null");
        return fromProperties(properties, null);
    }

    public static MigrationConfig fromProperties(Properties base, Properties overrides) {
        DataSourceConfig source = resolveSourceDataSource(base, overrides);
        DataSourceConfig destination = resolveDestinationDataSource(base, overrides, source);
        Builder configBuilder = builder()
                .sourceDataSource(source)
                .destinationDataSource(destination);
        populateMigrationProperties(configBuilder, base, overrides);
        return configBuilder.build();
    }

    /**
     * Creates a {@link MigrationConfig} for embedded library usage with caller-supplied
     * {@link ConnectionFactory} instances. Only migration/pipeline properties are parsed;
     * internal datasource properties, classpath {@code application.properties}, and JVM
     * system properties are intentionally ignored.
     */
    public static MigrationConfig forExternalConnectionFactory(Properties properties) {
        Objects.requireNonNull(properties, "properties must not be null");
        Builder configBuilder = builder().externalConnectionFactories();
        populateMigrationProperties(configBuilder, properties, null);
        return configBuilder.build();
    }

    /**
     * Loads a {@link MigrationConfig} for embedded library usage from a caller-owned
     * {@link InputStream} without closing the stream or parsing internal datasource properties.
     */
    public static MigrationConfig forExternalConnectionFactory(InputStream configStream) throws IOException {
        Objects.requireNonNull(configStream, "configStream must not be null");
        Properties props = new Properties();
        props.load(configStream);
        return forExternalConnectionFactory(props);
    }

    /**
     * Loads a {@link MigrationConfig} for embedded library usage from a {@link Path}
     * without parsing internal datasource properties.
     */
    public static MigrationConfig forExternalConnectionFactory(Path configPath) throws IOException {
        Objects.requireNonNull(configPath, "configPath must not be null");
        try (InputStream in = Files.newInputStream(configPath)) {
            return forExternalConnectionFactory(in);
        }
    }

    /**
     * Loads a {@link MigrationConfig} for embedded library usage from a {@link File}
     * without parsing internal datasource properties.
     */
    public static MigrationConfig forExternalConnectionFactory(File configFile) throws IOException {
        Objects.requireNonNull(configFile, "configFile must not be null");
        return forExternalConnectionFactory(configFile.toPath());
    }

    /**
     * Converts the source datasource configuration into the {@link Properties} format expected by
     * {@link ConnectionFactoryImpl#newInstance(Properties)}.
     */
    public Properties toConnectionFactoryProperties() {
        return requireSourceDataSource().toConnectionFactoryProperties();
    }

    /**
     * Converts the destination datasource configuration (or source if not separately configured)
     * into the {@link Properties} format expected by {@link ConnectionFactoryImpl#newInstance(Properties)}.
     */
    public Properties toDestinationConnectionFactoryProperties() {
        return effectiveDestinationDataSource().toConnectionFactoryProperties();
    }

    /**
     * Creates a closeable Fugerit {@link ConnectionFactoryCloseable} for the source datasource.
     */
    public ConnectionFactoryCloseable createConnectionFactory() throws DAOException {
        return requireSourceDataSource().createConnectionFactory();
    }

    /**
     * Creates a closeable Fugerit {@link ConnectionFactoryCloseable} for the destination datasource,
     * falling back to the source datasource configuration if no distinct destination was configured.
     */
    public ConnectionFactoryCloseable createDestinationConnectionFactory() throws DAOException {
        return effectiveDestinationDataSource().createConnectionFactory();
    }

    public boolean hasSourceDataSource() {
        return sourceDataSource != null;
    }

    public boolean hasDestinationDataSource() {
        return destinationDataSource != null;
    }

    public DataSourceConfig getSourceDataSource() {
        return sourceDataSource;
    }

    public DataSourceConfig getDestinationDataSource() {
        return destinationDataSource;
    }

    public String getCfMode() {
        return sourceDataSource != null ? sourceDataSource.getCfMode() : null;
    }

    public String getJdbcUrl() {
        return sourceDataSource != null ? sourceDataSource.getJdbcUrl() : null;
    }

    public String getUsername() {
        return sourceDataSource != null ? sourceDataSource.getUsername() : null;
    }

    public String getPassword() {
        return sourceDataSource != null ? sourceDataSource.getPassword() : null;
    }

    public String getDriverClassName() {
        return sourceDataSource != null ? sourceDataSource.getDriverClassName() : null;
    }

    public String getDataSourceName() {
        return sourceDataSource != null ? sourceDataSource.getDataSourceName() : null;
    }

    public String getPooled() {
        return sourceDataSource != null ? sourceDataSource.getPooled() : null;
    }

    public String getSourceQuery() {
        return sourceQuery;
    }

    public String getSourceTable() {
        return sourceTable;
    }

    public String getTargetTable() {
        return targetTable;
    }

    public String getDeleteKey() {
        return deleteKey;
    }

    public boolean isDeleteEnabled() {
        return deleteEnabled;
    }

    public ShrinkConfig getShrinkConfig() {
        return shrinkConfig;
    }

    public boolean isShrinkEnabled() {
        return shrinkConfig.isEnabled();
    }

    public Set<String> getShrinkFields() {
        return shrinkConfig.getFields();
    }

    public int getShrinkSize() {
        return shrinkConfig.getMaxSize();
    }

    public ShrinkMode getShrinkMode() {
        return shrinkConfig.getMode();
    }

    public String getShrinkIgnoreMessage() {
        return shrinkConfig.getIgnoreMessage();
    }

    public ShrinkUnit getShrinkUnit() {
        return shrinkConfig.getUnit();
    }

    public Charset getShrinkCharset() {
        return shrinkConfig.getCharset();
    }

    public int getBatchSize() {
        return batchSize;
    }

    public long getBatchEcho() {
        return batchEcho;
    }

    public boolean isBatchEchoEnabled() {
        return batchEcho > 0L;
    }

    public int getFetchSize() {
        return fetchSize;
    }

    public boolean isReadQueryRepeat() {
        return readQueryRepeat;
    }

    public int getReadChunkSize() {
        return readChunkSize;
    }

    private DataSourceConfig requireSourceDataSource() {
        if (sourceDataSource == null) {
            throw new IllegalStateException(MSG_NO_SOURCE_DATASOURCE);
        }
        return sourceDataSource;
    }

    private DataSourceConfig effectiveDestinationDataSource() {
        return destinationDataSource != null ? destinationDataSource : requireSourceDataSource();
    }

    private static void populateMigrationProperties(Builder configBuilder, Properties base, Properties overrides) {
        String query = resolveString(base, overrides, PROP_SOURCE_QUERY, DEFAULT_SOURCE_QUERY);
        String sourceTbl = DataSourceConfig.normalizeOptional(resolveString(base, overrides, PROP_SOURCE_TABLE, null));
        String targetTbl = resolveString(base, overrides, PROP_TARGET_TABLE, DEFAULT_TARGET_TABLE);
        String delKey = resolveString(base, overrides, PROP_DELETE_KEY, DEFAULT_DELETE_KEY);
        boolean delEnabled = resolveBoolean(base, overrides, PROP_DELETE_ENABLED, DEFAULT_DELETE_ENABLED);
        ShrinkConfig shrink = resolveShrinkConfig(base, overrides);
        int batch = resolveInt(base, overrides, PROP_BATCH_SIZE, DEFAULT_BATCH_SIZE);
        long batchEchoVal = resolveLong(base, overrides, PROP_BATCH_ECHO, DEFAULT_BATCH_ECHO);
        int fetch = resolveInt(base, overrides, PROP_FETCH_SIZE, DEFAULT_FETCH_SIZE);
        boolean queryRepeat = resolveBoolean(base, overrides, PROP_READ_QUERY_REPEAT, DEFAULT_READ_QUERY_REPEAT);
        int chunkSize = resolveInt(base, overrides, PROP_READ_CHUNK_SIZE, DEFAULT_READ_CHUNK_SIZE);
        configBuilder
                .sourceQuery(query)
                .targetTable(targetTbl)
                .deleteKey(delKey)
                .deleteEnabled(delEnabled)
                .shrinkConfig(shrink)
                .batchSize(batch)
                .batchEcho(batchEchoVal)
                .fetchSize(fetch)
                .readQueryRepeat(queryRepeat)
                .readChunkSize(chunkSize);
        if (sourceTbl != null) {
            configBuilder.sourceTable(sourceTbl);
        }
    }

    private static DataSourceConfig resolveSourceDataSource(Properties base, Properties overrides) {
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
        return DataSourceConfig.builder()
                .cfMode(mode)
                .jdbcUrl(url)
                .username(user)
                .password(pass)
                .driverClassName(driver)
                .dataSourceName(dsName)
                .pooled(extPooled)
                .build();
    }

    private static DataSourceConfig resolveDestinationDataSource(Properties base, Properties overrides,
            DataSourceConfig source) {
        String destMode = DataSourceConfig.normalizeOptional(resolveString(base, overrides, PROP_DEST_CF_MODE, null));
        String destUrl = DataSourceConfig.normalizeOptional(resolveString(base, overrides, PROP_DEST_DB_URL, null));
        String destDsName = DataSourceConfig.normalizeOptional(resolveString(base, overrides, PROP_DEST_DS_NAME, null));
        if (destMode == null && destUrl == null && destDsName == null) {
            return null;
        }
        String mode = destMode != null ? destMode : DEFAULT_CF_MODE;
        String driver = resolveString(base, overrides, PROP_DEST_DB_DRIVER,
                source.getDriverClassName() != null ? source.getDriverClassName() : DEFAULT_DRIVER);
        String user = resolveString(base, overrides, PROP_DEST_DB_USERNAME, source.getUsername());
        String pass = resolveString(base, overrides, PROP_DEST_DB_PASSWORD, source.getPassword());
        String pooled = resolveString(base, overrides, PROP_DEST_POOLED, null);
        return DataSourceConfig.builder()
                .cfMode(mode)
                .jdbcUrl(destUrl)
                .username(user)
                .password(pass)
                .driverClassName(driver)
                .dataSourceName(destDsName)
                .pooled(pooled)
                .build();
    }

    private static ShrinkConfig resolveShrinkConfig(Properties base, Properties overrides) {
        boolean enabled = resolveBoolean(base, overrides, PROP_SHRINK_ENABLED, DEFAULT_SHRINK_ENABLED);
        String fields = resolveString(base, overrides, PROP_SHRINK_FIELDS, null);
        int size = resolveInt(base, overrides, PROP_SHRINK_SIZE, DEFAULT_SHRINK_SIZE);
        String mode = resolveString(base, overrides, PROP_SHRINK_MODE, null);
        String ignoreMessage = resolveString(base, overrides, PROP_SHRINK_IGNORE_MESSAGE, null);
        String unit = resolveString(base, overrides, PROP_SHRINK_UNIT, null);
        String charset = resolveString(base, overrides, PROP_SHRINK_CHARSET, null);
        return ShrinkConfig.builder()
                .enabled(enabled)
                .fields(fields)
                .maxSize(size)
                .mode(mode)
                .ignoreMessage(ignoreMessage)
                .unit(unit)
                .charset(charset)
                .build();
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
        return DataSourceConfig.normalizeOptional(props.getProperty(key));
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

    private static long resolveLong(Properties base, Properties overrides, String key, long defaultValue) {
        String raw = resolveString(base, overrides, key, null);
        if (raw == null || raw.trim().isEmpty()) {
            return defaultValue;
        }
        return Long.parseLong(raw.trim());
    }

    private static boolean resolveBoolean(Properties base, Properties overrides, String key, boolean defaultValue) {
        String raw = resolveString(base, overrides, key, null);
        if (raw == null || raw.trim().isEmpty()) {
            return defaultValue;
        }
        String trimmed = raw.trim();
        return "true".equalsIgnoreCase(trimmed) || "1".equals(trimmed);
    }

    private static String resolveDeleteKey(String deleteKey) {
        if (deleteKey == null || deleteKey.trim().isEmpty()) {
            return DEFAULT_DELETE_KEY;
        }
        return deleteKey.trim();
    }

    private static String resolveSourceTable(String explicitSourceTable, boolean explicitSet, String sourceQuery) {
        if (explicitSet) {
            return MigrationQueries.validateTableName(explicitSourceTable);
        }
        String inferred = MigrationQueries.extractSourceTable(sourceQuery);
        return inferred != null ? inferred : DEFAULT_SOURCE_TABLE;
    }

    private static String validateSourceQuery(String query) {
        String normalized = DataSourceConfig.requireNonEmpty(query, "sourceQuery");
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

    private static long requireNonNegative(long value, String name) {
        if (value < 0L) {
            throw new IllegalArgumentException(name + " must be greater than or equal to zero: " + value);
        }
        return value;
    }

    public static final class Builder {

        private boolean externalDataSources;
        private DataSourceConfig sourceDataSource;
        private DataSourceConfig destinationDataSource;
        private String cfMode = DEFAULT_CF_MODE;
        private String jdbcUrl = DEFAULT_H2_URL;
        private String username = DEFAULT_USERNAME;
        private String password = "";
        private String driverClassName = DEFAULT_DRIVER;
        private String dataSourceName;
        private String pooled;
        private String sourceQuery = DEFAULT_SOURCE_QUERY;
        private String sourceTable;
        private boolean sourceTableExplicit;
        private String targetTable = DEFAULT_TARGET_TABLE;
        private String deleteKey = DEFAULT_DELETE_KEY;
        private boolean deleteEnabled = DEFAULT_DELETE_ENABLED;
        private ShrinkConfig shrinkConfig;
        private boolean shrinkEnabled = DEFAULT_SHRINK_ENABLED;
        private Set<String> shrinkFields = Collections.emptySet();
        private int shrinkSize = DEFAULT_SHRINK_SIZE;
        private ShrinkMode shrinkMode = DEFAULT_SHRINK_MODE;
        private String shrinkIgnoreMessage;
        private ShrinkUnit shrinkUnit = DEFAULT_SHRINK_UNIT;
        private Charset shrinkCharset = DEFAULT_SHRINK_CHARSET;
        private int batchSize = DEFAULT_BATCH_SIZE;
        private long batchEcho = DEFAULT_BATCH_ECHO;
        private int fetchSize = DEFAULT_FETCH_SIZE;
        private boolean readQueryRepeat = DEFAULT_READ_QUERY_REPEAT;
        private int readChunkSize = DEFAULT_READ_CHUNK_SIZE;

        private Builder() {
        }

        /**
         * Configures this builder for embedded library usage with externally supplied
         * {@link ConnectionFactory} instances, skipping internal datasource configuration.
         */
        public Builder externalConnectionFactories() {
            this.externalDataSources = true;
            this.sourceDataSource = null;
            this.destinationDataSource = null;
            return this;
        }

        public Builder sourceDataSource(DataSourceConfig sourceDataSource) {
            this.externalDataSources = false;
            this.sourceDataSource = Objects.requireNonNull(sourceDataSource, "sourceDataSource must not be null");
            return this;
        }

        public Builder destinationDataSource(DataSourceConfig destinationDataSource) {
            this.externalDataSources = false;
            this.destinationDataSource = destinationDataSource;
            return this;
        }

        public Builder cfMode(String cfMode) {
            this.externalDataSources = false;
            this.sourceDataSource = null;
            this.cfMode = cfMode;
            return this;
        }

        public Builder jdbcUrl(String jdbcUrl) {
            this.externalDataSources = false;
            this.sourceDataSource = null;
            this.jdbcUrl = jdbcUrl;
            return this;
        }

        public Builder username(String username) {
            this.externalDataSources = false;
            this.sourceDataSource = null;
            this.username = username;
            return this;
        }

        public Builder password(String password) {
            this.externalDataSources = false;
            this.sourceDataSource = null;
            this.password = password;
            return this;
        }

        public Builder driverClassName(String driverClassName) {
            this.externalDataSources = false;
            this.sourceDataSource = null;
            this.driverClassName = driverClassName;
            return this;
        }

        public Builder dataSourceName(String dataSourceName) {
            this.externalDataSources = false;
            this.sourceDataSource = null;
            this.dataSourceName = dataSourceName;
            return this;
        }

        public Builder pooled(String pooled) {
            this.externalDataSources = false;
            this.sourceDataSource = null;
            this.pooled = pooled;
            return this;
        }

        public Builder sourceQuery(String sourceQuery) {
            this.sourceQuery = sourceQuery;
            return this;
        }

        public Builder sourceTable(String sourceTable) {
            this.sourceTable = sourceTable;
            this.sourceTableExplicit = true;
            return this;
        }

        public Builder targetTable(String targetTable) {
            this.targetTable = targetTable;
            return this;
        }

        public Builder deleteKey(String deleteKey) {
            this.deleteKey = deleteKey;
            return this;
        }

        public Builder deleteEnabled(boolean deleteEnabled) {
            this.deleteEnabled = deleteEnabled;
            return this;
        }

        public Builder shrinkConfig(ShrinkConfig shrinkConfig) {
            this.shrinkConfig = Objects.requireNonNull(shrinkConfig, "shrinkConfig must not be null");
            return this;
        }

        public Builder shrinkEnabled(boolean shrinkEnabled) {
            this.shrinkConfig = null;
            this.shrinkEnabled = shrinkEnabled;
            return this;
        }

        public Builder shrinkFields(String commaSeparatedFields) {
            this.shrinkConfig = null;
            this.shrinkFields = ShrinkConfig.parseFields(commaSeparatedFields);
            return this;
        }

        public Builder shrinkFields(Collection<String> fields) {
            this.shrinkConfig = null;
            this.shrinkFields = ShrinkConfig.builder().fields(fields).build().getFields();
            return this;
        }

        public Builder shrinkSize(int shrinkSize) {
            this.shrinkConfig = null;
            this.shrinkSize = shrinkSize;
            return this;
        }

        public Builder shrinkMode(ShrinkMode shrinkMode) {
            this.shrinkConfig = null;
            this.shrinkMode = shrinkMode;
            return this;
        }

        public Builder shrinkMode(String rawMode) {
            this.shrinkConfig = null;
            this.shrinkMode = ShrinkMode.fromString(rawMode);
            return this;
        }

        public Builder shrinkIgnoreMessage(String shrinkIgnoreMessage) {
            this.shrinkConfig = null;
            this.shrinkIgnoreMessage = shrinkIgnoreMessage;
            return this;
        }

        public Builder shrinkUnit(ShrinkUnit shrinkUnit) {
            this.shrinkConfig = null;
            this.shrinkUnit = shrinkUnit;
            return this;
        }

        public Builder shrinkUnit(String rawUnit) {
            this.shrinkConfig = null;
            this.shrinkUnit = ShrinkUnit.fromString(rawUnit);
            return this;
        }

        public Builder shrinkCharset(Charset shrinkCharset) {
            this.shrinkConfig = null;
            this.shrinkCharset = shrinkCharset;
            return this;
        }

        public Builder shrinkCharset(String rawCharset) {
            this.shrinkConfig = null;
            this.shrinkCharset = ShrinkConfig.parseCharset(rawCharset);
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder batchEcho(long batchEcho) {
            this.batchEcho = batchEcho;
            return this;
        }

        public Builder fetchSize(int fetchSize) {
            this.fetchSize = fetchSize;
            return this;
        }

        public Builder readQueryRepeat(boolean readQueryRepeat) {
            this.readQueryRepeat = readQueryRepeat;
            return this;
        }

        public Builder readChunkSize(int readChunkSize) {
            this.readChunkSize = readChunkSize;
            return this;
        }

        public MigrationConfig build() {
            return new MigrationConfig(this);
        }

        private DataSourceConfig buildSourceDataSource() {
            if (sourceDataSource != null) {
                return sourceDataSource;
            }
            return DataSourceConfig.builder()
                    .cfMode(cfMode)
                    .jdbcUrl(jdbcUrl)
                    .username(username)
                    .password(password)
                    .driverClassName(driverClassName)
                    .dataSourceName(dataSourceName)
                    .pooled(pooled)
                    .build();
        }

        private ShrinkConfig buildShrinkConfig() {
            if (shrinkConfig != null) {
                return shrinkConfig;
            }
            return ShrinkConfig.builder()
                    .enabled(shrinkEnabled)
                    .fields(shrinkFields)
                    .maxSize(shrinkSize)
                    .mode(shrinkMode)
                    .ignoreMessage(shrinkIgnoreMessage)
                    .unit(shrinkUnit)
                    .charset(shrinkCharset)
                    .build();
        }

    }

}
