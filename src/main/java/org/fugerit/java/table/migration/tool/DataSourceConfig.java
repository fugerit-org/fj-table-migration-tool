package org.fugerit.java.table.migration.tool;

import java.util.Objects;
import java.util.Properties;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;
import org.fugerit.java.core.db.dao.DAOException;

/**
 * Immutable JDBC / JNDI connection settings used to instantiate a Fugerit
 * {@link ConnectionFactoryCloseable}.
 */
public final class DataSourceConfig {

    private final String cfMode;
    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String driverClassName;
    private final String dataSourceName;
    private final String pooled;

    private DataSourceConfig(Builder builder) {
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
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Converts this datasource configuration into the {@link Properties} format expected by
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

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DataSourceConfig)) {
            return false;
        }
        DataSourceConfig that = (DataSourceConfig) o;
        return Objects.equals(cfMode, that.cfMode)
                && Objects.equals(jdbcUrl, that.jdbcUrl)
                && Objects.equals(username, that.username)
                && Objects.equals(password, that.password)
                && Objects.equals(driverClassName, that.driverClassName)
                && Objects.equals(dataSourceName, that.dataSourceName)
                && Objects.equals(pooled, that.pooled);
    }

    @Override
    public int hashCode() {
        return Objects.hash(cfMode, jdbcUrl, username, password, driverClassName, dataSourceName, pooled);
    }

    static String normalizeOptional(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        return value.trim();
    }

    static String requireNonEmpty(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be null or empty");
        }
        return value.trim();
    }

    public static final class Builder {

        private String cfMode = MigrationConfig.DEFAULT_CF_MODE;
        private String jdbcUrl = MigrationConfig.DEFAULT_H2_URL;
        private String username = MigrationConfig.DEFAULT_USERNAME;
        private String password = "";
        private String driverClassName = MigrationConfig.DEFAULT_DRIVER;
        private String dataSourceName;
        private String pooled;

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

        public DataSourceConfig build() {
            return new DataSourceConfig(this);
        }

    }

}
