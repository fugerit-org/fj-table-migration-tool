package org.fugerit.java.table.migration.tool;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Properties;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.pipeline.RecordPipeline;

/**
 * Stateless programmatic facade for embedding {@code fj-table-migration-tool} inside external Java
 * applications.
 *
 * <p>
 * This helper decouples migration execution from standalone CLI concerns:
 * </p>
 * <ul>
 * <li>Never calls {@link System#exit(int)} or mutates JVM-wide state.</li>
 * <li>When external {@link ConnectionFactory} instances are supplied, uses them directly without
 * parsing internal datasource properties and never closes or invalidates caller-owned factories or
 * connection pools.</li>
 * <li>Propagates execution outcomes via {@link MigrationResult} and standard exceptions
 * ({@link SQLException}, {@link DAOException}, {@link IOException}).</li>
 * </ul>
 */
public final class TableMigrationHelper {

    private TableMigrationHelper() {
    }

    /**
     * Executes a migration using internal datasource settings declared in {@code config}.
     * Managed {@link ConnectionFactory} instances are created and closed automatically.
     */
    public static MigrationResult migrate(MigrationConfig config) throws SQLException, DAOException {
        Objects.requireNonNull(config, "config must not be null");
        return new TableMigrationService(config).migrate();
    }

    /**
     * Executes a migration using a single shared external {@link ConnectionFactory} for both
     * reading and writing. The supplied factory is never closed by this method.
     */
    public static MigrationResult migrate(MigrationConfig config, ConnectionFactory connectionFactory)
            throws SQLException, DAOException {
        return migrate(config, connectionFactory, null, null);
    }

    /**
     * Executes a migration using external source and optional destination {@link ConnectionFactory}
     * instances. If {@code destinationConnectionFactory} is {@code null}, {@code sourceConnectionFactory}
     * is shared for both reading and writing. Caller-owned factories are never closed by this method.
     */
    public static MigrationResult migrate(MigrationConfig config, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory) throws SQLException, DAOException {
        return migrate(config, sourceConnectionFactory, destinationConnectionFactory, null);
    }

    /**
     * Executes a migration using external {@link ConnectionFactory} instances and an optional
     * custom {@link RecordPipeline}. Caller-owned factories are never closed by this method.
     */
    public static MigrationResult migrate(MigrationConfig config, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory, RecordPipeline pipeline)
            throws SQLException, DAOException {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(sourceConnectionFactory, "sourceConnectionFactory must not be null");
        TableMigrationService service = new TableMigrationService(
                config, sourceConnectionFactory, destinationConnectionFactory, pipeline);
        return service.migrate();
    }

    /**
     * Executes a migration configured by {@code properties} against a shared external
     * {@link ConnectionFactory}. Internal datasource properties are ignored and the factory is never
     * closed by this method.
     */
    public static MigrationResult migrate(Properties properties, ConnectionFactory connectionFactory)
            throws SQLException, DAOException {
        return migrate(properties, connectionFactory, null, null);
    }

    /**
     * Executes a migration configured by {@code properties} using external source and optional
     * destination {@link ConnectionFactory} instances. Internal datasource properties are ignored
     * and caller-owned factories are never closed by this method.
     */
    public static MigrationResult migrate(Properties properties, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory) throws SQLException, DAOException {
        return migrate(properties, sourceConnectionFactory, destinationConnectionFactory, null);
    }

    /**
     * Executes a migration configured by {@code properties} using external {@link ConnectionFactory}
     * instances and an optional custom {@link RecordPipeline}.
     */
    public static MigrationResult migrate(Properties properties, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory, RecordPipeline pipeline)
            throws SQLException, DAOException {
        MigrationConfig config = MigrationConfig.forExternalConnectionFactory(properties);
        return migrate(config, sourceConnectionFactory, destinationConnectionFactory, pipeline);
    }

    /**
     * Loads migration properties from a caller-owned {@link InputStream} (without closing it) and
     * executes the migration against a shared external {@link ConnectionFactory}.
     */
    public static MigrationResult migrate(InputStream configStream, ConnectionFactory connectionFactory)
            throws IOException, SQLException, DAOException {
        return migrate(configStream, connectionFactory, null);
    }

    /**
     * Loads migration properties from a caller-owned {@link InputStream} (without closing it) and
     * executes the migration using external source and optional destination {@link ConnectionFactory}
     * instances.
     */
    public static MigrationResult migrate(InputStream configStream, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory) throws IOException, SQLException, DAOException {
        MigrationConfig config = MigrationConfig.forExternalConnectionFactory(configStream);
        return migrate(config, sourceConnectionFactory, destinationConnectionFactory);
    }

    /**
     * Loads migration properties from a {@link File} and executes the migration against a shared
     * external {@link ConnectionFactory}.
     */
    public static MigrationResult migrate(File configFile, ConnectionFactory connectionFactory)
            throws IOException, SQLException, DAOException {
        return migrate(configFile, connectionFactory, null);
    }

    /**
     * Loads migration properties from a {@link File} and executes the migration using external
     * source and optional destination {@link ConnectionFactory} instances.
     */
    public static MigrationResult migrate(File configFile, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory) throws IOException, SQLException, DAOException {
        MigrationConfig config = MigrationConfig.forExternalConnectionFactory(configFile);
        return migrate(config, sourceConnectionFactory, destinationConnectionFactory);
    }

    /**
     * Loads migration properties from a {@link Path} and executes the migration against a shared
     * external {@link ConnectionFactory}.
     */
    public static MigrationResult migrate(Path configPath, ConnectionFactory connectionFactory)
            throws IOException, SQLException, DAOException {
        return migrate(configPath, connectionFactory, null);
    }

    /**
     * Loads migration properties from a {@link Path} and executes the migration using external
     * source and optional destination {@link ConnectionFactory} instances.
     */
    public static MigrationResult migrate(Path configPath, ConnectionFactory sourceConnectionFactory,
            ConnectionFactory destinationConnectionFactory) throws IOException, SQLException, DAOException {
        MigrationConfig config = MigrationConfig.forExternalConnectionFactory(configPath);
        return migrate(config, sourceConnectionFactory, destinationConnectionFactory);
    }

}
