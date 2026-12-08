# Embedded Library Usage Guide

`fj-table-migration-tool` can be embedded directly inside any Java 8+ application (Spring Boot, Quarkus, Jakarta EE, batch schedulers, etc.) using [`TableMigrationHelper`](../src/main/java/org/fugerit/java/table/migration/tool/TableMigrationHelper.java) or [`TableMigrationService`](../src/main/java/org/fugerit/java/table/migration/tool/TableMigrationService.java).

## Key Guarantees in Library Mode

- **Direct `ConnectionFactory` reuse**: When external `ConnectionFactory` instances are passed to `TableMigrationHelper`, internal datasource properties (`db.*`, `db-cf-*`, `db.dest.*`) are ignored and no internal pools or factories are created.
- **Strict resource ownership**: Caller-provided `ConnectionFactory` instances (including `ConnectionFactoryCloseable` and connection pools) and `InputStream`s are **never closed or released** by the migration engine. Individual JDBC `Connection`s borrowed for the run are closed cleanly (returned to the pool).
- **No CLI side effects**: Library entry points never invoke `System.exit(...)`, never mutate JVM system properties, and never load classpath `application.properties` implicitly when using `forExternalConnectionFactory(...)` or `TableMigrationHelper.migrate(Properties/InputStream/File/Path, ...)`.
- **Structured outcomes & standard exceptions**: Returns a [`MigrationResult`](../src/main/java/org/fugerit/java/table/migration/tool/MigrationResult.java) (`migratedRecords`, `committedBatches`, `elapsedMillis`) and propagates `SQLException`, `DAOException`, `IOException`, or `IllegalArgumentException` directly to the caller.

---

## Maven Dependency

```xml
<dependency>
    <groupId>org.fugerit.java</groupId>
    <artifactId>fj-table-migration-tool</artifactId>
    <version>1.0.0</version>
</dependency>
```

---

## Adapting an Existing `javax.sql.DataSource`

If your host application already manages a `javax.sql.DataSource` (e.g., HikariCP, Agroal, Tomcat/WildFly JNDI), wrap it once with Fugerit's `ConnectionFactoryImpl.newInstance(DataSource)`:

```java
import javax.sql.DataSource;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.connect.ConnectionFactoryImpl;

ConnectionFactory connectionFactory = ConnectionFactoryImpl.newInstance(dataSource);
```

---

## 1. Quick Start — Shared `ConnectionFactory` with `Properties`

When source and target tables live in the same database, pass a single `ConnectionFactory`. Insert and post-processing delete share a single transactional write connection for atomic batch commits:

```java
import java.sql.SQLException;
import java.util.Properties;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.MigrationConfig;
import org.fugerit.java.table.migration.tool.MigrationResult;
import org.fugerit.java.table.migration.tool.TableMigrationHelper;

public MigrationResult archiveOrders(ConnectionFactory appConnectionFactory)
        throws SQLException, DAOException {
    Properties props = new Properties();
    props.setProperty(MigrationConfig.PROP_SOURCE_QUERY,
            "SELECT ID, ORDER_CODE, PAYLOAD, CREATED_AT FROM APP_DATA.ORDERS WHERE CREATED_AT < SYSDATE - 180");
    props.setProperty(MigrationConfig.PROP_TARGET_TABLE, "APP_DATA.ORDERS_ARCHIVE");
    props.setProperty(MigrationConfig.PROP_DELETE_KEY, "ID");
    props.setProperty(MigrationConfig.PROP_DELETE_ENABLED, "true");
    props.setProperty(MigrationConfig.PROP_BATCH_SIZE, "500");
    props.setProperty(MigrationConfig.PROP_BATCH_ECHO, "100000"); // optional; 0 (default) disables progress logging
    props.setProperty(MigrationConfig.PROP_FETCH_SIZE, "500");

    // Optional shrink filter for CLOB -> VARCHAR2 columns (defaults to UTF-8 bytes)
    props.setProperty(MigrationConfig.PROP_SHRINK_ENABLED, "true");
    props.setProperty(MigrationConfig.PROP_SHRINK_FIELDS, "PAYLOAD");
    props.setProperty(MigrationConfig.PROP_SHRINK_SIZE, "2048");
    props.setProperty(MigrationConfig.PROP_SHRINK_UNIT, "bytes"); // default: bytes; use "chars" for String.length()
    props.setProperty(MigrationConfig.PROP_SHRINK_CHARSET, "UTF-8"); // default: UTF-8
    props.setProperty(MigrationConfig.PROP_SHRINK_MODE, "ignore");
    props.setProperty(MigrationConfig.PROP_SHRINK_IGNORE_MESSAGE, "#ignored because size too big");

    return TableMigrationHelper.migrate(props, appConnectionFactory);
}
```

---

## 2. Dual `ConnectionFactory` Instances (Source & Destination Databases)

Pass distinct source and destination `ConnectionFactory` instances to migrate data across two different databases. Neither factory is closed by the engine:

```java
import java.sql.SQLException;
import java.util.Properties;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.MigrationConfig;
import org.fugerit.java.table.migration.tool.MigrationResult;
import org.fugerit.java.table.migration.tool.TableMigrationHelper;

public MigrationResult migrateToArchiveDb(ConnectionFactory sourceFactory, ConnectionFactory archiveFactory)
        throws SQLException, DAOException {
    Properties props = new Properties();
    props.setProperty(MigrationConfig.PROP_SOURCE_QUERY,
            "SELECT ID, EXTERNAL_OP_ID, NOTES FROM APP_DATA.OPERATION_LOG");
    props.setProperty(MigrationConfig.PROP_TARGET_TABLE, "ARCHIVE_DATA.OPERATION_LOG_HISTORY");
    props.setProperty(MigrationConfig.PROP_DELETE_ENABLED, "false"); // copy-only mode

    return TableMigrationHelper.migrate(props, sourceFactory, archiveFactory);
}
```

---

## 3. Loading Configuration from `InputStream`, `File`, or `Path`

`TableMigrationHelper` also accepts external configuration files or classpath streams directly:

```java
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.MigrationResult;
import org.fugerit.java.table.migration.tool.TableMigrationHelper;

// From a Path (or java.io.File)
Path configPath = Paths.get("/etc/myapp/migration.properties");
MigrationResult fromPath = TableMigrationHelper.migrate(configPath, sourceFactory, destinationFactory);

File configFile = configPath.toFile();
MigrationResult fromFile = TableMigrationHelper.migrate(configFile, sourceFactory);

// From an InputStream (caller retains stream ownership and closes it)
try (InputStream in = getClass().getResourceAsStream("/migration/archive.properties")) {
    MigrationResult fromStream = TableMigrationHelper.migrate(in, sourceFactory, destinationFactory);
}
```

---

## 4. Programmatic `MigrationConfig` & Custom `RecordPipeline`

Use `MigrationConfig.builder().externalConnectionFactories()` when building configuration purely in Java, and optionally supply a custom [`RecordPipeline`](../src/main/java/org/fugerit/java/table/migration/tool/pipeline/RecordPipeline.java) with filters and transformers:

```java
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import org.fugerit.java.core.db.connect.ConnectionFactory;
import org.fugerit.java.core.db.dao.DAOException;
import org.fugerit.java.table.migration.tool.MigrationConfig;
import org.fugerit.java.table.migration.tool.MigrationResult;
import org.fugerit.java.table.migration.tool.TableMigrationHelper;
import org.fugerit.java.table.migration.tool.pipeline.DeleteSourceRecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.JdbcBatchRecordWriter;
import org.fugerit.java.table.migration.tool.pipeline.RecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.RecordPipeline;
import org.fugerit.java.table.migration.tool.pipeline.RecordStatus;
import org.fugerit.java.table.migration.tool.pipeline.RecordTransformer;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkFieldRecordFilter;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkMode;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkUnit;

public MigrationResult runCustomPipeline(ConnectionFactory sourceFactory, ConnectionFactory destFactory)
        throws SQLException, DAOException {
    MigrationConfig config = MigrationConfig.builder()
            .externalConnectionFactories()
            .sourceQuery("SELECT ID, STATUS, REQUEST_BODY, NOTES FROM APP_DATA.EVENTS")
            .targetTable("APP_DATA.EVENTS_ARCHIVE")
            .deleteKey("ID")
            .batchSize(1000)
            .batchEcho(100000L) // optional; 0 (default) disables progress logging
            .fetchSize(1000)
            .shrinkEnabled(true)
            .shrinkFields("REQUEST_BODY")
            .shrinkSize(2048)
            .shrinkUnit(ShrinkUnit.BYTES)
            .shrinkCharset(StandardCharsets.UTF_8)
            .shrinkMode(ShrinkMode.CUT)
            .build();

    RecordFilter skipPendingFilter = (rec, ctx, chain) -> {
        if ("PENDING".equals(rec.get("STATUS"))) {
            return RecordStatus.SKIPPED;
        }
        return chain.proceed(rec, ctx);
    };

    RecordTransformer tagTransformer = (rec, ctx) -> rec.withColumn("NOTES", "[archived] " + rec.get("NOTES"));

    RecordPipeline pipeline = RecordPipeline.builder()
            .addFilter(skipPendingFilter)
            .addFilter(new DeleteSourceRecordFilter(config.getSourceTable(), config.getDeleteKey()))
            .addFilter(new ShrinkFieldRecordFilter(config.getShrinkConfig()))
            .addTransformer(tagTransformer)
            .writer(new JdbcBatchRecordWriter(config.getTargetTable()))
            .build();

    return TableMigrationHelper.migrate(config, sourceFactory, destFactory, pipeline);
}
```

---

## 5. Exception Handling

All failures propagate cleanly to the calling application:

- `IllegalArgumentException` / `NullPointerException`: invalid configuration values (e.g., non-`SELECT` source query, invalid table/column name, non-positive batch/shrink size, unsupported shrink mode/unit/charset, or `null` required arguments).
- `IOException`: unreadable configuration `File`, `Path`, or `InputStream`.
- `DAOException`: failure obtaining a JDBC connection from a `ConnectionFactory`.
- `SQLException`: SQL execution or batch failure (any in-flight batch transaction is rolled back before rethrowing).
