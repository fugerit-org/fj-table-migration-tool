# fj-table-migration-tool

[![Keep a Changelog v1.1.0 badge](https://img.shields.io/badge/changelog-Keep%20a%20Changelog%20v1.1.0-%23E05735)](https://github.com/fugerit-org/fj-table-migration-tool/blob/master/CHANGELOG.md)
[![Maven Central](https://img.shields.io/maven-central/v/org.fugerit.java/fj-table-migration-tool.svg)](https://central.sonatype.com/artifact/org.fugerit.java/fj-table-migration-tool)
[![Fugerit JBang Catalog](https://img.shields.io/badge/jbang%20catalog-fj--table--migration--tool-0052cc?logo=jbang&logoColor=white)](https://jbang.fugerit.org/docs/tools/fj-table-migration-tool.html)
[![license](https://img.shields.io/badge/License-Apache%20License%202.0-teal.svg)](https://opensource.org/licenses/Apache-2.0)
[![code of conduct](https://img.shields.io/badge/conduct-Contributor%20Covenant-purple.svg)](https://github.com/fugerit-org/fj-universe/blob/main/CODE_OF_CONDUCT.md)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=fugerit-org_fj-table-migration-tool&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=fugerit-org_fj-table-migration-tool)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=fugerit-org_fj-table-migration-tool&metric=coverage)](https://sonarcloud.io/summary/new_code?id=fugerit-org_fj-table-migration-tool)

[![Java runtime version](https://img.shields.io/badge/run%20on-java%208+-%23113366.svg?style=for-the-badge&logo=openjdk&logoColor=white)](https://universe.fugerit.org/src/docs/versions/java11.html)
[![Java build version](https://img.shields.io/badge/build%20on-java%208+-%23ED8B00.svg?style=for-the-badge&logo=openjdk&logoColor=white)](https://universe.fugerit.org/src/docs/versions/java8.html)
[![Apache Maven](https://img.shields.io/badge/Apache%20Maven-3.9.0+-C71A36?style=for-the-badge&logo=Apache%20Maven&logoColor=white)](https://universe.fugerit.org/src/docs/versions/maven3_9.html)
[![Fugerit Github Project Conventions](https://img.shields.io/badge/Fugerit%20Org-Project%20Conventions-1A36C7?style=for-the-badge&logo=Onlinect%20Playground&logoColor=white)](https://universe.fugerit.org/src/docs/conventions/index.html)

Standalone Java 8 batch tool and embeddable Java library for transactional, high-performance data migration from a source database table (sample default: `APP_DATA.OPERATION_LOG`) to a target history/archive table (default: `APP_DATA.OPERATION_LOG_HISTORY`).

## Component Overview

The migration engine manages database connections through **`org.fugerit.java.core.db.connect.ConnectionFactory`** (`ConnectionFactoryImpl.newInstance(...)` or caller-provided factories) and performs data migration using native JDBC (`PreparedStatement`), constant-memory streaming (`fetchSize`), and manual per-batch transactions (`autoCommit = false`):

1. **Connections via Fugerit `ConnectionFactory`**: supports either internally managed factories (standalone CLI) or externally supplied `ConnectionFactory` instances (embedded library via `TableMigrationHelper` / `TableMigrationService`). Supports a single shared datasource or distinct source and destination datasources.
2. **Custom `SELECT` query**: executes the query configured in `db.source.query` on a dedicated read connection (`TYPE_FORWARD_ONLY`, `CONCUR_READ_ONLY`) with a configurable `fetchSize` to avoid `OutOfMemoryError` on large volumes. Columns and SQL types are discovered dynamically from `ResultSetMetaData`.
3. **Record Pipeline (`RecordPipeline`)**: evaluates and transforms each `MigrationRecord` through an optional chain of `RecordFilter`s (including `ShrinkFieldRecordFilter` for CLOB/text shrinking when `db.shrink.enabled=true`) and `RecordTransformer`s before writing to the destination.
4. **Batch `INSERT` into target**: dynamically builds and executes `INSERT INTO <db.target.table> (<columns>) VALUES (?, ...)` for the columns produced by the source query / pipeline.
5. **Post-Processing Batch `DELETE` from source (`DeleteSourceRecordFilter`)**: when `db.delete.enabled=true` (default), deletes each successfully migrated record from `db.source.table` (automatically inferred from the `FROM` clause of `db.source.query` if not explicitly set) using `db.delete.key` (default `id`).
6. **Transactional Commit / Rollback**: `commit()` is invoked only after both batches (`INSERT` + `DELETE`) succeed; on `SQLException`, the current batch is rolled back so no inconsistent data is left behind.

## Embedded Java Library Usage

You can embed `fj-table-migration-tool` directly in any Java 8+ application without CLI entry points, `System.exit()`, or internal connection pool creation by calling **`TableMigrationHelper`** with your application's `ConnectionFactory` (single shared or dual source/destination) and configuration (`Properties`, `InputStream`, `File`, `Path`, or `MigrationConfig`):

```java
Properties props = new Properties();
props.setProperty(MigrationConfig.PROP_SOURCE_QUERY,
        "SELECT ID, EXTERNAL_OP_ID, NOTES FROM APP_DATA.OPERATION_LOG WHERE END_TIME < SYSDATE - 180");
props.setProperty(MigrationConfig.PROP_TARGET_TABLE, "APP_DATA.OPERATION_LOG_HISTORY");
props.setProperty(MigrationConfig.PROP_BATCH_SIZE, "500");

// Uses your existing ConnectionFactory directly and never closes it:
MigrationResult result = TableMigrationHelper.migrate(props, sourceFactory, destinationFactory);
```

See the full **[Embedded Library Usage Guide](docs/LIBRARY_USAGE.md)** for Maven dependency setup, adapting `javax.sql.DataSource`, `InputStream`/`File` loading, custom `RecordPipeline` examples, resource ownership guarantees, and exception handling.

## Prerequisites

- **JDK 8** (compiled with target bytecode `1.8`)
- **Maven 3+**

## Configuration

Command-line arguments are parsed with Fugerit **`org.fugerit.java.core.cli.ArgUtils`** (`ArgUtils.getArgs(args)`), supporting `--<key> <value>` options, boolean flags (e.g., `--init-demo`), and external property files via `--param-file` or `--config`.

Configuration properties are loaded in increasing order of precedence:
1. `src/main/resources/application.properties` (classpath defaults)
2. External `.properties` file via `--config /path/to/file.properties`, `--param-file /path/to/file.properties`, or `-Ddb.config=/path/to/file.properties`
3. Command-line arguments (`--<key> <value>`) parsed by `ArgUtils`
4. JVM System Properties (`-D<key>=<value>`)

### Fugerit `ConnectionFactory` Parameters

| Fugerit Property | Supported Alias | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `db-cf-mode` | — | Yes | `DC` | `ConnectionFactoryImpl` mode: `DC` (Direct Connection) or `DS`/`DS2` (JNDI DataSource) |
| `db-mode-dc-drv` | `db.driver` | Yes (in `DC`) | `org.h2.Driver` | JDBC driver class (e.g., `oracle.jdbc.OracleDriver`) |
| `db-mode-dc-url` | `db.url` | Yes (in `DC`) | `jdbc:h2:mem:migration_db;MODE=Oracle;DB_CLOSE_DELAY=-1` | Database JDBC connection URL |
| `db-mode-dc-usr` | `db.username` | Yes (in `DC`) | `sa` | Database username |
| `db-mode-dc-pwd` | `db.password` | No | *(empty)* | Database password |
| `db-ext-pooled` | — | No | `false` | If `true`, enables DBCP2 connection pooling managed by `ConnectionFactoryImpl` |
| `db-mode-ds-name` | — | Yes (in `DS`/`DS2`) | *(unset)* | JNDI DataSource name (used when `db-cf-mode=DS` or `DS2`) |

### Migration Parameters

| Property | Required | Default | Description |
| --- | --- | --- | --- |
| `db.source.query` | Yes | `SELECT <18 columns> FROM APP_DATA.OPERATION_LOG` | Full extraction SQL query (must be a `SELECT`; columns and types are resolved dynamically from `ResultSetMetaData`) |
| `db.source.table` | No | *(inferred from `db.source.query` `FROM` clause, fallback `APP_DATA.OPERATION_LOG`)* | Source table targeted by post-processing `DELETE` (set explicitly for complex queries such as subqueries/joins) |
| `db.target.table` | No | `APP_DATA.OPERATION_LOG_HISTORY` | Destination table (`TABLE` or `SCHEMA.TABLE` format) |
| `db.delete.key` | No | `id` | Column name used in `DELETE FROM <sourceTable> WHERE <deleteKey> = ?` |
| `db.delete.enabled` | No | `true` | Enables or disables the post-processing `DeleteSourceRecordFilter` (`false` for copy-only migrations) |
| `db.batch.size` | No | `500` | Number of records per transactional batch (`INSERT` + `DELETE`) |
| `db.batch.echo` | No | `0` *(disabled)* | Optional progress logging interval: logs a progress line every N migrated records when greater than zero (e.g., `100000`); `0` disables progress logging |
| `db.fetch.size` | No | `500` | JDBC fetch size on the source `ResultSet` |
| `db.read.query.repeat` | No | `false` | Enables chunked repeated-query execution (`true`/`1`): executes `db.source.query` in independent `TYPE_FORWARD_ONLY` cycles capped at `db.read.chunk.size` rows and closes the cursor between cycles until `0` rows remain |
| `db.read.chunk.size` | No | `10000` | Maximum number of rows fetched per query cycle when `db.read.query.repeat=true` (must be greater than zero) |
| `db.config` | No | *(unset)* | Optional path to an external `.properties` file |

> **Preventing Oracle `ORA-01555: snapshot too old` on large migrations**: When migrating very large tables on Oracle with `db.delete.enabled=true`, keeping a single cursor open across many `DELETE` + `COMMIT` cycles ("fetch across commit") can exhaust undo retention and trigger `ORA-01555`. Enable `db.read.query.repeat=true` (and tune `db.read.chunk.size`, e.g., `10000`) so each chunk closes its `ResultSet`/`PreparedStatement` and releases snapshot resources before starting the next cycle. Note that `db.read.query.repeat` is opt-in: if used with `db.delete.enabled=false`, your `db.source.query` must include a self-filtering `WHERE` clause to avoid an infinite loop.

### Optional Shrink Filter Parameters (`db.shrink.*`)

Enables pre-processing of large text/CLOB fields into size-constrained destination `VARCHAR` columns before writing (enforces UTF-8 byte length by default to prevent byte-overflow errors such as Oracle `ORA-12899`):

| Property | Required | Default | Description |
| --- | --- | --- | --- |
| `db.shrink.enabled` | No | `false` | Enables `ShrinkFieldRecordFilter` when set to `true` or `1` |
| `db.shrink.fields` | No | *(empty)* | Comma-separated list of column names to process (case-insensitive, trimmed; e.g., `request_body,response_body`) |
| `db.shrink.size` | No | `2048` | Maximum allowed length in the configured `db.shrink.unit` (must be greater than zero) |
| `db.shrink.unit` | No | `bytes` | Length measurement unit: `bytes` / `byte` (safe character-boundary byte truncation, default) or `chars` / `char` / `characters` (character count via `String.length()`) |
| `db.shrink.charset` | No | `UTF-8` | Charset used when measuring and truncating values with `db.shrink.unit=bytes` |
| `db.shrink.mode` | No | `cut` | Strategy when length exceeds `db.shrink.size`: `cut` (truncate to `size`) or `ignore` (set destination value to `null` or `db.shrink.mode.ignore.message`) |
| `db.shrink.mode.ignore.message` | No | *(unset / `null`)* | Optional placeholder string written instead of `null` when `db.shrink.mode=ignore` triggers (e.g., `#ignored because size too big`) |

### Optional Distinct Destination DataSource Parameters

When omitted, the source `ConnectionFactory` is used for both reading and writing. Set `db.dest.url` (or `db.dest.ds.name`) to write to a separate destination database:

| Property | Required | Default | Description |
| --- | --- | --- | --- |
| `db.dest.cf.mode` | No | `DC` | Destination `ConnectionFactoryImpl` mode (`DC`, `DS`, or `DS2`) |
| `db.dest.driver` | No | *(source driver)* | Destination JDBC driver class |
| `db.dest.url` | Conditional (`DC`) | *(unset)* | Destination JDBC connection URL |
| `db.dest.username` | No | *(source username)* | Destination database username |
| `db.dest.password` | No | *(source password)* | Destination database password |
| `db.dest.pooled` | No | *(unset)* | If `true`, enables DBCP2 pooling for the destination factory |
| `db.dest.ds.name` | Conditional (`DS`/`DS2`) | *(unset)* | Destination JNDI DataSource name |

### Example `application.properties` — H2 In-Memory (Oracle Mode)

```properties
db-cf-mode=DC
db-mode-dc-drv=org.h2.Driver
db-mode-dc-url=jdbc:h2:mem:migration_db;MODE=Oracle;DB_CLOSE_DELAY=-1
db-mode-dc-usr=sa
db-mode-dc-pwd=

db.source.query=SELECT ID, EXTERNAL_OP_ID, TRANSACTION_ID, START_TIME, END_TIME, TENANT_ID, OUTCOME_CODE, HTTP_URL, HTTP_METHOD, HTTP_STATUS, USERNAME, NOTES, ERROR_MESSAGE, ARCHIVE_MODE, APP_NAME, LIB_VERSION, SERVICE_VERSION, OPERATION_TYPE_ID FROM APP_DATA.OPERATION_LOG WHERE END_TIME < TIMESTAMP '2026-01-11 00:00:00'
db.target.table=APP_DATA.OPERATION_LOG_HISTORY
db.batch.size=500
db.fetch.size=500
```

### Template `oracle.properties` — Oracle Database

```properties
db-cf-mode=DC
db-mode-dc-drv=oracle.jdbc.OracleDriver
db-mode-dc-url=jdbc:oracle:thin:@//db-host:1521/ORCLPDB1
db-mode-dc-usr=APP_DATA
db-mode-dc-pwd=change_me
# Optional: enable DBCP2 pooling via ConnectionFactoryImpl
# db-ext-pooled=true

db.source.query=SELECT ID, EXTERNAL_OP_ID, TRANSACTION_ID, START_TIME, END_TIME, TENANT_ID, OUTCOME_CODE, HTTP_URL, HTTP_METHOD, HTTP_STATUS, USERNAME, NOTES, ERROR_MESSAGE, ARCHIVE_MODE, APP_NAME, LIB_VERSION, SERVICE_VERSION, OPERATION_TYPE_ID FROM APP_DATA.OPERATION_LOG WHERE END_TIME < ADD_MONTHS(TRUNC(SYSDATE), -6)
db.target.table=APP_DATA.OPERATION_LOG_HISTORY
db.batch.size=1000
# Optional: log progress every 100000 migrated records (disabled by default)
# db.batch.echo=100000
db.fetch.size=1000
# Recommended for very large Oracle migrations with db.delete.enabled=true to avoid ORA-01555
# db.read.query.repeat=true
# db.read.chunk.size=10000
```

## Build and Execution

### Building the Standalone JAR

```bash
# Standard build (H2)
mvn clean package

# Build with a single database driver profile
mvn clean package -Ppostgres -Psinglepackage

# Build with multiple specific database driver profiles
mvn clean package -Ppostgres,oracle -Psinglepackage

# Build an all-in-one bundle with all supported JDBC drivers
mvn clean package -Dbundle=true -Psinglepackage
```

The standard build generates the executable (shaded) JAR at `target/fj-table-migration-tool-<version>.jar`, while activating `-Psinglepackage` writes the standalone shaded distribution to `target/dist-fj-table-migration-tool-<version>.jar` (with `META-INF/services/java.sql.Driver` merged automatically). Each driver profile is activated individually via `-P<profile>` or all at once via `-Dbundle=true`.

#### Supported JDBC Driver Maven Profiles (Java 8 Compatible)

| Profile ID | Database Vendor | Maven Coordinates | Version Property |
| --- | --- | --- | --- |
| `postgres` | PostgreSQL | `org.postgresql:postgresql:42.7.2` | `-Dpostgres-version` |
| `oracle` | Oracle Database | `com.oracle.database.jdbc:ojdbc8:19.3.0.0` | `-Dojdbc8-version` |
| `mysql` | MySQL | `com.mysql:mysql-connector-j:8.3.0` | `-Dmysql-version` |
| `mariadb` | MariaDB | `org.mariadb.jdbc:mariadb-java-client:3.3.3` | `-Dmariadb-version` |
| `sqlserver` | Microsoft SQL Server | `com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre8` | `-Dmssql-jdbc-version` |
| `db2` | IBM Db2 | `com.ibm.db2:jcc:11.5.9.0` | `-Ddb2-jcc-version` |
| `teradata` | Teradata | `com.teradata.jdbc:terajdbc:20.00.00.18` | `-Dteradata-jdbc-version` |

All driver versions can be overridden at build time using their corresponding `-D<property>=<version>` flag.

### CLI Help & Version

```bash
# Display usage, CLI options, and key configuration properties (exits with status 0)
jbang fj-table-migration-tool@fugerit-org --help
java -jar target/fj-table-migration-tool-1.0.0.jar -h

# Print tool version (exits with status 0)
java -jar target/fj-table-migration-tool-1.0.0.jar --version
```

### Running the Local H2 In-Memory Demo

Initializes the sample schema ([schema.sql](src/main/resources/sql/schema.sql)) and sample data ([sample-data.sql](src/main/resources/sql/sample-data.sql)), then runs the migration:

```bash
java -jar target/fj-table-migration-tool-1.0.0.jar --init-demo
```

### Running with External Configuration or Command-Line Overrides

```bash
# With an external .properties file using ArgUtils --param-file
java -jar target/fj-table-migration-tool-1.0.0.jar --param-file /path/to/application.properties

# Or using -c / --config (Java or JBang)
jbang fj-table-migration-tool@fugerit-org --config /path/to/application.properties
java -jar target/fj-table-migration-tool-1.0.0.jar -c /path/to/application.properties
java -jar target/fj-table-migration-tool-1.0.0.jar --config /path/to/application.properties

# With direct CLI overrides via ArgUtils
java -jar target/fj-table-migration-tool-1.0.0.jar \
     --db.target.table APP_DATA.OPERATION_LOG_HISTORY \
     --db.batch.size 1000 \
     --db.source.query "SELECT ID, EXTERNAL_OP_ID, TRANSACTION_ID, START_TIME, END_TIME, TENANT_ID, OUTCOME_CODE, HTTP_URL, HTTP_METHOD, HTTP_STATUS, USERNAME, NOTES, ERROR_MESSAGE, ARCHIVE_MODE, APP_NAME, LIB_VERSION, SERVICE_VERSION, OPERATION_TYPE_ID FROM APP_DATA.OPERATION_LOG WHERE HTTP_STATUS = 200" \
     --init-demo

# With JVM System Property overrides
java -Ddb.target.table=APP_DATA.OPERATION_LOG_HISTORY \
     -Ddb.batch.size=1000 \
     -Ddb.source.query="SELECT ID, EXTERNAL_OP_ID, TRANSACTION_ID, START_TIME, END_TIME, TENANT_ID, OUTCOME_CODE, HTTP_URL, HTTP_METHOD, HTTP_STATUS, USERNAME, NOTES, ERROR_MESSAGE, ARCHIVE_MODE, APP_NAME, LIB_VERSION, SERVICE_VERSION, OPERATION_TYPE_ID FROM APP_DATA.OPERATION_LOG WHERE HTTP_STATUS = 200" \
     -jar target/fj-table-migration-tool-1.0.0.jar --init-demo
```

### Running on Oracle Database

When using the JAR built with the `oracle` profile (`mvn clean package -Poracle`), the `ojdbc8` driver is already included:

```bash
java -jar target/fj-table-migration-tool-1.0.0.jar --param-file /path/to/oracle.properties
```

Alternatively, with the standard build (without the `oracle` profile), add `ojdbc8.jar` to the classpath:

```bash
java -cp "target/fj-table-migration-tool-1.0.0.jar:/path/to/ojdbc8.jar" \
     org.fugerit.java.table.migration.tool.TableMigrationApp \
     --param-file /path/to/oracle.properties
```

## Running Tests

The JUnit 5 test suite (Java 8 compatible) initializes `ConnectionFactoryImpl` on H2 in-memory and verifies: full column-by-column migration including null preservation, filtered `SELECT` queries with reordered columns, custom target tables, multi-batch execution, embedded library API execution with external `ConnectionFactory` instances, configuration validation, and atomic rollback on simulated `INSERT` and `DELETE` failures.

```bash
mvn clean test
```
