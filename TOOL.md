# Fugerit Technologies Reference (`TOOL.md`)

This document provides a concise overview of the main **Fugerit Java** building blocks used by `fj-table-migration-tool` and instructions for extending or reusing them in future development.

---

## 1. `fj-universe-tool` Maven Parent

- **Coordinates**: `org.fugerit.java.universe:fj-universe-tool:3.1.3` (inherits from `fj-universe`)
- **Repository**: <https://github.com/fugerit-org/fj-universe>

### What It Provides
`fj-universe-tool` is a Maven parent POM tailored for standalone Java CLI/batch tools:
- **Managed & default dependencies**: automatically brings in `org.fugerit.java:fj-core`, `org.fugerit.java:fj-tool-util`, `lombok` (`provided`), `fj-tool-helper` (`test`), `slf4j-simple` (`test`), and `junit` (`test`).
- **Standardized properties**:
  - `<tool-main-class>` — main entry point class (defaults to `tool.Run`; overridden in [pom.xml](pom.xml) to `org.fugerit.java.table.migration.tool.TableMigrationApp`).
  - `<maven.compiler.release>` — Java target compliance (overridden to `8` in this project).
- **Built-in `singlepackage` profile**: bundles Log4j2 (`log4j-api`, `log4j-core`, `log4j-slf4j2-impl`), packages `src/main/config/**/*.xml`, sets the JAR manifest `Main-Class` from `${tool-main-class}`, and builds a distribution shaded JAR (`dist-${project.artifactId}-${project.version}.jar`).

### How to Use It Going Forward
1. **Adding new Fugerit modules**: declare `org.fugerit.java:*` dependencies in [pom.xml](pom.xml) without duplicating versions managed by `fj-universe`.
2. **Changing the entry point**: update `<tool-main-class>` in [pom.xml](pom.xml); the `maven-shade-plugin` manifest transformer picks it up automatically.
3. **Upgrading the stack**: bump the `<parent><version>` in [pom.xml](pom.xml) to update `fj-core` and plugin versions together.
4. **Adding database driver profiles**: follow the existing `oracle` profile pattern in [pom.xml](pom.xml) (e.g., add a `postgres` or `mysql` profile with `<scope>runtime</scope>`) so the base artifact stays lightweight.

---

## 2. `ArgUtils` (CLI Argument Parsing)

- **Class**: `org.fugerit.java.core.cli.ArgUtils` (from `fj-core`)
- **Companion helper**: `org.fugerit.java.core.lang.helpers.BooleanUtils`

### How It Works
`ArgUtils.getArgs(String[] args)` parses `--<key> <value>` command-line arguments directly into a `java.util.Properties` instance:
- `--key value` → `params.getProperty("key")` returns `"value"`.
- Standalone flag `--flag` (not followed by a value) → stored with default value `ArgUtils.ARG_DEFAULT_VALUE` (`"1"`).
- Built-in `--param-file <path>` (`ArgUtils.ARG_PARAM_FILE`) → automatically loads all properties from the given `.properties` file into `params`.
- Helper `ArgUtils.getArgString("key")` formats `"--key"` (useful in tests and usage messages).
- Overload `ArgUtils.getArgs(args, checkParamFile, paramFileOverride)` lets you control whether `--param-file` is loaded and whether file properties overwrite inline CLI arguments (`true` by default in `getArgs(args)`).

### How It Is Used Here
- [`TableMigrationApp.main`](src/main/java/org/fugerit/java/table/migration/tool/TableMigrationApp.java) parses arguments in one line:
  ```java
  Properties params = ArgUtils.getArgs(args);
  MigrationConfig config = resolveConfig(params);
  boolean initDemo = BooleanUtils.isTrue(params.getProperty(ARG_INIT_DEMO));
  ```
- [`MigrationConfig.load(Properties)`](src/main/java/org/fugerit/java/table/migration/tool/MigrationConfig.java) merges classpath defaults (`application.properties`), optional `--config` / `db.config` files, `ArgUtils` parameters (including `--param-file` and inline `--<key> <value>`), and JVM system properties.

### How to Add New CLI Options in the Future
1. Define a constant for the argument name (without `--`), e.g. `public static final String ARG_DRY_RUN = "dry-run";`.
2. Read it from `params`:
   - **Boolean flag**: `boolean dryRun = BooleanUtils.isTrue(params.getProperty(ARG_DRY_RUN));` (supports `--dry-run`, `--dry-run true`, and `dry-run=1` inside `--param-file`).
   - **String/numeric option**: add a property key in `MigrationConfig` and resolve it inside `MigrationConfig.fromProperties(...)`; it will automatically work via `application.properties`, `--param-file`, `--config`, `--<key> <value>`, and `-D<key>=<value>`.
3. If you want inline CLI arguments to take precedence over keys inside `--param-file`, call `ArgUtils.getArgs(args, true, false)`.

---

## 3. `ConnectionFactory` & `ConnectionFactoryCloseable` (Database Connectivity)

- **Interfaces**: `org.fugerit.java.core.db.connect.ConnectionFactory`, `org.fugerit.java.core.db.connect.ConnectionFactoryCloseable` (extends `ConnectionFactory` and `AutoCloseable`)
- **Factory / Base Implementation**: `org.fugerit.java.core.db.connect.ConnectionFactoryImpl` (from `fj-core`)

### How It Works
`ConnectionFactory` decouples JDBC connection acquisition from how connections are configured, supporting both direct JDBC drivers and JNDI `DataSource`s via a single `Properties`-driven factory method. Wrapping it with `ConnectionFactoryImpl.wrap(...)` returns a `ConnectionFactoryCloseable` whose `close()` delegates to `release()`, enabling Java `try-with-resources`:

```java
try (ConnectionFactoryCloseable cf = ConnectionFactoryImpl.wrap(ConnectionFactoryImpl.newInstance(props));
        Connection conn = cf.getConnection()) {
    // use standard JDBC Connection; cf.release() is invoked automatically on exit
}
```

### Supported Configuration Properties

| Property Constant | Key | Purpose |
| --- | --- | --- |
| `PROP_CF_MODE` | `db-cf-mode` | Connection mode: `DC` (Direct Connection), `DS`, or `DS2` (JNDI DataSource) |
| `PROP_CF_MODE_DC_DRV` | `db-mode-dc-drv` | JDBC driver class name (for `DC` mode) |
| `PROP_CF_MODE_DC_URL` | `db-mode-dc-url` | JDBC connection URL (for `DC` mode) |
| `PROP_CF_MODE_DC_USR` | `db-mode-dc-usr` | Database username |
| `PROP_CF_MODE_DC_PWD` | `db-mode-dc-pwd` | Database password |
| `PROP_CF_MODE_DS_NAME` | `db-mode-ds-name` | JNDI DataSource name (for `DS`/`DS2` mode) |
| `PROP_CF_EXT_POOLED` | `db-ext-pooled` | Set to `true` to enable DBCP2 pooling in `DC` mode |
| `PROP_CF_EXT_POOLED_SC` / `IC` / `MC` | `db-ext-pooled-sc`, `-ic`, `-mc` | Optional DBCP2 pool sizing parameters (start / initial / max connections) |

### How It Is Used Here
- [`MigrationConfig.createConnectionFactory()`](src/main/java/org/fugerit/java/table/migration/tool/MigrationConfig.java) builds a `ConnectionFactoryCloseable` via `ConnectionFactoryImpl.wrap(ConnectionFactoryImpl.newInstance(toConnectionFactoryProperties()))` (supporting shorthand aliases `db.driver`, `db.url`, `db.username`, `db.password`).
- [`TableMigrationApp.execute(...)`](src/main/java/org/fugerit/java/table/migration/tool/TableMigrationApp.java) manages the factory lifecycle with `try (ConnectionFactoryCloseable connectionFactory = config.createConnectionFactory())`.
- [`TableMigrationService`](src/main/java/org/fugerit/java/table/migration/tool/TableMigrationService.java) requests two dedicated connections (`readConn` for streaming `SELECT`, `writeConn` for transactional batch `INSERT` + `DELETE`) from the factory, both closed via `try-with-resources`.

### How to Extend It in the Future
- **Enable pooling**: set `db-ext-pooled=true` (and optionally `db-ext-pooled-ic` / `db-ext-pooled-mc`) in your `.properties` file—no Java changes required.
- **Run inside an application server (JNDI)**: set `db-cf-mode=DS` and `db-mode-ds-name=java:comp/env/jdbc/MyDS`.
- **Cross-database migrations**: instantiate two separate `ConnectionFactoryCloseable` instances (e.g., `sourceCf` and `targetCf` in the same `try-with-resources` header) and pass both into `TableMigrationService`.
- **Database introspection**: use `cf.getDataBaseInfo()` or `ConnectionFactoryImpl.getDriverInfo(cf)` when adding dialect-specific optimizations or dynamic schema discovery.
