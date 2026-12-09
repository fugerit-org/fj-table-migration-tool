# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.1.0] - 2026-12-09

### Fixed

- Enforced UTF-8 byte-length measurement and character-boundary-safe multi-byte truncation by default in `db.shrink` (`ShrinkFieldRecordFilter`, `ShrinkConfig`, `ShrinkUnit`, `ShrinkTextUtils`) to prevent `ORA-12899` byte-overflow errors on byte-semantics columns (#1)

### Added

- Chunked query repeat mode (`db.read.query.repeat`, default `false`, and `db.read.chunk.size`, default `10000`) with explicit `TYPE_FORWARD_ONLY` / `CONCUR_READ_ONLY` read cursors and per-cycle cursor/snapshot release to prevent Oracle `ORA-01555: snapshot too old` on long-running migrations with source deletion (#3)
- Configurable `db.shrink.unit` (`bytes`/`byte` default, or `chars`/`char`/`characters` for legacy `String.length()` semantics) and `db.shrink.charset` (default `UTF-8`) properties with CLI option, help text, and documentation support (#1)

## [1.0.2] - 2026-12-07

### Added

- Optional `db.batch.echo` configuration parameter (`MigrationConfig.PROP_BATCH_ECHO`, disabled by default) to log migration progress every N migrated records, with CLI option support, help text, and documentation in `README.md`
- Maven profiles for Java 8-compatible JDBC drivers (`postgres`, `oracle`, `mysql`, `mariadb`, `sqlserver`, `db2`, `teradata`) with automatic all-in-one activation via `-Dbundle=true` and build documentation in `README.md`

## [1.0.1] - 2026-12-06

### Added

- CLI argument parsing and validation (`TableMigrationCli`) with `-h`/`--help`/`help` usage screen, `-v`/`--version` flag, `-c`/`--config` short alias, and non-zero exit with usage output on missing or invalid CLI arguments

## [1.0.0] - 2026-12-05

### Added

- Programmatic embedded library API (`TableMigrationHelper` and `MigrationConfig.forExternalConnectionFactory(...)`) accepting `Properties`, `InputStream`, `File`, `Path`, or `MigrationConfig` with caller-owned single or dual external `ConnectionFactory` instances, plus embedded usage guide (`docs/LIBRARY_USAGE.md`)
- Composable record-level processing pipeline (`RecordPipeline`, `MigrationRecord`, `RecordFilter`, `RecordTransformer`, `RecordWriter`, `JdbcBatchRecordWriter`)
- Optional decoupled destination datasource configuration (`db.dest.*`), defaulting to the source `ConnectionFactory` when omitted
- Configurable post-processing source deletion filter (`DeleteSourceRecordFilter`) with `db.delete.enabled`, `db.delete.key` (default `id`), and `db.source.table`
- Optional `db.shrink.*` pre-processing filter (`ShrinkFieldRecordFilter`, `ShrinkConfig`, `ShrinkMode`) to truncate (`cut`) or filter (`ignore`) oversized text and CLOB values into size-constrained `VARCHAR` columns, with configurable `db.shrink.enabled` (`true` / `1`), `db.shrink.fields`, `db.shrink.size`, `db.shrink.mode`, and `db.shrink.mode.ignore.message`
- Initial standalone Java 8 batch migration tool (`fj-table-migration-tool`) with streaming JDBC reads, batched transactional writes/deletes, Fugerit `ConnectionFactory` and `ArgUtils` integration, H2 demo schema/data (`--init-demo`), and Oracle packaging profile (`-Poracle`)
- Maven build/test and SonarCloud GitHub Actions workflow, badges, and updated `CONTRIBUTING.md`

### Changed

- Refactored `TableMigrationApp` to act as a thin standalone CLI wrapper delegating execution to `TableMigrationHelper`
- Derived migration columns, SQL types, and destination `INSERT` statements dynamically from `db.source.query` `ResultSetMetaData`
- Automatically inferred `db.source.table` from the top-level `FROM` clause of `db.source.query` when not explicitly configured
- Updated `README.md` and `application.properties` with embedded library usage, pipeline, destination datasource, deletion, and shrink filter parameters

### Fixed

- Closed managed `ConnectionFactoryCloseable` instances via `try-with-resources` in `TableMigrationService.migrate()` to resolve SonarCloud resource leak (`java:S2095`)
- Prevented `ORA-00942` when deleting from custom source tables without an explicit `db.source.table` property
- Normalized `CLOB`/`NCLOB` context SQL types to `VARCHAR`/`NVARCHAR` for shrunk fields to ensure safe `NULL` binding on `VARCHAR` targets
