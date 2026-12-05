# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Standalone Java 8 batch tool (`TableMigrationApp`, `TableMigrationService`) for transactional, constant-memory streaming migration between a source table and a history/archive table.
- Database connection management via Fugerit `ConnectionFactory` supporting direct JDBC (`DC`), JNDI DataSource (`DS`/`DS2`), and optional DBCP2 pooling.
- CLI and configuration loading via Fugerit `ArgUtils` (`--param-file`, `--config`, `--init-demo`, direct `--<key> <value>` overrides) combined with classpath defaults and JVM system properties.
- Generic sample schema (`APP_DATA.OPERATION_LOG` and `APP_DATA.OPERATION_LOG_HISTORY`), English sample data, and classpath SQL script runner (`SqlScriptRunner`) for local H2 Oracle-mode demos.
- Executable shaded JAR build with an optional Maven `oracle` profile bundling `ojdbc8`.
- JUnit 5 test suite covering column-by-column migration, null preservation, filtered/reordered queries, custom target tables, multi-batch execution, configuration precedence and validation, and atomic rollback on simulated `INSERT`/`DELETE` failures.

[Unreleased]: https://github.com/fugerit-org/fj-table-migration-tool/commits/main
