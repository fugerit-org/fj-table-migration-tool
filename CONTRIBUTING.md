# Contributing to fj-table-migration-tool

We want to make contributing to this project as easy as possible.

Please make sure to follow our [Code of Conduct](CODE_OF_CONDUCT.md) and check the [Fugerit Org Project Conventions](https://universe.fugerit.org/src/docs/conventions/index.html) for general organization guidelines.

## Pull Requests

We actively welcome your pull requests and forks.

- **Target branch**: Open pull requests against the `main` branch.
- **Commit messages**: We follow [Conventional Commits](https://www.conventionalcommits.org/) (e.g. `fix: ...`, `feat: ...`, `docs: ...`, `chore: ...`) and reference related issues when applicable (e.g. `#123`).
- **Tests & Quality**: Please include unit tests covering bug fixes or new features and ensure existing tests pass. Pull requests are checked by automated CI workflows (Maven build/tests and SonarCloud).
- **Changelog**: Updating [CHANGELOG.md](CHANGELOG.md) under `## [Unreleased]` (following [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)) is optional — feel free to add an entry, or maintainers will handle it before release.

## Enhancements

Propose your contribution by either:

1. [Submitting your proposal](https://github.com/fugerit-org/fj-table-migration-tool/issues/new/choose)
2. [Opening a discussion on your ideas](https://github.com/fugerit-org/fj-table-migration-tool/discussions/categories/ideas)

Any contribution is welcome (development, testing, documentation, etc.).

## Bug Fixes

You can use the [GitHub issue tracker](https://github.com/fugerit-org/fj-table-migration-tool/issues/new/choose) to report bugs.

## Security

If you discover a security vulnerability, please **do not** open a public issue. Instead, report it privately via [GitHub Security Advisories](https://github.com/fugerit-org/fj-table-migration-tool/security/advisories/new).

## Development Setup & Running Tests

### Prerequisites

- **Java 11+** to build the project (maintains **Java 8** runtime compatibility via `maven.compiler.release=8`, so avoid APIs introduced after Java 8).
- **Apache Maven 3.9+**.

### Building and Testing

Run the test suite:

```shell
mvn clean test
```

Build the standalone executable JAR:

```shell
mvn clean package
```

To also bundle the Oracle JDBC driver (`ojdbc8`):

```shell
mvn clean package -Poracle
```

## Generative AI Policy

Contributions assisted by Generative AI tools are welcome, provided that the committer reviews, tests, and takes full responsibility for the submitted changes (including code quality, correctness, and license compliance).

When submitting AI-assisted changes, we recommend adding a brief note to the commit message (or pull request description) using the following template (parts in brackets are optional):

```text
Note: Generative AI [VENDOR] assistance was used [to DETAIL ON THE CONTRIBUTION].
```

For example:

```text
Note: Generative AI (Google Gemini) assistance was used to improve test coverage and minor tweaks to the tool itself.
```

This `Note:` line is sufficient; there is no need to add `Co-Authored-By` or similar tags for AI tools.

## License

By contributing to [fj-table-migration-tool](https://github.com/fugerit-org/fj-table-migration-tool),
you agree that your contributions will be licensed under the
[LICENSE](https://github.com/fugerit-org/fj-table-migration-tool/blob/main/LICENSE)
file in the root directory of this source tree.
