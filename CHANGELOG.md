# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

## [0.2.0] - 2026-12-01

### Added

- Domain-event dispatch on the Unit of Work: `UseDispatcher`, collection of
  `entity.Event` values from committed roots, and clear-after-successful
  dispatch (`db/dispatcher.go`, `db/collect_events.go`).
- Architecture notes for post-commit event publishing.

### Changed

- `Commit` publishes raised events after the database transaction succeeds.
  With no dispatcher configured, events remain on the aggregates.

## [0.1.0]

The Go module uses `github.com/MahdiPezeshkian/onyx-data`. Consumers must
update their import paths and dependency references; package names are unchanged.

The initial, pre-release state of Onyx.Data: the repository and Unit of Work
layer, specifications, change tracking, the command repository, the entity base
type, the generic list, and the SQL migration runner, together with documentation
and a runnable example. The public API is not stable.
