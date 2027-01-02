# Changelog

This file lists the important changes of each Kvslate release.
Version numbers obey [Semantic Versioning](https://semver.org/).
Before version 1.0, a new minor version can have incompatible changes.

## Unreleased

### Added

- A project website with a quick start and documentation index.

## 0.1.1 - 2027-01-01

### Added

- Docker images for Linux amd64 and arm64.
- Program archives for Linux amd64, Linux arm64, and macOS arm64.
- A manual release workflow with a dry run and backfill support.

### Fixed

- All three programs show help and version information. Invalid command lines return a usage error.
- The server reports its version, storage format, storage type, and listener at startup.
- For local storage, the startup log shows the absolute data folder path and whether the server created it.

### Compatibility

- The storage format is version 25, the same as in 0.1.0.

### Known limits

- Cluster mode, slot transfers, and failover have tests on one computer with an S3-compatible store. They have no test on Amazon S3 or across hosts.
- With local storage, Kvslate does not synchronize files to the disk.

## 0.1.0 - 2026-12-31

This is the first release.

### Added

- The `kvslated` server for RESP2 and RESP3 clients, with storage on S3 or on a local disk.
- Strings, hashes, lists, sets, sorted sets, streams, JSON, Bloom filters, sorted integers, t-digest, time series, Pub/Sub, Lua scripts and functions, and search.
- Namespaces with tokens, transactions, blocking commands, and change capture.
- TLS replication to read-only replicas, cluster mode, and standalone failover with the `kvslate-supervisor` program.
- Offline and live slot transfers in numbered chunks.
- Failover for all cluster primaries through a shared journal. Replicas follow the replacement primary automatically.
- An offline procedure to return a supervised cluster to operator management.
- The `kvslate-migrate` program to import data from a Redis server.

### Compatibility

- The storage format is version 25. A release with an older format cannot open a store that this release opened.

### Known limits

- Cluster mode, slot transfers, and failover have tests on one computer with an S3-compatible store. They have no test on Amazon S3 or across hosts.
- With local storage, Kvslate does not synchronize files to the disk.
