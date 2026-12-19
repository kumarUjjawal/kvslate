# Changelog

This file lists the important changes of each Kvslate release.
Version numbers obey [Semantic Versioning](https://semver.org/).
Before version 1.0, a new minor version can have incompatible changes.

## Unreleased

### Added

- The `kvslated` server for RESP2 and RESP3 clients, with storage on S3 or on a local disk.
- Strings, hashes, lists, sets, sorted sets, streams, JSON, Bloom filters, sorted integers, t-digest, time series, Pub/Sub, Lua scripts and functions, and search.
- Namespaces with tokens, transactions, blocking commands, and change capture.
- TLS replication to read-only replicas, cluster mode with slot transfers, and standalone failover with the `kvslate-supervisor` program.
- The `kvslate-migrate` program to import data from a Redis server.

### Compatibility

- The storage format is version 22. A release with an older format cannot open a store that this release opened.
