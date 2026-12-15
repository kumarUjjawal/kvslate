# Documentation

- [Design](design/PLAN.md) describes the engine, storage format and durability rule. The [decision log](design/decisions.tsv) records design decisions.
- [Operator runbooks](#operator-runbooks) give deployment and recovery procedures.
- [Plans](plans/README.md) describe work that has separate acceptance checks.
- [Evidence](#evidence) records the tested builds, workloads and results.
- The [Redis compatibility contract](../README.md#redis-compatibility) links the command family reports.

## Operator runbooks

- [Checkpoint and restore](runbooks/checkpoint-restore.md)
- [Private Linux service and writer handoff](runbooks/systemd.md)
- [Standalone Kvrocks migration](runbooks/KVROCKS_MIGRATION.md)
- [S3 qualification](runbooks/s3-qualification.md)
- [Deployed client checks](runbooks/client-smoke.md)

## Evidence

- [Implementation log](evidence/IMPLEMENTATION.md)
- [Cloud preview](evidence/cloud-preview.md)
- [Kvrocks coverage baseline](evidence/kvrocks-coverage.md)
- [Kvrocks migration](evidence/kvrocks-migration.md)
- [LunaTV application qualification](evidence/lunatv-pilot.md)
- [Serving performance](evidence/serving-performance.md)
- [Parity foundation](evidence/parity-f0.md)
- Wave 1 parity reports
  - [Strings](evidence/parity-strings.md)
  - [Hashes](evidence/parity-hashes.md)
  - [Sets](evidence/parity-sets.md)
  - [Lists](evidence/parity-lists.md)
  - [Sorted sets and geographic commands](evidence/parity-zsets.md)
  - [Keys and administration](evidence/parity-admin.md)
