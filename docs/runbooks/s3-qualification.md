# S3 qualification

## Configure the writer

1. Set `KVSLATE_S3_BUCKET`, `KVSLATE_S3_PREFIX`, `AWS_REGION` and `KVSLATE_PASSWORD`.
2. Supply AWS workload credentials.
3. Use a dedicated prefix in one Region.
4. Keep one active endpoint.
5. On a private network, use the native TLS listener. With a verified private TLS terminator, keep the daemon on loopback.

S3 mode uses signed HTTPS requests and ETag conditional puts. Before you open a replacement, withdraw the old endpoint. A checkpoint references existing objects. Restore to a distinct prefix. For bucket or prefix loss, verify separate backup storage. [SlateDB checkpoints](https://slatedb.io/docs/design/checkpoints/) · [Redis network security](https://redis.io/docs/latest/operate/oss_and_stack/management/security/)

The [private Linux service runbook](systemd.md) covers the systemd unit, resource limits, workload-role access, TLS credentials and handoff.

From a workstation with an approved temporary profile, prefix the test command with `python3 scripts/with-aws-session.py PROFILE`. The wrapper passes the credentials to that command. Use the approved bucket and prefix. [AWS CLI credential export](https://docs.aws.amazon.com/cli/latest/reference/configure/export-credentials.html)

## Run the checks

1. Use the approved workload identity and network location.
2. Set `KVSLATE_S3_BUCKET_CLASS`.
3. With test-bucket access, run `python3 scripts/qualification.py --binary target/release/kvslated --s3 --tls`.

The harness records the binary's SHA-256. It uses that binary for each writer and admin command. It creates a unique scratch prefix under the configured prefix and keeps the artifacts for inspection.

The harness verifies conditional creation, paused-writer takeover, acknowledged replay, checkpoint restore and latency. Supply regional read and write prices per 1,000 operations to estimate request costs from SlateDB API counts. Use provider evidence for billed usage, SDK retries and pagination.

For the WAL fault and crash-boundary probes, keep the same scratch settings. Run `cargo test --locked --test durability --test object_store_faults real_s3_ -- --ignored --nocapture`.

The [manual S3 workflow](../../.github/workflows/s3-qualification.yml) uses the `kvslate-s3-qualification` GitHub environment. Set the variables named in that workflow. Scope its OIDC role to that environment and the approved scratch prefixes. [GitHub Actions to AWS OIDC](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)

The workflow artifact records provider results, pinned client checks and fixed-address handoff. The handoff closes active tunnels before it sends new connections to the replacement. For preview acceptance, repeat the client and route checks on the deployed endpoint.

## Measure the workload

The following flags set the recovery, cleanup and TTL workloads.

- `--seed-keys`
- `--cache-mib`
- `--retired-generations`
- `--retired-fields`
- `--settle-ms`
- `--ttl-refreshes`

The report includes WAL and SST bytes before reopen. It includes client latency, admitted and rejected requests, and upper histogram bounds for queue, execution, persistence and publication times.

The report includes SlateDB cache and compaction counters. It counts inline payload bytes that expiry changes rewrite. It counts retired rows and bytes from a fixed checkpoint outside the serving path. Reclamation age covers retirements observed in the process. The report counts earlier jobs with no timestamp separately.

The mixed workload records latency for correct replies. Throughput includes connection setup and counts completed commands per second. The report counts rejected, unanswered and unattempted requests separately. The harness leaves uncertain pipeline writes unresolved.

With a budget file, the default is zero failed workload requests. An incorrect data reply always fails the budget. The harness takes storage inventories before and after the workload on the same restored prefix. Object-store counts include garbage-collection calls and errors. For billed requests and storage charges, use provider usage data.

The harness measures these intervals.

- Handoff from route withdrawal to the first validated read.
- Crash recovery from replacement launch to the first validated read.
- Restore from copy start through authenticated reads that verify binary data and an absolute expiry.

The report gives the copy time and checkpoint ID separately. The optional cross-bucket run records its own restore time. For deployed checks, use the private route and a backup-only identity.

## Verify an independent backup

1. Set `KVSLATE_BACKUP_BUCKET`, `KVSLATE_BACKUP_REGION` and `KVSLATE_BACKUP_PREFIX` for a separate bucket in the writer Region.
2. Give the verifier profile access to reopen the backup prefix.
3. Pass `--backup-verifier-profile PROFILE`.

The harness first verifies that the writer can list the source and read a byte of the synthetic object. When the verifier tries those operations on the source, it must receive `AccessDenied`. The restored writer opens the backup with that same temporary verifier session. It checks the binary data and the exact expiry.

The report fills `independent_backup_restore_ms` after those checks pass. [AWS CLI credential export](https://docs.aws.amazon.com/cli/latest/reference/configure/export-credentials.html)

## Verify cold reads

Each sample uses a fresh daemon and one validated GET. A separate 33-key scratch fixture puts the sampled key and the startup format marker in different SST blocks. This preserves the configured cache and the main workload size.

The harness enables SlateDB diagnostics in those processes with `KVSLATE_POINT_READ_TRACE=1`. It records an uncached SST data-block read in the GET trace and counts additional object-store range reads. The report includes `cold_read_p99_ms` when all samples show both observations. It also reports first-read timings. Cold-read timings include diagnostic overhead.

To list recovery sizes without opening a writer, use `kvslated inventory`. To read one pinned checkpoint, run `kvslated inspect-checkpoint CHECKPOINT`. The report gives expired index rows, the oldest expiry lag, and pending retired generations, rows and bytes.

## Apply a budget

To supply measured maxima, pass a JSON file with `--budget`. For the workflow, set `KVSLATE_S3_BUDGET_JSON`.

| Measure | Fields |
| --- | --- |
| Client latency | `warm_read_p99_ms`, `cold_read_p99_ms`, `durable_write_p99_ms` |
| Engine queue and failures | `queue_p99_upper_seconds`, `rejected_commands`, `failed_workload_requests` |
| Recovery | `crash_recovery_ms`, `handoff_ms`, `restore_ms` |
| Backup recovery | `backup_restore_ms`, `independent_backup_restore_ms` |
| Cost | `request_cost_per_million` |
| Cleanup | `reclaim_p99_upper_seconds`, `retired_jobs`, `retired_logical_bytes`, `expired_index_rows`, `oldest_expiry_lag_ms` |

A missing or over-limit observation gives a nonzero exit status. The JSON report remains available. Without a budget, the harness labels the run as characterization. Set `KVSLATE_S3_READ_PRICE_PER_1000` and `KVSLATE_S3_WRITE_PRICE_PER_1000` for workflow price inputs.

## Review the release gates

Signed access, conditional creation and the small durability suite passed on Sydney S3. Preview acceptance still needs sustained storage measurements, an agreed workload budget and a deployed migration rehearsal. [Cloud preview evidence](../evidence/cloud-preview.md)

| Exit check | Evidence |
| --- | --- |
| Conditional writes and clean-disk recovery | Region, bucket class, conditional creation and fencing results. Binary values that a fresh host recovers at all three crash boundaries. |
| Failure and takeover | WAL delay and errors, readiness loss, route withdrawal, and fencing detection. Check that stale replies stop after the writer detects health loss. |
| Restore | A checkpoint, a restore into another prefix, the recovered replies, and the recovery time by data and WAL size. |
| Deployment and clients | Private TLS, authentication and pinned client tests on the deployed endpoint. |
| Workload | Warm and cold read and durable write p50, p95 and p99. Record concurrency, pipeline depth, values and key distribution. Record queue and durability lag. Record RSS, cache and compaction metrics. Record expiry and reclaim backlog. Include request cost per million commands and acceptance limits. |
