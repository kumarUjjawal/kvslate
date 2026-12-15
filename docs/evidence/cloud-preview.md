# Kvslate cloud preview evidence

December 14, 2026. Local qualification used a synthetic workload on Docker Desktop's Linux VM. The intended cloud region is `ap-southeast-2`. The Linux build uses arm64, matching the local VM. Use the same architecture for the eventual host or rebuild and repeat qualification for the selected architecture.

## Milestone 0. Candidate and access

### Initial release build

Both release executables were built from commit `6b8182e666a0986f9b6219e7b37aeac278cdd3f8` in a clean `git archive` extract. `Cargo.lock` SHA-256 is `a0dc436c823917a7f45b515ab00d69add6e7aff8979d94b401a0335fc95544b6`. The build used Cargo 1.95.0 (`f2d3ce0bd`) and rustc 1.95.0 (`59807616e`). The harness and fault fixture updates changed no runtime sources or dependencies from that commit.

| ELF64 AArch64 release artifact | SHA-256 |
| --- | --- |
| `kvslated` | `67baf4a1d8b16a6cfda7bdb2f76d9dd1448c516ac89bd4bb3a9465e13c2e77d2` |
| `kvslate-migrate` | `05811dfa0833757793050b75fee3206fc7af6619760a053adc7a4ad15c251a8a` |
| `kvslated-format1` from `51bafffe299a688a252a95d04aecb2a77904c3ac` | `e0c4b3914f0bda8a92c5fe3f02a2ee42ce362ddb8e96378a15d0b487bb174183` |

The build ran `cargo build --locked --release --bins --target-dir /work/build` in `rust@sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1` with `--platform linux/arm64`. `readelf -h` and `sha256sum` verified the architecture and artifact identity. The format 1 binary was built with `cargo build --locked --release --bin kvslated` from its own archive. Artifacts and raw logs are in the local `target/cloud-preview/` directory.

| Check | Local result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets --all-features -- -D warnings`, `python3 -m py_compile scripts/*.py` | Passed on the development host. |
| `cargo test --locked --release` | Passed 19 tests on Linux arm64. Three S3 tests and two internal child-process entry points were ignored by the top-level runner. The local parent tests invoked their subprocesses. |
| `python3 scripts/check.py` with `skeleton`, `strings`, `hashes`, `resp3`, `scans`, `transactions`, and `collections` | Passed against the release daemon. The checks covered binary TCP framing, SIGKILL replay and atomic multi-key reads and writes. They covered authentication and protocol negotiation, TTL across restart, concurrent strings, bounded hash replies and reclamation. They compared replies with Redis 7.2.17. |
| `python3 scripts/check.py formats --baseline-binary /work/artifacts/kvslated-format1` | Passed format 1 reads, atomic upgrade to format 2, rejection by the old binary after upgrade, and current-binary recovery after SIGKILL. Restoring a pre-upgrade checkpoint into a separate local root let the old binary serve the original binary strings and hash fields. It recovered the earlier value and excluded the post-upgrade collection. |
| `python3 scripts/tls-check.py`, `python3 scripts/backup-check.py`, `python3 scripts/qualification-check.py` | Passed release-binary local TLS, independent backup with the primary and backup roots taken offline in turn, and acceptance-budget success, failure and missing observations. The budget thresholds were fixtures. |

The existing TCP and backup scripts used an isolated `target/debug/kvslated` symlink to the hashed release binary. `qualification.py --binary` also passed with no executable at the default path. The differential and migration fixtures used `KVSLATE_FIXTURE_DOCKER_HOST=REDACTED_HOST` from the Linux container to reach the Docker Desktop published ports.

### Release build with cold-read diagnostics

The operator built commit `784327d179e9270fcdee44f356a4cda4c08f9e85` from a clean `git archive` extract. The build used the same Rust 1.95.0 toolchain, lockfile, Docker image digest and Linux arm64 release profile. `cargo build --locked --release --bins` and `cargo test --locked --release -- --nocapture` exited 0. The Rust suite passed 19 local tests and left the three real S3 tests and the two child-only fixtures ignored by the top-level runner. The wire, format, backup, and 1,000-key migration rehearsals passed on the two resulting executables. Binaries and raw logs are in `target/cloud-preview/candidate-784327d/`.

| ELF64 AArch64 release artifact | SHA-256 |
| --- | --- |
| `kvslated` | `96e1c2b73636e582f13568e39ee62b5bd0ee7cc3c72f3aa791e4caea09d0a374` |
| `kvslate-migrate` | `05811dfa0833757793050b75fee3206fc7af6619760a053adc7a4ad15c251a8a` |

### AWS access

The initial `aws sts get-caller-identity --profile PROFILE --region ap-southeast-2 --no-cli-pager` failed with `NoCredentials` (exit 253). A later check passed on both `PROFILE` and `DEFAULT_PROFILE`. They resolve to the same AWS project with `ap-southeast-2` configured. The `REDACTED` profile provides expiring session credentials for an assumed role. `aws freetier get-account-plan-state --profile PROFILE --region ap-southeast-2 --query accountPlanType` returned `FREE`.

Initial read-only `aws s3api list-buckets --profile PROFILE --region ap-southeast-2 --bucket-region ap-southeast-2` calls returned `NotSignedUp` (exit 254). After the project became active, that command exited 0 and listed zero buckets. A repeat through `python3 scripts/with-aws-session.py PROFILE aws s3api list-buckets --region ap-southeast-2 --bucket-region ap-southeast-2 --query 'length(Buckets)' --output json` also passed. The Free Plan is active and has available credits. [AWS project Regions](https://docs.aws.amazon.com/accounts/latest/reference/project-regions.html) · [Supported AWS services](https://docs.aws.amazon.com/accounts/latest/reference/supported-services-sign-up-new.html)

A later bucket listing found `REDACTED` in Sydney. `aws s3api get-public-access-block --bucket BUCKET --profile PROFILE --region ap-southeast-2` confirmed all four block settings were enabled. The Linux arm64 release from `784327d` performed `kvslated inventory` against `s3://BUCKET/REDACTED_PREFIX` through its signed S3 adapter using the temporary `REDACTED` session. It exited 0 and reported zero WAL, SST, and other bytes under the prefix. The raw output is `target/cloud-preview/candidate-784327d/s3-signed-inventory.json`. The inventory was read-only.

The proposal scoped the first live run to `REDACTED_PREFIX`. It set a USD 1 limit against available credits. It assigned disposal of test objects to the qualification operator. A regional price list check returned USD 0.0055 per 1,000 Tier 1 requests and USD 0.00044 per 1,000 Tier 2 requests. S3 Standard storage starts at USD 0.025 per GB-month. An illustrative 10,000 requests in each tier and 1 GB-month of storage totals USD 0.0844 for those items. Separate backup, transfer charges and compute are outside that subtotal. [AWS S3 pricing](https://aws.amazon.com/s3/pricing/) · [Sydney price list](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/ap-southeast-2/index.json)

On December 15, the project owner approved the first live run with that ceiling and cleanup limited to disposable objects created by the run. The Free Plan was active with USD 100 in available credits at preflight. The operator used an empty UUID child of `REDACTED_PREFIX`. The operator verified the bucket owner and the `ap-southeast-2` Region. S3 Versioning was off. All four public-access blocks were on. The release executable from `784327d` performed `kvslated probe-conditional-create` over signed HTTPS. It exited 0 and verified that the first value survived the duplicate create. AWS session credentials were passed directly to the subprocess through standard input.

## Milestone 1. Provider semantics

`cargo test --locked --test object_store_faults -- --nocapture` passed all three local tests. The lost-response case confirmed that the backend held the WAL object. `MSET` and a second client's `MGET` still waited. The durable sequence did not change. SlateDB reconciled a conflicting conditional retry. Both fields of the write batch survived reopen. The separate failure-before-write test still recovered only the acknowledged write.

### Live S3 signed write and fault tests

The disposable run prefix was `s3://BUCKET/REDACTED_PREFIX`. In addition to the daemon's signed probe, AWS CLI returned `PreconditionFailed` for `put-object --if-none-match '*'` against the same synthetic object. The subsequent `get-object` returned the original bytes `first`.

The Linux arm64 release-profile integration test executables were built from `784327d179e9270fcdee44f356a4cda4c08f9e85` with `cargo test --locked --release --no-run --test durability --test object_store_faults`. The selected invocations below ran with `AWS_REGION=ap-southeast-2` and distinct children of the approved run prefix.

| Invocation | Live S3 result |
| --- | --- |
| `durability --exact real_s3_kill_at_all_three_boundaries --ignored --nocapture` | Passed in 82.09 s. Neither row replayed when killed before durability. Both replayed when killed after the durable frontier and when killed after the observed reply. |
| `object_store_faults --exact real_s3_delayed_and_failed_wal_puts --ignored --nocapture` | Passed in 29.70 s. A delayed PUT held the frontier. The replacement recovered the first acknowledged value and excluded the write that failed before reaching S3. |
| `object_store_faults --exact real_s3_lost_wal_put_response --ignored --nocapture` | Passed in 24.40 s. S3 held the WAL object before acknowledgement. SlateDB reconciled the conditional retry, and the dependent `MGET` waited. Both values were recovered. |

The `durability` executable SHA-256 is `badf9f6c7f1b8498d2f8175e895ccf2e2c84eab2dbf29f0477e44f1d50f091b6`. The `object_store_faults` executable SHA-256 is `2526bd229bd0628f3a9f704cddce7723c3a04048b71ebd61a5b5afb48edf64d3`. [Raw provider and fault output](cloud-preview-live-s3.txt)

### Live S3 qualification smoke

The qualification harness at `0c5fa0d` used the same release daemon, 100 ms WAL flush, 8 MiB cache, two clients and 1 KiB values. It ran from Docker Desktop against Sydney S3. The run exited 0 as characterization. It verified fenced-writer takeover through the fixture route. A checkpoint restore into a sibling prefix returned the same binary data and absolute expiry. One cold GET read an uncached SST data block with an S3 range read. Redis CLI 7.0.15, redis-py 6.4.0, go-redis 9.12.1, and redis-rs 0.32.7 passed authenticated RESP2 and RESP3. The S3 workload session stayed out of the Redis client subprocesses.

```sh
python3 scripts/qualification.py --binary /candidate/kvslated --s3 --tls --client-smoke \
  --count 10 --clients 2 --cold-samples 1 --cache-mib 8 \
  --retired-generations 4 --retired-fields 16 --settle-ms 3000 \
  --ttl-ms 2000 --ttl-refreshes 2 --ttl-value-bytes 4096 \
  --read-price-per-1000 0.00044 --write-price-per-1000 0.0055
```

All 20 measured workload reads and 20 writes succeeded. The fixture route handoff took 9.337 s. Crash reopen through the first validated read took 15.818 s. Checkpoint copy through verified restore took 32.976 s. Read and durable-write p99 were 429.807 ms and 889.896 ms. The single verified cold read took 320.843 ms. These are smoke results for the Docker-to-Sydney path.

The backlog check found zero retired jobs and zero expired index rows. The restored prefix grew from 5 to 32 WAL objects and from 1 to 2 SST objects. The storage recorder counted three GC listings, zero GC deletes, and zero compacted bytes. The 54-command measurement counted 70 GET errors without status codes. The estimated request cost was USD 3.9315 per million commands for that measured workload and excludes other phases and charges. Representative compaction, physical GC and deployed performance remain open. [Raw live workload report](cloud-preview-live-s3-workload.json)

A three-SET/GET diagnostic on the same release used `RUST_LOG=slatedb::retrying_object_store=debug,kvslated=info`. It counted 30 GET errors after readiness and logged 30 corresponding `NotFound` responses. Eleven were under the manifest path. All six client replies were correct. This reproduces the error-counter pattern with missing objects. The initial smoke report aggregates error statuses and cannot classify each of its 70 calls. [Raw diagnostic and teardown output](cloud-preview-live-s3.txt)

### Teardown and spend

Cleanup used `aws s3api list-objects-v2` and `delete-objects` with the expected bucket owner and only keys beneath the run's initially empty UUID prefix. It removed 226 objects after the suite and 14 after the diagnostic. Final listing of that prefix confirmed zero objects and zero incomplete multipart uploads. The post-run `aws freetier get-account-plan-state` still showed the active Free Plan and USD 100 in available credits. Final billed usage has yet to be reconciled.

For the AWS run, use the approved qualification profile to scope temporary credentials to the test subprocess. First run `kvslated inventory` and `kvslated probe-conditional-create` with the release executable under the approved scratch prefix to verify signed listing and writing. Then run the ignored S3 cases and retain the provider logs, qualification report and pre/post-churn storage inventory. [AWS CLI credential export](https://docs.aws.amazon.com/cli/latest/reference/configure/export-credentials.html)

```sh
python3 scripts/with-aws-session.py PROFILE cargo test --locked --release --test durability --test object_store_faults real_s3_ -- --ignored --nocapture
python3 scripts/with-aws-session.py PROFILE python3 scripts/qualification.py --binary /work/artifacts/kvslated --s3 --tls --client-smoke --pinned-redis-cli --count 10 --clients 2 --cold-samples 1
```

## Local deployment and workload rehearsal

The [systemd service package](../runbooks/systemd.md) sets explicit resource limits and leaves restart under operator control for single-writer handoff. `systemd-analyze --man=no verify /etc/systemd/system/kvslated.service`, `shellcheck`, and `sh -n` passed in Debian 12 arm64 with systemd 252. A network-disabled fixture confirmed the launcher rejects a missing S3 bucket and an empty credential. It passed the provisioned password and TLS paths to the daemon environment and preserved command arguments. `readelf -d` and `readelf -V` showed both release binaries link `libgcc_s.so.1` and reference glibc symbols through `GLIBC_2.34`. These checks validate the local packaging and launcher contract. The unit still needs to run on the target host with the workload role and private route.

```sh
python3 scripts/qualification.py --binary /work/artifacts/kvslated --tls \
  --client-smoke --pinned-redis-cli --count 8 --clients 2 --cold-samples 2 \
  --cache-mib 8 --retired-generations 4 --settle-ms 1500
```

Exit 0. All four pinned clients passed authenticated RESP2 and RESP3 through the release daemon's TLS listener. The clients were redis-cli 7.2.17, redis-py 6.4.0, go-redis 9.12.1 and redis-rs 0.32.7. The Linux run identified an OpenSSL default that issued a self-signed server certificate with a CA constraint. The fixture now signs a separate server certificate with an ephemeral CA. The client smoke, recovery, and budget checks passed on rerun.

The 43-command local observation recorded 12.246 ms warm-read p99, 13.294 ms durable-write p99, and 42.870 ms crash reopen. The checkpoint found zero remaining retired jobs and expired index rows after the tested settle interval. The two first reads after reopening were local samples. Physical S3 fetches, regional performance and billing remain unmeasured. [Raw local qualification report](cloud-preview-linux.json)

The follow-up `python3 scripts/qualification-check.py` passed against the same Linux arm64 executable. The harness measured 33.891 ms from local route withdrawal to the first validated read. Crash recovery took 32.895 ms from replacement launch to the first validated read. Materializing the checkpoint took 12.356 ms. Starting the restore and verifying the binary data and absolute expiration took 45.743 ms. The mixed workload validated 16 reads and 16 writes in 113.748 ms, or 281.322 successful commands per second, including client connection setup. These are single-run local observations with fixture limits. The serving prefix inventory grew during the workload. GC issued three list calls and zero deletes. The run records no evidence of physical reclamation on S3. [Raw local workload report](cloud-preview-local-workload.json)

The test fixture sent a rejected reply, two correct replies, and closed a pipelined write before its last reply. The harness counted one rejection and one unanswered request while keeping both correct samples. A zero-failure budget rejected that outcome. A budget allowing the two failures accepted it until the test introduced an incorrect data reply, which always fails the budget. Independent backup duration is collected only when the separate bucket is configured. The real deployment still has to prove restore access with credentials that cannot read the source.

### Separate backup verifier

Commit `cadc400` adds `--backup-verifier-profile` without changing the release binaries. The writer must successfully list and read the synthetic source probe. The backup session must receive `AccessDenied` for both listing the source prefix and reading that same object. The harness then reopens the backup using that same session and checks the expected string, hash field and absolute deadline. The `independent_backup_restore_ms` budget reports missing evidence when the run only exercises a cross-bucket reopen under the writer's credentials.

`python3 scripts/qualification-check.py`, `python3 scripts/backup-check.py`, and `python3 scripts/tls-check.py` exited 0 on Linux arm64 using the release from `784327d`. The qualification test simulated both denials and checked that successful source reads and expired sessions fail. It also confirmed that the subprocess receives the verifier environment while other children keep the writer environment. The raw log is `target/cloud-preview/backup-role-linux.log`. See the subsequent [live independent backup](#docker-handoff-and-independent-backup).

### Cold-read evidence

With the old binary, both first reads returned the expected bytes. The new harness found no physical-read evidence. It exited 1 with a cold-read budget. The instrumented binary encountered a second case. With a small restored data set and an 8 MiB cache, the startup data was available to all eight first reads. The cold-read budget correctly reported missing evidence.

The fixture correction in `2bed2aa4dcbc18868b8fd86294b3e7ffd52e04ec` seeds a separate prefix with 32 padding keys and one sampled key. Runtime sources and dependencies are identical to `784327d`. The test kept the 8 MiB cache and the main workload had zero extra seed keys. The following command exited 0 using a local fixture budget of `{"cold_read_p99_ms":5000}`. Each of eight fresh-process samples recorded one uncached SST block and one database object-store range read. The local p50 was 0.398 ms and the p99 was 3.276 ms, with diagnostic logging enabled. This proves the harness observed backing-store fetches through the local adapter. The S3 path and the adopter's budget remain pending. [Raw cold workload report](cloud-preview-cold-workload.json)

```sh
python3 scripts/qualification.py --binary /work/artifacts/kvslated --tls \
  --count 8 --clients 2 --cold-samples 8 --cache-mib 8 \
  --retired-generations 4 --settle-ms 1500 --budget /work/cold-budget.json
```

The combined pinned-client and cold-budget smoke passed with `--client-smoke --pinned-redis-cli --count 2 --clients 1 --cold-samples 2 --cache-mib 8` on the same binary. All four pinned clients passed RESP2 and RESP3 over authenticated TLS. An earlier attempt timed out running a Docker-host-network Redis CLI request. The successful retry and its JSON report are in `target/cloud-preview/candidate-784327d/linux-cold-pinned-retry.log` and `target/cloud-preview/candidate-784327d/linux-cold-pinned-retry.json`.

## Docker handoff and independent backup

December 15, 2026. A clean Linux arm64 release build of `84d2159` ran in Docker Desktop against Standard S3 in Sydney. `kvslated` SHA-256 was `a36acad818ebea8c81554f1f39af1065249fdd30bc6d29bac2d96d210b62fc3c`. The writer used 100 ms WAL flush, an 8 MiB cache, the default zero snapshot-read slots, and a disposable prefix of `BUCKET`. Temporary AWS credentials and the scratch Redis password entered each container over standard input. The TCP route used loopback-only published ports and certificate-verified TLS. Each writer invocation had a distinct container and fresh local state.

| Check | Observed result |
| --- | --- |
| Withdraw the old writer | The established client path closed and the route rejected a fresh connection in under 1 ms. The old container stopped cleanly 4.05 s after withdrawal began. |
| Publish the replacement | The direct and routed TLS checks returned the acknowledged binary string and hash field with the exact expiry deadline. The routed checks completed 14.29 s after withdrawal began. |
| Recover after SIGKILL | A fresh container reopened the same S3 prefix and verified the binary values and exact deadline in 7.73 s from launch. |
| Restore into a separate bucket | The writer copied the checkpoint into a private SSE-S3 bucket and a fresh container opened it under a dedicated role. The writer read the source probe. The backup role received `AccessDenied` when it listed the primary prefix or read the same probe. Copy and verified reopen took 33.35 s. |

The first attempt started the daemon when the launcher omitted the conditional-create subcommand. The operator stopped it, removed its scratch objects, bucket and role, and retried with a fresh prefix. After the successful run, cleanup removed 33 primary objects, 19 backup objects, the temporary backup bucket, the verifier policy and the verifier role. Both run prefixes were checked for leftover objects and multipart uploads.

The measurements cover local containers and the Docker-to-Sydney path. The [EC2 rehearsal](#ec2-private-route-and-workload-role) verifies the deployed route and workload role separately. [Docker rehearsal report](cloud-preview-docker-handoff.json)

## EC2 private route and workload role

December 15, 2026. The Linux arm64 `84d2159` release ran under the repository systemd unit on two Amazon Linux 2023 instances in `ap-southeast-2a`. A third instance hosted HAProxy 3.0.31 on its private address. The test client ran on a fourth instance. Client TLS passed through HAProxy to the server, with certificate and hostname verification. Security groups allowed client-to-router and router-to-writer traffic on TCP 6379. The network blocked a direct TLS connection from the client to the writer.

Both writers used EC2 instance profiles with IMDSv2 required. The workload role accessed the run's dedicated S3 prefix and read the bootstrap artifact. S3 denied access to a prefix outside the run scope. It also denied list access to the writer prefix for the router and client roles. The old writer acknowledged a binary string, a binary hash field, and an absolute expiry deadline through the private route.

HAProxy disabled the old backend and closed its established TLS session while the old service was still active. During withdrawal, the route blocked new Redis connections. After the old service exited, the new host opened the same S3 prefix for the first time and passed a direct TLS data probe. The private route then served the exact acknowledged values and deadline from the replacement. The handoff took 28.17 s from withdrawal dispatch through the routed verification, including operator SSH commands and intermediate checks. Session closure was confirmed after 3.98 s. Starting the fresh writer and completing its direct verification took 4.46 s.

The project rejected managed Network Load Balancer creation and Systems Manager Run Command. EC2 Instance Connect Endpoint became ready after the rehearsal's provisioning timeout. Its endpoint, security group and newly created service role were removed. The successful run used a disposable SSH key and one operator IPv4 source rule for management. Redis traffic stayed on the private route. Cleanup terminated all four instances, removed 22 S3 scratch objects and confirmed that no tagged volumes, security groups, keys, roles or instance profiles remained. The evidence covers this single-zone qualification topology. [EC2 rehearsal report](cloud-preview-ec2-handoff.json)

## Synthetic preview qualification

The remaining checks used Linux arm64 release binaries from `84d2159` and the same single-zone private HAProxy and EC2 instance-role topology. `kvslated` SHA-256 was `a36acad818ebea8c81554f1f39af1065249fdd30bc6d29bac2d96d210b62fc3c`. `kvslate-migrate` SHA-256 was `05811dfa0833757793050b75fee3206fc7af6619760a053adc7a4ad15c251a8a`. The lockfile SHA-256 was `a0dc436c823917a7f45b515ab00d69add6e7aff8979d94b401a0335fc95544b6`. The rehearsal used an approved disposable `REDACTED_PREFIX*` prefix in the Sydney Standard S3 bucket. The project owner approved up to USD 1 in credits for the synthetic checks and teardown. Local formatting, Clippy and 24 Rust tests passed.

The current Linux release tests passed on live S3. They tested delayed and failed WAL PUTs and a lost successful WAL PUT response. SIGKILL replay passed at all three boundaries. The current binary independently passed conditional create and fenced a paused writer through a TLS fixture using the EC2 workload role. The private HAProxy route also passed a planned withdrawal and fresh-host handoff in 32.05 s. All four clients passed authenticated RESP2 and RESP3 through that route. The clients were Redis CLI 7.2.17, redis-py 6.4.0, go-redis 9.12.1 and redis-rs 0.32.7. The first client invocation exposed a missing authority key identifier in the scratch server certificate. The retry used a strict-validation fixture certificate.

The format 1 binary from `51bafff` refused the upgraded S3 prefix after a successful format 2 collection write and SIGKILL. A fresh S3 prefix restored from checkpoint `REDACTED_UUID` returned the old binary string, hash field and pre-upgrade value. The format 2 collection was absent and the absolute hash expiry was unchanged. Materialization and verification took 2.45 s under the writer instance role. [Format rollback drill](../runbooks/systemd.md#backup-and-rollback-drill)

The workload used four clients, pipeline depth four, 1 KiB values, an 8 MiB cache and a 100 ms WAL flush. Each run attempted 640 warm reads and 640 durable writes over the private route. The two characterization runs completed at 67.32 and 56.02 commands/s with zero failed or rejected requests. Warm-read p99 was 305.61 and 406.01 ms. Durable-write p99 was 409.89 and 414.58 ms. With the EC2 workload role, the separate cold probe observed all eight uncached SST fetches and their S3 range reads. The p99 was 31.18 ms. The service sampled 20.93 MiB RSS after load. An offline checkpoint included one overdue TTL row. Reopening the writer and allowing five seconds of active sweeping produced zero overdue expiry rows and zero retirement backlog. The service's S3 request estimate was USD 1.0776 per million published commands for the measured process activity, excluding storage and compute.

The fixed provisional rerun preserved the client count, pipeline depth, value size, cache and flush interval. Its two private-route runs had zero failed or rejected requests. One warm-read p99 was 1,028.25 ms, and the durable-write p99 values were 1,320.71 and 1,137.16 ms. All eight repeated cold samples had a backing-store fetch and the cold p99 was 29.29 ms. The rerun missed the proposed 500 ms warm and 600 ms durable-write ceilings and met the proposed 100 ms cold ceiling. The engine queue p99 upper bound was 500 ms. The execution bound was 1 ms. The durability bound was 250 ms.

The paired fresh-prefix comparison changed the flush interval from 100 ms to 50 ms and held the workload and cache constant. Across both runs at each setting, the worst warm-read p99 fell from 308.41 ms to 207.81 ms. The worst durable-write p99 fell from 410.54 ms to 214.92 ms. The request estimate rose from USD 1.0087 to USD 1.1950 per million observed command samples. Reopening the same 50 ms prefix brought the worst warm and durable-write p99 back to 1,074.25 and 1,335.46 ms. Those runs had zero failed requests and recorded 4,613 object range calls, compared with zero in the fresh-prefix runs. The queue upper bound rose from 2.5 ms to 500 ms. The flush change failed the provisional reopen gate. [Provisional budget](cloud-preview-provisional-budget.json)

The churn driver acknowledged six rounds that submitted 432 MiB of values. The operator listed Standard S3 before and after the default GC cycle. WAL objects fell from 291 to 42. Manifests fell from 11 to 4. Compaction records fell from 8 to 1. After the check, the operator removed the scratch prefix. Decoding the retained metadata with SlateDB 0.18.1 showed one completed four-input compaction with four output SSTs. The published manifest advanced from zero to one sorted run. The retained SST count grew from 10 to 11 as compaction and the final memtable flush produced new tables. This run proves compaction and physical WAL and metadata reclamation. A bound for obsolete SST retention remains unmeasured. The original churn wrapper hit a keyword-argument error while formatting metrics after it had verified the last acknowledged values. The S3 listings and retained metadata provide the storage evidence independently.

The temporary S3 CloudWatch prefix filter reported 4,598 requests over three published one-minute periods, including 4,144 GETs and 302 PUTs. The same periods counted 1,486 4xx responses across the rehearsal subprefixes. A focused current-build probe verified all six client replies and traced 18 `NotFound` events, including 13 under manifests. It also observed other object-store events without classifying their status. The filter covered several drills, so its provider counts verify request activity without attributing billed usage to one workload. The provider filter was removed. The final AWS bill and per-workload charge attribution are still pending.

The EC2 client host tested the pinned Kvrocks 2.17.0 source and the target. It used a loopback TLS bridge to the private HAProxy endpoint. Inspection took 0.48 s. Copy took 112.00 s. Verification took 103.06 s before SIGKILL. It took 103.06 s after fresh S3 reopen. Both comparisons matched 1,000 keys exactly, including 500 expiring records and the 642-field hash. The quiesced rehearsal took 351.03 s through return to the source before target-only writes. A separate two-key fixture verified exact short deadlines and subsequent absence on both endpoints. Extrapolating the full 1,000-key pause gave about 9.75 hours for 100,000 keys, beyond the temporary deployment window. The extrapolation is a planning estimate. [Quiesced copy runbook](../runbooks/KVROCKS_MIGRATION.md#quiesced-copy)

All four live instances were terminated. A batched cleanup removed 3,397 scratch objects after the original teardown reached S3's per-request deletion limit. Final inventory showed zero objects and zero incomplete multipart uploads in the run scope. The operator also verified that no tagged instances, volumes, security groups, key pairs, roles or profiles remained. [Qualification evidence](cloud-preview-synthetic-rehearsal.json)

## Reopen regression and storage qualification

December 15, 2026. The baseline was `84d2159`. The patched Linux arm64 release daemon kept the same toolchain, lockfile and storage format. It enables SlateDB block caching for the bounded expiry-index and retired-generation-index scans and records the time spent on each maintenance pass. The regression test reopens a database containing immutable index tombstones. Before the fix, an additional idle pass fetched four more SST ranges. With the fix, subsequent passes reused the cached blocks after the first fetch. Formatting, Clippy with all features, all 25 local Rust tests, and the Python qualification harness checks passed.

The patched daemon passed all three live S3 crash cut points, delayed and failed WAL PUTs, and recovery from a lost successful WAL PUT response. The EC2 writer role passed conditional create and paused-writer fencing. Private TLS handoff verified binary values and exact expiry on a fresh host in 32.71 s. All four pinned clients passed RESP2 and RESP3 through a dedicated private listener on the same HAProxy host. The format 1 binary rejected upgraded storage and reopened a pre-upgrade checkpoint with the exact expiry in 2.54 s. A separate Docker rehearsal copied and reopened a backup in 23.53 s using a verifier role denied source listing and object reads. A subsequent check confirmed the backup bucket and verifier role were deleted.

The churn driver acknowledged six rounds that submitted 432 MiB of values. Decoding the live S3 metadata showed four input SSTs replaced by four output SSTs. The input SSTs were reachable through a compactor checkpoint until it expired. The instance poll found that all four old SSTs disappeared 20 minutes and 14 seconds after churn began. The run also removed 257 WAL objects, 11 manifests and seven compaction records. A fresh S3 listing confirmed all four input SSTs were gone and all four output SSTs remained. This removed 267,460,591 bytes of obsolete SSTs. The SSH command lost its transport after recording the final poll. A separate fresh daemon reopened the same prefix and verified all 192 current values byte for byte in 6.62 s. The elapsed time is scoped to the tested churn.

An instrumented reopen accounted for 39 SDK GET error increments as 20 HTTP `404 Not Found` responses and 19 HTTP `304 Not Modified` responses. All 14 checked client commands returned the expected replies, and the trace recorded zero retries. S3 uses `304` for conditional GETs when the condition indicates the object has not changed. [S3 GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

The patched daemon and rebuilt importer also repeated the local 1,000-key Kvrocks rehearsal. Both comparisons matched all records before and after SIGKILL. The local quiesced copy, verification and recovery interval was 6.70 s. The earlier 351.03 s AWS migration pause remains the measured cloud result.

### Paired reopen workload

Four complete pairs ran on the same Sydney Linux arm64 writer and private HAProxy TLS route. The order alternated baseline first and patched build first. Each side used a separate prefix seeded by the patched daemon and reopened with the indicated binary. The baseline daemon from `84d2159` had SHA-256 `a36acad818ebea8c81554f1f39af1065249fdd30bc6d29bac2d96d210b62fc3c`. The patched daemon had SHA-256 `03053caf5a84c178429eadf77e8d5a3ff8debfb4a13f25f5b4329d4bd0b0cb7d`. Its source patch matches commit `3c3a9ea` byte for byte. The patch and importer SHA-256 values are in the raw report. The fifth pair was excluded after the baseline SSH session timed out before returning measurements. The operator ended the deployment to release EC2 capacity for the pilot.

Each side used an 8 MiB block cache, 100 ms WAL flush, four clients, pipeline depth four and 1 KiB values. For each run, the zero-client observation deliberately waited two seconds before stopping the daemon. Counts include the surrounding time from readiness to shutdown. A second fresh process served two batches of 640 reads and 640 writes. The table reports the median and range across runs. The warm-read and durable-write entries use the worse p99 of the two batches in each run.

| Measurement | Baseline | Patched build |
| --- | ---: | ---: |
| Warm-read p99, ms | 961.2 (712.8–1,017.7) | 401.8 (303.4–407.9) |
| Durable-write p99, ms | 1,186.0 (1,098.2–1,243.8) | 413.9 (410.1–417.3) |
| Engine queue p99 bucket upper bound, ms | 500.0 (500.0–500.0) | 5.0 (5.0–5.0) |
| S3 range reads before any client commands | 228 (204–319) | 11 (10–11) |
| S3 range reads during the reopened workload | 5,064 (4,409–9,771) | 24.5 (19–26) |
| Estimated S3 requests, USD per million published commands | 1.82 (1.71–2.64) | 1.00 (0.94–1.19) |

The patched build passed the fixed synthetic limits in 8 of 8 measurements. The latency limits were 500 ms for warm reads, 100 ms for physical cold reads and 600 ms for durable writes. The budget allowed zero failed requests and zero engine rejections. Eight cold probes used a separate EC2 loopback fixture and each read an uncached SST block from S3. Their p99 was 32.49 ms. The checked workload checkpoint had zero overdue expiry rows and zero retired jobs. The limits remain provisional for an adopter workload.

For pair 4, CloudWatch counted 6,299 GETs, 28 HEADs and 926 PUTs on the baseline prefix, and 669 GETs, 28 HEADs and 951 PUTs on the patched prefix. Applying Sydney S3 Standard request prices to those counts gives USD 0.007877 and USD 0.005537, respectively. Each prefix filter includes seeding and reopen, while the SDK estimate uses the reopened writer from ready through close. CloudWatch delivery is best effort. These are list-price estimates for the counted requests, with storage, IP addresses and compute charged separately. [S3 request metrics](https://docs.aws.amazon.com/AmazonS3/latest/userguide/cloudwatch-monitoring.html#best-effort-cloudwatch-metrics-delivery) · [Sydney S3 price list](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/ap-southeast-2/index.json)

To reproduce the pairs, use the [systemd service](../runbooks/systemd.md) with the role-backed S3 settings above. Seed each new prefix over TLS with the same load driver from [qualification.py](../../scripts/qualification.py). Use 160 commands per client per operation. Set 2,500 ms expiry on each load write. Use 25 TTL refreshes on a 32 KiB value. Use 24 retired hashes with 32 fields. Allow five seconds of live expiry and reclaim, stop the writer and check that the prefix contains SSTs. Reopen once with zero clients and retain the ready and closed metrics. Use another fresh process for the timed replay. Retain the per-component SlateDB counters, client outcomes and original binary hashes before deleting the prefix.

The auxiliary writer was terminated after its recovery checks finished. After the paired runs, the benchmark operator shut down the three serving instances. The operator found no remaining instances, volumes, security groups or key pairs in the run scope. The check also found no IAM roles, profiles, S3 objects, multipart uploads or request metric filters. [Raw paired qualification report](cloud-preview-reopen-qualification.json)

## Local migration rehearsal

```sh
python3 scripts/kvrocks-migration.py --keys 1000 --cache-mib 8 \
  --importer /work/artifacts/kvslate-migrate --daemon /work/artifacts/kvslated
```

Exit 0 against the digest-pinned Kvrocks 2.17.0 fixture. All 1,000 records matched before and after SIGKILL, including 500 exact absolute expiration deadlines and a 642-field hash. The fault and short-deadline cases exercised rejected records, lost acknowledgements, incomplete hashes and expiry between hash write and expiry assignment. The source and target each passed the pinned redis-py smoke. Inspection took 1.408 s and copy took 6.260 s. Verification took 1.158 s before SIGKILL and 1.260 s after the replacement became ready in 0.075 s. The measured local quiesced copy, verification and recovery window was 8.920 s. The raw log is `target/cloud-preview/linux-migration-1000.log`. The earlier [100,000-key local rehearsal](kvrocks-migration.md#100000-key-run) was a separate build and run.

## Migration write-pause attribution

The original Sydney 1,000-key rehearsal froze writes for 351.033 s. Copy took 111.996 s, the two exact verifications took 103.059 s each, and SIGKILL, reopen and republish took 23.983 s. The two final reads took 0.028 s. The remaining 8.908 s was outside those timers. The 0.475 s source inspection ran before the freeze. The original cloud run timed copy as one stage, so its individual source walks and durable acknowledgement waits were unmeasured. [Original rehearsal](cloud-preview-synthetic-rehearsal.json)

A local Linux arm64 reproduction used the same 1,000-key fixture, the `3c3a9ea` daemon, an 8 MiB cache, a 100 ms WAL flush and the original certificate-verified TLS relay. Copy took 114.191 s. Source preflight took 0.747 s and the second source walk, including request preparation, took 1.481 s. The importer spent 111.933 s waiting for 1,102 write acknowledgements. The serial target connection allows one operation in flight, so each write generally waits for another WAL flush even when its request arrives in a pipeline.

In a separate local run, verification through the original relay took 86.506 s before SIGKILL and 86.605 s after a 0.086 s reopen. The target walks took 85.738 s and 85.847 s, and the source walks took 0.760 s and 0.752 s. With `TCP_NODELAY` on the relay sockets, those verifications took 1.060 s and 1.098 s. All four comparisons matched 1,000 records, including the binary 642-field hash and 500 absolute deadlines. A contiguous run through the asyncio relay with `TCP_NODELAY` disabled took 207.395 s from copy through reopened verification, with exact matches in both comparisons. The local runs reproduced the write and relay delays. Their totals varied with the relay and exclude the EC2 route operations.

A focused read-only probe isolated the importer-facing relay socket. A pipelined `TYPE` and `PEXPIRETIME` pair took about 41 ms at both 100 ms and 1 ms flush intervals. Enabling `TCP_NODELAY` only on the relay socket facing the importer reduced the 100 ms case to 0.150 ms median. Enabling it only on the writer-facing socket left the median at 41.421 ms. The engine trace saw zero sequence gaps across 192 commands at each flush setting, and the longest observed durability wait was 22 microseconds. The first small reply left data unacknowledged on the relay socket, so Nagle held the next reply until Linux sent its delayed ACK. The importer reads metadata both before and after each record, which accounts for about 82 s per 1,000-key verification at this delay. A read observing a pending write still waits for that write's durable sequence. With the last import acknowledgement already received, verification uses durable snapshots and incurs no flush-per-read cost. [Linux TCP socket options](https://man7.org/linux/man-pages/man7/tcp.7.html)

The copy timings favor bounded target workers. The frozen export on `kvrocks-capture` at `e0b24b5` removes repeated source walks. The two source-walk stages in the measured copy took 2.228 s combined, and acknowledgement waits took 111.933 s. `copy SOURCE TARGET --workers 4` sends the current batch to four target connections before draining replies. Each record, including all commands for a hash, set or list and its expiry, stays in order on one connection. All connections share a ceiling of 32 queued commands and 2 MiB of packed requests. The one-worker `copy` and independent `verify` remain available. An incomplete or unexpected acknowledgement fails the attempt and leaves staging isolated for a fresh-prefix retry.

### Controlled worker comparison

Five local pairs alternated the order of one and four target workers. Both modes used the same rebased release artifacts, fixture, 100 ms flush, 8 MiB cache and certificate-verified relay with `TCP_NODELAY`. Every copy acknowledged 1,102 write commands. Each run verified all 1,000 records before and after SIGKILL. Times show median and range.

| Measurement | One worker | Four workers |
| --- | ---: | ---: |
| Copy | 114.493 s (114.124–114.590) | 34.101 s (34.033–34.356) |
| Send and wait for durable replies | 112.243 s (111.750–112.288) | 31.728 s (31.665–31.788) |
| Copy through reopened verification | 117.059 s (116.885–117.625) | 36.426 s (36.367–36.622) |

The first four-worker TLS trial ended on an incomplete connection before copy. The measured pairs used an asyncio TLS relay after that interruption. Separate fault tests dropped an acknowledged hash chunk, confirmed the isolated stage contained only part of that hash, and required a fresh prefix. They also verified a multi-command hash, binary set, and ordered binary list kept their expiries and connection affinity. All 147 records matched before and after SIGKILL in that mixed fixture. Clippy passed with warnings denied on the release importer.

### Sydney rerun

The 1,000-key private-endpoint rehearsal used Linux arm64 release artifacts from `5675245`, rebased onto the merged LunaTV changes at `b958c1f`. A subsequent documentation-only rebase preserved the tested source tree and lockfile. The rehearsal kept the 8 MiB cache and 100 ms WAL flush. The importer reached the writer through a certificate-verified, `TCP_NODELAY` relay and private HAProxy. A probe from the VPC client confirmed it could not reach the active writer directly. The quiesced interval fell from 351.033 s to 67.000 s, an 81% reduction. All 1,000 records, including 500 absolute expirations and the 642-field binary hash, matched before and after SIGKILL and reopen of the same S3 prefix.

| Stage | Previous run | Four workers and corrected relay |
| --- | ---: | ---: |
| Copy | 111.996 s | 35.786 s |
| Verification before reopen | 103.059 s | 2.443 s |
| SIGKILL, reopen and private republish | 23.983 s | 22.552 s |
| Verification after reopen | 103.059 s | 2.367 s |
| Verified target and source reads | 0.028 s | 0.029 s |
| Remaining orchestration in the pause | 8.908 s | 3.823 s |
| Complete quiesced interval | 351.033 s | 67.000 s |

The new copy spent 2.793 s in preflight, 0.751 s walking the source again and 32.143 s sending requests and waiting for all 1,102 target acknowledgements. The target verification walks took 1.973 s before reopen and 1.883 s after reopen. The additional 2.640 s source inspection ran before the pause. The four-worker comparison and the relay probe isolate the two improvements locally. The Sydney comparison combines both changes and preserves the durable reply rule.

The separate short-deadline run verified both absolute deadlines and found both keys absent after expiry. Teardown terminated all four EC2 instances and removed 354 scratch S3 objects, the attached volumes, roles, profiles, security groups and key pair. The independent inventory found zero remaining objects or incomplete multipart uploads. The final AWS bill has yet to be reconciled. [Timings, release hashes and teardown evidence](cloud-preview-migration-write-pause.json)

## Billing reconciliation

On December 15, 2026, the Free Tier API showed the project identity on an active Free Plan with available credits. `GetFreeTierUsage` returned no offer-usage rows. Those observations establish credit availability. Gross usage for the December 15 drills is pending AWS's billing refresh. The qualification operator can reconcile it from **AWS Settings → Billing → Cost by project → PROJECT → Inspect costs** once the drill day appears. Capture the Sydney EC2, storage, networking, and S3 usage before credits. The project total also contains activity from other runs on that date, so attribute individual drill costs only where the billing detail supports it. [Free Tier usage](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/tracking-free-tier-usage.html) · [Project billing](https://docs.aws.amazon.com/accounts/latest/reference/view-billing-information.html) · [Cost Explorer refresh](https://docs.aws.amazon.com/cost-management/latest/userguide/ce-exploring-data.html)

## Outstanding preview gates

| Milestone | Status and next action |
| --- | --- |
| 0. Candidate and AWS access | The operator verified the patched Linux arm64 release artifacts and the scoped Sydney writer role. Commit `3c3a9ea` matches the tested patch byte for byte. The audit records the artifacts and the lockfile digest. |
| 1. Provider semantics | Conditional create, WAL faults, all crash boundaries, and paused-writer fencing passed on Standard S3. The churn test verified physical SST, WAL and metadata reclamation and recovered all 192 live values. The focused diagnostic explained 39 GET counter increments. |
| 2. Deployed recovery | The patched build passed private TLS client checks, route withdrawal, fresh-host handoff, independent backup restore and format rollback. The [operator runbook](../runbooks/systemd.md#handoff-and-recovery) covers uncertain replies and recovery. |
| 3. Workload acceptance | The patched build met the provisional synthetic ceilings in 8 of 8 measurements. The release owner and adopter still need to agree on their workload and acceptance targets for latency, recovery, backlog and request cost. |
| 4. Migration | The 1,000-key private-endpoint rehearsal measured a 67.00 s write pause and verified exact values and deadlines before and after SIGKILL. The independent LunaTV staging rehearsal verified its eight application records. The application owner and release operator still need the actual adopter's pause budget and cutover and rollback approval. [Migration runbook](../runbooks/KVROCKS_MIGRATION.md#quiesced-copy) · [LunaTV staging](lunatv-pilot.md#sydney-staging) |
| 5. Release verdict | The evidence supports a synthetic preview of the measured scope. A release decision requires the accepted application workload and budgets. The application owner confirms a representative app and authorizes any live migration. |
