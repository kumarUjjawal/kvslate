# Kvslate cloud preview and first migration pilot

Run one supported standalone workload on a single Kvslate writer backed by AWS S3 in Sydney (`ap-southeast-2`). Qualify a specific build, measure its cost and operating limits, and rehearse both writer replacement and a Kvrocks migration before moving application traffic. The deliverable is a reproducible private preview with an evidence report and an operator runbook.

[PLAN.md](../design/PLAN.md) defines the database architecture. [KVROCKS_COMPATIBILITY_PLAN.md](KVROCKS_COMPATIBILITY_PLAN.md) defines the standalone migration contract. This plan starts from their implemented code at `6b8182e`. The first milestone checks for newer evidence so completed drills can carry forward when their build and deployment match.

The [remaining preview gates](../evidence/cloud-preview.md#outstanding-preview-gates) cover storage cleanup, recovery, workload measurement and migration rehearsal. The proposed [first application pilot](application-pilot.md) uses those results to evaluate one adopter's application in staging.

## Starting evidence

| Surface | Evidence available |
| --- | --- |
| Database | RESP2 and RESP3, authenticated TLS, strings and TTL, hashes, bounded scans, transactions, and the documented set, list, and sorted-set slices. Local evidence covers durable replies, delayed and failed WAL writes, crash boundaries, versioned storage, and writer fencing. `cargo test --locked` at `6b8182e` passed 18 tests. Two real-S3 tests and two subprocess fixtures were ignored in that invocation. [Implementation audit](../evidence/IMPLEMENTATION.md#plan-completion-audit) · [Command contract](../../README.md#redis-compatibility) |
| Operations | The repository has a manual S3 workflow and provider fault tests. It includes pinned client checks and a route handoff drill. It also includes backup and restore commands and a JSON budget evaluator. The repository's latest qualification record reports local results and leaves the AWS deployment gate open. [S3 qualification](../runbooks/s3-qualification.md) · [Provider workflow](../../.github/workflows/s3-qualification.yml) |
| Migration | The pinned Kvrocks 2.17.0 local rehearsal matched all 100,000 strings and hashes, including exact deadlines, before and after SIGKILL. The copy took about 545 seconds in the recorded debug run. Cached verification took about 182 seconds before the crash and 120 seconds after reopen in the later run. Treat those as separate observations for choosing test sizes. [Migration evidence](../evidence/kvrocks-migration.md#100000-key-run) · [Migration runbook](../runbooks/KVROCKS_MIGRATION.md) |

The initial workload is the existing **Session and profile store** fixture. It gives us a reproducible qualification target while an adopter's command inventory, data size, acceptable write pause, and service budgets are being selected. Label evidence collected with the fixture as a synthetic preview. A production migration claim requires the adopter's workload and acceptance.

## Milestone 0. Freeze the candidate and verify access

- Build `kvslated` and `kvslate-migrate` from an identified commit using the locked toolchain and the intended Linux architecture. Record the commit, build profile, artifact checksums, lockfile and on-disk format compatibility. Run the existing local regression and migration fault checks against those binaries. The qualification script currently resolves the debug daemon in its admin path. Let it accept an explicit binary path and pass the same binary to each child before collecting release-build evidence. [Qualification runner](../../scripts/qualification.py) · [Local regression commands](../../README.md#verify)
- Verify the CLI profile against the intended AWS project. In AWS Settings, confirm the selected Region. Check the qualification identity permissions. Use temporary credentials scoped to the test subprocess for local provider drills and a role for deployed compute. The CLI profile verifies operator access. Verify daemon access through its signed S3 adapter separately. [AWS project Regions](https://docs.aws.amazon.com/accounts/latest/reference/project-regions.html) · [AWS CLI credential export](https://docs.aws.amazon.com/cli/latest/reference/configure/export-credentials.html) · [EC2 workload roles](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html)
- Record the approved scratch resources, spending ceiling and teardown owner. Provision or identify the staging bucket and scratch prefix in `ap-southeast-2` so the access test can run. S3 request charges and storage depend on the Region and usage. Use the project's actual plan and credit balance when approving the run. [AWS project billing](https://docs.aws.amazon.com/accounts/latest/reference/view-billing-information.html) · [S3 pricing](https://aws.amazon.com/s3/pricing/)

**Exit gate.** The candidate passes local tests. The operator records the binary identity. A scoped identity can list objects and make a signed write to the approved scratch prefix. Local packaging and fixture work can proceed while AWS access is established.

## Milestone 1. Qualify the real S3 path

Use a private general-purpose S3 bucket with Standard storage for active qualification data. Use a separate private backup bucket in `ap-southeast-2`. Allocate unique test prefixes. Scope S3 operations to the writer, verifier and restore job. Include conditional object creation and updates. Include the cleanup operations that SlateDB uses. Keep active storage retention under SlateDB and use the approved cleanup policy for finished scratch runs. [AWS S3 permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html) · [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) · [SlateDB checkpoints](https://slatedb.io/docs/design/checkpoints/)

Run the existing real-provider tests and qualification harness from a host with AWS access. Supply the scratch `KVSLATE_S3_*` settings, `AWS_REGION`, and the separate Redis `KVSLATE_PASSWORD` as documented. Capture the parameters, provider response evidence and raw report for each run. A direct run can start before the optional GitHub Actions integration. Wire the existing workflow to the same test scope after a Git remote and an approved OIDC role are available. [S3 qualification commands](../runbooks/s3-qualification.md) · [GitHub OIDC for AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)

```sh
cargo test --locked --test durability --test object_store_faults real_s3_ -- --ignored --nocapture
python3 scripts/qualification.py --s3 --tls --client-smoke --count 10 --clients 2 --cold-samples 1
```

These commands establish provider behavior at small scale. Use the candidate binary path from milestone 0 and the measured workload from milestone 3 for the release verdict.

**Exit gate.** AWS S3 rejects duplicate conditional creation without changing the first object's bytes. Run the existing delayed and failed WAL PUT tests. Add a case that lets a WAL PUT reach the scratch bucket. Drop the success response before SlateDB receives it. This distinguishes rejection from an uncertain write outcome. Acknowledged batches replay in full, and no dependent reply escapes before its durable state. A paused writer loses write authority after takeover. Compaction and garbage collection make progress under representative churn. The local migration audit saw manifest and compaction GC updates rejected by the local filesystem adapter. Record S3 GC evidence separately and investigate sustained retained storage or provider errors before preview. [Local migration audit](../evidence/kvrocks-migration.md)

## Milestone 2. Prove the deployed service and recovery

1. Start the candidate on a small private Linux host in the project Region, backed by the qualified S3 configuration. Use a repeatable start configuration with workload credentials, authenticated TLS, bounded resource settings, and a stable private endpoint. Record the host, network placement, TLS trust setup and synthetic client location.
2. Exercise the pinned clients against that endpoint in the modes advertised for preview. Stop admission and withdraw the old endpoint during a writer handoff. Verify that existing client paths close. Verify that the replacement opens the same S3 prefix from an empty local disk. Verify that fencing prevents the old writer from acknowledging a mutation. Measure downtime through the first successful application request on the replacement.
3. Materialize a checkpoint into the separate backup bucket. With a backup-only identity, open the restored store. Verify the binary data and absolute expirations. Confirm that the same identity receives a denial from the source. Record elapsed time and the checkpoint boundary. Test the stored format upgrade on a disposable prefix. Test rollback with a checkpoint from before the format change. [Recovery runbook](../runbooks/checkpoint-restore.md)

**Exit gate.** The published clients work through the actual private endpoint. Three crash cut points retain every acknowledged write. Replacement and restore checks have their own captured timing and evidence. The runbook explains when a lost reply leaves an uncertain write and how operators avoid retrying it blindly.

## Milestone 3. Measure the operating limits

Run the qualification harness with the real deployment's cache, flush interval, client fan-in and pipeline settings. Start with small functional runs. Sample warm and physical cold reads. Sample normal writes and TTL refreshes. Include deletions that create reclamation work. Confirm object reads for the cold samples. Record sample counts and throughput. Repeat the load long enough to check whether the expiry and reclamation queues catch up. Report queue and durability time. Record admitted and rejected commands. Include p50/p95/p99 latency and memory. Record cache and compaction counters. Record provider requests, storage and estimated spend. Capture both deployed measurements and workload dimensions alongside the results. [Qualification budget fields](../runbooks/s3-qualification.md) · [SlateDB tuning](https://slatedb.io/docs/operations/tuning/)

Use provisional limits to bound characterization spend. Freeze a JSON acceptance budget after characterization and adopter review, then repeat qualification with it. The budget covers warm read, cold read and durable write p99. It covers failed and rejected workload requests. Include recovery and restore time. Include the oldest overdue expiry and reclamation work. Record the request cost. Record the workload size and concurrency for these measurements. Record restore time, cutover time and other measurements outside the harness budget separately where necessary. Validate request estimates against provider usage evidence. The actual AWS bill also includes storage, transfer and compute where applicable. [S3 pricing](https://aws.amazon.com/s3/pricing/)

If a gate fails, change one measured variable at a time. Start with existing flush and cache controls. After tuning, use a concurrent prototype if cold storage reads still account for most queue time. Before promotion, verify TTL ordering and multi-key atomicity. Verify crash consistency and durable replies. Retain the known-good build and its benchmark.

**Exit gate.** A repeated run on the release candidate meets the fixed workload budget. A characterization run with missing thresholds keeps its measurements and remains pending for acceptance.

## Milestone 4. Rehearse and cut over one migration

- Use the existing digest-pinned Kvrocks fixture and `kvslate-migrate inspect`, `copy`, and `verify` through the normal wire path. Route the importer through an authenticated private path to the deployed endpoint. Start at 1,000 keys. If the measured rate fits the approved time and cost, increase to the 100,000-key profile. Include a separate short-deadline case and a large paged hash. Record inspection, freeze and drain, copy, verification, reopen, and route-switch durations individually. [Migration runbook](../runbooks/KVROCKS_MIGRATION.md)
- The importer pipelines writes through one target connection, and the daemon executes them in order. Use measured remotely durable write throughput to forecast downtime. If the copy dominates the budget, prototype bounded parallel imports across disjoint keys. Keep each hash and its expiry update on one worker, hold staging isolated, and reject uncertain attempts. Any new mode reruns binary and TTL equality, lost-reply and partial-hash tests before a cutover uses it.
- Use the adopter's inventory to resolve command variants and limits before pausing writes. Verify every stable key, type, binary payload and absolute deadline, with separate accounting for observed expirations. Repeat verification after a fresh target opens the same S3 data. Rehearse returning traffic to the source before the first target-only write. Define ownership and reconciliation for a rollback after the target accepts writes.

**Exit gate.** The measured write pause fits the declared budget, and exact verification reports zero unexplained missing, unexpected or changed records before and after reopen. The selected client works with connection configuration changes alone. Record the pilot as a rehearsal until the adopter has approved traffic movement and rollback.

## Milestone 5. Record the preview verdict

Publish an operator-facing report alongside the release artifact and runbook. Include the tested commit and artifact hashes. Record topology and Region. Record client versions, command limits and size limits. Include restore and cutover results and measured budgets. Link to the raw evidence. Record a pass or failure for provider semantics, deployed recovery, workload performance and migration separately. Name an owner and next action for each outstanding gate. Use the pilot to choose the next priority. Consider migration throughput, a specific command gap, or faster writer replacement. Each larger compatibility or availability project starts from a reproducible adopter requirement.

**Exit gate.** An operator can reproduce the deployment and identify the evidence supporting each preview claim. The release verdict refers to the tested build, scope and budgets.

## Parallel execution

One owner runs the AWS qualification and owns the live scratch scope. Another can prepare the pinned release artifacts, add explicit binary selection to the harness, and check local migration replay in an isolated worktree. A third can prepare the real client workload and acceptance budget using the existing fixture and migration reports. Bring those lanes together before the measured provider run so storage, network, workload and binary settings agree.
