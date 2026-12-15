# Kvslate implementation run

## Local completion predicate

A real Redis client recovers acknowledged binary values after a process kill. A controlled WAL proves that writes, dependent reads and state-derived errors wait for recoverability. Redis 7.2.17 agrees with the declared string, TTL and hash transcript. Hash cleanup survives a kill and converges under the measured churn workload.

The project starts with only the [design plan](../design/PLAN.md). Expect four implementation units plus final integration checks. The design plan specifies the ordered executor and record format. Keep one transaction per command, use the committed snapshot and use the durable sequence for reply publication. Use the local filesystem provider for process-kill tests and an in-memory provider for controlled sequencing. These are high-rigor gates for persistence and ownership, with smaller unit checks for codecs and parsing.

## Checklist

- [x] Read the poteto-mode principles and frame the run.
- [x] Design the sequence and capture the empty-project baseline.
- [x] Verify SlateDB durability, fencing and replay before implementing the server.
- [x] Verify the RESP2 walking skeleton, including kill/restart, framing and bounds.
- [x] Verify strings, TTL and connection bootstrap against the reference and fault harness.
- [x] Verify hash atomicity, reclamation after restart and backlog catch-up.
- [x] Run integration checks and audit the decision trail.

## Baseline and gates

`cargo test --locked` exited 101 because the workspace had no manifest. The directory had no Git metadata. The installed Cargo reported Rust 1.95.0. The Docker daemon was reachable. No AWS CLI, AWS credential environment variables, shared AWS directory or test bucket configuration was present.

Commands and observations are appended below as each milestone exits. The decision trail is in the [decision log](../design/decisions.tsv).

### Milestone 0 — VERIFIED locally

- `cargo generate-lockfile --offline` pinned SlateDB 0.18.1 in Cargo.lock. `cargo test --locked --no-run` compiled with the pinned Rust 1.95.0 toolchain.
- `docker buildx imagetools inspect redis:7.2.17-alpine`, `docker pull "$(cat scripts/redis-image)"` and `docker run --rm "$(cat scripts/redis-image)" redis-server --version` resolved and ran the pinned Redis 7.2.17 image.
- The first two spike builds failed at the tagged `scan_prefix(prefix, range)` signature. The corrected `cargo fmt && cargo test --locked --test durability -- --nocapture` passed 3 tests. The fourth is the subprocess fixture invoked by the kill test.
- The paused WAL held write, read and empty-commit sequences until flush. The fixed snapshot kept value 1 while a newer point and range view saw 2. Both handle waits agreed with the watermark. A subscriber registered before flush and one registered after flush resolved. Close woke an outstanding waiter.
- Opening a replacement fenced the pending writer. SIGKILL at applied, durable and reply checkpoints yielded respectively neither row, both rows and both rows on reopen.

### Milestone 1 — VERIFIED locally

- `cargo fmt && cargo test --locked && cargo build --locked && python3 scripts/check.py skeleton` passed. The initial compile rejected an array passed to the marker writer. Passing a byte slice fixed it.
- The process test recovered acknowledged binary keys and values through TCP and through `redis-cli -x` after SIGKILL. It also checked a byte-fragmented request, ordered coalesced replies, malformed lengths, empty keys and values, and null bulk strings.
- Unit checks demonstrated that stalled socket writes hit the deadline and an exhausted 8 MiB admission budget rejects a write before application.

### Milestone 2 — VERIFIED locally

- `cargo fmt && cargo test --locked && cargo build --locked && python3 scripts/check.py strings` passed 83 typed cases against the pinned image, plus eight concurrent contenders, 200 increments and concurrent atomic MSET/MGET. The first builds exposed a borrowed watch guard in the maintenance loop. The closure watcher now drops the guard before returning to the select branch.
- A paused real SlateDB frontier held two increment replies, a subsequent GET, a failed SET NX and a state-derived WRONGTYPE until flush. The type error fixture seeded hash metadata before entering the executor.
- The injected clock test observed PTTL 0 at equality and nearest-second TTL rounding. Explicit expiry deleted the key at equality. The test found that keys became invisible before sweeping. A backward clock step across reopen exposed a key as documented. The TCP process test preserved a live TTL and hid an expired key after SIGKILL.
- Default-user auth, RESP2 HELLO, unsupported HELLO 3 with preserved session, CLIENT metadata and COMMAND INFO passed the TCP bootstrap check.

### Milestone 3 — VERIFIED locally

- `cargo fmt && cargo test --locked -- --nocapture && cargo build --locked && python3 scripts/check.py hashes` passed 10 Rust tests, 53 Redis 7.2.17 hash differential cases and 500 seeded model steps. Two ignored Rust cases are subprocess fixtures invoked by the process-kill checks. The initial generation writer build rejected a temporary borrowed array. It now passes ownership of the encoded bytes.
- The forced-exit fixture committed a 20-row cleanup page, killed the process and recovered 76 retired rows, one live field and the persisted cursor. The next pages deleted 64 and 12 rows. The live, overlapping field survived and the next generation was 3.
- The local scheduler load used 100 generations of 96 fields. It used a 2 ms flush interval and a 10 ms maintenance interval. It paused for 25 ms per generation. It saw a sampled peak of one job and 96 field rows. The final backlog reached zero about 23 ms after the final pause in this run. These are in-memory provider measurements.
- The socket harness checked large HGETALL and HMGET reply rejection, continued service on the same connection, and binary hash replay after SIGKILL.

### Final regression — VERIFIED locally

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked -- --nocapture
cargo build --locked
python3 -m py_compile scripts/check.py scripts/client-smoke.py
python3 scripts/check.py skeleton
python3 scripts/check.py strings
python3 scripts/check.py hashes
python3 scripts/client-smoke.py
```

All commands exited 0. Rust reported 14 passing tests and two subprocess fixtures invoked by their parent tests. TCP checks passed 136 differential cases, connection saturation, concurrent string operations, binary replay, bounded replies and the 500-step hash model. The final soak again peaked at one job and 96 field rows and caught up in about 23 ms after the final pause. The decoder checks mutated every byte of representative records and compared complete and fragmented RESP parsing. The environment had no cargo-fuzz command, so these are deterministic mutation checks.

The final sweep corrected two reference discrepancies that the bootstrap smoke did not cover originally. `COMMAND INFO` now emits a null bulk for unknown commands and malformed SELECT indices use Redis's integer error. Strict Clippy initially flagged the command-info variant name and test placement. The first expanded TCP run also stopped at a misplaced Python test block. The rerun above included the corrected placement and the TCP connection saturation case.

Client smoke observed local redis-cli 8.12.0, redis-rs 0.32.7, redis-py 6.4.0 and go-redis 9.12.1. The daemon also rejected three local startup probes before readiness. The probes set a bucket without a password, a prefix without a bucket, and a non-loopback listener respectively. Each exited 1 with the matching configuration error.

### Milestone 4 — INCONCLUSIVE on real S3

The workspace had no AWS CLI, credential configuration or designated test bucket. S3 startup configuration, local checks and the remaining cloud checklist are in [README.md](../runbooks/s3-qualification.md). Conditional writes, clean-disk replay, real-provider faults and takeover, checkpoint restore, deployed TLS and clients, and workload latency, cost and backlog limits still require that environment.

The execution trail was checked against the observed command results. This workspace lacked Git metadata and a transcript directory. All available review models came from one vendor. The cross-vendor review did not run.

## Completion run

Baseline is `51bafff` on a clean `main`. The broad compatibility row names RESP3, SCAN/HSCAN, additional collections and transactions. This run schedules a bounded initial command set for sets, lists and sorted sets. Dedicated protocol products such as replication and cluster routing remain compatibility decisions.

Each new feature needs an executable daemon test. Where the test can normalize order or time, compare the daemon replies with Redis. Recovery must copy a pinned checkpoint into a distinct, self-contained prefix, recover acknowledged values on a fresh writer and expose measured local performance. Real-S3 preview has the separate provider and deployment predicate already listed above. No bucket or credentials are available today.

Use high rigor at writer takeover, checkpoint retention, durable reply publication, cursor lifetime and atomic EXEC. Preserve source format compatibility for the existing string/hash data. Work serially where units share the command registry, executor and storage adapter.

- [x] Read poteto-mode principles, ground the remaining scope, and design the run.
- [x] Verify a checkpoint restore and local/cloud qualification harness. Record real-provider availability separately.
- [x] Verify RESP3 negotiation, failure atomicity and typed replies against the reference.
- [x] Verify bounded SCAN/HSCAN, including stable iteration across connections and invalidation.
- [x] Verify queued commands, watched revisions, runtime errors and atomic EXEC recovery.
- [x] Verify initial set, list and sorted-set commands and reclamation.
- [x] Run full regression, collect local measurements, and audit the results.

### Operational recovery drill — VERIFIED locally

The baseline `python3 scripts/qualification.py --count 1 --clients 1` failed because the daemon interpreted the checkpoint subcommand as serving mode. After implementing checkpoint and independent restore, `cargo build --locked -q && python3 scripts/qualification.py` passed. Duplicate conditional creation preserved the original object. A paused writer exited fenced when resumed after replacement. Binary string and hash values survived SIGKILL and reopened from a pinned checkpoint after the original local prefix was moved out of view. The standard local load used four clients, pipeline depth one and 1 KiB values. Warm read p50/p95/p99 were 1.387/2.764/13.410 ms. Durable write p50/p95/p99 were 10.722/16.705/18.536 ms. Reopen took 10.532 ms. These figures qualify the local drill.

`python3 scripts/qualification.py --s3` exited 2 before provider access because the required configuration was missing. The real-provider gate remains open.

### RESP3 — VERIFIED

`python3 scripts/check.py resp3` first failed on the baseline NOPROTO reply. After implementation, `cargo fmt && cargo build --locked -q && python3 scripts/check.py resp3 && python3 scripts/check.py strings && python3 scripts/check.py hashes` passed. The TCP test compares typed nulls and maps, authenticates HELLO 3, tests failed negotiation, and switches protocol twice in a single pipeline.

### SCAN and HSCAN — VERIFIED

`python3 scripts/check.py scans` first failed on the baseline command registry. After adding cursor state to the executor, `cargo fmt && cargo test --locked -q && cargo build --locked -q && python3 scripts/check.py scans` passed. An explicit u128 type fixed the initial glob automaton build. The TCP test compares sets of binary results with Redis. It checks COUNT pagination and empty filtered pages. It verifies continuation across connections, type and generation scope, token consumption, and invalidation after restart.

### Transactions — VERIFIED

The baseline `python3 scripts/check.py transactions` failed because the transaction commands were absent. `cargo fmt && cargo test --locked -q && cargo build --locked -q && python3 scripts/check.py transactions` passed after implementation. The check compares queue errors and runtime errors for each command. It tests WATCH after deletion, recreation and expiry. It checks RESP2/RESP3 abort replies and mixed string and hash data after SIGKILL. WATCH tracks process-local revisions only while sessions need them. The same lane samples expiry and executes the entire staged batch.

### Collection format decision

The architect sketch compared separate top-level record classes per type with the existing generation-owned field prefix. Shared generation ownership retains one expiry/reclamation path. Typed roots distinguish fields, ordered list slots and sorted-set indexes. Using the first new collection atomically advances the format marker to 2, so the old binary rejects the database at open. The new binary can still open version 1, and stores containing only original types need no migration.

### Additional collections — VERIFIED

The first `python3 scripts/check.py collections` failed at SADD on the baseline feature set. After adding shared generation ownership, `cargo fmt && cargo test --locked -q && cargo build --locked -q && python3 scripts/check.py collections` passed 51 typed Redis differential cases and recovered all three types after SIGKILL. The tested subset covers member updates and enumeration, list ends and indexed ranges, and score/member indexes, rank ordering and ties. Prefix cleanup uses the existing exclusive-cursor transaction for every type.

### Completion regression — VERIFIED locally

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked -- --nocapture
cargo build --locked
python3 -m py_compile scripts/*.py
for phase in skeleton strings hashes resp3 scans transactions collections; do
    python3 scripts/check.py "$phase" || exit
done
python3 scripts/client-smoke.py
python3 scripts/qualification.py --ttl-ms 100
```

All exited 0. Rust reported 15 passing tests, with two subprocess-only fixtures invoked by their parent tests. The object-store fault test paused the actual WAL PUT, observed the frontier stay behind, released the PUT, and recovered the acknowledged value. It then injected a provider error and opened a replacement that recovered only the first value. The TCP checks covered the original 136 fixed differential cases, 55 collection cases, plus the separate protocol, scan, transaction and randomized suites. Authenticated redis-cli, redis-rs 0.32.7, redis-py 6.4.0 and go-redis 9.12.1 passed both RESP2 and RESP3.

Built the baseline via `git archive 51bafff` into an isolated temporary directory and `cargo build --locked --manifest-path "$scratch/Cargo.toml" --target-dir "$scratch/build" -q`. `python3 scripts/check.py formats --baseline-binary "$scratch/build/debug/kvslated"` then passed. The old binary reopened a version 1 store after the new binary served it. The old binary rejected an upgraded store before readiness, and the new binary recovered acknowledged version 2 data after SIGKILL.

The expanded runs found a metric label mismatch and a redis-py protocol URL mismatch. The old-binary assertion also expected display text where the daemon returned the Debug variant. The final run used SlateDB's `api` label, numeric protocol URL parameters, and the observed legacy error. A fractional-score probe added exponent and underflow cases before the final collection pass.

The local qualification workload used four clients and pipeline depth one. It ran 800 operations with an equal mix of cached-key reads and per-client overwrites. Values were 1 KiB of binary data. Each write refreshed a 100 ms TTL. Read p50/p95/p99 were 1.379/2.656/3.554 ms. Durable write p50/p95/p99 were 10.246/11.926/12.357 ms. Eight first reads after a fresh process open measured 0.430/0.634/0.634 ms, with the upper percentiles using the same sample. Crash reopen took 10.120 ms. Sampled RSS was 26,048 KiB. SlateDB counted 205 PUT calls across the measured serving window, including maintenance and close. The small local workload does not establish cold object-fetch latency on S3 or justify changing executor ordering.

The real-S3 qualification command still requires a test bucket and workload credentials. Physical cold-read head-of-line behavior, independent backup across bucket loss, deployed TLS and route withdrawal, S3 cost, and representative launch thresholds remain provider/deployment acceptance checks. The local work uses deterministic decoder mutation checks. A cross-vendor review model and transcript directory were unavailable. The audit was checked against the observed tool outputs and the tracked evidence files.

## Release gates follow-up

The clean tracked baseline is `5853d8a`. The prior turn delivered implementation and local regression evidence. A fresh environment check still found no configured AWS test bucket or credentials. This run checks the remaining executable release requirements. It starts with authenticated TLS and handoff. It then tests backup to physically separate storage. Last, it measures contention from a paused cold object read. The real-S3 predicate remains the complete gate in the [design plan](../design/PLAN.md).

- [x] Verify a TLS transport through the installed daemon, including certificate validation, authentication and endpoint withdrawal.
- [x] Restore a pinned checkpoint into an independent object store and verify it with the primary store unavailable.
- [x] Reproduce cold-read head-of-line delay at a real object-store read and record the executor decision.
- [x] Run coverage-guided fuzzing on the protocol and persisted record decoders.

### TLS and endpoint withdrawal — VERIFIED locally

`cargo generate-lockfile --offline && cargo fmt && cargo build --locked -q && python3 scripts/tls-check.py` passed. A trusted hostname and certificate admitted an authenticated RESP3 client. Untrusted chains, name mismatch, plaintext, and invalid passwords failed. redis-cli read acknowledged binary bytes over TLS. The old listener withdrew on SIGTERM, and an authenticated TLS connection to the replacement recovered the data.

### Independent backup — VERIFIED locally

`cargo fmt && cargo clippy --locked --all-targets -- -D warnings && cargo build --locked -q && python3 scripts/backup-check.py && python3 scripts/qualification.py --count 10 --clients 2` passed. The drill copied a pinned checkpoint to a separate object-store root. It took the primary root offline. It checkpointed the backup and restored the data into a third root. Before serving, it took the backup offline. The final daemon recovered binary values, version 2 collection data, and exact expiration deadlines. Occupied destinations and a local backup root overlapping the source were rejected.

### Cold object read contention — VERIFIED locally

`cargo fmt && cargo test --locked --test object_store_faults -- --nocapture` passed. The daemon reached a controlled GET on a compacted SST while serving a cold Redis GET. An independent-key SET waited at least 100 ms in the same lane, while a third connection answered session-only PING during the pause. The SET became durable about 204 ms after submission in this run, including the controlled pause and default WAL interval. The local experiment measures the serialized queue effect with a synthetic delay. No representative S3 workload has shown that concurrent execution is worth changing the ordering design.

### Coverage-guided fuzzing — VERIFIED

Installed cargo-fuzz 0.13.2 under a temporary tools root and used nightly 1.102.0-nightly (a27f10be2). `cargo +nightly metadata --locked --manifest-path fuzz/Cargo.toml --format-version 1 --no-deps` passed. Cargo-fuzz 0.13.2 rejects a run-level `--locked` flag, so the lockfile was checked separately. Both `cargo +nightly fuzz run --dev resp <scratch-corpus> fuzz/seeds/resp -- -runs=50000 -max_len=4096` and its `records` equivalent exited 0. The RESP oracle compared one-shot and fragmented decoding, and the record oracle checked round trips for accepted roots, binary components, expiry rows, and reclamation keys. LibFuzzer reported 628 and 568 covered edges respectively. These are coverage-guided smoke runs.

### Provider runner integration

The opt-in S3 workflow exchanges GitHub OIDC for a restricted workload identity and runs the same TLS qualification driver that is exercised locally. An optional independent bucket verifies cross-bucket backup reads. Local fixture subprocesses clear ambient Kvslate settings so an inherited S3 prefix cannot silently redirect a local destructive test. Real-S3 settings are explicitly passed only in the S3 lane.

Formatting passed for both Cargo packages. Clippy passed with all features and warnings denied. All 16 Rust tests and all TCP differential suites passed. The four pinned client checks passed. The TLS and backup drills and the TLS local qualification driver passed. `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 .github/workflows/ci.yml .github/workflows/s3-qualification.yml` exited 0. A stale build artifact from the separate fuzz run initially served plaintext in the TLS regression. Rebuilding the pinned stable daemon restored the intended binary, and the TLS checks then passed. `python3 scripts/qualification.py --s3 --tls` still exits 2 before provider access when the required AWS settings are absent.

## Launch measurements follow-up

The tracked baseline is `b3caf36` and the previous goal turn delivered TLS, backup, fault and fuzz evidence. The AWS environment still has no authorized test bucket or workload credentials. Prepare measurements and evaluation independently of the provider.

- [x] Record bounded engine metrics and validate them through the daemon.
- [x] Measure physical recovery inputs and durable cleanup backlog from a pinned checkpoint.
- [x] Evaluate an explicit launch budget against the driver report, including a demonstrated failure.

### Observability and launch budgets — VERIFIED locally

The metrics file now includes bounded histograms for admission queue, execution, durable publication and sequence gap, plus durable expiry/reclaim counters. A bounded generation-only tracker measures reclaim age within a process and counts jobs inherited without an age. Logical inline-string payload bytes rewritten by expiry-only changes are counted after publication. The pinned checkpoint inspector measured a pending retired generation after SIGKILL and found 76 otherwise unreachable field rows while preserving the newer generation. It also detected an expired index row before maintenance. Production key and record formats are unchanged.

`python3 scripts/qualification-check.py` measured a 64-key crash dataset with 70,717 WAL bytes and 329 SST bytes in the source prefix. It recorded 55 cache hits and one miss. Four TTL-only updates recorded 131,072 payload bytes. Four reclaimed generations covered 192 rows and 7,640 logical bytes. The first local budget passed with zero pending retired jobs and bytes. A second run exited 1 and preserved its JSON report, separating an impossible recovery limit from a missing request-price observation. All prices and thresholds in that test are fixtures.

A full lockfile regeneration initially updated unrelated Rust dependencies and exposed a deprecation in the newer TLS library. Updating only workspace requirements restored the prior versions and added the five Moka packages. TLS now selects its existing AWS-LC provider explicitly.

### Real-provider fault harness — compiled

The opt-in S3 workflow now runs the same three process-kill boundaries and WAL PUT delay/error drills through the daemon's signed S3 store construction. Each run uses unique paths below the approved scratch prefix. The local variants and workflow lint passed. The real-provider variants compile and remain unrun because the AWS environment is still absent.

All 16 local Rust tests and seven TCP compatibility suites passed. TLS and independent backup passed. The qualification tests passed with both accepted and rejected launch budgets. Python compilation, formatting and workflow lint passed. Two ignored cases require AWS. The fresh AWS preflight again exited 2 before touching provider objects.

## Deployment client follow-up

The tracked baseline is `da694ab`. The prior run delivered verified local observations and acceptance tooling. A fresh check still found no authorized AWS bucket or workload credentials. This run exercises all four clients over certificate-verified TLS and prepares the same scratch-key smoke for an authorized deployment. It also records the compatibility decisions called for by the final plan row.

### Deployed client and route drills — VERIFIED locally

The initial pinned Go smoke failed to compile because HELLO is exposed on a stateful connection interface in go-redis 9.12.1. The smoke now calls HELLO through `Do` and asserts the protocol-specific reply shape. The first redis-rs TLS run also found that its TLS feature does not select a Rustls crypto provider. The fixture pins Rustls and explicitly installs AWS-LC. `python3 scripts/client-smoke.py` then passed all sixteen plaintext/TLS and RESP2/RESP3 client cases. The CLI reference digest separately reported redis-cli 7.2.17.

`python3 scripts/qualification-check.py` passed the fixed-address route drill. With the writer suspended, the old tunnel closed. The withdrawn route rejected new connections. The replacement opened the same storage and took over the fixed endpoint. The stale direct writer was unable to acknowledge an overwrite and exited fenced.

### Cursor bounds and stable iteration — VERIFIED locally

`cargo test --locked --lib scan::tests -- --nocapture` verified the 1,024-entry cursor limit, continuation at capacity, exact expiry, and recovery of an expired slot with a controlled clock. `python3 scripts/check.py scans` confirmed stable keys and fields appeared exactly once through paged walks while a second connection inserted and removed transient entries. Continuations now own compact key and position bytes to keep the byte limit from retaining large backing buffers.

The README records the preview decisions for replication and Sentinel, cluster routing, scripting, Streams, Pub/Sub, Redis persistence formats and ACL expansion. These are the dedicated decisions from the later-compatibility row. The actual S3 workload, deployed routing/client checks and measured production budgets remain release conditions.

The pinned-image client suite also passed all sixteen cases using redis-cli 7.2.17. Docker host mode did not reach the macOS fixture's loopback listener. The harness uses the Docker Desktop gateway for macOS loopback addresses. On Linux, it uses Docker host networking. `python3 scripts/qualification.py --tls --client-smoke --pinned-redis-cli --count 1 --clients 1 --cold-samples 1` passed as a combined gate. Its report confirms both endpoint withdrawal and all pinned TLS clients. Formatting and strict Clippy passed. All 17 local Rust tests and all seven TCP compatibility suites passed. TLS and independent backup passed. The local launch budget acceptance and rejection checks passed. Python compilation and workflow lint passed.

## Plan completion audit

| Milestone | Current evidence and remaining work |
| --- | --- |
| 0, durability and recovery | Real local SlateDB handle/frontier comparisons, delayed and failed WAL PUTs, fencing, and replay from the three process-kill cut points passed. The separate S3 variants compile. Actual provider evidence belongs to milestone 4. |
| 1, RESP2 vertical slice | The TCP skeleton exercised acknowledged binary reopen, fragments, malformed lengths, pipelining, socket write limits, and overload. |
| 2, TTL and client bootstrap | Redis 7.2.17 transcripts and the paused-WAL and clock tests passed. The four pinned clients exercised authenticated RESP2 and RESP3 over both transports. |
| 3, hashes and reclamation | Hash differential and seeded model suites passed. The killed cleanup worker resumed its cursor, preserved the recreated key, and drained the tested backlog. |
| 4, AWS S3 preview | Provider workflow, recovery/fault fixtures, routing handoff, independent backup, TLS smoke, metrics, and budget evaluation are implemented and locally exercised where applicable. The actual AWS fault, replay, backup, and fresh-host drills require an authorized scratch bucket and workload credentials. The deployed private endpoint and chosen launch budgets are needed for release acceptance. |
| 5, broader Redis capabilities | Protocol negotiation, cursor limits and expiry, stability under churn, transactions, and the documented set, list and sorted-set slices passed. The README records the additional compatibility decisions. The delayed SST experiment measured contention while retaining the ordered executor. |

The AWS preflight stopped before provider access in all three attempts covered by this audit. A later approved Sydney run passed signed writes, duplicate rejection, all three live durability probes, and the small qualification smoke. The [cloud preview evidence](cloud-preview.md) records the release, scope, cleanup and remaining deployment gates.
