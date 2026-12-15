# LunaTV application qualification

**LunaTV passed the provisional Sydney staging gates.** The stock LunaTV image ran against Kvrocks and Kvslate with `NEXT_PUBLIC_STORAGE_TYPE=kvrocks` on both. Only `KVROCKS_URL` differed in the application environment. LunaTV publishes a Kvrocks deployment recipe, and a user has reported running that configuration. [Upstream deployment](https://github.com/MoonTechLab/LunaTV#kvrocks-存储推荐) · [Deployment report](https://github.com/MoonTechLab/LunaTV/issues/115)

## Local tested scope

| Item | Configuration |
| --- | --- |
| Application | LunaTV image digest `sha256:78daa9360dd7ee13a264269b4de754923e56340efe4bab32978a1ff01dd9d1ee`, source revision `6c0428d1ae7a8322efa8031909ec77cac22fd866`, node-redis 4.7.1. |
| Services | Digest-pinned Apache Kvrocks 2.17.0 and an arm64 Linux release build of Kvslate on a disposable local SlateDB store. Password-authenticated DB 0 on a private Docker network. The application also read the same state over each backend's native TLS listener using a scratch CA. The importer used the isolated fixture connections. |
| State | One synthetic user and its account configuration, favorites, playback progress, and ordered search history. The application produced four strings, two hashes, one set, and one list. The largest list contained 20 items. |
| Client workload | Sequential HTTP calls to the unmodified application, starting at its `/login` endpoint. The source fixture contained persistent keys only. Namespace migration, cluster mode, and simultaneous client load were outside the tested scope. |

The baseline candidate returned HTTP 500 for search history where Kvrocks returned 200. Fresh startup also logged unsupported commands in two LunaTV data migrations. The importer rejected the source's search list and user set. The candidate adds bounded `KEYS`, `LREM`, and `LTRIM`, and copies and verifies both observed collection types.

Kvrocks counted these commands during startup and the updates.

- Connection commands include `AUTH` and `CLIENT`.
- Key and string commands include `EXISTS`, `GET`, `SET` and `KEYS`.
- Hash commands include `HGET`, `HGETALL`, `HSET` and `HDEL`.
- Set commands include `SADD` and `SMEMBERS`.
- List commands include `LPUSH`, `LRANGE`, `LREM` and `LTRIM`.

The search-history path uses `LREM` with count zero, `LPUSH`, and `LTRIM 0 19`. No explicit transactions appeared in those samples. The report records counts by phase, with the importer and the counter reads excluded.

## Evidence

- Both fresh-start migration markers reached `done`. An administrator created a user, a new session logged in with that account, and the app rejected unauthenticated requests and an incorrect password. The same favorites, ordered search history, and playback progress appeared on both backends.
- With the source app stopped, the importer copied eight records. Independent verification matched all eight immediately after copy, after restarting the Kvslate process, and after the same application updates on each isolated copy. Each comparison reported zero missing, unexpected, or mismatched records. The app removed and re-added a favorite, advanced playback progress, and moved and removed search terms.
- The running LunaTV process reconnected after a Kvslate SIGKILL and reopen, then logged in and read the acknowledged application state. The run with TLS checked 150 HTTP responses, including 20 expected authorization failures. Its three TLS scenarios read the same updated state on Kvrocks, Kvslate, and Kvslate after a second SIGKILL. The application's URL used `rediss://` on both backends and both runs trusted the scratch CA through `NODE_EXTRA_CA_CERTS`.
- The pause from requesting source stop through the validated target flow ranged from 1.364 to 1.638 s across the local rehearsals. Recovery over TLS through the verified flow took 1.141 s in the command-inventory run. These timings characterize the local fixture.
- The local Rust suite passed 24 tests, with five fixtures and provider cases ignored. Clippy passed with warnings denied. The differential suite passed 78 cases, work-limit checks, and durable reopen. The migration fault suite compared binary list and set data split across request batches and checked exact absolute deadlines for all four supported types. The existing 1,000-key fixture also matched exactly before and after SIGKILL.

## Reproduce

Use Linux arm64 release binaries from this source tree, built with `cargo build --locked --release --bins`. The run recorded `e4942cc6c33e1bfa9e1428c1a087470a1401ce29851eb58c52af1d5454e205e9` for `kvslated` and `626c411bdcd01a25260f01f2504b32b0a7412f1493374e51f471d5293a98b367` for `kvslate-migrate`.

```sh
python3 scripts/lunatv-pilot.py path/to/linux-arm64-bins --report lunatv-report.json
```

The command creates disposable containers on one internal network. It records exact image and binary identities. It records HTTP observations, source command counters and each importer result. It removes the containers, scratch target volume, network, and temporary certificates when it exits. [Runner](../../scripts/lunatv-pilot.py) · [HTTP scenarios](../../scripts/lunatv-pilot.mjs)

## Sydney staging

The project owner approved a disposable run under a USD 3 cap, with teardown afterward. The run used four `t4g.small` EC2 hosts in `ap-southeast-2a` for LunaTV and its Kvrocks source, HAProxy TCP passthrough, and two systemd-managed writers. The network restricted writer access to the router. The writers used scoped instance profiles for the same scratch S3 prefix. The application and importer used certificate-verified TLS.

The Linux arm64 release came from pilot commit `1ea79379360ef076ec889a5dfdd7684a3f6d5995`, which includes idle-maintenance cache fix `3c3a9ea`. The deployed daemon SHA-256 was `09dee2fe16f979d80418b1597485ebd3b20e4d509ae4ea513ec5a0a7d8ba5a9d`. Both writers used an 8 MiB cache and a 100 ms WAL flush interval.

Four concurrent LunaTV sessions each completed 40 rounds of reading a favorite, updating their own playback record, and reading it back. Each measured run contained 320 reads and 160 writes.

| Backend | HTTP read p99 | HTTP write p99 |
| --- | ---: | ---: |
| Kvrocks source | 58 ms | 61 ms |
| Kvslate after migration | 311 ms | 398 ms |
| Kvslate after fresh-host reopen | 313 ms | 416 ms |
| Provisional limits | 1,500 ms | 2,500 ms |

The migration took 11.4 seconds from source withdrawal through the first verified application flow, within the 120-second limit. The handoff took 19.6 seconds from route withdrawal through the verified application flow, within the 45-second limit. HAProxy closed an established TLS connection. The old writer exited. Before publication, the operator verified readiness and recovered data on the fresh host. All eight records matched in three independent comparisons. The 1,570 observed HTTP responses included 16 expected authorization failures and zero unexpected responses.

Preflight retried the Kvrocks launch with a valid loopback port and corrected the Python 3.9 timeout and HAProxy probes before the migration timer began. Another workload occupied the On-Demand quota during preparation. The completed run used On-Demand hosts after capacity became available.

Teardown terminated all four instances, removed their volumes, security groups, key pair, role, and instance profile, and deleted 363 scratch objects. A separate check found zero remaining objects, versions, or incomplete uploads under the pilot prefix. [Machine-readable staging results](lunatv-staging.json)

The run qualifies this LunaTV version and workload for the tested staging deployment. An adopter's workload, production cutover approval, and broader preview gates are tracked separately. [Migration runbook](../runbooks/KVROCKS_MIGRATION.md#quiesced-copy) · [Preview gates](cloud-preview.md#outstanding-preview-gates)
