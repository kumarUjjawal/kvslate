# Bounded GET qualification

The feature is opt-in. `KVSLATE_POINT_READ_SLOTS=1` enables one concurrent standalone `GET` snapshot and `0` uses ordered evaluation. The largest supported setting is 8. The scheduler captures the view and command time at dequeue. The worker releases its snapshot and slot after lookup. The reply still waits for the captured sequence to become durable, holding the existing admission permits until publication.

## Controlled cold read

The original ordered fixture at `3989774` reproduced an independent write waiting 102.64 ms with a 100 ms paused SST read. A third connection ran `PING` during the stall.

```sh
cargo test --locked --test object_store_faults cold_object_read_holds_the_ordered_lane_without_blocking_sessions -- --nocapture
cargo test --locked --test object_store_faults -- --nocapture
```

The current tests used uncached SlateDB SSTs and a controlled local object store. Queue, execution and durability timings come from the writer's engine histograms. The wire time is measured from the client.

| Slots | Independent SET wire (ms) | Engine queue (ms) | Execution (ms) | Durability (ms) | Order observed |
| ---: | ---: | ---: | ---: | ---: | --- |
| 0 | 201.888 | 102.531 | 0.144 | 99.097 | SET replied after SST release |
| 1 | 100.323 | 0.003 | 0.093 | 100.119 | SET replied while SST was paused |
| 2 | 100.346 | 0.010 | 0.188 | 100.046 | SET replied while SST was paused |
| 4 | 101.642 | 0.010 | 0.136 | 100.683 | SET replied while SST was paused |

The injected stall accounted for about half the ordered write's wire time. With slots enabled, WAL publication accounted for nearly all of the independent write's latency in this fixture. A later write to the GET key also published before SST release. The first GET returned the captured value and the second GET on the same socket returned the new value.

## Local correctness

| Command | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed. |
| `cargo clippy --locked --all-targets --all-features -- -D warnings` | Passed. |
| `cargo test --locked -- --nocapture` | 24 tests passed. Local crash replay passed at the applied, durable and reply boundaries. |
| `cargo build --locked --bins` | Passed. |

The paused-WAL drill ran at widths 0 and 1. The successful GET observed two applied increments. Its value, a missing-key reply, and a wrong-type reply all stayed pending until the flush. At width 1 all three GETs acquired the one slot while their replies were outstanding. At saturation the next GET fell back to ordered execution. Other fault tests verified expiry at dequeue and fencing during a read. After the read client disconnected, the server shut down cleanly and recovered an acknowledged write.

The wire checks passed at widths 0 and 1 with the same binary and pinned Redis 7.2.17 fixture. They covered RESP2 and RESP3, strings and hashes, FIFO, SCAN and HSCAN, WATCH and EXEC, collections, and process-kill replay. Reproduce both settings with the same check modules.

```sh
PYTHONPATH=scripts python3 - <<'PY'
import check

original = check.fixture_env
for slots in (0, 1):
    def settings(data, values, child_env=None):
        return original(data, {"KVSLATE_POINT_READ_SLOTS": str(slots), **values}, child_env)

    check.fixture_env = settings
    for name in ("skeleton", "strings", "hashes", "resp3", "scans", "transactions", "collections"):
        getattr(check, name)()
PY
```

## Local width comparison

Three runs per width used the same Darwin arm64 debug binary with SHA-256 `64ccd152c06b672e125bde955fa63bd0968a094968554a503fe673437b39a2aa`. Each process used 10 ms WAL flush, the local object store, TLS, 8 MiB of cache and the same fixture sizes.

```sh
mkdir -p target/serving-performance
for run in 1 2 3; do
  for slots in 0 1 2 4; do
    env -u KVSLATE_S3_BUCKET KVSLATE_FLUSH_MS=10 python3 scripts/qualification.py \
      --tls --count 8 --clients 2 --pipeline 1 --cache-mib 8 --cold-samples 2 \
      --seed-keys 64 --retired-generations 4 --retired-fields 48 --settle-ms 1500 \
      --ttl-refreshes 4 --ttl-value-bytes 32768 --point-read-slots "$slots" \
      > "target/serving-performance/slots-$slots-run-$run.json"
  done
done
python3 scripts/qualification-check.py
python3 scripts/tls-check.py
```

The table uses medians of three runs. Each run had 16 warm GETs, 16 durable writes and two separate cold GET samples. RSS is sampled after the workload, with the observed range in the table.

| Slots | Warm GET p99 (ms) | Durable write p99 (ms) | Cold GET p99 (ms) | Commands/s | Sampled RSS (MiB) | Snapshot dispatches / fallbacks per serving run |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 0 | 11.174 | 12.723 | 1.415 | 281.2 | 27.56–28.28 | 0 / 0 |
| 1 | 6.786 | 12.263 | 1.118 | 314.1 | 27.73–28.09 | 15–18 / 0–3 |
| 2 | 7.642 | 15.063 | 1.308 | 297.5 | 27.92–28.16 | 18 / 0 |
| 4 | 11.542 | 12.369 | 1.192 | 279.2 | 27.88–28.05 | 18 / 0 |

The engine histograms reported these median p99 upper bucket bounds in milliseconds, in queue, execution and durability order.

| Slots | Standalone GET | Other commands | Serving-store calls per run |
| ---: | --- | --- | --- |
| 0 | 0.25 / 2.5 / 10 | 0.5 / 5 / 25 | 24–39 GET, 53–55 PUT, 1 range, 4–5 list |
| 1 | 0.05 / 1 / 10 | 0.25 / 2.5 / 25 | 27–39 GET, 51–55 PUT, 1 range, 4–5 list |
| 2 | 0.05 / 5 / 10 | 1 / 2.5 / 25 | 23–39 GET, 53–57 PUT, 1 range, 4–5 list |
| 4 | 0.05 / 5 / 25 | 0.25 / 2.5 / 25 | 22–27 GET, 51–57 PUT, 1 range, 3–4 list |

All 24 cold samples recorded both an uncached SST block and a range read. Every run reported zero failed commands and restored the checkpoint's expiry. Each run verified writer takeover and endpoint withdrawal. It reclaimed 192 rows and ended with zero overdue expiry rows and zero retirement backlog. Local crash reopen through the first successful read took 48.744–60.917 ms. The qualification regression check passed both the budget pass and rejection cases, and the TLS check passed authentication, withdrawal and replay.

These are short local runs with separate warm and cold samples. They support the controlled concurrency result. The deployment needs the adopter's fixed workload and budgets. Repeat measurements over the private TLS route. Record peak memory and request costs. Verify recovery on the deployed storage. Keep the default at zero until that gate is run. [Cloud preview gates](cloud-preview.md#outstanding-preview-gates)
