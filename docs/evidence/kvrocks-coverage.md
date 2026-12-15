# Kvrocks 2.17.0 coverage baseline

The [roadmap](../plans/kvrocks-coverage.md) uses the [command inventory](../plans/kvrocks-2.17.0.tsv) as a name-level baseline. Source of truth for this run was the [pinned standalone container](../../scripts/kvrocks-image), which reported `kvrocks_version:2.17.0` and `kvrocks_git_sha1:185d4221`. The [upstream command reference](https://kvrocks.apache.org/docs/supported-commands/) can help find commands in other releases.

## Results

`COMMAND` and `COMMAND COUNT` both returned 332 entries. Kvslate at `b958c1f` registered 60 of those names. Among the 272 absent names, 222 fall in P1–P11, 30 are additional time-series and t-digest commands, and 20 require operator or backend review. A row records the earliest planned ownership of a command. The six Kvrocks metadata fields are observed data. The last two columns record the Kvslate registry match and planning decision.

| Probe on a fresh authenticated Kvrocks connection | Observation |
| --- | --- |
| `HELLO 3` | Map reply with protocol 3. Further protocol behavior needs separate tests. |
| `SET k v`, then `EXPIRE k <seconds> <option>` for NX, XX, GT and LT | Each modifier produced an argument-count error. |
| `ZADD` on one member with NX, XX, GT, LT, CH and INCR in separate calls | Each succeeded. The final INCR returned the new score as a bulk string. `ZRANGE z -inf +inf BYSCORE` returned the member. |
| `HSET h f v`, `HSETEXPIRE h 100 f2 v2`, `TTL h`, `HGETALL h` | TTL reported 100 seconds on the key. Both fields were present. `HEXPIRE` and `HTTL` returned unknown command. |
| `COMMAND INFO BRPOPLPUSH HEXPIRE HSETEXPIRE` | Null, null, then metadata for HSETEXPIRE. |
| `CLIENT HELP`, `COMMAND HELP` | Error replies listed candidate subcommands for follow-up probes. An error hint does not verify behavior. |

## Reproduce the inventory check

From the repository root with Docker and Python 3, run the following against the isolated fixture. This checks the pinned registry at the recorded commit. To measure later work, repeat with the new candidate revision and review each status change.

```sh
PYTHONPATH=scripts python3 - <<'PY'
import csv, re, runpy, subprocess
from check import Client

fixture = runpy.run_path("scripts/kvrocks-migration.py")
with fixture["source"]() as address, Client(address) as client:
    fixture["bootstrap"](client)
    assert b"kvrocks_version:2.17.0" in client.command("INFO", "server")[1]
    assert client.command("COMMAND", "COUNT") == (b":", 332)
    commands = client.command("COMMAND")[1]
    actual = {}
    for _, row in commands:
        name = row[0][1].decode().upper()
        flags = ",".join(sorted(v.decode() for _, v in row[2][1]))
        actual[name] = [str(row[1][1]), flags, *[str(v) for _, v in row[3:]]]

source = subprocess.check_output(["git", "show", "b958c1f:src/command.rs"], text=True)
registered = {name.upper() for name in re.findall(r'spec!\(\s*"(\w+)"', source)}
with open("docs/plans/kvrocks-2.17.0.tsv") as file:
    header, *rows = csv.reader(file, delimiter="\t")
assert len(rows) == len(commands) == len(actual) == 332
assert actual == {row[0]: row[1:6] for row in rows}
assert all(row[6] in {"registered", "absent"} and row[7] for row in rows)
assert registered == {row[0] for row in rows if row[6] == "registered"}
assert len(registered) == 60
print("332 reference names, 60 registered, 272 absent")
PY
```

## Design review

Draft B supplied the dependency order and a first release without storage changes. Draft A contributed the deferred effects model and namespace epochs. Both kept one command evaluator to preserve atomic composition across families. Both favored separate migration and serving gates. The review used two GPT drafts. A cross-vendor judge was unavailable. The final inventory check matched the pinned server and the integrated registry. This review verifies scope and baseline data. Each future release still needs its own behavioral and recovery tests.
