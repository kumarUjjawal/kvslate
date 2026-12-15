# Bloom filter compatibility

Kvrocks 2.17.0 is the reference for the eight commands below. The pinned stock Redis 7.2.17 image reports all eight absent through `COMMAND INFO` in RESP2 and RESP3.

| Command | Verified forms and replies in both protocols |
| --- | --- |
| `BF.RESERVE` | Error rate and capacity, default expansion, `EXPANSION n`, `NONSCALING`, existing key and invalid settings. Creates an empty filter and returns simple `OK`. |
| `BF.ADD` | Default creation, binary item, duplicate and full non-scaling filter. Returns integer 1 or 0, or the full-filter error. |
| `BF.MADD` | Default creation, repeated and empty items, per-item full-filter errors, and request order. Each item receives its own reply. |
| `BF.INSERT` | `CAPACITY`, `ERROR`, `EXPANSION`, `NONSCALING`, `NOCREATE` and `ITEMS`. Creation settings apply when the key is missing. An absent key with `NOCREATE` returns an error. An option-looking item following `ITEMS` is item data. |
| `BF.EXISTS` | Binary and empty items, missing keys and wrong type. Returns integer 0 or 1. |
| `BF.MEXISTS` | Membership for multiple items, with duplicates preserved in request order. Missing keys return an array of zeros. |
| `BF.CARD` | Accepted item count, including zero for a missing key. Items that already match the filter, including false positives, contribute no new count. |
| `BF.INFO` | Flat array with simple-string labels and integer fields. `CAPACITY`, `SIZE`, `FILTERS`, `ITEMS` and `EXPANSION` return scalar replies. Non-scaling expansion is null in the current protocol. Missing keys return an error. |

Kvslate uses the same block split sizing and XXH64 probe layout as Kvrocks for supported parameters. Scaling adds a layer when the chain reaches capacity. Each layer's capacity is the previous capacity times the expansion factor. The fixed corpus found 12 false positives among 8,000 lookups on both servers. All 2,000 inserted binary items were readable after SIGKILL.

Kvslate limits the whole filter to 512 KiB of bitsets and 16 layers. Command work also depends on encoded key size. An operation that would cross these bounds fails before any writes, including implicit creation. A non-scaling filter still gives the reference's per-item full errors and accepts the other items that fit. Kvslate requires a finite decimal error rate strictly between 0 and 1. Kvrocks accepts NaN. Kvslate uses its standard `WRONGTYPE` and arity errors. Kvrocks wraps wrong type in `ERR Invalid argument: ` and uses generic arity errors. A watched write attempt that succeeds as a no-op invalidates WATCH as it does in Kvrocks. A watched abort is a RESP2 null array in Kvslate and a null bulk string in Kvrocks.

`TYPE` and `SCAN TYPE` use `MBbloom--`. Kvslate supports its standard generation encoding diagnostic and live record byte measurement. The pin's `OBJECT` supports `DUMP` for internal metadata and its `MEMORY USAGE` returns null for Bloom. Generic expiry and replacement share the root deadline and generation path. Each filter layer uses the existing field-row helper and is removed through bounded generation reclamation.

The importer rejects Bloom at preflight from both Kvrocks and Kvslate before copying any keys. The eight commands expose neither the original item enumeration nor a lossless payload. The wire fixture verifies mixed supported and unsupported input leaves the destination empty.

The shared integration commit registers the family, adds the XXH64 dependency, activates root tag 7 and store marker 4, and wires keyspace inspection and reclamation. The transaction records every newly enabled format alongside previously enabled formats and commits the marker atomically with the rows. The fixture verifies an older daemon still opens after a rejected first write and refuses after the first durable Bloom write, including after lower-format writes. It verifies an existing JSON-and-epoch store opens before Bloom activation and preserves both values across SIGKILL. It also executes a namespace flush between two Bloom writes in one transaction, verifies only the new epoch after SIGKILL and confirms a pre-Bloom daemon rejects the combined layout.

Run `PYTHONPATH=scripts python3 -m wire_checks.bloom`. Pass `--baseline-binary` with a pre-Bloom daemon to verify format rejection.
