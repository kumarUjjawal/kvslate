# Bloom filters

Kvslate provides these Bloom filter commands. RedisBloom also provides commands with these names.
Redis 7.2 without modules has no Bloom filter commands.

| Commands | Options and replies |
| --- | --- |
| `BF.RESERVE key error capacity [options]` | Creates a filter. Accepts `EXPANSION n` or `NONSCALING`. An existing key returns an error. |
| `BF.ADD`, `BF.MADD` | Add one or more items and create a missing filter with default settings. Return 1 for each addition or 0 for a match. |
| `BF.INSERT key [options] ITEMS item [item ...]` | Accepts `CAPACITY`, `ERROR`, `EXPANSION`, `NONSCALING`, and `NOCREATE`. Creation settings apply to a missing key. |
| `BF.EXISTS`, `BF.MEXISTS` | Return integer membership results. A missing key returns 0 per item. |
| `BF.CARD` | Counts accepted items. An item that already matches the filter adds nothing to the count. |
| `BF.INFO key [field]` | Returns a flat array or a scalar for `CAPACITY`, `SIZE`, `FILTERS`, `ITEMS`, or `EXPANSION`. A non-scaling filter has null expansion. |

The error rate must be greater than zero and less than one. Capacity must be positive.
A filter can use up to 512 KiB of bitsets and 16 layers. Exceeding a work or storage limit leaves the filter unchanged.
A full non-scaling filter returns per-item errors for additions that cannot fit.

`TYPE` reports `MBbloom--`. The logical importer rejects Bloom filters.
