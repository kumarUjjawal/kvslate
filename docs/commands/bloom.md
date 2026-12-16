# Bloom filters

Kvslate provides these Bloom filter commands. RedisBloom also provides commands with these names.
Redis 7.2 without modules has no Bloom filter commands.

| Commands | Options and replies |
| --- | --- |
| `BF.RESERVE key error capacity [options]` | Creates a filter. Accepts `EXPANSION n` or `NONSCALING`. If the key exists, returns an error. |
| `BF.ADD`, `BF.MADD` | Add one or more items. If the filter is missing, create it with default settings. Return 1 for each addition or 0 for a match. |
| `BF.INSERT key [options] ITEMS item [item ...]` | Accepts `CAPACITY`, `ERROR`, `EXPANSION`, `NONSCALING`, and `NOCREATE`. The creation settings apply to a missing key. |
| `BF.EXISTS`, `BF.MEXISTS` | Return membership results as integers. For a missing key, return 0 for each item. |
| `BF.CARD` | Returns the count of accepted items. An item that already matches the filter does not increase the count. |
| `BF.INFO key [field]` | Returns a flat array, or a scalar for `CAPACITY`, `SIZE`, `FILTERS`, `ITEMS`, or `EXPANSION`. The expansion of a non-scaling filter is null. |

The error rate must be greater than zero and less than one. The capacity must be positive.

A filter can use up to 512 KiB of bitsets and 16 layers.
If a command exceeds a work limit or a storage limit, the filter does not change.
If a non-scaling filter is full, it returns an error for each item that it cannot add.

`TYPE` returns `MBbloom--`. The logical importer rejects Bloom filters.
