# Sets

| Commands | Options and replies |
| --- | --- |
| `SADD`, `SREM`, `SISMEMBER`, `SCARD`, `SMEMBERS` | Accept binary members. `SMEMBERS` returns a RESP2 array or RESP3 set. |
| `SMISMEMBER` | Returns integer predicates in request order, including repeated members. |
| `SPOP key [count]` | Removes distinct members. Without a count, returns a bulk member or null. With count, returns a RESP2 array or RESP3 set. |
| `SRANDMEMBER key [count]` | Positive counts sample distinct members. Negative counts sample with replacement. A counted reply uses an array in both protocols. |
| `SMOVE source destination member` | Moves a member and returns 1 if the source contains it. A same-key request returns membership and leaves the set unchanged. |
| `SINTER`, `SUNION`, `SDIFF` | Return members as a RESP2 array or RESP3 set. Result order is unspecified. |
| `SINTERSTORE`, `SUNIONSTORE`, `SDIFFSTORE` | Replace the destination, clear its deadline, and return the count. An empty result deletes the destination. |
| `SINTERCARD numkeys key [key ...] [LIMIT n]` | Returns the intersection count. A positive limit caps the count. Zero applies the server limit. |
| `SSCAN` | Returns a cursor and an array of members. See [scans](scans.md). |

## Limits and Redis differences

- Random commands accept up to 4,096 live members and 4,096 results.
- Set algebra allows up to 4,096 scans and lookups in total. Store forms allow up to 4,096 member writes.
- Temporary data, encoded member keys for stores, and replies have 2 MiB limits. A failed store leaves the destination unchanged.
- Scan tokens are single-use and expire. Clients that use Redis cursors must use the Kvslate rules.
