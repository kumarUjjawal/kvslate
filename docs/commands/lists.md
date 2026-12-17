# Lists

| Commands | Options and replies |
| --- | --- |
| `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX` | Push one or more values. The `X` forms require an existing list. Return the new length or 0. |
| `LPOP`, `RPOP`, `LLEN` | Pop one item. With a nonnegative count, return an array. `LLEN` returns the length. |
| `LRANGE`, `LTRIM` | Take inclusive indexes. Negative indexes count from the tail. |
| `LINDEX`, `LSET` | Read or replace an item by index. For a missing item, `LINDEX` returns null and `LSET` returns an error. |
| `LREM` | A positive count removes matches from the head. A negative count removes matches from the tail. Zero removes all matches. |
| `LINSERT` | Inserts a value `BEFORE` or `AFTER` the first pivot that matches. Returns 0 for a missing list or -1 for a missing pivot. |
| `LPOS` | Accepts signed `RANK`, `COUNT`, and `MAXLEN`. `COUNT 0` selects all matches. `MAXLEN 0` applies the server limit. |
| `LMOVE`, `RPOPLPUSH` | Move one value. `LMOVE` takes `LEFT` or `RIGHT` for each end. `RPOPLPUSH` moves from right to left. |
| `LMPOP numkeys key [key ...] LEFT\|RIGHT [COUNT n]` | Pops from the first available list. Returns the key and an array of items, or null. |
| `BLPOP`, `BRPOP` | Take keys in priority order and a timeout. Return the key and the item. |
| `BLMPOP`, `BLMOVE`, `BRPOPLPUSH` | Blocking forms of `LMPOP`, `LMOVE`, and `RPOPLPUSH`. The timeout comes first for `BLMPOP` and last for the move forms. |

Blocking timeouts use seconds. A timeout of zero waits without a time limit.
Inside `EXEC`, each command examines the staged data and does not wait.

In RESP2, a timeout returns a null array and an empty move inside `EXEC` returns bulk null.
In RESP3, the two cases return null.
For parked requests, see [limits](../architecture.md#limits).

## Sort

`SORT` and `SORT_RO` accept lists, sets, and sorted sets.
They accept `ASC`, `DESC`, `ALPHA`, `LIMIT offset count`, `BY pattern`, and repeated `GET pattern`.
`BY nosort` keeps the source order. `GET #` reads the member.
In a lookup pattern, `*` inserts the member and `->field` reads a hash field.

`SORT ... STORE destination` replaces the destination and clears its deadline. It returns the result count.
In the stored list, a missing projection becomes an empty string. `SORT_RO` rejects `STORE`.

## Limits and Redis differences

- For direct `LRANGE` and `LPOS`, the [collection snapshot limits](../architecture.md#limits) apply.
- Direct `LREM` examines up to 8,192 rows. Direct `LTRIM` can remove up to 8,192 items from part of a list. Inside `MULTI`/`EXEC` and Lua, these commands use a 4,096-row limit.
- If `LTRIM` removes all items, it retires the generation of the list.
- `LREM`, partial `LTRIM`, and insertion work use a 2 MiB byte limit. List pops, `LINSERT`, and `SORT` use a 4,096-row limit. `SORT` counts source rows and lookup reads toward this limit.
- `LSET` validates the full signed index. Redis 7.2 can wrap some indexes beyond the signed 32-bit range.
- `SORT ALPHA` compares full binary strings. The comparison includes bytes after a zero byte. Equal weights sort by member bytes.
- `SORT BY nosort` uses storage order for sets. Numeric sort accepts decimal scores and infinity.
