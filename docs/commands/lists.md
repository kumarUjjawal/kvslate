# Lists

| Commands | Options and replies |
| --- | --- |
| `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX` | Push one or more values. The `X` forms require an existing list. Returns the new length or 0. |
| `LPOP`, `RPOP`, `LLEN` | Pop one item or use a nonnegative count for an array. `LLEN` returns the length. |
| `LRANGE`, `LTRIM` | Take inclusive indexes. Negative indexes count from the tail. |
| `LINDEX`, `LSET` | Read or replace an item by index. A missing item returns null for `LINDEX` and an error for `LSET`. |
| `LREM` | Use a positive count from the head, a negative count from the tail, or zero for all matches. |
| `LINSERT` | Inserts `BEFORE` or `AFTER` the first matching pivot. Returns 0 for a missing list or -1 for a missing pivot. |
| `LPOS` | Accepts signed `RANK`, `COUNT`, and `MAXLEN`. `COUNT 0` selects all matches. `MAXLEN 0` applies the server limit. |
| `LMOVE`, `RPOPLPUSH` | Move one value. `LMOVE` takes `LEFT` or `RIGHT` for each end. `RPOPLPUSH` moves right to left. |
| `LMPOP numkeys key [key ...] LEFT\|RIGHT [COUNT n]` | Pops from the first available list. Returns the key and an array of items, or null. |
| `BLPOP`, `BRPOP` | Take keys in priority order and a timeout. Return the key and item. |
| `BLMPOP`, `BLMOVE`, `BRPOPLPUSH` | Blocking forms of `LMPOP`, `LMOVE`, and `RPOPLPUSH`. The timeout comes first for `BLMPOP` and last for the move forms. |

Blocking timeouts use seconds. Zero waits without a deadline. Inside `EXEC`, each command checks the staged data without waiting.
RESP2 timeouts return a null array. An empty move inside `EXEC` returns bulk null. RESP3 uses null for both.
See [limits](../architecture.md#limits) for parked requests.

## Sort

`SORT` and `SORT_RO` accept lists, sets, and sorted sets.
They accept `ASC`, `DESC`, `ALPHA`, `LIMIT offset count`, `BY pattern`, and repeated `GET pattern`.
Use `BY nosort` to retain source order and `GET #` to read the member.
A lookup pattern can use `*` to insert the member and `->field` to read a hash field.

`SORT ... STORE destination` replaces the destination, clears its deadline, and returns the result count.
Missing projections become empty strings in the stored list. `SORT_RO` rejects `STORE`.

## Limits and Redis differences

- List scans and mutations use a 4,096-row limit. `LTRIM` can drop the whole list by retiring its generation.
- `LREM` and insertion work also have a 2 MiB byte limit. `SORT` counts source rows and lookup reads toward its work limit.
- `LSET` checks the full signed index. Redis 7.2 can wrap some indexes beyond the signed 32-bit range.
- `SORT ALPHA` compares full binary strings, including bytes after a zero byte. Equal weights sort by member bytes.
- `SORT BY nosort` uses storage order for sets. Numeric sort accepts decimal scores and infinity.
