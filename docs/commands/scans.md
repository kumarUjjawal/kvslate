# Scans and glob matching

| Command | Options and replies |
| --- | --- |
| `KEYS pattern` | Returns the live keys that match. Use this command outside `MULTI`. |
| `SCAN cursor [MATCH pattern] [COUNT n] [TYPE type]` | Returns a bulk cursor and an array of live keys. `TYPE` selects the key type. |
| `HSCAN key cursor [MATCH pattern] [COUNT n]` | Returns a bulk cursor and flat field/value pairs. |
| `SSCAN key cursor [MATCH pattern] [COUNT n]` | Returns a bulk cursor and members. |
| `ZSCAN key cursor [MATCH pattern] [COUNT n]` | Returns a bulk cursor and flat member/score pairs. Scores are bulk strings in both protocols. |

## Limits and Redis differences

Start with cursor `0`. Continue with the returned cursor until the cursor is `0` again.

A page can return no matches and a nonzero cursor. Each page uses a fresh snapshot.
If the criteria stay the same, a full scan returns the items that match and that exist during the full scan.

The Kvslate cursor is an unsigned decimal token. Each token works one time within 60 seconds.
A token can move to another connection in the same scope and process.
A restart, a scope change, or a replacement of the collection generation invalidates the token.
An invalid token returns an error. Redis cursors have different lifetimes and page boundaries.

A page examines up to 128 rows, plus lookahead. `COUNT` can reduce the work.
Kvslate holds up to 1,024 active tokens and 16 MiB of cursor data.
A pattern can use up to 127 bytes. Patterns match binary data.
`KEYS` examines up to 131,072 rows and 64 MiB of encoded rows. If the sampling index is ready, it reads key names without reading values. It allows up to 2 MiB of reply data.

Each `KEYS` scan uses a snapshot at its position in the request order. If the scan needs more than 128 rows, it uses one of two dedicated slots. If both slots are in use, the scan waits within the command time limit. Use `SCAN` to read a keyspace that exceeds these limits.
