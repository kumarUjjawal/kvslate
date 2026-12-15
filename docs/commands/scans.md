# Scans and glob matching

| Command | Options and replies |
| --- | --- |
| `KEYS pattern` | Returns matching live keys. Use outside `MULTI`. |
| `SCAN cursor [MATCH pattern] [COUNT n] [TYPE type]` | Returns a bulk cursor and an array of live keys. `TYPE` selects the key type. |
| `HSCAN key cursor [MATCH pattern] [COUNT n]` | Returns a bulk cursor and flat field/value pairs. |
| `SSCAN key cursor [MATCH pattern] [COUNT n]` | Returns a bulk cursor and members. |
| `ZSCAN key cursor [MATCH pattern] [COUNT n]` | Returns a bulk cursor and flat member/score pairs. Scores are bulk strings in both protocols. |

## Limits and Redis differences

Start with cursor `0`. Continue with the returned cursor until it is `0` again.
A page can return no matches and a nonzero cursor. Each page uses a fresh snapshot.
A full scan returns matching items that exist throughout the scan with the same criteria.

Kvslate uses unsigned decimal tokens. Each token works once within 60 seconds.
A token can move to another connection in the same scope and process.
A restart, scope change, or replacement of the collection generation invalidates the token.
An invalid token returns an error. Redis cursors have different lifetimes and page boundaries.

A page examines up to 128 rows, plus lookahead. `COUNT` can reduce the work.
Kvslate holds up to 1,024 active tokens and 16 MiB of cursor data.
Patterns can use up to 127 bytes and match binary data.
`KEYS` allows up to 16,384 examined rows, 4,096 matches, and 2 MiB of reply data.
