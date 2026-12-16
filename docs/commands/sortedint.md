# Sorted integers

Kvslate provides ordered sets of unsigned 64-bit integers. Redis 7.2 does not have these commands.

| Commands | Options and replies |
| --- | --- |
| `SIADD`, `SIREM` | Add or remove integers. Return the count of distinct membership changes. |
| `SICARD`, `SIEXISTS` | Return the count or an array of membership results in request order. |
| `SIRANGE`, `SIREVRANGE` | Accept a zero-based offset, a limit, and an optional exclusive `CURSOR id`. Return bulk decimal strings in ascending or descending order. |
| `SIRANGEBYVALUE`, `SIREVRANGEBYVALUE` | Accept inclusive bounds, exclusive `(` bounds, `-inf`, `+inf`, and optional `LIMIT offset count`. The reverse form takes the upper bound first. |

If the cursor is zero or absent, the rank range commands omit member zero.
A nonzero reverse cursor can include zero. If zero is in the bounds, a value range includes zero.

For ranks, limit zero requests all remaining results. For value ranges, a negative offset acts as zero.
A nonpositive value-range count requests all remaining results within the work limit.

A command can visit up to 4,096 rows plus lookahead. Key size and the reply limit can reduce the number of results.
If the input is invalid or the work exceeds a limit, the membership and the deadline do not change.

`TYPE` returns `sortedint`. The logical importer rejects sorted integers.
