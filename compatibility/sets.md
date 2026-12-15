# Sets

| Commands | Reply and supported options |
| --- | --- |
| `SADD`, `SREM`, `SISMEMBER`, `SCARD`, `SMEMBERS` | Binary members, integer counts and predicates, bounded member enumeration. RESP3 encodes members as a set. |
| `SMISMEMBER key member [member ...]` | Array of integer predicates in request order in RESP2 and RESP3, including duplicate, empty and binary members. Absent or expired keys return one zero per member. |
| `SPOP key [count]` | Bulk member or null without count. With count, returns up to that many distinct members as a RESP2 array or RESP3 set. Removes the returned members and deletes the key when empty. |
| `SRANDMEMBER key [count]` | Bulk member or null without count. With positive count, returns up to that many distinct members. With negative count, samples with replacement. Counted replies are arrays in both protocols. |
| `SMOVE source destination member` | Integer 1 when the source member exists and is moved, including when the destination already has it. A same-key move returns membership without changing the set. |
| `SINTER`, `SUNION`, `SDIFF` | Binary members from one or more inputs. Returns an unordered RESP2 array or RESP3 set. |
| `SINTERSTORE`, `SUNIONSTORE`, `SDIFFSTORE` | Integer cardinality. Replaces the destination and clears its TTL, including when it aliases an input. An empty result deletes the destination. |
| `SINTERCARD numkeys key [key ...] [LIMIT n]` | Integer intersection cardinality. A positive limit caps the count. Omitted and zero limits count all matches within the work budget. |
| `SSCAN key cursor [MATCH pattern] [COUNT n]` | Array containing a bulk cursor and an array of bulk members in RESP2 and RESP3. Cursor zero starts a walk and a returned zero ends it. A filtered page can be empty while the walk continues. |

Run the sets fixtures with `PYTHONPATH=scripts python3 -m wire_checks.sets`. The fixtures compare typed replies with Redis 7.2.17 and Kvrocks 2.17.0, including pipelined requests and EXEC after WATCH, then verify Kvslate after SIGKILL.

`SMISMEMBER` matches Redis for wrong types and missing arguments. Kvrocks prefixes the wrong-type diagnostic with `ERR Invalid argument: ` and returns a generic arity error. The Kvslate request limit permits up to 1,022 members within the existing frame size.

Both random commands match the reference reply types for absent keys, zero count and positive counts. The fixtures check membership and cardinality for random results, including negative sampling, and verify the exact survivors of an acknowledged partial pop after SIGKILL. A partial pop preserves the source TTL. Kvrocks returns an empty container for zero count on a wrong-type key. Its malformed SPOP count and signed-range diagnostics differ from Redis, its counts are signed 32-bit, it accepts a leading zero in counts, and it returns a generic arity error for extra arguments. Kvslate follows the Redis diagnostics.

Kvslate bounds each nonempty sample to 4,096 input members and 4,096 returned members, with 2 MiB each for temporary member data and estimated reply size. A pop also accounts for the encoded member keys it stages for deletion. It checks all limits before writing.

`SMOVE` preflights both live types and membership, preserves each surviving key's own TTL, and removes an empty source. A same-key move leaves WATCH valid. An absent source returns zero even with a wrong-type destination. Kvrocks instead reports a destination type error in that case, returns zero when a distinct destination already has the member despite removing it from the source, and invalidates WATCH on a same-key move of a present member. Kvrocks also encodes an aborted RESP2 EXEC as a null bulk. Kvslate follows Redis for these forms.

Set algebra checks all input types before replacing a destination. Kvrocks short-circuits `SINTER`, `SINTERSTORE` and `SINTERCARD` when a missing input precedes a wrong-type input. In that case its STORE form deletes the destination. Kvslate follows Redis and returns a wrong-type error without changing the destination. Kvrocks uses generic arity or integer errors for several invalid `SINTERCARD` forms, accepts leading zeros in numeric arguments, and rejects LIMIT values above 2,147,483,647. Kvslate uses the Redis parser and signed 64-bit bounds for these forms.

Set algebra permits up to 4,096 member scans and membership lookups combined per command, and 2 MiB each for temporary member data and estimated reply size. STORE permits up to 4,096 member writes within a 2 MiB encoded member key budget. Errors leave the destination value, generation and deadline intact. `SINTERCARD` retains no result members and can stop at LIMIT.

`COMMAND GETKEYS SINTERCARD` returns the counted key arguments in order. Kvslate follows Redis in extracting keys from a valid count even if the trailing LIMIT clause is incomplete. Kvrocks requires a valid trailing clause and uses a different diagnostic for a count exceeding the available arguments.

`SSCAN` keeps Lane Z's cursor binding to collection type, key and generation. A continuation can move between connections. A consumed, expired, mismatched or pre-restart token returns a cursor error. The page limits are 128 examined members plus lookahead, 2 MiB in estimated reply bytes, and 127 bytes in a MATCH pattern. The shared cursor is valid for 60 seconds and rotates on continuation. Both reference servers can return a terminal page for unrecognized numeric tokens, including on missing keys.

Redis and Kvslate apply MATCH to binary members byte for byte. Kvrocks returned all members for the tested `*\x00*` pattern and ended the zero-match walk on the first page. Kvrocks also accepted nonnumeric cursor text as a restart and ignored NOVALUES. Redis accepts negative numeric cursor text. Kvslate uses unsigned decimal tokens and rejects NOVALUES. The three implementations can return different page sizes and boundaries. Kvrocks uses different COUNT and wrong-type diagnostics.

The shared commit **Support set generations in typed scan cursors** extends `src/command/scans.rs` and `src/scan.rs`. The set registry binds SSCAN to that cursor without changing the set storage layout.
