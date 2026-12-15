# Lists

| Commands | Reply and supported options |
| --- | --- |
| `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LTRIM`, `LREM` | Pushes return length. Pops return value or null, with an optional nonnegative count for a bounded array. LRANGE and LTRIM accept inclusive and negative indices. LREM takes a signed count and returns the number removed. |
| `LINDEX`, `LSET` | Zero-based index, with negative indexes counted from the tail. LINDEX returns a bulk value or null. LSET returns OK, a missing-key error or an out-of-range error. |
| `LINSERT` | BEFORE or AFTER, case-insensitive, at the first byte-for-byte pivot match from the head. Returns the new length, 0 for an absent list or -1 for an absent pivot. |
| `LPOS` | Default or signed RANK, COUNT (including 0 for all matches), MAXLEN (including 0 for no user cap), and combined options. Returns a zero-based integer or null without COUNT and an integer array with COUNT. |
| `LPUSHX`, `RPUSHX` | Accept one or more values, preserve push order, return the new length and return 0 for an absent list. |

## Indexed edits and search

The standalone family check runs with `PYTHONPATH=scripts python3 -m wire_checks.lists` after a locked build. It checks the forms above on Redis 7.2.17 and Kvrocks 2.17.0 using typed RESP2 and RESP3 replies. It covers binary keys and values, empty elements, duplicates, missing and wrong-type keys, option and index errors, pipelined commands, WATCH with committed and aborted EXEC, unchanged deadlines, and acknowledged edits after SIGKILL.

- Redis 7.2.17 wraps some LSET indexes outside the signed 32-bit range onto an existing element. LSET with index 4294967296 overwrites the head there. Kvslate checks the full signed index and leaves the list unchanged.
- Kvrocks accepts leading zeroes in indexes and rejects indexes outside the signed 32-bit range. Its LSET bounds error and list wrong-type errors add `ERR Invalid argument: `. LPOS COUNT arrays contain bulk decimal strings in both protocols. LPOS also differs in the diagnostics for an overflowing RANK, an invalid RANK integer and a missing option value. Kvrocks returns a RESP2 bulk null for an aborted WATCH/EXEC. Kvslate follows Redis on those forms.
- LPOS and LINSERT use the 4,096-row work ceiling. LPOS can return an early match within the ceiling or honor a smaller explicit MAXLEN. LINSERT counts both the pivot search and the rows read for shifting, and checks the 4,096-mutation and 2 MiB temporary-value ceilings before editing. The family check verifies zero partial writes in and out of EXEC. A Rust test covers insertion bounds at both signed position limits.

## Moves and multi-key pops

| Commands | Verified forms |
| --- | --- |
| `LMOVE`, `RPOPLPUSH` | All four LEFT/RIGHT combinations, including mixed case, and the legacy RIGHT-to-LEFT form. Present, missing and wrong-type destinations. Same-key moves rotate only when the ends differ and the list has more than one item. Nonempty source and destination lists keep their deadlines, including one-item same-key moves. |
| `LMPOP` | LEFT and RIGHT with default count or positive COUNT. Checks keys in argument order, including duplicates. Returns the selected binary key and nested bulk values in pop order, or null if all keys are missing. Stops at a wrong-type key before a match, and ignores later keys after a match. The selected key disappears if drained. |

The family check verifies typed direct, pipeline and watched EXEC replies against both pins in RESP2 and RESP3. It verifies source and destination state after SIGKILL, plus row and reply byte ceilings with zero partial pops inside and outside EXEC. Rust tests inject positions at the signed boundary and check both rejected same-key rotations and destination extension, including unchanged source and destination rows.

- Kvrocks prefixes wrong-type errors with `ERR Invalid argument: `. It uses a bulk null for missing LMPOP and aborted WATCH/EXEC in RESP2. Redis and Kvslate use a null array in RESP2, and both pins and Kvslate use RESP3 null.
- LMPOP uses Redis's positive signed integer syntax and diagnostics. Kvrocks can return null for COUNT 0, rejects very large positive counts with an integer range error, accepts leading zeroes and gives different diagnostics for negative counts or a declared key list that cannot fit in the request. Kvslate caps work against the selected list's actual pop size and rejects any over-budget pop before changing it.

## Bounded sort

`SORT` and `SORT_RO` accept lists, sets and sorted sets. The tested forms include numeric ascending and descending order, bytewise ALPHA, a signed LIMIT offset and count, BY string and hash-field patterns, BY without a wildcard to preserve source order, and repeated GET projections. GET # yields the original member. A wildcard substitutes the member at the first `*`, with an optional key suffix and optional `->field`. A projection without a wildcard or a live matching string or hash field returns null. Missing numeric BY weights score zero. Numeric ties and equal ALPHA weights compare member bytes. With BY nosort, lists use list order, sorted sets use score order, and sets use storage member order. DESC reverses the resulting order.

The parser identifies the source, optional STORE destination, and each BY/GET lookup pattern. The evaluator resolves expanded keys in the same transaction and time snapshot as the source. `SORT_RO` rejects STORE. `SORT ... STORE` returns the projected element count, replaces the destination (including a different type or the source itself), clears its deadline, and stores null projections as empty strings. An empty result deletes a live destination. The sort and projection finish before the first write. The 4,096-row ceiling includes source elements and external lookup reads, and result count, list mutations, byte work and reply size have their own existing ceilings. A small LIMIT still requires the input to fit the work budget. The tests check destination contents and deadline after failures and after SIGKILL.

- Redis 7.2.17 non-STORE ALPHA can compare only up to the first NUL and leaves equal external ALPHA weights in a reference-dependent order. Kvslate compares full byte strings and breaks equal weights by member bytes. Redis BY nosort on sets can return its internal set order. Kvslate uses storage member order. Numeric sort covers decimal and infinity scores. Redis also accepts some hexadecimal floating-point spellings such as `0x1p1`, and it can read a member starting with NUL as zero. Kvslate rejects both forms.
- Kvrocks 2.17.0 returns WRONGTYPE for a missing sort source, including STORE. It rejects STORE onto a live non-list and fails to invalidate WATCH on a distinct list destination. It can preserve input order on equal BY weights, accepts NaN scores, rejects decimal scores beginning with whitespace, and can skip numeric validation on an empty LIMIT. Numeric conversion, LIMIT parsing, omitted option values and SORT_RO STORE have different diagnostics. LIMIT numbers outside signed 32-bit range can be rejected by Kvrocks even when the result is empty.
- Kvrocks string pattern lookup omits the suffix after `*` in the tested forms, and treats a trailing `->` like a string lookup. Kvslate and Redis include the key suffix in the lookup and return null for the trailing `->`. A preliminary Kvrocks BY/ALPHA probe with missing weights closed the fixture connection. The family check verifies that form against Redis only.
- The family check compares typed RESP2 and RESP3 replies for both sort commands in direct execution, pipelines and watched EXEC, including list and sorted-set ordering, set members, binary data and projection, source aliasing, destination replacement and clearing, type errors, and limit failures.

### Key extraction

`COMMAND GETKEYS` uses the same typed parse as execution for `LMPOP`, `SORT` and `SORT_RO`. LMPOP reports its requested keys in order, including duplicates. SORT reports the source and the effective STORE destination, including aliases. SORT_RO reports the source. BY and GET patterns resolve to concrete keys only during execution. The fixture checks binary names, repeated destinations, source aliasing, and STORE as a GET argument in both protocols.

Redis reports the same explicit keys on valid commands. Kvrocks reports only the source for SORT with STORE. For invalid SORT_RO STORE queries, Redis still reports the source, Kvrocks returns a read-only syntax error, and Kvslate returns an invalid-arguments error. An ad hoc Kvrocks fixture connection closed on a GETKEYS query for LMOVE. LMOVE and RPOPLPUSH use the registry's existing static two-key positions in Kvslate.

The shared commit “Allow command specs to supply dynamic keys” adds the optional registry callback in `src/command.rs` and dispatches it from `src/command/connection.rs`. The list family supplies the callback.

## Blocking list pops and moves

`BLPOP` and `BRPOP` accept keys in priority order and return a key and item.
`BLMPOP` supports LEFT, RIGHT and COUNT and returns the key and an item array.
`BLMOVE` handles direction pairs and same-key rotation. `BRPOPLPUSH` moves the
source's right item to the destination's left and returns the item. Kvrocks
2.17.0 has no BRPOPLPUSH. The other four commands match both pins on the
verified successful RESP2 and RESP3 forms, including when parked and woken.

Timeouts accept decimal seconds and scientific notation. Zero parks without a
deadline. Negative and non-finite arguments return an error. Inside EXEC the
commands check the staged data immediately. Redis and Kvslate use a RESP2
null array for timeouts and for empty pop slots in EXEC. Empty move slots in
EXEC use bulk null. Kvrocks uses bulk null for BLPOP, BRPOP and BLMPOP and
null array for BLMOVE. RESP3 uses the same null across these forms. Kvrocks
also wraps wrong-type errors and uses different negative-timeout wording.

The engine resolves parked commands in FIFO order and checks keys in request
order after the triggering commit is durable. Waiters use a separate budget
of 32 parked clients and 8 MiB of request frames. A command can wait on at
most 32 keys. Existing pop row, mutation and reply ceilings also apply.
Closing the socket or killing the client cancels a parked request. Up to one
frame of pipeline input can be buffered while waiting. Kvslate grants
`CLIENT UNBLOCK id [TIMEOUT|ERROR]` to operators. Redis has both modes.
Kvrocks 2.17.0 rejects the subcommand.
