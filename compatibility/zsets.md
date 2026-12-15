# Sorted sets

| Commands | Reply and supported options |
| --- | --- |
| `ZADD`, `ZREM`, `ZSCORE`, `ZCARD`, `ZRANGE` | ZADD accepts unconditional decimal score/member pairs, plus signed infinity. ZRANGE accepts ranks, `REV` and `WITHSCORES`. Equal scores sort by binary member. RESP3 emits scores as doubles and scored ranges as pairs. |

## ZSCAN

`ZSCAN key cursor [MATCH glob] [COUNT count]` returns a bulk cursor and a flat array of bulk member/score pairs in RESP2 and RESP3. A complete walk visits the live member index in binary member order. Pages examine at most 128 rows and respect the existing reply limit. A page can be empty with a nonzero cursor. A cursor is single-use, valid across connections to the same process, expires after 60 seconds, and binds to the key, type and live generation. Deleting and recreating a key or restarting invalidates its cursors. An aborted WATCH leaves the input cursor usable.

The pipeline and WATCH/EXEC forms, missing keys, binary and empty members, infinities, COUNT and MATCH were tested against Redis 7.2.17 and Kvrocks 2.17.0. Page sizes, order and tokens differ across engines, so the fixture compares complete walks. Redis can return a compact sorted set in one page regardless of COUNT. Kvrocks returns doubles in RESP3 and can render more digits in RESP2. The Kvrocks fixture checks the score tag and compares the parsed score exactly. Kvrocks prefixes wrong-type errors with `ERR Invalid argument: `, treats a nonnumeric cursor as a new walk, and reports `ERR limit should be a positive integer` for COUNT 0. Kvslate follows the Redis reply and error forms for these cases.

Shared changes for ZSCAN add a member-prefix seek in `src/storage/mod.rs`, expose the existing sorted-set score decoder and score renderer, and route typed collection scans through `src/session.rs`, `src/engine.rs` and `src/transaction.rs` for WATCH/EXEC. The existing SCAN and HSCAN MULTI behavior is preserved. No disk layout changes.

## Member mutations, rank, sampling and counts

| Verified forms | Result and reference differences |
| --- | --- |
| `ZADD [NX\|XX] [GT\|LT] [CH] [INCR]` | Both references agree on conditions, incompatible flags and the one-pair INCR limit. Kvslate follows Redis by applying repeated members in argument order and counting each change under CH. Kvrocks counts at most one change per member. A skipped INCR returns null and an unchanged score does not invalidate WATCH. |
| `ZINCRBY`, `ZADD INCR` | Bulk scores in RESP2 and doubles in RESP3. Opposite infinities return a NaN error before mutation. Kvrocks adds an `ERR Invalid argument: ` prefix to that error, and renders some RESP2 decimals with more digits, such as `0.10000000000000001`. Kvrocks also reports some invalid ZADD scores as `ERR score is not a valid float`. The existing Kvslate decimal parser accepts decimal scores and signed infinities. Redis also accepts hexadecimal float syntax. |
| `ZRANK`, `ZREVRANK` with optional `WITHSCORE`, `ZMSCORE` | Both references agree on ranks, reverse ties, binary members, score types and missing entries. Missing `WITHSCORE` returns a null array in RESP2. |
| `ZRANDMEMBER` with optional count and `WITHSCORES` | Positive count samples without replacement, negative count samples with replacement, zero returns an empty array. The fixture checks cardinality, membership, score equality and uniqueness where required. RESP3 scored samples are nested pairs in Kvslate and Redis, and flat member/double pairs in Kvrocks. |
| `ZCOUNT`, `ZLEXCOUNT` | Inclusive and exclusive bounds and infinities are covered. Lex bounds compare raw member bytes, including empty members. The references agree on lex results for equal scores. Kvrocks uses different malformed-bound errors and returns `ERR min > max` for the reversed `+ -` lex interval. Kvslate and Redis return zero. |

All forms use the existing work and reply ceilings. Rank walks examine at most 4,096 score rows. Random sampling requires a member pool within the row and temporary-byte limits, and the number of draws is bounded independently. The fixtures exercise wrong types, missing keys, pipelines, WATCH and EXEC, and compare the member and score indexes after mutations and SIGKILL. Kvrocks prefixes wrong-type errors with `ERR Invalid argument: `.

## Ranges, range removal and range store

`ZRANGE` supports rank, `BYSCORE` and `BYLEX`, inclusive and exclusive bounds, `REV`, and `LIMIT offset count` for score and lex ranges. The legacy aliases `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX` and `ZREVRANGE` use the same selection. A negative LIMIT count reads to the end. A negative offset gives an empty result in Kvslate and Redis. Kvrocks treats the negative offset as zero in the tested score form. `WITHSCORES` is allowed for rank and score results. The fixture compares flat RESP2 scored arrays and nested RESP3 pairs.

Lex ranges use binary member order. Both pins agree on data with a single score. For an unbounded lex range over mixed scores, Redis returned score order and Kvrocks returned binary member order. Mixed-score lex ordering is outside Redis's specified behavior.

`ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE` and `ZREMRANGEBYLEX` remove selected members and preserve any remaining key's TTL. Redis and Kvslate return zero for inverted score or lex bounds. Kvrocks reports `ERR min > max` in those removal forms.

`ZRANGESTORE` supports rank, score and lex selections, reverse order and the applicable LIMIT options. It replaces the destination with a fresh generation and clears the old deadline. An empty selection removes the destination. Using the destination as the source works because the full selection is read before replacement. `COMMAND INFO ZRANGESTORE` describes both keys. The Kvrocks inventory reports only the first key. COMMAND GETKEYS returns both keys in Kvslate and Redis, and only the destination in Kvrocks. Kvrocks prefixes wrong-type errors with `ERR Invalid argument: `.

Range operations obey the 4,096 examined-row ceiling and the existing temporary, mutation and reply limits. The fixture checks both boundaries, with a 4,096-member removal succeeding and a 4,097-member removal or store leaving source and destination intact. It also checks binary members, empty keys, missing and wrong types, WATCH/EXEC pipelines and exact member/score index agreement after SIGKILL.

## Pops

`ZPOPMIN` and `ZPOPMAX` accept an optional nonnegative count. Omitting count returns a flat member/score pair in RESP3. Supplying count returns nested pairs in Kvslate and Redis RESP3, and still returns a flat array in Kvrocks. RESP2 replies are flat. Redis and Kvslate reject a negative count on a live sorted set. Kvrocks returns an empty array.

`ZMPOP numkeys key ... MIN|MAX [COUNT count]` pops from the first live sorted set in argument order. Missing keys are skipped, and a wrong-type key before the first sorted set errors. A miss returns a null array in RESP2 and null in RESP3. The outer reply contains the selected key and the popped pairs. Redis and Kvslate nest those pairs in RESP2 and RESP3. Kvrocks flattens the pairs inside the outer array. Kvrocks also uses a different error for COUNT 0 and prefixes wrong-type errors with `ERR Invalid argument: `.

The entire selection and output size are checked before any delete. The fixture uses binary and empty members, ties, infinities, both protocols, watched EXEC, and oversized pops that leave all members intact. It compares both indexes after deletion and after SIGKILL.

The sorted-set command specs use the existing dynamic key hook for COMMAND GETKEYS. The fixture verifies ZMPOP key extraction against both pins. The algebra and geo fixtures exercise the same hook for their variable key forms.

## Union, intersection and difference

- `ZUNION` and `ZINTER` support `WEIGHTS`, `AGGREGATE SUM|MIN|MAX` and `WITHSCORES`. The fixture covers negative, zero and infinite weights, opposite infinities under SUM, aliases, and ties. `ZDIFF` preserves the first input's scores and accepts `WITHSCORES`. Kvrocks emits flat scored results in RESP3. Kvslate follows Redis's nested pair form.
- `ZUNIONSTORE`, `ZINTERSTORE` and `ZDIFFSTORE` use a fresh destination generation, clear its TTL, and remove the destination when the result is empty. The fixture uses a destination that aliases an input and checks that type or work errors leave the destination intact.
- `ZINTERCARD [LIMIT n]` accepts zero for no cap and stops at a positive cap. The fixture tests a one-member intersection with another input larger than the row budget. The implementation bounds candidate visits and membership probes together.
- Kvslate follows Redis in accepting plain sets with implicit score 1 and checking all input types, even when a missing input determines the result. Kvrocks rejects plain sets and can return empty before checking a later wrong-type key. Kvrocks also uses different errors for a nonpositive or incomplete numkeys declaration and an invalid aggregate. It prefixes wrong-type replies with `ERR Invalid argument: `.

Both pins were used for typed RESP2 and RESP3 fixtures, including binary keys and members, WATCH/EXEC pipelines and SIGKILL reopen. All inputs and work limits are checked before STORE writes.

## Migration

The importer supports sorted sets through the migration value hooks. It reads bounded ZSCAN pages, uses ZCARD to check the distinct member count and rejects malformed pages or conflicting scores for a repeated member. The verifier fingerprints binary member names and exact IEEE-754 scores in binary member order. It treats signed zero as the same score and includes the exact source deadline. Copy batches ZADD within the existing request limits and applies the source deadline after all batches.

The fixtures copy from Redis 7.2.17 and Kvrocks 2.17.0, including a 1,100-member multi-batch key and a TTL-bearing key with binary members, infinities, a subnormal score and adjacent floating-point values. Typed verification matches both indexes before and after SIGKILL. The verifier rejects a one-ULP score change and a same-count member substitution. A 4,097-member sorted set fails preflight with the fresh destination still empty.

Shared migration files are `src/bin/kvslate-migrate.rs` and `src/bin/kvslate_migrate/value_hooks.rs`. The existing migration fault script now uses a stream for unsupported-type preflight because sorted sets are supported. Its short-TTL case checks the exact copied deadline and then polls briefly for both endpoints to observe expiry. The earlier single observation was intermittent with a Docker source and a host destination. The importer commit adds the typed read and fingerprint hook, ZADD batching and inventory counters. A dry content check against migration-write-pause at `85149f1` combined the importer patches cleanly.

## Geo on sorted-set scores

| Verified forms | Result and reference differences |
| --- | --- |
| `GEOADD [NX\|XX] [CH]` | Ordinary inserts and legal boundary coordinates produce exactly the same sorted-set scores as both pins. All coordinates validate before the first write. Kvslate follows the Redis options. Kvrocks 2.17.0 rejects the tested NX, XX and CH forms with a generic arity error. |
| `GEOPOS`, `GEOHASH` | GEOHASH matches both pins, including boundary coordinates. GEOPOS returns coordinates as bulk strings in RESP2 and doubles in RESP3. RESP2 coordinate strings differ in decimal formatting. The fixture checks numeric error within `1e-14` absolute or relative. Missing positions use Redis's RESP2 null array. Kvrocks uses a null bulk. |
| `GEODIST [m\|km\|ft\|mi]` | Distances match within `0.000050001` in the requested unit. Kvslate and Redis return bulk strings rounded to four decimal places in both protocols. Kvrocks uses more digits and returns RESP3 doubles. |
| `GEORADIUS`, `GEORADIUSBYMEMBER` and their `_RO` forms | The fixture checks radius results, sorting, counting, coordinates, hashes, distances, both STORE variants, wrong types and missing centers. WITHHASH is an integer in Kvslate and Redis, a RESP2 bulk number or RESP3 double in Kvrocks. Only the non-RO forms accept STORE or STOREDIST. |
| `GEOSEARCH` and `GEOSEARCHSTORE` | Support member and longitude/latitude origins, radius and box filters, ASC/DESC, COUNT and COUNT ANY, projections, and STOREDIST for store. Kvrocks rejects ANY and can choose a different result under COUNT without explicit order. Kvslate chooses the nearest member for COUNT without ANY, as Redis does. Without a sort or with COUNT ANY, the bounded score-index traversal can return a different order or sample from either pin. Within identical geo scores, the fixture verifies binary member tie order. |

Search examines at most 4,096 score rows, with bounded candidate memory and output. Destination writes happen only after selection. They clear the old TTL and delete the destination if there are no matches. The fixture includes atomic boundary rejection and a same-key GEOSEARCHSTORE through WATCH/EXEC, and checks both indexes before and after SIGKILL.

STOREDIST keeps full-precision scores. Small differences from platform trigonometry are expected, including whether distance from a member to itself is exactly zero. The fixture compares stored scores within `1e-11` absolute tolerance. Geographic bounds, the indexed grid and the distance formula follow [Redis 7.2.17's geohash implementation](https://github.com/redis/redis/blob/7.2.17/src/geohash.c) and [distance helper](https://github.com/redis/redis/blob/7.2.17/src/geohash_helper.c). Geo uses the existing sorted-set representation. For ordinary ZADD scores outside the geo encoding range, Kvslate reports missing coordinates. Both reference builds decoded positions for the out-of-range scores in the fixture.

Kvrocks prefixes wrong-type and missing-center errors with `ERR Invalid argument: `. It uses a different COUNT 0 error and a slightly different STORE/projection error. In an isolated reference probe, Kvrocks did not reply within five seconds to GEOSEARCH with a negative radius. Kvslate rejects negative radii and negative box dimensions before execution.
