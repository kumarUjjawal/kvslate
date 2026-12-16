# JSON

Kvslate provides these commands for JSON documents. Many command names also occur in RedisJSON.
Redis 7.2 without modules has no JSON commands.

| Commands | Options and replies |
| --- | --- |
| `JSON.SET key path value` | Replaces matches or adds a field at a concrete object path. The root path creates a document. |
| `JSON.GET key [options] [path ...]` | Returns JSON text. Accepts `INDENT`, `NEWLINE`, and `SPACE`. Without a path, returns the document. |
| `JSON.DEL`, `JSON.FORGET`, `JSON.TYPE` | Delete path matches or return their types. Without a path, use the root. |
| `JSON.NUMINCRBY`, `JSON.NUMMULTBY` | Add or multiply numeric matches. |
| `JSON.STRAPPEND`, `JSON.STRLEN`, `JSON.TOGGLE` | Append a JSON string, return the count of UTF-8 bytes, or toggle booleans. |
| `JSON.ARRAPPEND`, `JSON.ARRINSERT` | Append or insert one or more JSON values into matched arrays. `ARRINSERT` takes an index. |
| `JSON.ARRINDEX`, `JSON.ARRLEN` | Find a value or return lengths. `ARRINDEX` accepts optional start and exclusive stop indexes. |
| `JSON.ARRPOP`, `JSON.ARRTRIM` | Pop at an optional index or trim to inclusive bounds. If an index is out of range, `ARRPOP` uses the nearest end. |
| `JSON.OBJKEYS`, `JSON.OBJLEN`, `JSON.CLEAR` | Return the object fields, return their count, or clear containers. `JSON.CLEAR` clears the containers that match and sets numbers to zero. |
| `JSON.MGET key [key ...] path` | Returns one result for each key in request order. |
| `JSON.MSET key path value [key path value ...]` | Applies triplets atomically and preserves deadlines. Later triplets see earlier edits. |
| `JSON.MERGE key path value` | Merges objects. A null field in a merge can remove an existing field. |
| `JSON.INFO`, `JSON.DEBUG MEMORY key [path]`, `JSON.RESP` | Return the storage format, encoded sizes, or RESP values. `JSON.RESP` accepts an optional path. |

## Paths and limits

Paths start at `$`. They can use dotted fields, bracket fields, quoted names, indexes, wildcards, unions, slices, and recursive descent.
A filter can test existence or compare a scalar at a concrete relative path. Kvslate rejects function expressions and compound filters.
Reads preserve repeated matches. Writes edit each selected location one time.

A document can contain 4,096 values and 1 MiB of encoded JSON. The maximum depth of a document is 64.
Aggregate work and reply limits apply.

Kvslate keeps the first occurrence of a duplicate object field. Integers use signed or unsigned 64-bit ranges.
Decimals and exponent forms use finite binary64 values.

## Portable values

`TYPE` returns `json`. Relocation preserves the document and its deadline.
`DUMP` and `RESTORE` use the module type `KvslateJS` of Kvslate RDB version 11.
You can use this payload between Kvslate stores. The logical importer rejects JSON.
