# Search

Search works over hashes and JSON documents. An index belongs to one database or one named namespace.

| Command | Effect |
| --- | --- |
| `FT.CREATE index [ON HASH\|JSON] [PREFIX count prefix ...] SCHEMA field type ...` | Creates an index. The default type is `HASH`. With no prefixes, all keys are in scope. |
| `FT._LIST` | Returns the names of ready indexes. |
| `FT.INFO index` | Returns the definition and the build progress. |
| `FT.DROPINDEX index` | Removes the index and leaves its documents in place. |
| `FT.TAGVALS index field` | Returns distinct indexed tags. RESP3 uses a set. |
| `FT.SEARCH index query [options]` | Returns the document keys that match and the projected fields. |
| `FT.EXPLAIN index query [options]` | Returns the query plan as a string. |
| `FT.SEARCHSQL statement` | Runs a search with SQL syntax. |
| `FT.EXPLAINSQL statement` | Returns the SQL query plan as a string. |

A schema field has the type `TAG [SEPARATOR byte] [CASESENSITIVE]` or `NUMERIC`. The two types accept `NOINDEX`.
A tag string splits on the separator. The default separator is a comma for both document types.
A JSON array of strings can supply tags directly.

The schema accepts concrete JSON paths such as `$.brand`, without an alias.
A filter must use a simple field identifier. Paths with punctuation can appear in `RETURN` and `FT.TAGVALS`.
In a TAG filter, `@field:{3.14}` and `@field:{3\.14}` match the same tag.

`*` matches all documents. `@brand:{acme|contoso}` matches tags and `@price:[10 20]` matches numbers.
A `(` before an endpoint excludes the endpoint. `-inf` and `+inf` are open ends.

A space joins filters with AND. `|` is OR, `-` is negation, and parentheses group filters.
Tag punctuation needs double quotes or backslash escapes.

`FT.SEARCH` accepts `RETURN count field ...`, `SORTBY numeric-field [ASC|DESC]`, `LIMIT offset count`,
`PARAMS count name value ...`, and `DIALECT 2`. A parameter can supply a tag or a range endpoint.

The first reply item is the number of documents in the returned page.
The requested schema fields come after each key. Missing field values use empty bulk strings.

A numeric scan orders by value, then by key. Descending order reverses both. Exact tag scans order by key.

SQL keywords must be lowercase. An example is `select brand,price from products where brand hastag "acme" and price >= 10 order by price desc limit 5`.
SQL supports comparisons, `hastag`, Boolean expressions, numeric ordering, and `limit offset, count`.

## Visibility and limits

A build scans existing keys in maintenance.
During the build, `FT.INFO` returns the snapshot sequence and the count of examined documents.
Until the index is ready, search and tag enumeration return `TRYAGAIN`.

A search sees current keys and fields at its ordered transaction time. A search excludes expired data.
`FLUSHDB` and `FLUSHALL` empty the affected indexes and retain their definitions.
If you delete a named namespace, Kvslate removes its indexes.
Index creation and index removal are available outside transactions and scripts. Reads work inside both.

A store can hold 16 indexes. Each database or namespace can hold up to four indexes.
A definition can have 16 fields and 16 prefixes.
Index names, field names, and prefixes can use up to 256 bytes. Queries can use up to 8 KiB.

A search examines up to 4,096 document keys and uses up to 2 MiB of temporary work.
Results can contain up to 4,096 documents within the 2 MiB reply limit.
If a query exceeds a limit, the server returns a work-limit error. It returns no partial page.

## Differences from RediSearch

Kvslate supports TAG and NUMERIC. `FT.CREATE` rejects VECTOR and TEXT.
Kvslate uses concrete JSON paths and a comma separator for JSON strings. Numeric fields sort without `SORTABLE`.

Projection uses schema fields. The reply count is the number of documents in the returned page.
The extended result options of RediSearch and tag wildcard matching are not available.
`FT.DROPINDEX` leaves documents in place. `FT.SEARCHSQL` and `FT.EXPLAINSQL` provide the SQL forms.
