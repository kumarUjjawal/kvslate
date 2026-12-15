# Scans and glob matching

| Commands | Reply and supported options |
| --- | --- |
| `KEYS` | Binary glob over live keys outside MULTI. Returns an error if the scan exceeds 16,384 examined rows, 4,096 matches, or the reply limit. |
| `SCAN`, `HSCAN` | Reply is a bulk cursor and array. Both support `COUNT` and binary glob `MATCH`, and SCAN supports `TYPE`. HSCAN uses alternating field/value items in both protocols. |
