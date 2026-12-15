import tempfile

from .runner import Client, daemon, reference


VECTORS = [
    ('SET', 'fixture:a', 'v'),
    ('SET', b'fixture:\xff', 'v'),
    ('SET', 'fixture:past', 'v', 'PXAT', 1),
    ('KEYS', b'fixture:?', {"unordered": b"*"}),
    ('KEYS', 'missing*', {"unordered": b"*"}),
]


def bounded(actual):
    for offset in range(0, 4100, 500):
        pairs = [part for i in range(offset, min(offset + 500, 4100)) for part in (f"bound:{i}", "x")]
        assert actual.command("MSET", *pairs) == (b"+", b"OK")
    assert actual.command("KEYS", "bound:*")[0] == b"-"


def scans():
    def scan(addr, command, prefix, options):
        token = b"0"
        while True:
            with Client(addr) as client:
                tag, (cursor, data) = client.command(command, *prefix, token, *options)
            assert tag == b"*" and cursor[0] == b"$" and data[0] == b"*"
            yield from data[1]
            token = cursor[1]
            if token == b"0":
                return

    def seed(addr):
        with Client(addr) as c:
            for index in range(40):
                key = b"scan:" + bytes([ord("a") + index % 3]) + bytes([index, 255])
                assert c.command("SET", key, "v") == (b"+", b"OK")
                assert c.command("HSET", "a-hash", key, key + b"\x00") == (b":", 1)
            c.command("SET", "scanned-expired", "v", "PXAT", 1)

    with tempfile.TemporaryDirectory() as data, daemon(data) as (proc, addr), reference() as ref:
        for endpoint in (addr, ref):
            seed(endpoint)
        for command, prefix, options in [
            ("SCAN", [], ["COUNT", 1, "MATCH", "scan:[ab]*", "TYPE", "string"]),
            ("SCAN", [], ["COUNT", 3, "TYPE", "hash"]),
            ("SCAN", [], ["MATCH", "never*"]),
            ("HSCAN", ["a-hash"], ["COUNT", 2, "MATCH", "scan:[^b]*"]),
            ("HSCAN", ["missing"], []),
        ]:
            actual, expected = (list(scan(endpoint, command, prefix, options)) for endpoint in (addr, ref))
            def items(output):
                return set(zip(output[::2], output[1::2])) if command == "HSCAN" else set(output)
            assert items(actual) == items(expected), (command, items(actual), items(expected))

        for command, prefix in [("SCAN", []), ("HSCAN", ["a-hash"])]:
            stable = {b"stable:" + bytes([i, 0, 255]) for i in range(16)}
            def put(client, key):
                return client.command("SET", key, "v") if command == "SCAN" else client.command("HSET", *prefix, key, "v")
            def remove(client, key):
                return client.command("DEL", key) if command == "SCAN" else client.command("HDEL", *prefix, key)
            expected_tags = (b"+", b":")
            with Client(addr) as peer:
                for key in stable:
                    assert put(peer, key)[0] in expected_tags
                transient, token, seen, pages = None, b"0", [], 0
                while True:
                    with Client(addr) as cursor_client:
                        tag, (token_reply, data_reply) = cursor_client.command(command, *prefix, token, "MATCH", "stable:*", "COUNT", 2)
                    assert tag == b"*" and token_reply[0] == b"$" and data_reply[0] == b"*"
                    seen.extend(data_reply[1][::2] if command == "HSCAN" else data_reply[1])
                    pages += 1
                    assert pages < 200, "cursor walk failed to terminate under bounded churn"
                    token = token_reply[1]
                    if token == b"0":
                        break
                    if transient:
                        assert remove(peer, transient) == (b":", 1)
                    transient = b"stable:transient-" + str(pages).encode()
                    assert put(peer, transient)[0] in expected_tags
                # Redis guarantees inclusion of stable elements but leaves transient rows
                # unspecified. Kvslate's exclusive seeks also avoid duplicates.
                observed = [item[1] for item in seen if item[1] in stable]
                assert len(observed) == len(stable) and set(observed) == stable
                if transient:
                    assert remove(peer, transient) == (b":", 1)
        with Client(addr) as c:
            first = c.command("SCAN", 0, "COUNT", 1, "MATCH", "nothing")
            token = first[1][0][1]
            assert first[1][1] == (b"*", []) and token != b"0"
            assert c.command("HSCAN", "a-hash", token)[0] == b"-"
            assert c.command("SCAN", token, "COUNT", 1)[0] == b"*"
            assert c.command("SCAN", token)[0] == b"-"
            hash_token = c.command("HSCAN", "a-hash", 0, "COUNT", 1)[1][0][1]
            assert hash_token != b"0"
            c.command("DEL", "a-hash")
            c.command("HSET", "a-hash", "new", "value")
            assert c.command("HSCAN", "a-hash", hash_token)[0] == b"-"
            before_restart = c.command("SCAN", 0, "COUNT", 1)[1][0][1]
            proc.kill()
            proc.wait()
        with daemon(data) as (_, reopened), Client(reopened) as c:
            assert c.command("SCAN", before_restart)[0] == b"-"
    print("scans: binary Redis reference, cross-connection pagination, filters, and invalidation passed")
