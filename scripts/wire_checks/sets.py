import tempfile

from .runner import Client, compare, daemon, frame, reference


VECTORS = [
    ('SADD', 's', '', b'\xff', '', b'\x00'),
    ('SISMEMBER', 's', b'\xff'),
    ('SCARD', 's'),
    ('SMEMBERS', 's', {"unordered": b"*"}),
    ('SREM', 's', '', '', 'missing'),
    ('PEXPIRE', 's', 60000),
    ('SADD', 's', 'new'),
    ('TYPE', 's'),
    ('HGET', 's', 'f'),
    ('GET', 's'),
    ('MGET', 's', 'l', 'z'),
    ('SREM', 's', b'\xff', b'\x00', 'new'),
    ('TYPE', 's'),
]

RESP3 = [
    ("SADD", "s", "durable", b"\xff"),
    ("SMEMBERS", "s", {"unordered": b"~"}),
]


def reopened(client):
    assert client.command("SISMEMBER", "s", b"\xff") == (b":", 1)


WRONG_TYPE = b"WRONGTYPE Operation against a key holding the wrong kind of value"
OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")


def wrong_type(server):
    prefix = b"ERR Invalid argument: " if server == "kvrocks" else b""
    return b"-", prefix + WRONG_TYPE


def integers(*values):
    return b"*", [(b":", value) for value in values]


def pipeline(client, *commands):
    client.sock.sendall(b"".join(frame(*args) for args in commands))
    return [client.reply() for _ in commands]


def watched_exec(client, keys, *commands):
    assert client.command("WATCH", *keys) == OK
    begin, *queued, result = pipeline(client, ("MULTI",), *commands, ("EXEC",))
    assert begin == OK and queued == [QUEUED] * len(commands)
    return result


def membership(actual, expected, peer, server):
    compare(actual, expected, [
        ("SADD", "membership", b"", b"\xff\x00"),
        ("SMISMEMBER", "membership", b"\xff\x00", b"\x00", b"", b"\xff\x00"),
        ("SMISMEMBER", "membership-missing", b"", b"\xff"),
        ("SMISMEMBER", "membership", *([b""] * 1022)),
    ])
    for client, fixture in ((actual, "kvslate"), (expected, server)):
        assert client.command("SET", "membership-string", "value") == OK
        assert pipeline(
            client,
            ("SMISMEMBER", "membership", b"", b"absent"),
            ("SMISMEMBER", "membership-string", b""),
        ) == [integers(1, 0), wrong_type(fixture)]
        reply = client.command("SMISMEMBER", "membership")
        assert reply == (b"-", (
            b"ERR wrong number of arguments" if fixture == "kvrocks"
            else b"ERR wrong number of arguments for 'smismember' command"
        ))
        assert watched_exec(
            client, ["membership"],
            ("SMISMEMBER", "membership", b"\xff\x00"),
            ("SMISMEMBER", "membership-string", b""),
        ) == (b"*", [integers(1), wrong_type(fixture)])

    # Protocol framing rejects a request with one more member before execution.
    # Check via a separate connection so the ordinary fixture can continue.
    with Client(peer) as client:
        assert client.command("SMISMEMBER", "membership", *([b""] * 1023)) == (
            b"-", b"ERR Protocol error: invalid array length"
        )


SET_LIMIT = (b"-", b"ERR Kvslate set operation exceeds its work limit")
REPLY_LIMIT = (b"-", b"ERR Kvslate response exceeds its size limit")


def member_reply(reply, tag):
    assert reply[0] == tag and all(item[0] == b"$" and isinstance(item[1], bytes) for item in reply[1]), reply
    return [item[1] for item in reply[1]]


def sampled(client, key, population, protocol, pop, count=None, reply=None):
    command = "SPOP" if pop else "SRANDMEMBER"
    if reply is None:
        reply = client.command(command, key, *(() if count is None else (count,)))
    set_tag = b"~" if protocol == 3 else b"*"
    if count is None:
        if not population:
            assert reply == (b"_" if protocol == 3 else b"$", None), reply
            return
        assert reply[0] == b"$", reply
        members = [reply[1]]
    else:
        members = member_reply(reply, set_tag if pop else b"*")
        length = min(len(population), count) if count >= 0 else (-count if population else 0)
        assert len(members) == length, (reply, length)
        if count >= 0:
            assert len(set(members)) == length, reply
    assert set(members) <= population, (reply, population)
    if pop:
        population.difference_update(members)
    assert set(member_reply(client.command("SMEMBERS", key), set_tag)) == population
    assert client.command("TYPE", key) == (b"+", b"set" if population else b"none")


def sampling(client, protocol, server):
    key = f"sampling:{protocol}"
    population = {b"", b"\xff\x00", b"a", b"b"}
    assert client.command("SADD", key, *population) == (b":", 4)
    assert client.command("PEXPIRE", key, 60_000) == (b":", 1)
    for count in (None, 0, 1, 8, -9):
        sampled(client, key, population, protocol, False, count)

    rand, pop, card = pipeline(client, ("SRANDMEMBER", key, 2), ("SPOP", key, 0), ("SCARD", key))
    sampled(client, key, population, protocol, False, 2, rand)
    sampled(client, key, population, protocol, True, 0, pop)
    assert card == (b":", 4)
    sampled(client, key, population, protocol, True)
    assert client.command("PTTL", key)[1] > 0

    reply = watched_exec(client, [key], ("SRANDMEMBER", key, -5), ("SCARD", key))
    assert reply[0] == b"*" and reply[1][1] == (b":", 3)
    sampled(client, key, population, protocol, False, -5, reply[1][0])

    removed, card = pipeline(client, ("SPOP", key, 2), ("SCARD", key))
    sampled(client, key, population, protocol, True, 2, removed)
    assert card == (b":", 1)
    expected = b"~" if protocol == 3 else b"*"
    assert watched_exec(client, [key], ("SPOP", key, 8), ("TYPE", key)) == (
        b"*", [(expected, [(b"$", next(iter(population)))]), (b"+", b"none")]
    )
    population.clear()
    for pop in (False, True):
        sampled(client, key, population, protocol, pop)
        sampled(client, key, population, protocol, pop, 3)

    assert client.command("SET", key, b"wrong\x00type") == OK
    integer_error = (b"-", b"ERR value is not an integer or out of range")
    positive_error = (b"-", b"ERR value is out of range, must be positive")
    syntax_error = (b"-", b"ERR syntax error")
    arity_error = (b"-", b"ERR wrong number of arguments")
    for command in ("SPOP", "SRANDMEMBER"):
        assert client.command(command, key) == wrong_type(server)
        zero = (expected if command == "SPOP" else b"*", [])
        assert client.command(command, key, 0) == (zero if server == "kvrocks" else wrong_type(server))
        assert client.command(command, key, 1, 2) == (arity_error if server == "kvrocks" else syntax_error)
    assert client.command("SPOP", key, -1) == positive_error
    assert client.command("SPOP", key, "x") == (integer_error if server == "kvrocks" else positive_error)
    assert client.command("SRANDMEMBER", key, "x") == integer_error
    assert client.command("SRANDMEMBER", key, -(2**63)) == (
        integer_error if server == "kvrocks" else
        (b"-", b"ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807")
    )
    for command, count in (("SPOP", 2**63 - 1), ("SRANDMEMBER", -(2**63 - 1))):
        empty = (expected if command == "SPOP" else b"*", [])
        assert client.command(command, "sampling-absent", count) == (
            integer_error if server == "kvrocks" else empty
        )
    leading_zero = (expected, []) if server == "kvrocks" else positive_error
    assert client.command("SPOP", "sampling-absent", "01") == leading_zero
    assert client.command("GET", key) == (b"$", b"wrong\x00type")


def add_members(client, key, members):
    for start in range(0, len(members), 512):
        batch = members[start:start + 512]
        assert client.command("SADD", key, *batch) == (b":", len(batch))


def sampling_bounded(client):
    members = [str(n).encode() for n in range(4096)]
    add_members(client, "sampling-bounded", members)
    population = set(members)
    sampled(client, "sampling-bounded", population, 2, False, -4096)
    assert client.command("SRANDMEMBER", "sampling-bounded", -131073) == SET_LIMIT
    assert client.command("SADD", "sampling-bounded", b"overflow") == (b":", 1)
    assert watched_exec(
        client, ["sampling-bounded"],
        ("SPOP", "sampling-bounded", 2), ("SCARD", "sampling-bounded"),
        ("SISMEMBER", "sampling-bounded", "overflow"),
    ) == (b"*", [SET_LIMIT, (b":", 4097), (b":", 1)])
    assert client.command("SRANDMEMBER", "sampling-bounded")[1] in population | {b"overflow"}

    large = [bytes([n]) + b"x" * 700_000 for n in range(3)]
    assert client.command("SADD", "sampling-large", large[0]) == (b":", 1)
    assert client.command("SRANDMEMBER", "sampling-large", -2) == (
        b"*", [(b"$", large[0])] * 2
    )
    assert client.command("SRANDMEMBER", "sampling-large", -3) == (
        b"*", [(b"$", large[0])] * 3
    )
    assert client.command("SRANDMEMBER", "sampling-large", -24) == REPLY_LIMIT
    for member in large[1:]:
        assert client.command("SADD", "sampling-large", member) == (b":", 1)
    assert client.command("SPOP", "sampling-large", 3) == SET_LIMIT
    assert client.command("SMISMEMBER", "sampling-large", large[0]) == integers(1)
    assert client.command("SCARD", "sampling-large") == (b":", 3)
    assert client.command("SPOP", "sampling-reopen", 0) == (b"*", [])
    assert client.command("SADD", "sampling-reopen", b"\xff\x00", b"") == (b":", 2)
    return client.command("SPOP", "sampling-reopen")[1]


def move(client, address, protocol, server):
    source, dest, wrong, missing, removed = (f"move:{protocol}:{name}" for name in (
        "source", "dest", "wrong", "missing", "removed"
    ))
    member = b"\xff\x00"
    assert client.command("SADD", source, member, b"", b"stay") == (b":", 3)
    assert client.command("SADD", dest, member, b"other") == (b":", 2)
    for key in (source, dest):
        assert client.command("PEXPIRE", key, 60_000) == (b":", 1)
    assert client.command("SET", wrong, b"string") == OK
    assert client.command("SMOVE", wrong, source, member) == wrong_type(server)
    assert client.command("SMOVE", source, wrong, b"absent") == wrong_type(server)
    assert client.command("SMOVE", missing, wrong, member) == (
        wrong_type(server) if server == "kvrocks" else (b":", 0)
    )
    assert client.command("SMOVE", source, dest, b"absent") == (b":", 0)

    assert client.command("WATCH", source) == OK
    with Client(address) as other:
        assert other.command("SMOVE", source, source, member) == (b":", 1)
    assert pipeline(client, ("MULTI",), ("SCARD", source), ("EXEC",)) == [
        OK, QUEUED,
        (b"_" if protocol == 3 else b"$", None) if server == "kvrocks" else (b"*", [(b":", 3)]),
    ]
    assert client.command("SMOVE", source, source, b"absent") == (b":", 0)
    assert client.command("SMOVE", source, dest, member) == (b":", 0 if server == "kvrocks" else 1)
    assert client.command("SMISMEMBER", source, member, b"", b"stay") == integers(0, 1, 1)
    assert client.command("SCARD", dest) == (b":", 2)
    assert pipeline(client, ("SMOVE", source, dest, b""), ("SMISMEMBER", dest, member, b"")) == [
        (b":", 1), integers(1, 1),
    ]
    for key in (source, dest):
        assert client.command("PTTL", key)[1] > 0

    assert client.command("WATCH", source, dest) == OK
    with Client(address) as other:
        assert other.command("SMOVE", source, dest, b"stay") == (b":", 1)
    tag = b"_" if protocol == 3 else (b"$" if server == "kvrocks" else b"*")
    assert pipeline(client, ("MULTI",), ("SCARD", source), ("EXEC",)) == [OK, QUEUED, (tag, None)]
    assert client.command("TYPE", source) == (b"+", b"none")
    assert watched_exec(
        client, [dest, removed],
        ("SMOVE", dest, removed, member),
        ("SMISMEMBER", removed, member),
        ("PTTL", removed),
    ) == (b"*", [(b":", 1), integers(1), (b":", -1)])
    assert client.command("SMISMEMBER", dest, member, b"", b"other", b"stay") == integers(0, 1, 1, 1)


def algebra(client, protocol, server):
    tag = b"~" if protocol == 3 else b"*"
    for op, wanted in (
        ("SINTER", {b"\x00", b"common"}),
        ("SUNION", {b"", b"\x00", b"\xff", b"common"}),
        ("SDIFF", {b""}),
    ):
        prefix = f"algebra:{protocol}:{op}:".encode()
        left, right, absent, wrong, dest = (
            prefix + suffix for suffix in (b"left\x00", b"right", b"absent", b"wrong", b"dest")
        )
        assert client.command("SADD", left, b"", b"\x00", b"common") == (b":", 3)
        assert client.command("SADD", right, b"\xff", b"\x00", b"common") == (b":", 3)
        assert client.command("SET", wrong, "old") == OK
        assert set(member_reply(client.command(op, left, right), tag)) == wanted
        assert set(member_reply(client.command(op, left, right, right), tag)) == wanted
        assert set(member_reply(client.command(op, left, left), tag)) == (
            set() if op == "SDIFF" else {b"", b"\x00", b"common"}
        )
        assert client.command(op, wrong, absent) == wrong_type(server)
        empty_or_error = (tag, []) if op == "SINTER" and server == "kvrocks" else wrong_type(server)
        assert client.command(op, absent, wrong) == empty_or_error
        reply, missing = pipeline(client, (op, left, right), (op, absent))
        assert set(member_reply(reply, tag)) == wanted
        assert missing == (tag, [])

        store = op + "STORE"
        assert client.command("SET", dest, "was-a-string") == OK
        assert client.command("PEXPIRE", dest, 60_000) == (b":", 1)
        assert client.command(store, dest, wrong, left) == wrong_type(server)
        assert client.command("GET", dest) == (b"$", b"was-a-string")
        assert client.command("PTTL", dest)[1] > 0
        assert client.command(store, dest, absent, wrong) == (
            (b":", 0) if op == "SINTER" and server == "kvrocks" else wrong_type(server)
        )
        assert client.command("TYPE", dest) == (
            b"+", b"none" if op == "SINTER" and server == "kvrocks" else b"string"
        )

        assert client.command("PEXPIRE", left, 60_000) == (b":", 1)
        assert client.command(store, left, left, wrong) == wrong_type(server)
        assert client.command("SCARD", left) == (b":", 3)
        assert client.command("PTTL", left)[1] > 0
        tx = watched_exec(client, [left, right, dest], (op, left, right), (store, left, left, right), ("SMEMBERS", left))
        assert tx[0] == b"*" and tx[1][1] == (b":", len(wanted))
        assert set(member_reply(tx[1][0], tag)) == wanted
        assert set(member_reply(tx[1][2], tag)) == wanted
        assert client.command("PTTL", left) == (b":", -1)
        # Restore the input, then replace the other input instead.
        add_members(client, left, list({b"", b"\x00", b"common"} - wanted))
        if op == "SUNION":
            assert client.command("SREM", left, b"\xff") == (b":", 1)
        replies = pipeline(client, (store, right, left, right), ("SMEMBERS", right))
        assert replies[0] == (b":", len(wanted))
        assert set(member_reply(replies[1], tag)) == wanted

        assert client.command("SET", dest, "replacement") == OK
        assert client.command("PEXPIRE", dest, 60_000) == (b":", 1)
        assert client.command(store, dest, right) == (b":", len(wanted))
        assert set(member_reply(client.command("SMEMBERS", dest), tag)) == wanted
        assert client.command("PTTL", dest) == (b":", -1)
        assert client.command(store, dest, absent) == (b":", 0)
        assert client.command("TYPE", dest) == (b"+", b"none")
        assert client.command(store, dest, dest) == (b":", 0)


def intercard(client, protocol, server):
    left, right, wrong, absent = (f"intercard:{protocol}:{suffix}" for suffix in ("left", "right", "wrong", "absent"))
    assert client.command("SADD", left, b"", b"\xff", b"\x00") == (b":", 3)
    assert client.command("SADD", right, b"\xff", b"\x00", b"other") == (b":", 3)
    assert client.command("SET", wrong, "wrong") == OK
    for limit, expected in (((), 2), (("limit", 0), 2), (("LiMiT", 1), 1), (("LIMIT", 4), 2)):
        assert client.command("SINTERCARD", 2, left, right, *limit) == (b":", expected)
    key_reply = (b"*", [(b"$", left.encode()), (b"$", right.encode())])
    assert client.command("COMMAND", "GETKEYS", "SINTERCARD", 2, left, right, "LIMIT", 1) == key_reply
    assert client.command("COMMAND", "GETKEYS", "SINTERCARD", 2, left, right, "LIMIT") == (
        (b"-", b"ERR Invalid syntax found in this command arguments: wrong number of arguments")
        if server == "kvrocks" else key_reply
    )
    assert client.command("COMMAND", "GETKEYS", "SINTERCARD", 2, left) == (b"-", (
        b"ERR Invalid syntax found in this command arguments: wrong number of arguments"
        if server == "kvrocks" else b"ERR Invalid arguments specified for command"
    ))
    assert client.command("SINTERCARD", 3, left, right, right) == (b":", 2)
    assert client.command("SINTERCARD", 2, left, absent) == (b":", 0)
    assert client.command("SINTERCARD", 2, wrong, absent) == wrong_type(server)
    assert client.command("SINTERCARD", 2, absent, wrong) == (
        (b":", 0) if server == "kvrocks" else wrong_type(server)
    )
    assert pipeline(client, ("SINTERCARD", 3, left, right, right), ("SINTERCARD", 1, left, "LIMIT", 1)) == [
        (b":", 2), (b":", 1)
    ]
    assert watched_exec(client, [left, right], ("SINTERCARD", 2, left, right), ("SCARD", left)) == (
        b"*", [(b":", 2), (b":", 3)]
    )
    syntax = b"ERR syntax error"
    keys = b"ERR numkeys should be greater than 0"
    invalid_limit = b"ERR LIMIT can't be negative"
    positive = b"ERR value is out of range, must be positive"
    arity = b"ERR wrong number of arguments"
    integer = b"ERR value is not an integer or out of range"
    for args, redis, kvrocks in (
        ((0, left), keys, positive),
        ((-1, left), keys, positive),
        (("bad", left), keys, integer),
        ((3, left, right), b"ERR Number of keys can't be greater than number of args", arity),
        ((1, left, "bogus", 2), syntax, arity),
        ((1, left, "LIMIT"), syntax, arity),
        ((1, left, "LIMIT", 1, "extra"), syntax, arity),
        ((1, left, "LIMIT", -1), invalid_limit, invalid_limit),
        ((1, left, "LIMIT", "bad"), invalid_limit, integer),
        ((1, left, "LIMIT", 2**63), invalid_limit, integer),
    ):
        assert client.command("SINTERCARD", *args) == (b"-", kvrocks if server == "kvrocks" else redis), args
    assert client.command("SINTERCARD", "01", left) == (
        (b":", 3) if server == "kvrocks" else (b"-", keys)
    )
    assert client.command("SINTERCARD", 1, left, "LIMIT", "01") == (
        (b":", 1) if server == "kvrocks" else (b"-", invalid_limit)
    )
    for limit in (2**31, 2**63 - 1):
        assert client.command("SINTERCARD", 2, left, right, "LIMIT", limit) == (
            (b"-", integer) if server == "kvrocks" else (b":", 2)
        )


def algebra_bounded(client):
    members = [str(n).encode() for n in range(4096)]
    add_members(client, "algebra-boundary", members)
    for op in ("SUNION", "SDIFF", "SINTER"):
        assert set(member_reply(client.command(op, "algebra-boundary"), b"*")) == set(members)
        assert client.command(op + "STORE", "algebra-at-limit", "algebra-boundary") == (b":", 4096)
    assert client.command("SINTERCARD", 1, "algebra-boundary") == (b":", 4096)
    assert client.command("SADD", "algebra-boundary", b"overflow") == (b":", 1)
    assert client.command("SINTERCARD", 1, "algebra-boundary", "LIMIT", 1) == (b":", 1)
    assert client.command("SINTERCARD", 1, "algebra-boundary") == SET_LIMIT
    assert client.command("SADD", "algebra-small", b"one") == (b":", 1)
    small = ("algebra-small", "algebra-boundary")
    assert client.command("SINTER", *small) == (b"*", [])
    assert client.command("SUNION", *small) == SET_LIMIT

    assert client.command("SADD", "algebra-dest", b"old\x00") == (b":", 1)
    assert client.command("PEXPIRE", "algebra-dest", 60_000) == (b":", 1)
    expiration = client.command("PEXPIRETIME", "algebra-dest")
    assert expiration[1] > 0
    for op in ("SUNION", "SDIFF", "SINTER"):
        assert watched_exec(
            client, ["algebra-dest"],
            (op + "STORE", "algebra-dest", "algebra-boundary"),
            ("SMEMBERS", "algebra-dest"),
        ) == (b"*", [SET_LIMIT, (b"*", [(b"$", b"old\x00")])])
        assert client.command("PEXPIRETIME", "algebra-dest") == expiration

    for n in range(3):
        assert client.command("SADD", "algebra-large", bytes([n]) + b"x" * 700_000) == (b":", 1)
    assert client.command("SUNION", "algebra-large") == REPLY_LIMIT
    assert client.command("SUNIONSTORE", "algebra-large", "algebra-large") == SET_LIMIT
    assert client.command("SCARD", "algebra-large") == (b":", 3)
    long_key = b"\x00" * 400_000
    assert client.command("SET", long_key, b"old") == OK
    assert client.command("SADD", "algebra-short", 1, 2, 3) == (b":", 3)
    assert client.command("SUNIONSTORE", long_key, "algebra-short") == SET_LIMIT
    assert client.command("GET", long_key) == (b"$", b"old")
    assert client.command("DEL", long_key) == (b":", 1)
    assert client.command("SADD", long_key, 1, 2, 3, 4) == (b":", 4)
    assert client.command("SPOP", long_key, 3) == SET_LIMIT
    assert client.command("SMISMEMBER", long_key, 1, 2, 3, 4) == integers(1, 1, 1, 1)
    return expiration


INVALID_CURSOR = (b"-", b"ERR invalid, expired or mismatched Kvslate scan cursor")
SCAN_MEMBERS = {b"", b"\x00", b"\xff"} | {b"a\x00" + f"{n:03}".encode() for n in range(260)}


def scan_page(reply):
    assert reply[0] == b"*" and len(reply[1]) == 2, reply
    token, members = reply[1]
    assert token[0] == b"$" and token[1].isdigit(), token
    return token[1], member_reply(members, b"*")


def scan_walk(client, key, options, token=b"0"):
    seen_tokens = set()
    seen_members = set()
    while True:
        token, page = scan_page(client.command("SSCAN", key, token, *options))
        seen_members.update(page)
        if token == b"0":
            return seen_members
        assert token not in seen_tokens and len(seen_tokens) < 1024
        seen_tokens.add(token)


def sscan(client, protocol, server):
    key, wrong, absent, tx_key = (
        f"scan:{protocol}:{name}" for name in ("set", "wrong", "missing", "tx")
    )
    add_members(client, key, sorted(SCAN_MEMBERS))
    assert client.command("SET", wrong, "string") == OK
    zero_page = (b"*", [(b"$", b"0"), (b"*", [])])
    assert client.command("SSCAN", absent, 0) == zero_page
    assert client.command("SSCAN", wrong, 0) == wrong_type(server)

    assert scan_walk(client, key, ("COUNT", 7)) == SCAN_MEMBERS
    assert scan_walk(client, key, ("cOuNt", 7, "mAtCh", b"a\x000??")) == {
        member for member in SCAN_MEMBERS if member.startswith(b"a\x000")
    }
    assert scan_walk(client, key, ("MATCH", b"*\x00*", "COUNT", 7)) == (
        SCAN_MEMBERS if server == "kvrocks" else {member for member in SCAN_MEMBERS if b"\x00" in member}
    )
    assert scan_walk(client, key, ("MATCH", "miss*", "COUNT", 1)) == set()

    first, missing, type_error = pipeline(
        client, ("SSCAN", key, 0, "COUNT", 1), ("SSCAN", absent, 0), ("SSCAN", wrong, 0)
    )
    token, members = scan_page(first)
    assert token != b"0" and set(members) <= SCAN_MEMBERS
    assert (missing, type_error) == (zero_page, wrong_type(server))
    empty_token, page = scan_page(client.command("SSCAN", key, 0, "COUNT", 1, "MATCH", "miss*"))
    assert page == []
    if server != "kvrocks":
        assert empty_token != b"0"
    else:
        assert empty_token == b"0"

    assert watched_exec(client, [tx_key], ("SADD", tx_key, b"\xff\x00"), ("SSCAN", tx_key, 0)) == (
        b"*", [(b":", 1), (b"*", [(b"$", b"0"), (b"*", [(b"$", b"\xff\x00")])])]
    )
    assert client.command("SSCAN", absent, 12345) == (INVALID_CURSOR if server == "kvslate" else zero_page)
    for args, redis_error, kvrocks_error in (
        (("COUNT", 0), b"ERR syntax error", b"ERR limit should be a positive integer"),
        (("COUNT", "x"), b"ERR value is not an integer or out of range", b"ERR not started as an integer"),
        (("COUNT",), b"ERR syntax error", b"ERR no more item to parse"),
        (("TYPE", "set"), b"ERR syntax error", b"ERR syntax error"),
    ):
        assert client.command("SSCAN", key, 0, *args) == (b"-", kvrocks_error if server == "kvrocks" else redis_error)
    for raw in ("bad", -1):
        reply = client.command("SSCAN", key, raw, "COUNT", 7)
        if server == "kvrocks" or server == "redis" and raw == -1:
            assert set(scan_page(reply)[1]) <= SCAN_MEMBERS
        else:
            assert reply == (b"-", b"ERR invalid cursor")
    reply = client.command("SSCAN", key, 0, "NOVALUES")
    if server == "kvrocks":
        assert set(scan_page(reply)[1]) <= SCAN_MEMBERS
    else:
        assert reply == (b"-", b"ERR syntax error")

    long_pattern = client.command("SSCAN", key, 0, "MATCH", b"x" * 128)
    if server == "kvslate":
        assert long_pattern == (b"-", b"ERR Kvslate MATCH patterns are limited to 127 bytes")
    else:
        assert scan_page(long_pattern)[1] == []

    removed, added = b"a\x00150", b"new\x00"
    assert client.command("SREM", key, removed) == (b":", 1)
    assert client.command("SADD", key, added) == (b":", 1)
    seen = set(members) | scan_walk(client, key, ("COUNT", 7), token)
    assert SCAN_MEMBERS - {removed} <= seen <= SCAN_MEMBERS | {added}


def sscan_bounded(client, address):
    key, other = "scan:scope", "scan:other"
    for name in (key, other):
        add_members(client, name, sorted(SCAN_MEMBERS))
    token, members = scan_page(client.command("SSCAN", key, 0, "COUNT", 10000))
    assert token != b"0" and len(members) == 128
    assert client.command("SSCAN", other, token) == INVALID_CURSOR
    assert client.command("HSCAN", key, token) == INVALID_CURSOR
    assert client.command("ZSCAN", key, token) == INVALID_CURSOR
    assert client.command("SCAN", token) == INVALID_CURSOR
    with Client(address) as second:
        new_token, page = scan_page(second.command("SSCAN", key, token, "COUNT", 1))
    assert new_token != b"0" and len(page) == 1
    assert client.command("SSCAN", key, token) == INVALID_CURSOR
    assert client.command("SUNIONSTORE", key, key) == (b":", len(SCAN_MEMBERS))
    assert client.command("SSCAN", key, new_token) == INVALID_CURSOR
    token, _ = scan_page(client.command("SSCAN", key, 0, "COUNT", 1))
    assert client.command("PEXPIRE", key, 0) == (b":", 1)
    assert client.command("SSCAN", key, token) == INVALID_CURSOR
    assert client.command("SADD", key, b"replacement") == (b":", 1)
    assert client.command("SSCAN", key, token) == INVALID_CURSOR

    token, page = scan_page(client.command("SSCAN", "algebra-large", 0, "COUNT", 10000))
    assert token != b"0" and len(page) == 2
    assert set(page) | scan_walk(client, "algebra-large", ("COUNT", 10000), token) == {
        bytes([n]) + b"x" * 700_000 for n in range(3)
    }
    token, _ = scan_page(client.command("SSCAN", other, 0, "COUNT", 1))
    assert token != b"0"
    return token


def family_check():
    for server in ("redis", "kvrocks"):
        with tempfile.TemporaryDirectory() as data, reference(server) as ref:
            with daemon(data) as (writer, address):
                for protocol in (2, 3):
                    with Client(address) as actual, Client(ref) as expected:
                        for client in (actual, expected):
                            assert client.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
                        membership(actual, expected, address, server)
                        sampling(actual, protocol, "kvslate")
                        sampling(expected, protocol, server)
                        move(actual, address, protocol, "kvslate")
                        move(expected, ref, protocol, server)
                        for client, fixture in ((actual, "kvslate"), (expected, server)):
                            algebra(client, protocol, fixture)
                            intercard(client, protocol, fixture)
                            sscan(client, protocol, fixture)
                with Client(address) as client:
                    popped = sampling_bounded(client)
                    algebra_expiration = algebra_bounded(client)
                    scan_token = sscan_bounded(client, address)
                writer.kill()
                assert writer.wait() == -9
            with daemon(data) as (_, address), Client(address) as client:
                assert client.command("SMISMEMBER", "membership", b"", b"\xff\x00", b"absent") == integers(1, 1, 0)
                assert popped in {b"", b"\xff\x00"}
                assert set(member_reply(client.command("SMEMBERS", "sampling-reopen"), b"*")) == {b"", b"\xff\x00"} - {popped}
                assert client.command("SCARD", "sampling-bounded") == (b":", 4097)
                assert client.command("SCARD", "sampling-large") == (b":", 3)
                for protocol in (2, 3):
                    assert client.command("TYPE", f"move:{protocol}:source") == (b"+", b"none")
                    assert client.command("SMISMEMBER", f"move:{protocol}:dest", b"\xff\x00", b"", b"other", b"stay") == integers(0, 1, 1, 1)
                    assert client.command("PTTL", f"move:{protocol}:dest")[1] > 0
                    assert client.command("SMISMEMBER", f"move:{protocol}:removed", b"\xff\x00") == integers(1)
                    assert scan_walk(client, f"scan:{protocol}:tx", ()) == {b"\xff\x00"}
                    for op, wanted in (
                        ("SINTER", {b"\x00", b"common"}),
                        ("SUNION", {b"", b"\x00", b"\xff", b"common"}),
                        ("SDIFF", {b""}),
                    ):
                        prefix = f"algebra:{protocol}:{op}:"
                        assert set(member_reply(client.command("SMEMBERS", prefix + "right"), b"*")) == wanted
                        assert client.command("TYPE", prefix + "dest") == (b"+", b"none")
                assert client.command("SCARD", "algebra-at-limit") == (b":", 4096)
                assert client.command("SCARD", "algebra-large") == (b":", 3)
                assert client.command("PEXPIRETIME", "algebra-dest") == algebra_expiration
                assert client.command("SMEMBERS", "algebra-dest") == (b"*", [(b"$", b"old\x00")])
                assert client.command("SSCAN", "scan:other", scan_token) == INVALID_CURSOR
                assert scan_walk(client, "scan:other", ("COUNT", 128)) == SCAN_MEMBERS
        print(f"sets: typed RESP2/RESP3 checks against {server}, Kvslate limits, and SIGKILL reopen passed")


if __name__ == "__main__":
    family_check()
