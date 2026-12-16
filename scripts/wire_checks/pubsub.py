"""Wire checks for ordered, ephemeral Pub/Sub against the two pinned images."""

import socket
import tempfile
import time
from contextlib import ExitStack

from .runner import Client, daemon, frame, reference

CHANNEL = b"bin:\x00\xff?"
PATTERN = b"bin:\x00[\xfe-\xff]\\?"
WILD = b"bin:*"
VALUE = b"payload\r\n\x00\xff"
OK = (b"+", b"OK")
QUEUED = (b"+", b"QUEUED")
PONG = (b"+", b"PONG")
RESET = (b"+", b"RESET")
NAMES = (
    "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe",
    "sunsubscribe", "publish", "mpublish", "pubsub",
)


def integer(value):
    return b":", value


def bulk(value):
    return b"$", value


def array(*items):
    return b"*", list(items)


def push(version, name, *items):
    return (b">" if version == 3 else b"*"), [bulk(name.encode()), *items]


def expect(client, args, want):
    actual = client.command(*args)
    assert actual == want, (args, actual, want)


def frames(client, *wanted):
    for want in wanted:
        actual = client.reply()
        assert actual == want, (actual, want)


def channels(client, args, *names):
    tag, items = client.command(*args)
    assert tag == b"*" and set(items) == {bulk(name) for name in names}, (args, tag, items, names)
    assert len(items) == len(names), (args, items, names)


def hello(client, version):
    if version == 3:
        tag, props = client.command("HELLO", 3)
        assert tag == b"%" and dict(props)[bulk(b"proto")] == integer(3)


def await_reply(client, args, value):
    deadline = time.monotonic() + 3
    while True:
        reply = client.command(*args)
        if reply == value:
            return
        assert time.monotonic() < deadline, (args, reply, value)
        time.sleep(0.01)


def publication_protocol(server, version):
    return 2 if server == "kvrocks" else version


def subscriber_commands(address, server, version):
    publication = publication_protocol(server, version)
    # Acknowledgements are typed by the subscribing socket's protocol.
    with Client(address) as sub, Client(address) as pub:
        hello(sub, version)
        hello(pub, version)
        nil = (b"_", None) if version == 3 else bulk(None)
        for name in ("unsubscribe", "punsubscribe", "sunsubscribe"):
            expect(sub, (name,), push(version, name, nil, integer(0)))

        sub.sock.sendall(
            frame("SUBSCRIBE", CHANNEL, CHANNEL, b"other")
            + frame("PSUBSCRIBE", PATTERN, WILD)
            + frame("SSUBSCRIBE", CHANNEL, b"shard-only")
        )
        frames(
            sub,
            push(version, "subscribe", bulk(CHANNEL), integer(1)),
            push(version, "subscribe", bulk(CHANNEL), integer(1)),
            push(version, "subscribe", bulk(b"other"), integer(2)),
            push(version, "psubscribe", bulk(PATTERN), integer(3)),
            push(version, "psubscribe", bulk(WILD), integer(4)),
            push(version, "ssubscribe", bulk(CHANNEL), integer(1)),
            push(version, "ssubscribe", bulk(b"shard-only"), integer(2)),
        )
        expect(sub, ("SSUBSCRIBE", CHANNEL), push(version, "ssubscribe", bulk(CHANNEL), integer(2)))
        expect(sub, ("PSUBSCRIBE", PATTERN), push(version, "psubscribe", bulk(PATTERN), integer(4)))
        if version == 2 and server != "kvrocks":
            expect(sub, ("PING",), push(2, "pong", bulk(b"")))
            expect(sub, ("PING", VALUE), push(2, "pong", bulk(VALUE)))
            for args, name in (
                (("GET", "x"), "get"),
                (("PUBLISH", CHANNEL, VALUE), "publish"),
                (("PUBSUB", "NUMPAT"), "pubsub|numpat"),
                (("SELECT", 2), "select"),
                (("HELLO", 3), "hello"),
                (("MULTI",), "multi"),
            ):
                reason = b"only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
                expect(sub, args, (b"-", f"ERR Can't execute '{name}': ".encode() + reason))
        else:
            expect(sub, ("PING",), PONG)
            expect(sub, ("PING", VALUE), bulk(VALUE))
            expect(sub, ("ECHO", VALUE), bulk(VALUE))

        channels(pub, ("PUBSUB", "CHANNELS"), CHANNEL, b"other")
        channels(pub, ("pUbSuB", "cHaNnElS", WILD), CHANNEL)
        channels(pub, ("PUBSUB", "CHANNELS", "nil*"))
        channels(pub, ("PUBSUB", "SHARDCHANNELS"), CHANNEL, b"shard-only")
        channels(pub, ("PUBSUB", "SHARDCHANNELS", b"shard-*"), b"shard-only")
        expect(pub, ("PUBSUB", "NUMPAT"), integer(2))
        for command in ("NUMSUB", "SHARDNUMSUB"):
            expect(pub, ("PUBSUB", command), array())
            expect(pub, ("PUBSUB", command, CHANNEL, b"nobody", CHANNEL),
                   array(bulk(CHANNEL), integer(1), bulk(b"nobody"), integer(0), bulk(CHANNEL), integer(1)))

        # Key type and SELECT are independent of channel identity.
        expect(pub, ("SELECT", 2), OK)
        expect(pub, ("SET", CHANNEL, "key"), OK)
        pub.sock.sendall(frame("PUBLISH", CHANNEL, VALUE) + frame("PUBLISH", "shard-only", VALUE))
        frames(pub, integer(3), integer(0))
        frames(sub, push(publication, "message", bulk(CHANNEL), bulk(VALUE)))
        variants = [sub.reply(), sub.reply()]
        assert sorted(variants) == sorted(
            push(publication, "pmessage", bulk(pattern), bulk(CHANNEL), bulk(VALUE))
            for pattern in (PATTERN, WILD)
        ), variants

        sub.sock.sendall(frame("UNSUBSCRIBE", b"missing", CHANNEL) + frame("PUNSUBSCRIBE") + frame("SUNSUBSCRIBE", b"missing"))
        frames(
            sub,
            push(version, "unsubscribe", bulk(b"missing"), integer(4)),
            push(version, "unsubscribe", bulk(CHANNEL), integer(3)),
        )
        unmatched = [sub.reply(), sub.reply()]
        assert {item[1][1][1] for item in unmatched} == {PATTERN, WILD}, unmatched
        for item, count in zip(unmatched, (2, 1)):
            assert item == push(version, "punsubscribe", item[1][1], integer(count)), unmatched
        frames(sub, push(version, "sunsubscribe", bulk(b"missing"), integer(2)))
        expect(sub, ("UNSUBSCRIBE",), push(version, "unsubscribe", bulk(b"other"), integer(0)))
        if version == 2:
            expect(sub, ("PING",), PONG if server == "kvrocks" else push(2, "pong", bulk(b"")))
        expect(sub, ("SUNSUBSCRIBE", CHANNEL), push(version, "sunsubscribe", bulk(CHANNEL), integer(1)))
        expect(sub, ("SUNSUBSCRIBE",), push(version, "sunsubscribe", bulk(b"shard-only"), integer(0)))
        expect(sub, ("PING",), PONG)
        expect(pub, ("SELECT", 0), OK)


def publish_and_exec(address, server, version):
    publication = publication_protocol(server, version)
    with Client(address) as sub, Client(address) as peer, Client(address) as pub:
        for client in (sub, peer, pub):
            hello(client, version)
        expect(sub, ("SUBSCRIBE", CHANNEL), push(version, "subscribe", bulk(CHANNEL), integer(1)))
        expect(sub, ("PSUBSCRIBE", PATTERN), push(version, "psubscribe", bulk(PATTERN), integer(2)))
        expect(peer, ("PSUBSCRIBE", PATTERN), push(version, "psubscribe", bulk(PATTERN), integer(1)))
        expect(pub, ("PUBSUB", "NUMPAT"), integer(1))
        expect(pub, ("PUBSUB", "NUMSUB", CHANNEL), array(bulk(CHANNEL), integer(1)))

        def receive(*messages):
            for message in messages:
                frames(sub, push(publication, "message", bulk(CHANNEL), bulk(message)),
                       push(publication, "pmessage", bulk(PATTERN), bulk(CHANNEL), bulk(message)))
                frames(peer, push(publication, "pmessage", bulk(PATTERN), bulk(CHANNEL), bulk(message)))

        if server == "redis":
            error, body = pub.command("MPUBLISH", CHANNEL, VALUE)
            assert error == b"-" and body.startswith(b"ERR unknown command 'MPUBLISH'")
        else:
            expect(pub, ("MPUBLISH", "no-subscribers", VALUE), integer(0))
            expect(pub, ("MPUBLISH", CHANNEL, VALUE), integer(3))
            receive(VALUE)
            expect(pub, ("MPUBLISH", CHANNEL, b"one", b"", VALUE), integer(9))
            receive(b"one", b"", VALUE)

        pending = [
            (("MULTI",), OK),
            (("SET", "ordering", VALUE), QUEUED),
            (("PUBLISH", CHANNEL, b"exec-first"), QUEUED),
            (("PUBSUB", "NUMPAT"), QUEUED),
        ]
        second = ("PUBLISH", CHANNEL, b"exec-last") if server == "redis" else ("MPUBLISH", CHANNEL, b"exec-last")
        pending.append((second, QUEUED))
        pub.sock.sendall(b"".join(frame(*args) for args, _ in pending) + frame("EXEC") + frame("GET", "ordering"))
        frames(pub, *(want for _, want in pending),
               array(OK, integer(3), integer(1), integer(3)), bulk(VALUE))
        receive(b"exec-first", b"exec-last")

        # WATCH abort suppresses all queued publications, then a sentinel must be first.
        expect(pub, ("WATCH", "watch-pubsub"), OK)
        expect(pub, ("MULTI",), OK)
        expect(pub, ("PUBLISH", CHANNEL, b"discarded"), QUEUED)
        with Client(address) as writer:
            expect(writer, ("SET", "watch-pubsub", "changed"), OK)
        null = (b"_", None) if version == 3 else (b"*", None)
        if server == "kvrocks":
            null = (b"_", None) if version == 3 else bulk(None)
        expect(pub, ("EXEC",), null)
        expect(pub, ("PUBLISH", CHANNEL, b"sentinel"), integer(3))
        receive(b"sentinel")

        if version == 3:
            # A publisher can itself be subscribed. Check the order relative to its reply.
            for command, reply in (("PUBLISH", integer(3)), ("EXEC", array(integer(3)))):
                if command == "EXEC":
                    expect(sub, ("MULTI",), OK)
                    expect(sub, ("PUBLISH", CHANNEL, VALUE), QUEUED)
                    sub.sock.sendall(frame("EXEC"))
                else:
                    sub.sock.sendall(frame("PUBLISH", CHANNEL, VALUE))
                messages = (
                    push(publication, "message", bulk(CHANNEL), bulk(VALUE)),
                    push(publication, "pmessage", bulk(PATTERN), bulk(CHANNEL), bulk(VALUE)),
                )
                frames(sub, *((reply, *messages) if server == "redis" else (*messages, reply)))
                frames(peer, messages[1])


def transaction_subscriptions(address, server, version):
    for name in NAMES[:6]:
        with Client(address) as client:
            hello(client, version)
            expect(client, ("MULTI",), OK)
            command = (name, "txn-channel")
            if server == "redis":
                expect(client, command, QUEUED)
                if name == "ssubscribe":
                    want = (b"-", b"ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client")
                else:
                    want = push(version, name, bulk(b"txn-channel"), integer(int(name in ("subscribe", "psubscribe"))))
                expect(client, ("EXEC",), array(want))
            else:
                expect(client, command, (b"-", f"ERR {name.upper()} inside MULTI is not allowed".encode()))
                abort = b"EXECABORT Transaction discarded"
                if server != "kvrocks":
                    abort += b" because of previous errors."
                expect(client, ("EXEC",), (b"-", abort))
            expect(client, ("RESET",), RESET)


def reset_and_quit(address, server, version):
    with Client(address) as pub, Client(address) as sub:
        hello(pub, version)
        hello(sub, version)
        for cmd, count in (("SUBSCRIBE", 1), ("PSUBSCRIBE", 2), ("SSUBSCRIBE", 1)):
            expect(sub, (cmd, "cleanup"), push(version, cmd.lower(), bulk(b"cleanup"), integer(count)))
        expect(sub, ("RESET",), RESET)
        reset_null = (b"_", None) if server == "kvrocks" and version == 3 else bulk(None)
        expect(sub, ("GET", "pubsub-after-reset-missing"), reset_null)
        channels(pub, ("PUBSUB", "CHANNELS"))
        expect(pub, ("PUBSUB", "NUMPAT"), integer(0))
        retained = (b"cleanup",) if server == "kvrocks" else ()
        channels(pub, ("PUBSUB", "SHARDCHANNELS"), *retained)
        if server == "kvrocks":
            expect(sub, ("SUNSUBSCRIBE", "cleanup"), push(version, "sunsubscribe", bulk(b"cleanup"), integer(0)))
        expect(sub, ("QUIT",), OK)
        assert sub.reader.read(1) == b""
        await_reply(pub, ("PUBSUB", "SHARDCHANNELS"), array())


def syntax_and_empty(address, server, version):
    publication = publication_protocol(server, version)
    with Client(address) as sub, Client(address) as pub:
        hello(sub, version)
        hello(pub, version)
        nil = (b"_", None) if version == 3 else bulk(None)
        empty = nil if server == "kvrocks" else bulk(b"")
        expect(sub, ("SUBSCRIBE", b""), push(version, "subscribe", empty, integer(1)))
        expect(sub, ("PSUBSCRIBE", b""), push(version, "psubscribe", empty, integer(2)))
        expect(sub, ("PSUBSCRIBE", b"*"), push(version, "psubscribe", bulk(b"*"), integer(3)))
        expect(sub, ("SSUBSCRIBE", b""), push(version, "ssubscribe", empty, integer(1)))
        count = 2 if server == "redis" else 3
        expect(pub, ("PUBLISH", b"", b""), integer(count))
        frames(sub, push(publication, "message", bulk(b""), bulk(b"")))
        deliveries = [sub.reply() for _ in range(count - 1)]
        assert sorted(deliveries) == sorted(
            push(publication, "pmessage", bulk(name), bulk(b""), bulk(b""))
            for name in ((b"",) if count == 2 else (b"", b"*"))
        ), deliveries
        expect(pub, ("PUBSUB", "CHANNELS"), array(empty))
        expect(pub, ("PUBSUB", "SHARDCHANNELS"), array(empty))
        expect(pub, ("PUBSUB", "CHANNELS", b"*"),
               array() if server == "redis" else array(empty))
        expect(pub, ("PUBSUB", "NUMSUB", b""), array(bulk(b""), integer(1)))
        expect(sub, ("SUBSCRIBE", b"not-empty"), push(version, "subscribe", bulk(b"not-empty"), integer(4)))
        if server == "kvrocks":
            tag, items = pub.command("PUBSUB", "CHANNELS", b"")
            assert tag == b"*" and sorted(items, key=repr) == sorted([empty, bulk(b"not-empty")], key=repr), items
        else:
            expect(pub, ("PUBSUB", "CHANNELS", b""), array(bulk(b"")))
        expect(sub, ("UNSUBSCRIBE", b"not-empty"), push(version, "unsubscribe", bulk(b"not-empty"), integer(3)))
        expect(sub, ("UNSUBSCRIBE", b""), push(version, "unsubscribe", empty, integer(2)))
        expect(sub, ("SUNSUBSCRIBE", b""), push(version, "sunsubscribe", empty, integer(0)))
        for cmd in ("SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "PUBLISH", "PUBSUB", "MPUBLISH"):
            if cmd == "MPUBLISH" and server == "redis":
                tag, body = pub.command(cmd)
                assert tag == b"-" and body.startswith(b"ERR unknown command 'MPUBLISH'")
            else:
                detail = b"" if server == "kvrocks" else f" for '{cmd.lower()}' command".encode()
                expect(pub, (cmd,), (b"-", b"ERR wrong number of arguments" + detail))
        for args, redis_error in (
            (("PUBSUB", "bogus"), b"ERR unknown subcommand 'bogus'. Try PUBSUB HELP."),
            (("PUBSUB", "CHANNELS", "*", "extra"), b"ERR unknown subcommand or wrong number of arguments for 'CHANNELS'. Try PUBSUB HELP."),
            (("PUBSUB", "NUMPAT", "extra"), b"ERR wrong number of arguments for 'pubsub|numpat' command"),
        ):
            error = redis_error if server == "redis" else b"ERR Unknown subcommand or wrong number of arguments"
            expect(pub, args, (b"-", error))
        if server == "redis":
            tag, lines = pub.command("PUBSUB", "HELP")
            assert tag == b"*" and all(line[0] == b"+" for line in lines)
        else:
            expect(pub, ("PUBSUB", "HELP"), (b"-", b"ERR Unknown subcommand or wrong number of arguments"))
        # QUIT clears the remaining patterns even when RESP2 disallows other commands.
        expect(sub, ("QUIT",), OK)
        assert sub.reader.read(1) == b""
        await_reply(pub, ("PUBSUB", "NUMPAT"), integer(0))


def protocol_mix(address, server):
    with Client(address) as sub, Client(address) as pub:
        hello(sub, 3)
        expect(sub, ("SUBSCRIBE", "mixed"), push(3, "subscribe", bulk(b"mixed"), integer(1)))
        expect(pub, ("PUBLISH", "mixed", VALUE), integer(1))
        frames(sub, push(publication_protocol(server, 3), "message", bulk(b"mixed"), bulk(VALUE)))
        hello(pub, 3)
        expect(sub, ("SUBSCRIBE", "next"), push(3, "subscribe", bulk(b"next"), integer(2)))
        sub.sock.sendall(frame("ECHO", "before") + frame("GET", "nonexistent"))
        expect(pub, ("PUBLISH", "mixed", VALUE), integer(1))
        outside = [sub.reply() for _ in range(3)]
        assert [item for item in outside if item[0] in (b">", b"*")] == [
            push(publication_protocol(server, 3), "message", bulk(b"mixed"), bulk(VALUE))
        ], outside
        assert [item for item in outside if item[0] not in (b">", b"*")] == [
            bulk(b"before"), (b"_", None)
        ], outside


def shard_publication(address, server):
    for version in (2, 3):
        with Client(address) as sub, Client(address) as pub:
            hello(sub, version)
            hello(pub, version)
            expect(sub, ("SSUBSCRIBE", b"shard"), push(version, "ssubscribe", bulk(b"shard"), integer(1)))
            expect(pub, ("PUBLISH", b"shard", VALUE), integer(0))
            result = pub.command("SPUBLISH", b"shard", VALUE)
            if server == "kvrocks":
                assert result[0] == b"-" and result[1].startswith(b"ERR unknown command"), result
                expect(sub, ("SUNSUBSCRIBE", "shard"), push(version, "sunsubscribe", bulk(b"shard"), integer(0)))
            else:
                assert result == integer(1), result
                frames(sub, push(version, "smessage", bulk(b"shard"), bulk(VALUE)))
                pub.sock.sendall(frame("MULTI") + frame("SPUBLISH", "shard", VALUE) + frame("EXEC"))
                frames(pub, OK, (b"+", b"QUEUED"), array(integer(1)))
                frames(sub, push(version, "smessage", bulk(b"shard"), bulk(VALUE)))
            expect(sub, ("QUIT",), OK)
            assert sub.reader.read(1) == b""
            if server != "kvrocks":
                await_reply(pub, ("PUBSUB", "SHARDCHANNELS", "shard"), array())


def command_metadata(address, server):
    with Client(address) as client:
        tag, items = client.command("COMMAND", "INFO", *NAMES)
        if server == "kvrocks":
            # This pin omits COMMAND INFO metadata for absent names and returns six fields otherwise.
            assert tag == b"*", (tag, items)
        else:
            assert tag == b"*" and len(items) == len(NAMES), (tag, items)
        wanted = set(NAMES)
        if server == "redis":
            wanted.remove("mpublish")
        assert {item[1][0][1].decode() for item in items if item[1] is not None} == wanted, items


def run_wire(address, server):
    command_metadata(address, server)
    for version in (2, 3):
        subscriber_commands(address, server, version)
        publish_and_exec(address, server, version)
        transaction_subscriptions(address, server, version)
        reset_and_quit(address, server, version)
        syntax_and_empty(address, server, version)
    protocol_mix(address, server)
    shard_publication(address, server)


def namespaces(address, server):
    with ExitStack() as clients:
        connect = lambda: clients.enter_context(Client(address))
        admin = connect()
        if server == "kvrocks":
            expect(admin, ("CONFIG", "SET", "requirepass", "pubsub-password"), OK)
            expect(admin, ("AUTH", "pubsub-password"), OK)
        else:
            expect(admin, ("AUTH", "operator", "pubsub-operator"), OK)
        expect(admin, ("NAMESPACE", "ADD", "lane-p-a", "token-a"), OK)
        expect(admin, ("NAMESPACE", "ADD", "lane-p-b", "token-b"), OK)
        sub, a, b = connect(), connect(), connect()
        for client, token in ((sub, "token-a"), (a, "token-a"), (b, "token-b")):
            expect(client, ("AUTH", token), OK)
            hello(client, 3)
        for cmd, count in (("SUBSCRIBE", 1), ("PSUBSCRIBE", 2), ("SSUBSCRIBE", 1)):
            expect(sub, (cmd, "tenant-channel"), push(3, cmd.lower(), bulk(b"tenant-channel"), integer(count)))

        global_channels = server == "kvrocks"
        publication = publication_protocol(server, 3)
        for client, visible in ((a, True), (b, global_channels), (admin, global_channels)):
            names = (b"tenant-channel",) if visible else ()
            channels(client, ("PUBSUB", "CHANNELS"), *names)
            channels(client, ("PUBSUB", "SHARDCHANNELS", "tenant-*"), *names)
            expect(client, ("PUBSUB", "NUMPAT"), integer(int(visible)))
            expect(client, ("PUBSUB", "NUMSUB", "tenant-channel"), array(bulk(b"tenant-channel"), integer(int(visible))))
            expect(client, ("PUBSUB", "SHARDNUMSUB", "tenant-channel"), array(bulk(b"tenant-channel"), integer(int(visible))))
        expect(b, ("PUBLISH", "tenant-channel", "other"), integer(2 if global_channels else 0))
        expect(a, ("PUBLISH", "tenant-channel", "same"), integer(2))
        expect(b, ("MPUBLISH", "tenant-channel", "other-one", "other-two"), integer(4 if global_channels else 0))
        expect(a, ("MPUBLISH", "tenant-channel", "same-one", "same-two"), integer(4))
        other = (b"other-one", b"other-two") if global_channels else ()
        first = (b"other", b"same") if global_channels else (b"same",)
        for msg in (*first, *other, b"same-one", b"same-two"):
            frames(sub, push(publication, "message", bulk(b"tenant-channel"), bulk(msg)),
                   push(publication, "pmessage", bulk(b"tenant-channel"), bulk(b"tenant-channel"), bulk(msg)))

        if server != "kvrocks":
            # A rotated token cannot keep receiving messages for the same namespace.
            expect(admin, ("NAMESPACE", "SET", "lane-p-a", "new-token-a"), OK)
            expect(a, ("AUTH", "new-token-a"), OK)
            expect(a, ("PUBLISH", "tenant-channel", "rotated"), integer(0))
            channels(a, ("PUBSUB", "SHARDCHANNELS"))
            expect(sub, ("AUTH", "token-b"), OK)
            expect(b, ("PUBLISH", "tenant-channel", "switched"), integer(0))
            expect(sub, ("PING",), PONG)


def many_and_slow(address):
    with ExitStack() as clients:
        peers = [clients.enter_context(Client(address)) for _ in range(48)]
        pub = clients.enter_context(Client(address))
        slow = clients.enter_context(Client(address))
        slow.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        for sub in peers:
            expect(sub, ("SUBSCRIBE", "crowd"), push(2, "subscribe", bulk(b"crowd"), integer(1)))
        expect(pub, ("PUBLISH", "crowd", VALUE), integer(len(peers)))
        for sub in peers:
            frames(sub, push(2, "message", bulk(b"crowd"), bulk(VALUE)))
        for sub in peers[:24]:
            sub.sock.shutdown(socket.SHUT_RDWR)
        await_reply(pub, ("PUBSUB", "NUMSUB", "crowd"), array(bulk(b"crowd"), integer(24)))

        expect(slow, ("SUBSCRIBE", "slow"), push(2, "subscribe", bulk(b"slow"), integer(1)))
        healthy = peers[24]
        expect(healthy, ("SUBSCRIBE", "slow"), push(2, "subscribe", bulk(b"slow"), integer(2)))
        large = b"x" * (300 * 1024)
        message = push(2, "message", bulk(b"slow"), bulk(large))
        for _ in range(32):
            tag, count = pub.command("MPUBLISH", "slow", large, large, large)
            assert tag == b":" and count in (3, 6), (tag, count)
            frames(healthy, message, message, message)
            if count == 3:
                break
        else:
            raise AssertionError("the slow receiver remained subscribed")
        tag, stats = pub.command("INFO", "STATS")
        assert tag == b"$" and b"\r\npubsub_slow_disconnects:1\r\n" in stats, stats
        assert pub.command("PING") == PONG
        expect(pub, ("PUBLISH", "crowd", VALUE), integer(24))
        for sub in peers[24:]:
            frames(sub, push(2, "message", bulk(b"crowd"), bulk(VALUE)))
        # Bytes accepted by TCP before eviction may still be readable.
        try:
            while slow.sock.recv(65536):
                pass
        except ConnectionResetError:
            pass


def blocking_interleave(address):
    with Client(address) as sub, Client(address) as pub:
        tag, fields = sub.command("HELLO", 3)
        assert tag == b"%", (tag, fields)
        id_tag, client_id = dict(fields)[bulk(b"id")]
        assert id_tag == b":", (id_tag, client_id)
        expect(sub, ("SUBSCRIBE", "notify"), push(3, "subscribe", bulk(b"notify"), integer(1)))
        sub.sock.sendall(frame("BLPOP", "pubsub-wait", 0) + frame("ECHO", "after-pop"))
        deadline = time.monotonic() + 3
        while True:
            tag, clients = pub.command("CLIENT", "LIST", "ID", client_id)
            assert tag == b"$", (tag, clients)
            if b" cmd=blpop " in clients:
                break
            assert time.monotonic() < deadline, clients
            time.sleep(0.01)
        expect(pub, ("PUBLISH", "notify", "while-parked"), integer(1))
        frames(sub, push(3, "message", bulk(b"notify"), bulk(b"while-parked")))
        expect(pub, ("RPUSH", "pubsub-wait", "deliver"), integer(1))
        frames(sub, array(bulk(b"pubsub-wait"), bulk(b"deliver")), bulk(b"after-pop"))
        expect(sub, ("RESET",), RESET)
        expect(pub, ("PUBLISH", "notify", "gone"), integer(0))


def aborted_exec_and_disconnect(address):
    with Client(address) as pub:
        with Client(address) as sub:
            hello(sub, 3)
            expect(sub, ("SUBSCRIBE", "abort"), push(3, "subscribe", bulk(b"abort"), integer(1)))
            expect(sub, ("PSUBSCRIBE", "abort*"), push(3, "psubscribe", bulk(b"abort*"), integer(2)))
            expect(sub, ("SSUBSCRIBE", "abort"), push(3, "ssubscribe", bulk(b"abort"), integer(1)))
            expect(pub, ("SET", "big-pubsub", b"x" * (800 * 1024)), OK)
            expect(pub, ("MULTI",), OK)
            expect(pub, ("SET", "abort-write", "discard"), QUEUED)
            expect(pub, ("PUBLISH", "abort", "discard"), QUEUED)
            for _ in range(3):
                expect(pub, ("GET", "big-pubsub"), QUEUED)
            expect(pub, ("EXEC",), (b"-", b"EXECABORT Kvslate transaction response exceeds its size limit"))
            expect(pub, ("GET", "abort-write"), bulk(None))
            expect(pub, ("PUBLISH", "abort", "live"), integer(2))
            frames(sub, push(3, "message", bulk(b"abort"), bulk(b"live")),
                   push(3, "pmessage", bulk(b"abort*"), bulk(b"abort"), bulk(b"live")))
        await_reply(pub, ("PUBSUB", "CHANNELS"), array())
        await_reply(pub, ("PUBSUB", "NUMPAT"), integer(0))
        await_reply(pub, ("PUBSUB", "SHARDCHANNELS"), array())


def limits_and_crash():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data) as (proc, address), Client(address) as pub, Client(address) as one, Client(address) as two:
            expect(one, ("SUBSCRIBE", b"z" * 257), (b"-", b"ERR Kvslate Pub/Sub channel names are limited to 256 bytes"))
            expect(one, ("PSUBSCRIBE", b"x" * 128), (b"-", b"ERR Kvslate MATCH patterns are limited to 127 bytes"))
            expect(one, ("SUBSCRIBE", *(str(n) for n in range(33))), (b"-", b"ERR Kvslate subscription limit"))
            channels(pub, ("PUBSUB", "CHANNELS"))
            expect(one, ("SUBSCRIBE", *("once" for _ in range(128))),
                   push(2, "subscribe", bulk(b"once"), integer(1)))
            for _ in range(127):
                frames(one, push(2, "subscribe", bulk(b"once"), integer(1)))
            expect(one, ("SUBSCRIBE", *(str(n) for n in range(31))),
                   push(2, "subscribe", bulk(b"0"), integer(2)))
            for n in range(1, 31):
                frames(one, push(2, "subscribe", bulk(str(n).encode()), integer(n + 2)))
            expect(one, ("SSUBSCRIBE", "would-overflow"), (b"-", b"ERR Kvslate subscription limit"))
            hello(two, 3)
            expect(two, ("SUBSCRIBE", "once"), push(3, "subscribe", bulk(b"once"), integer(1)))
            expect(pub, ("SET", "durable-key", "value"), OK)
            expect(pub, ("PUBLISH", "once", "no-replay"), integer(2))
            frames(one, push(2, "message", bulk(b"once"), bulk(b"no-replay")))
            frames(two, push(3, "message", bulk(b"once"), bulk(b"no-replay")))
            proc.kill()
            assert proc.wait(timeout=10) == -9
            assert one.reader.read(1) == two.reader.read(1) == b""
        with daemon(data) as (_, address), Client(address) as pub, Client(address) as sub:
            expect(pub, ("GET", "durable-key"), bulk(b"value"))
            channels(pub, ("PUBSUB", "CHANNELS"))
            channels(pub, ("PUBSUB", "SHARDCHANNELS"))
            expect(pub, ("PUBSUB", "NUMPAT"), integer(0))
            expect(pub, ("PUBLISH", "once", "before-resubscribe"), integer(0))
            expect(sub, ("SUBSCRIBE", "once"), push(2, "subscribe", bulk(b"once"), integer(1)))
            expect(pub, ("PUBLISH", "once", "after-restart"), integer(1))
            frames(sub, push(2, "message", bulk(b"once"), bulk(b"after-restart")))


def pubsub():
    for server, version in (("redis", "7.2.17"), ("kvrocks", "2.17.0")):
        with reference(server) as address:
            run_wire(address, server)
            if server == "kvrocks":
                namespaces(address, server)
        print(f"Pub/Sub: {server} {version} typed wire checks passed", flush=True)
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        run_wire(address, "kvslate")
        blocking_interleave(address)
        aborted_exec_and_disconnect(address)
        many_and_slow(address)
    with tempfile.TemporaryDirectory() as data, daemon(
        data, KVSLATE_PASSWORD="pubsub-password", KVSLATE_OPERATOR_PASSWORD="pubsub-operator",
    ) as (_, address):
        namespaces(address, "kvslate")
    limits_and_crash()
    print("Pub/Sub: Kvslate wire, scope, slow-reader, bounds and SIGKILL checks passed")


if __name__ == "__main__":
    pubsub()
