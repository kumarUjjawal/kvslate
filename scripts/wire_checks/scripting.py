"""Typed Lua replies, transaction behavior and recovery against pinned references."""

import hashlib
import select
import tempfile

from .runner import Client, daemon, frame, reference

OK = b"+", b"OK"
QUEUED = b"+", b"QUEUED"
KEY = b"lua\x00\xff"
VAL = b"value\x00\xff\r\n"
BODY = "local key=KEYS[1]; redis.call('SET',key,ARGV[1]); return redis.call('GET',key)"
READ = "return {KEYS[1], ARGV[1], redis.call('GET', KEYS[1])}"
WRITE_ERROR = "redis.call('SET',KEYS[1],ARGV[1]); error('expected script error')"


def array(*items):
    return b"*", list(items)


def bulk(value):
    return b"$", value


def integer(value):
    return b":", value


def err(value):
    return b"-", value


def sha(code):
    return hashlib.sha1(code.encode()).hexdigest().encode()


def expect(client, args, wanted):
    result = client.command(*args)
    assert result == wanted, (args, result, wanted)


def error(client, args, excerpt):
    tag, body = client.command(*args)
    assert tag == b"-" and excerpt in body, (args, tag, body, excerpt)


def pipeline(client, *cases):
    client.sock.sendall(b"".join(frame(*command) for command, _ in cases))
    for args, wanted in cases:
        result = client.reply()
        assert result == wanted, (args, result, wanted)


def transcript(address, server, protocol):
    kv = server == "kvrocks"
    local = server == "kvslate"
    null = (b"_", None) if protocol == 3 else bulk(None)
    version_tag = b"%" if protocol == 3 else b"*"
    with Client(address) as c, Client(address) as peer:
        assert c.command("HELLO", protocol)[0] == version_tag
        expect(c, ("SCRIPT", "FLUSH"), OK)
        for mode in ("ASYNC", "SYNC"):
            if kv:
                error(c, ("SCRIPT", "FLUSH", mode), b"Unknown SCRIPT subcommand")
            else:
                expect(c, ("SCRIPT", "FLUSH", mode), OK)
        error(c, ("SCRIPT", "FLUSH", "bogus"), b"FLUSH" if server == "redis" or local else b"Unknown SCRIPT")
        error(c, ("SCRIPT", "KILL"), b"NOTBUSY" if not kv else b"Unknown SCRIPT subcommand")
        error(c, ("SCRIPT", "EXISTS"), b"wrong number of arguments")
        error(c, ("SCRIPT", "LOAD", "return ("), b"compiling")
        expect(c, ("SCRIPT", "EXISTS", sha(BODY), b"bad", sha(READ)), array(integer(0), integer(0), integer(0)))
        error(c, ("EVALSHA", sha(BODY), 0), b"NOSCRIPT ")
        error(c, ("EVALSHA_RO", sha(READ), 0), b"NOSCRIPT ")
        error(c, ("EVAL", READ, -1), b"Number of keys can't be negative")
        error(c, ("EVAL", READ, 2, b"only-one"), b"Number of keys can't be greater than number of args")
        error(c, ("EVAL_RO", READ, b"nonnumeric"), b"not started as an integer" if kv else b"not an integer")
        pipeline(
            c,
            (("EVAL", BODY, 1, KEY, VAL), bulk(VAL)),
            (("SCRIPT", "LOAD", READ), bulk(sha(READ))),
            (("SCRIPT", "LOAD", READ), bulk(sha(READ))),
            (("SCRIPT", "EXISTS", sha(BODY), sha(READ), b"bad"), array(integer(0 if kv else 1), integer(1), integer(0))),
            (("SCRIPT", "LOAD", BODY), bulk(sha(BODY))),
            (("EVALSHA", sha(BODY), 1, KEY, b"new"), bulk(b"new")),
            (("EVALSHA_RO", sha(READ), 1, KEY, VAL), array(bulk(KEY), bulk(VAL), bulk(b"new"))),
            (("EVAL_RO", READ, 1, KEY, VAL), array(bulk(KEY), bulk(VAL), bulk(b"new"))),
        )
        if not kv:
            expect(c, ("EVALSHA", sha(BODY).upper(), 1, KEY, b"new"), bulk(b"new"))
        expect(c, ("COMMAND", "GETKEYS", "EVAL", BODY, 2, KEY, VAL, "arg"), array(bulk(KEY), bulk(VAL)))
        error(c, ("EVALSHA_RO", sha(BODY), 1, KEY, VAL), b"Write commands are not allowed")
        error(c, ("EVAL_RO", "return redis.pcall('SET',KEYS[1],'bad')", 1, KEY), b"Write commands are not allowed")
        expect(c, ("GET", KEY), bulk(b"new"))

        expect(c, ("SET", "wrong-type", "string"), OK)
        for call in ("call", "pcall"):
            source = f"return redis.{call}('HGET',KEYS[1],'field')"
            error(c, ("EVAL", source, 1, "wrong-type"), b"WRONGTYPE")
        expect(c, ("EVAL", "local a=redis.pcall('HGET',KEYS[1],'field'); return type(a.err)", 1, "wrong-type"),
               bulk(b"string"))
        error(c, ("EVAL", WRITE_ERROR, 1, KEY, VAL), b"expected script error")
        expect(c, ("GET", KEY), bulk(VAL))
        expect(c, ("SCRIPT", "EXISTS", sha(WRITE_ERROR)), array(integer(0 if kv else 1)))

        source = "return {true,false,1.75,redis.status_reply('ready'),redis.error_reply('bad')}"
        eval_null = bulk(None) if kv else null
        expect(c, ("EVAL", source, 0), array(integer(1), eval_null, integer(1),
                                             bulk(b"ready") if kv else (b"+", b"ready"),
                                             err(b"bad" if kv else b"ERR bad")))
        source = "redis.setresp(3); return {true,false,{double=1.75},{map={key=2}},{set={x=true}},{big_number='123456789012345678901'}}"
        if protocol == 3 or kv:
            want = array((b"#", True), (b"#", False), (b",", 1.75), (b"%", [(bulk(b"key"), integer(2))]),
                         (b"~", [bulk(b"x")]), (b"(", b"123456789012345678901"))
        else:
            want = array(integer(1), integer(0), bulk(b"1.75"), array(bulk(b"key"), integer(2)),
                         array(bulk(b"x")), bulk(b"123456789012345678901"))
        expect(c, ("EVAL", source, 0), want)
        expect(c, ("EVAL", "return redis.sha1hex(ARGV[1])", 0, "hello"), bulk(sha("hello")))
        seed = "math.randomseed(7); return {math.random(1000),math.random(1000)}"
        seeded = c.command("EVAL", seed, 0)
        assert seeded[0] == b"*" and all(tag == b":" and 1 <= v <= 1000 for tag, v in seeded[1])
        expect(c, ("EVAL", seed, 0), seeded)
        clock = "return {redis.call('TIME'),redis.call('TIME')}"
        tag, times = c.command("EVAL", clock, 0)
        assert tag == b"*" and len(times) == 2
        for stamp in times:
            assert stamp[0] == b"*" and all(t == b"$" and n.isdigit() for t, n in stamp[1])
        if not kv:
            assert times[0] == times[1], times
        for args in ("'EVAL','return 1',0", "'SCRIPT','EXISTS','x'", "'SUBSCRIBE','x'"):
            source = f"return redis.pcall({args})"
            error(c, ("EVAL", source, 0), b"not allowed")
        block = ("EVAL", "return redis.pcall('BLPOP',KEYS[1],1)", 1, "empty")
        if local:
            error(c, block, b"not allowed")
        else:
            expect(c, block, eval_null)

        expect(c, ("WATCH", KEY), OK)
        expect(c, ("MULTI",), OK)
        expect(c, ("EVAL", BODY, 1, KEY, VAL), QUEUED)
        expect(peer, ("SET", KEY, b"outside"), OK)
        expect(c, ("EXEC",), null if kv or protocol == 3 else (b"*", None))
        expect(c, ("GET", KEY), bulk(b"outside"))
        expect(c, ("WATCH", KEY), OK)
        expect(c, ("MULTI",), OK)
        expect(c, ("EVAL", BODY, 1, KEY, VAL), QUEUED)
        expect(c, ("EVALSHA_RO", sha(READ), 1, KEY, VAL), QUEUED)
        expect(c, ("GET", KEY), QUEUED)
        expect(c, ("EXEC",), array(bulk(VAL), array(bulk(KEY), bulk(VAL), bulk(VAL)), bulk(VAL)))
        expect(c, ("WATCH", KEY), OK)
        expect(peer, ("EVAL", BODY, 1, KEY, "watched"), bulk(b"watched"))
        expect(c, ("MULTI",), OK)
        expect(c, ("PING",), QUEUED)
        expect(c, ("EXEC",), null if kv or protocol == 3 else (b"*", None))


def limits_and_namespaces():
    settings = {
        "KVSLATE_OPERATOR_PASSWORD": "lane-lua-operator",
        "KVSLATE_PASSWORD": "lane-lua-default",
    }
    with tempfile.TemporaryDirectory() as data, daemon(data, **settings) as (_, address):
        with Client(address) as c, Client(address) as tenant:
            expect(c, ("AUTH", "operator", "lane-lua-operator"), OK)
            expect(c, ("NAMESPACE", "ADD", "lua-tenant", "lane-lua-tenant"), OK)
            expect(tenant, ("AUTH", "lane-lua-tenant"), OK)
            expect(c, ("EVAL", BODY, 1, KEY, "main"), bulk(b"main"))
            error(tenant, ("EVALSHA", sha(BODY), 1, KEY, "blocked"), b"NOSCRIPT")
            expect(tenant, ("EVAL", BODY, 1, KEY, "scoped"), bulk(b"scoped"))
            expect(c, ("GET", KEY), bulk(b"main"))
            expect(tenant, ("GET", KEY), bulk(b"scoped"))
            expect(tenant, ("SCRIPT", "FLUSH", "ASYNC"), OK)
            expect(c, ("SCRIPT", "EXISTS", sha(BODY)), array(integer(1)))
            expect(c, ("SELECT", 2), OK)
            expect(c, ("EVALSHA", sha(BODY), 1, KEY, "db2"), bulk(b"db2"))
            expect(c, ("SELECT", 0), OK)
            expect(c, ("GET", KEY), bulk(b"main"))

            for source, code in (
                ("while true do end", b"instruction limit"),
                ("while true do pcall(function() for i=1,200 do end end) end", b"instruction limit"),
                ("return string.rep('x',5000000)", b"memory limit"),
                ("local x=string.rep('x',800000); return {x,x,x}", b"output limit"),
                ("local x={}; x[1]=x; return x", b"output limit"),
                ("for i=1,33 do redis.call('PING') end", b"command limit"),
                ("return redis.call('MSET',KEYS[1],'a','undeclared','b')", b"undeclared key"),
                ("return redis.call('COPY',KEYS[1],KEYS[1],'DB',2)", b"not allowed"),
                ("return redis.call('CONFIG','SET','x','y')", b"not allowed"),
                ("return redis.call('FLUSHALL')", b"not allowed"),
            ):
                error(c, ("EVAL", source, 1, "limited"), code)
                expect(c, ("GET", "limited"), bulk(None))
            error(c, ("EVAL", BODY, 33, *(["limited"] * 33), "failed"), b"key limit")
            error(c, ("EVAL", " " * (128 * 1024 + 1), 1, "limited"), b"source limit")
            expect(c, ("GET", "limited"), bulk(None))
            expect(c, ("GET", "undeclared"), bulk(None))
            assert c.command("EVAL", "return string.char(27)..'Lua'", 0) == bulk(b"\x1bLua")
            error(c, ("EVAL", b"\x1bLua", 0), b"compiling")
            expect(c, ("EVAL", "return type(io)..type(os)..type(debug)..type(package)..type(load)..type(require)..type(collectgarbage)", 0),
                   bulk(b"nil" * 7))
            for source, message in (
                ("while true do end", b"instruction limit"),
                ("return string.rep('x',5000000)", b"memory limit"),
                ("local x=string.rep('x',800000); return {x,x,x}", b"output limit"),
                ("for i=1,32 do redis.call('PING') end", b"command limit"),
            ):
                error(c, ("EVAL", "redis.call('SET',KEYS[1],ARGV[1]); " + source, 1, KEY, VAL), message)
                expect(c, ("GET", KEY), bulk(VAL))
                expect(c, ("DEL", KEY), integer(1))
            fixed_seed = "return {math.random(1000),math.random(1000)}"
            expect(c, ("EVAL", fixed_seed, 0), c.command("EVAL", fixed_seed, 0))


def recovery():
    with tempfile.TemporaryDirectory() as data:
        with daemon(data, KVSLATE_FLUSH_MS="1500") as (proc, address), Client(address) as c:
            incr = "return redis.call('INCR',KEYS[1])"
            expect(c, ("EVAL", incr, 1, "once"), integer(1))
            script = "redis.call('INCR',KEYS[1]); redis.call('INCR',KEYS[2]); return 1"
            c.sock.sendall(frame("EVAL", script, 2, "a", "b"))
            assert not select.select([c.sock], [], [], .08)[0], "script replied before the WAL flush"
            proc.kill()
            proc.wait()
        with daemon(data) as (_, address), Client(address) as c:
            expect(c, ("GET", "once"), bulk(b"1"))
            a, b = c.command("GET", "a"), c.command("GET", "b")
            assert a == b and a in (bulk(b"1"), bulk(None)), (a, b)
            error(c, ("EVALSHA", sha(incr), 1, "once"), b"NOSCRIPT")
            expect(c, ("GET", "once"), bulk(b"1"))


def eval_checks():
    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            for protocol in (2, 3):
                transcript(address, server, protocol)
        print(f"scripting: {server} EVAL and SCRIPT typed RESP2/3 passed")
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        for protocol in (2, 3):
            transcript(address, "kvslate", protocol)
    limits_and_namespaces()
    recovery()
    print("scripting: Kvslate EVAL and SCRIPT, limits, isolation, durability and SIGKILL passed")


if __name__ == "__main__":
    eval_checks()
