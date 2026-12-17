"""Typed Lua replies, transaction behavior and recovery against pinned references."""

import argparse
import hashlib
import select
import subprocess
import tempfile
from pathlib import Path

from .runner import Client, admin, daemon, fixture_env, frame, reference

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


def fields(protocol, *pairs):
    entries = [(bulk(key), value) for key, value in pairs]
    if protocol == 3:
        return b"%", entries
    return array(*(item for pair in entries for item in pair))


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
        expect(c, ("EVAL", "return {string.find(ARGV[1],ARGV[2],-3,true)}", 0, b"abc\x00\xffd", b"\x00\xff"),
               array(integer(4), integer(5)))
        expect(c, ("EVAL", "local a={3,2,1}; table.sort(a); return {a,string.rep('',12345)}", 0),
               array(array(integer(1), integer(2), integer(3)), bulk(b"")))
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
            for protocol in (2, 3):
                helper_transcript(address, "kvslate", protocol, auth=("operator", "lane-lua-operator"))
                helper_transcript(address, "kvslate", protocol, auth=("lane-lua-tenant",))
            expect(tenant, ("AUTH", "lane-lua-tenant"), OK)
            expect(c, ("EVAL", BODY, 1, KEY, "main"), bulk(b"main"))
            error(tenant, ("EVALSHA", sha(BODY), 1, KEY, "blocked"), b"NOSCRIPT")
            expect(tenant, ("EVAL", BODY, 1, KEY, "scoped"), bulk(b"scoped"))
            expect(c, ("GET", KEY), bulk(b"main"))
            expect(tenant, ("GET", KEY), bulk(b"scoped"))
            expect(tenant, ("SCRIPT", "FLUSH", "ASYNC"), OK)
            expect(c, ("SCRIPT", "EXISTS", sha(BODY)), array(integer(1)))
            expect(c, ("NAMESPACE", "ADD", "other-tenant", "other-token"), OK)
            expect(tenant, ("SCRIPT", "LOAD", BODY), bulk(sha(BODY)))
            with Client(address) as other:
                expect(other, ("AUTH", "other-token"), OK)
                for n in range(128):
                    source = f"return {n}"
                    expect(other, ("SCRIPT", "LOAD", source), bulk(sha(source)))
            expect(tenant, ("SCRIPT", "EXISTS", sha(BODY)), array(integer(1)))
            expect(c, ("SELECT", 2), OK)
            expect(c, ("EVALSHA", sha(BODY), 1, KEY, "db2"), bulk(b"db2"))
            expect(c, ("SELECT", 0), OK)
            expect(c, ("GET", KEY), bulk(b"main"))

            for source, code in (
                ("while true do end", b"instruction limit"),
                ("while true do pcall(function() for i=1,200 do end end) end", b"instruction limit"),
                ("return string.rep('x',5000000)", b"memory limit"),
                ("pcall(function() return string.rep('x',5000000) end); return redis.call('SET',KEYS[1],'bad')", b"memory limit"),
                ("local x=string.rep('x',800000); return {x,x,x}", b"output limit"),
                ("local x={}; x[1]=x; return x", b"output limit"),
                ("for i=1,33 do redis.call('PING') end", b"command limit"),
                ("for i=1,33 do redis.pcall(false) end", b"command limit"),
                ("return redis.call('SET',KEYS[1],string.rep('x',1100000))", b"argument limit"),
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
            virtual_write = "return redis.call('SET',KEYS[1],string.rep('x',550000))"
            expect(c, ("MULTI",), OK)
            expect(c, ("EVAL", virtual_write, 1, "argument-budget-a"), QUEUED)
            expect(c, ("EVAL", virtual_write, 1, "argument-budget-b"), QUEUED)
            tag, items = c.command("EXEC")
            assert tag == b"*" and items[0] == OK and items[1][0] == b"-" and b"command byte limit" in items[1][1], items
            expect(c, ("STRLEN", "argument-budget-a"), integer(550000))
            expect(c, ("GET", "argument-budget-b"), bulk(None))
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


def helper_transcript(address, server, protocol, *, auth=()):
    with Client(address) as c:
        if auth:
            expect(c, ("AUTH", *auth), OK)
        c.command("HELLO", protocol)
        cases = [
            ("local d=cjson.decode('{\"keya\":\"a\",\"keyb\":\"b\"}'); return {d.keya,d.keyb}",
             array(bulk(b"a"), bulk(b"b"))),
            ("return table.concat(cjson.decode('[0.0,-5e3,-1,0.3e-3,1023.2,0e10]'),' ')",
             bulk(b"0 -5000 -1 0.0003 1023.2 0")),
            ("return {cjson.encode({1,cjson.null,true,'a'}),cjson.encode(1/3)}",
             array(bulk(b'[1,null,true,"a"]'), bulk(b"0.33333333333333"))),
            ("return cmsgpack.pack(0.1,-1099511627776,0.5)",
             bulk(bytes.fromhex("cb3fb999999999999ad3ffffff0000000000ca3f000000"))),
            ("local b=cmsgpack.pack('a\\000',nil,3); local n,v=cmsgpack.unpack_one(b); "
             "return {n,v, select('#', cmsgpack.unpack(b))}", array(integer(3), bulk(b"a\0"), integer(3))),
            ("local a={y=5}; a.x=a; local b=cmsgpack.unpack(cmsgpack.pack(a)); return b.x.x.y", integer(5)),
            ("return {bit.tobit(4294967295),bit.band(7,3),bit.bor(8,1),bit.bxor(1,3),"
             "bit.arshift(-2,1),bit.rshift(-2,1),bit.rol(1,31),bit.tohex(-1,-8)}",
             array(*(integer(n) for n in (-1,3,9,2,-1,2147483647,-2147483648)), bulk(b"FFFFFFFF"))),
            ("redis.log(redis.LOG_DEBUG,'d'); redis.log(redis.LOG_VERBOSE,'v'); "
             "redis.log(redis.LOG_NOTICE,'n'); redis.log(redis.LOG_WARNING,'w'); return redis.LOG_WARNING", integer(3)),
        ]
        for body, reply in cases:
            expect(c, ("EVAL", body, 0), reply)
        pipeline(c, *((('EVAL', body, 0), reply) for body, reply in cases))
        expect(c, ('MULTI',), OK)
        for body, _ in cases:
            expect(c, ('EVAL', body, 0), QUEUED)
        expect(c, ('EXEC',), array(*(reply for _, reply in cases)))
        body = "#!lua name=helpercheck\nredis.register_function('helpercheck', function() " + (
            "return cjson.encode({bit.bxor(2,3),cmsgpack.unpack(cmsgpack.pack(5))}) end)")
        expect(c, ('FUNCTION', 'LOAD', 'REPLACE', body), (b'+', b'') if server == 'kvrocks' else bulk(b'helpercheck'))
        expect(c, ('FCALL', 'helpercheck', 0), bulk(b'[1,5]'))
        if server == 'kvslate':
            for body in [
                "return cjson.decode(string.rep('[',40)..string.rep(']',40))",
                "local a={}; a[1]=a; return cjson.encode(a)",
                "return cmsgpack.unpack(string.char(223,255,255,255,255))",
                "return cmsgpack.unpack(string.char(145):rep(40)..string.char(0))",
                "return cjson.encode(string.rep('a',262145))",
                "return cmsgpack.pack(string.rep('a',262145))",
                "local v=string.rep('a',65536); for i=1,1000 do pcall(cjson.encode,v) end return 1",
                "return redis.log(redis.LOG_NOTICE, string.rep('a',8192))",
            ]:
                assert c.command('EVAL', body, 0)[0] == b'-', body
                expect(c, ('PING',), (b'+', b'PONG'))


def eval_checks():
    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            for protocol in (2, 3):
                transcript(address, server, protocol)
                helper_transcript(address, server, protocol)
        print(f"scripting: {server} EVAL and SCRIPT typed RESP2/3 passed")
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        for protocol in (2, 3):
            transcript(address, "kvslate", protocol)
            helper_transcript(address, "kvslate", protocol)
    limits_and_namespaces()
    recovery()
    print("scripting: Kvslate EVAL and SCRIPT, limits, isolation, durability and SIGKILL passed")


LIB = """#!lua name=sample
redis.register_function('write_it', function(keys, args)
    redis.call('SET',keys[1],args[1])
    if args[2] then error('after function write') end
    return redis.call('GET',keys[1])
end)
"""
READ_LIB = """#!lua name=reader
redis.register_function{
    function_name='read_it',
    callback=function(keys,args)
        redis.setresp(3)
        return {map={value=redis.call('GET',keys[1])}}
    end,
    description='read a key', flags={'no-writes'}
}
"""


def library_details(protocol, rocks, *, with_code):
    pairs = [(b"library_name", bulk(b"sample"))]
    if not rocks:
        flag_tag = b"~" if protocol == 3 else b"*"
        omitted = (b"_", None) if protocol == 3 else bulk(None)
        pairs.extend([(b"engine", bulk(b"LUA")), (
            b"functions", array(fields(
                protocol, (b"name", bulk(b"write_it")),
                (b"description", omitted), (b"flags", (flag_tag, [])),
            ))
        )])
    if with_code:
        pairs.append((b"library_code", bulk(LIB.encode())))
    return array(fields(protocol, *pairs))


def function_transcript(address, server, protocol):
    kv = server == "kvrocks"
    local = server == "kvslate"
    null = (b"_", None) if protocol == 3 else bulk(None)
    with Client(address) as c, Client(address) as peer:
        assert c.command("HELLO", protocol)[0] == (b"%" if protocol == 3 else b"*")
        expect(c, ("FUNCTION", "FLUSH"), OK)
        expect(c, ("FUNCTION", "FLUSH", "ASYNC"), OK)
        expect(c, ("FUNCTION", "FLUSH", "SYNC"), OK)
        expect(c, ("FUNCTION", "LIST"), array())
        error(c, ("FCALL", "write_it", 0), b"No such function" if kv else b"Function not found")
        error(c, ("FUNCTION", "DELETE", "sample"), b"no such library" if kv else b"Library not found")
        error(c, ("FUNCTION", "LOAD", "return 1"), b"Shebang" if kv else b"metadata")
        error(c, ("FUNCTION", "LOAD", "#!lua name=empty\nreturn 1"), b"register")
        load = (b"+", b"") if kv else bulk(b"sample")
        pipeline(c, (("FUNCTION", "LOAD", LIB), load),
                 (("FCALL", "write_it", 1, KEY, VAL), bulk(VAL)),
                 (("FUNCTION", "LIST", "WITHCODE", "LIBRARYNAME", "sam*"),
                  library_details(protocol, kv, with_code=True)),
                 (("FUNCTION", "LIST"), library_details(protocol, kv, with_code=False)))
        error(c, ("FUNCTION", "LOAD", LIB), b"already exists")
        expect(c, ("FUNCTION", "LOAD", "REPLACE", LIB), load)
        error(c, ("FUNCTION", "LOAD", "REPLACE", "#!lua name=sample\nreturn ("), b"unexpected symbol")
        if kv:
            expect(c, ("FUNCTION", "LIST"), array())
            expect(c, ("FUNCTION", "LOAD", LIB), load)
        expect(c, ("FUNCTION", "LIST"), library_details(protocol, kv, with_code=False))
        error(c, ("FCALL", "write_it", -1), b"can't be negative")
        error(c, ("FCALL", "write_it", 2, KEY), b"greater than number of args")
        expect(c, ("COMMAND", "GETKEYS", "FCALL", "write_it", 1, KEY, VAL), array(bulk(KEY)))
        error(c, ("FCALL", "write_it", 1, KEY, "before error", "fail"), b"after function write")
        expect(c, ("GET", KEY), bulk(b"before error"))
        if kv:
            error(c, ("FCALL_RO", "write_it", 1, KEY, VAL), b"Write commands are not allowed")
            error(c, ("FUNCTION", "LOAD", READ_LIB), b"wrong number of arguments")
            for sub in ("DUMP", "STATS", "KILL"):
                error(c, ("FUNCTION", sub), b"no such subcommand")
            error(c, ("FUNCTION", "RESTORE", "bad"), b"no such subcommand")
            positional = "#!lua name=reader\nredis.register_function('read_it',function(keys) return redis.call('GET',keys[1]) end)"
            expect(c, ("FUNCTION", "LOAD", positional), (b"+", b""))
            expect(c, ("FCALL_RO", "read_it", 1, KEY), bulk(b"before error"))
        else:
            error(c, ("FCALL_RO", "write_it", 1, KEY, VAL), b"write flag")
            expect(c, ("FUNCTION", "LOAD", READ_LIB), bulk(b"reader"))
            expect(c, ("FCALL_RO", "READ_IT", 1, KEY), fields(protocol, (b"value", bulk(b"before error"))))
            read_flag = (b"~" if protocol == 3 else b"*", [(b"+", b"no-writes")])
            expect(c, ("FUNCTION", "LIST", "LIBRARYNAME", "READ*"),
                   array(fields(protocol, (b"library_name", bulk(b"reader")), (b"engine", bulk(b"LUA")),
                                (b"functions", array(fields(protocol, (b"name", bulk(b"read_it")),
                                                            (b"description", bulk(b"read a key")),
                                                            (b"flags", read_flag)))))))
            expect(c, ("FUNCTION", "STATS"),
                   fields(protocol, (b"running_script", null),
                          (b"engines", fields(protocol, (b"LUA", fields(protocol,
                                (b"libraries_count", integer(2)), (b"functions_count", integer(2))))))))
            error(c, ("FUNCTION", "KILL"), b"NOTBUSY")
            error(c, ("FUNCTION", "RESTORE", "bad"), b"version or checksum")
            error(c, ("FUNCTION", "RESTORE", b"bad", "wrong"), b"Wrong restore policy")
            tag, data = c.command("FUNCTION", "DUMP")
            assert tag == b"$" and data
            error(c, ("FUNCTION", "RESTORE", data), b"already exists")
            error(c, ("FUNCTION", "RESTORE", data, "APPEND"), b"already exists")
            expect(c, ("FUNCTION", "RESTORE", data, "REPLACE"), OK)
            expect(c, ("FUNCTION", "DELETE", "reader"), OK)
            expect(c, ("FUNCTION", "RESTORE", data, "FLUSH"), OK)
            expect(c, ("FCALL", "read_it", 1, KEY), fields(protocol, (b"value", bulk(b"before error"))))
            error(c, ("FUNCTION", "LOAD", "#!lua name=duplicate\nredis.register_function('WRITE_IT',function() end)"),
                  b"already exists")

        for accessor in ("call", "pcall"):
            lib = f"#!lua name=wrong_type\nredis.register_function('read_hash',function(keys) return redis.{accessor}('HGET',keys[1],'f') end)"
            expect(c, ("FUNCTION", "LOAD", "REPLACE", lib), (b"+", b"") if kv else bulk(b"wrong_type"))
            error(c, ("FCALL", "read_hash", 1, KEY), b"WRONGTYPE")

        expect(c, ("WATCH", KEY), OK)
        expect(c, ("MULTI",), OK)
        expect(c, ("FCALL", "write_it", 1, KEY, b"discarded"), QUEUED)
        expect(peer, ("SET", KEY, VAL), OK)
        expect(c, ("EXEC",), null if kv or protocol == 3 else (b"*", None))
        expect(c, ("GET", KEY), bulk(VAL))
        expect(c, ("WATCH", KEY), OK)
        expect(c, ("MULTI",), OK)
        expect(c, ("FCALL", "write_it", 1, KEY, "in-exec"), QUEUED)
        expect(c, ("GET", KEY), QUEUED)
        expect(c, ("EXEC",), array(bulk(b"in-exec"), bulk(b"in-exec")))
        if local or not kv:
            expect(c, ("MULTI",), OK)
            expect(c, ("FUNCTION", "DELETE", "sample"), QUEUED)
            expect(c, ("FUNCTION", "LOAD", LIB), QUEUED)
            expect(c, ("FCALL", "write_it", 1, KEY, VAL), QUEUED)
            expect(c, ("EXEC",), array(OK, load, bulk(VAL)))
        expect(c, ("FUNCTION", "DELETE", "sample"), OK)
        error(c, ("FCALL", "write_it", 1, KEY, VAL), b"No such function" if kv else b"Function not found")
        expect(c, ("FUNCTION", "FLUSH"), OK)


def function_limits():
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address), Client(address) as c:
        expect(c, ("FUNCTION", "LOAD", LIB), bulk(b"sample"))
        oversize = "#!lua name=sample\n" + " " * (128 * 1024)
        error(c, ("FUNCTION", "LOAD", "REPLACE", oversize), b"source limit")
        for code, message in (
            ("while true do end", b"instruction limit"),
            ("local x=string.rep('x',5000000)", b"memory limit"),
            ("redis.call('SET','during-load','bad')", b"call"),
            ("for i=1,65 do redis.register_function('f'..i,function() end) end", b"count limit"),
        ):
            error(c, ("FUNCTION", "LOAD", "REPLACE", "#!lua name=sample\n" + code), message)
            expect(c, ("FUNCTION", "LIST"), library_details(2, False, with_code=False))
        expect(c, ("GET", "during-load"), bulk(None))
        for n in range(15):
            source = f"#!lua name=l{n}\nredis.register_function('n{n}',function() return {n} end)"
            expect(c, ("FUNCTION", "LOAD", source), bulk(f"l{n}".encode()))
        error(c, ("FUNCTION", "LOAD", "#!lua name=too_many\nredis.register_function('extra',function() end)"),
              b"catalog limit")
        expect(c, ("FCALL", "n14", 0), integer(14))
        expect(c, ("FUNCTION", "FLUSH"), OK)
        for n in range(4):
            source = f"#!lua name=l{n}\nredis.register_function('n{n}',function() return {n} end)"
            expect(c, ("FUNCTION", "LOAD", source.ljust(128 * 1024)), bulk(f"l{n}".encode()))
        error(c, ("FUNCTION", "LOAD", LIB), b"catalog limit")
        expect(c, ("FCALL", "n3", 0), integer(3))
        expect(c, ("FUNCTION", "FLUSH"), OK)
        lib = "#!lua name=full\nfor i=1,64 do redis.register_function('f'..i,function() return i end) end"
        expect(c, ("FUNCTION", "LOAD", lib), bulk(b"full"))
        error(c, ("FUNCTION", "LOAD", LIB), b"catalog limit")
        expect(c, ("FCALL", "f64", 0), integer(64))


def reference_scopes():
    with reference("redis") as address, Client(address) as c:
        expect(c, ("FUNCTION", "LOAD", LIB), bulk(b"sample"))
        expect(c, ("FCALL", "write_it", 1, KEY, "db0"), bulk(b"db0"))
        expect(c, ("SELECT", 2), OK)
        expect(c, ("GET", KEY), bulk(None))
        expect(c, ("FCALL", "write_it", 1, KEY, "db2"), bulk(b"db2"))
        expect(c, ("SELECT", 0), OK)
        expect(c, ("GET", KEY), bulk(b"db0"))

    with reference("kvrocks") as address, Client(address) as c, Client(address) as tenant:
        expect(c, ("CONFIG", "SET", "requirepass", "ref-lua-admin"), OK)
        expect(c, ("AUTH", "ref-lua-admin"), OK)
        expect(c, ("NAMESPACE", "ADD", "lua", "ref-lua-tenant"), OK)
        expect(tenant, ("AUTH", "ref-lua-tenant"), OK)
        expect(c, ("SCRIPT", "LOAD", BODY), bulk(sha(BODY)))
        expect(tenant, ("SCRIPT", "EXISTS", sha(BODY)), array(integer(1)))
        expect(tenant, ("SCRIPT", "FLUSH"), OK)
        expect(c, ("SCRIPT", "EXISTS", sha(BODY)), array(integer(0)))
        expect(c, ("FUNCTION", "LOAD", LIB), (b"+", b""))
        expect(c, ("FCALL", "write_it", 1, KEY, "default"), bulk(b"default"))
        expect(tenant, ("FCALL", "write_it", 1, KEY, "tenant"), bulk(b"tenant"))
        expect(c, ("GET", KEY), bulk(b"default"))
        expect(tenant, ("GET", KEY), bulk(b"tenant"))


def dump_exchange_and_namespace_recovery():
    settings = {"KVSLATE_OPERATOR_PASSWORD": "lua-operator", "KVSLATE_PASSWORD": "lua-default"}
    with (tempfile.TemporaryDirectory() as data, reference("redis") as redis,
          Client(redis) as ref):
        expect(ref, ("FUNCTION", "LOAD", LIB), bulk(b"sample"))
        expect(ref, ("FUNCTION", "LOAD", READ_LIB), bulk(b"reader"))
        tag, redis_payload = ref.command("FUNCTION", "DUMP")
        assert tag == b"$" and redis_payload[:2] == bytes([245, 195]), "expected an LZF string"
        with daemon(data, **settings) as (proc, address), Client(address) as c, Client(address) as tenant:
            expect(c, ("AUTH", "operator", "lua-operator"), OK)
            expect(c, ("NAMESPACE", "ADD", "lua", "lua-tenant"), OK)
            expect(tenant, ("AUTH", "lua-tenant"), OK)
            expect(c, ("FUNCTION", "RESTORE", redis_payload, "FLUSH"), OK)
            error(tenant, ("FCALL", "write_it", 1, KEY, "leaked"), b"Function not found")
            expect(tenant, ("FUNCTION", "LOAD", LIB), bulk(b"sample"))
            expect(tenant, ("FCALL", "write_it", 1, KEY, "tenant"), bulk(b"tenant"))
            expect(c, ("FCALL", "write_it", 1, KEY, "default"), bulk(b"default"))
            tag, local_payload = c.command("FUNCTION", "DUMP")
            assert tag == b"$" and local_payload
            corrupt = local_payload[:-1] + bytes([local_payload[-1] ^ 1])
            error(c, ("FUNCTION", "RESTORE", corrupt, "FLUSH"), b"checksum")
            expect(c, ("FCALL", "write_it", 1, KEY, "default"), bulk(b"default"))
            expect(ref, ("FUNCTION", "FLUSH"), OK)
            expect(ref, ("FUNCTION", "RESTORE", local_payload, "APPEND"), OK)
            expect(ref, ("FCALL", "write_it", 1, KEY, "Redis accepts"), bulk(b"Redis accepts"))
            expect(ref, ("FCALL_RO", "read_it", 1, KEY), array(bulk(b"value"), bulk(b"Redis accepts")))
            once_lib = "#!lua name=once\nredis.register_function('increment',function(keys) return redis.call('INCR',keys[1]) end)"
            expect(c, ("FUNCTION", "LOAD", once_lib), bulk(b"once"))
            expect(c, ("FCALL", "increment", 1, "counted-once"), integer(1))
            proc.kill()
            proc.wait()
        with daemon(data, **settings) as (_, address), Client(address) as c, Client(address) as tenant:
            expect(c, ("AUTH", "operator", "lua-operator"), OK)
            expect(tenant, ("AUTH", "lua-tenant"), OK)
            expect(c, ("GET", KEY), bulk(b"default"))
            expect(c, ("GET", "counted-once"), bulk(b"1"))
            expect(c, ("FCALL_RO", "read_it", 1, KEY), array(bulk(b"value"), bulk(b"default")))
            expect(tenant, ("GET", KEY), bulk(b"tenant"))
            error(tenant, ("FCALL_RO", "read_it", 1, KEY), b"Function not found")
            expect(tenant, ("FCALL", "write_it", 1, KEY, "tenant reopened"), bulk(b"tenant reopened"))
            expect(c, ("NAMESPACE", "DEL", "lua"), OK)
            expect(c, ("NAMESPACE", "ADD", "lua", "new-lua-tenant"), OK)
            expect(tenant, ("AUTH", "new-lua-tenant"), OK)
            error(tenant, ("FCALL", "write_it", 1, KEY, "not resurrected"), b"Function not found")


def upgrade_and_rollback(baseline):
    settings = {}
    with tempfile.TemporaryDirectory() as temp:
        data = Path(temp) / "original"
        rollback = Path(temp) / "rollback"
        rollback.mkdir()
        with daemon(data, binary=baseline) as (_, address), Client(address) as c:
            expect(c, ("SET", KEY, VAL, "PXAT", 2000000000000), OK)
            expect(c, ("XADD", "events", "1-0", "field", "value"), bulk(b"1-0"))
            expect(c, ("XGROUP", "CREATE", "events", "group", "0"), OK)
        with daemon(data) as (_, address), Client(address) as c:
            expect(c, ("GET", KEY), bulk(VAL))
            expect(c, ("FUNCTION", "LIST"), array())
            error(c, ("FUNCTION", "LOAD", "#!lua name=no_functions\nreturn 1"), b"No functions registered")
        with daemon(data, binary=baseline) as (_, address), Client(address) as c:
            expect(c, ("GET", KEY), bulk(VAL))
        checkpoint = admin(data, settings, "checkpoint")
        with daemon(data) as (proc, address), Client(address) as c:
            expect(c, ("FUNCTION", "LOAD", LIB), bulk(b"sample"))
            expect(c, ("FCALL", "write_it", 1, "reopened", "once"), bulk(b"once"))
            proc.kill()
            proc.wait()
        with daemon(data) as (_, address), Client(address) as c:
            expect(c, ("GET", "reopened"), bulk(b"once"))
            assert c.command("XPENDING", "events", "group")[1][0] == integer(0)
            expect(c, ("FUNCTION", "LIST"), library_details(2, False, with_code=False))
            expect(c, ("FUNCTION", "FLUSH"), OK)
        old = subprocess.run([baseline], env=fixture_env(data, settings), capture_output=True, timeout=20)
        assert old.returncode != 0 and (
            b"unknown or invalid Kvslate storage format" in old.stderr
            or old.stderr.splitlines()[-1:] == [b"Error: Format"]
        ), old.stderr
        assert admin(data, settings, "restore", checkpoint, "kvslate", "--local-dir", rollback).startswith("restored ")
        with daemon(rollback, binary=baseline) as (_, address), Client(address) as c:
            expect(c, ("GET", KEY), bulk(VAL))
            expect(c, ("PEXPIRETIME", KEY), integer(2000000000000))
            expect(c, ("GET", "reopened"), bulk(None))
            assert c.command("XPENDING", "events", "group")[1][0] == integer(0)
    print("scripting: format upgrade, old-binary refusal and checkpoint rollback passed")


def function_checks(baseline):
    for server in ("redis", "kvrocks"):
        with reference(server) as address:
            for protocol in (2, 3):
                function_transcript(address, server, protocol)
        print(f"scripting: {server} FUNCTION and FCALL typed RESP2/3 passed")
    with tempfile.TemporaryDirectory() as data, daemon(data) as (_, address):
        for protocol in (2, 3):
            function_transcript(address, "kvslate", protocol)
    function_limits()
    reference_scopes()
    dump_exchange_and_namespace_recovery()
    print("scripting: Kvslate FUNCTION and FCALL, limits, Redis dump exchange, isolation and SIGKILL passed")
    if baseline:
        upgrade_and_rollback(baseline)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-binary", type=Path)
    args = parser.parse_args()
    eval_checks()
    function_checks(args.baseline_binary)
