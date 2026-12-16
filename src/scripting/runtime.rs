use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use mlua::{
    ChunkMode, Function, HookTriggers, Lua, LuaOptions, MultiValue, Result, StdLib, Value, VmState,
};
use tokio::sync::{mpsc, oneshot};

use crate::resp::{MAX_ARGS, MAX_FRAME, Protocol, Reply};

use super::{COMMAND_LIMIT, Control, MAX_COMMANDS, digest, replies};

pub(super) const MAX_SOURCE: usize = 128 * 1024;
const MEMORY: usize = 4 * 1024 * 1024;
const INSTRUCTIONS: u32 = 200_000;
const HOOK_INTERVAL: u32 = 100;

pub(super) struct Call {
    pub(super) args: Vec<Bytes>,
    pub(super) reply: oneshot::Sender<std::result::Result<Reply, &'static str>>,
}

pub(super) struct Runtime {
    pub(super) lua: Lua,
    protocol: Rc<Cell<Protocol>>,
    failure: Rc<Cell<Option<&'static str>>>,
}

pub(super) fn error(message: impl Into<String>) -> mlua::Error {
    mlua::Error::RuntimeError(message.into())
}

fn plain_find(
    _: &Lua,
    (haystack, needle, start, plain): (mlua::String, mlua::String, Option<i64>, Value),
) -> Result<MultiValue> {
    if !matches!(plain, Value::Boolean(true)) {
        return Err(error("script string.find requires plain=true"));
    }
    let haystack = haystack.as_bytes();
    let needle = needle.as_bytes();
    let start = match start.unwrap_or(1) {
        offset if offset < 0 => haystack.len() as i64 + offset + 1,
        offset => offset,
    };
    let offset = (start.max(1) - 1) as usize;
    let Some(position) = haystack
        .get(offset..)
        .and_then(|tail| memchr::memmem::find(tail, &needle))
    else {
        return Ok(MultiValue::from_vec(vec![Value::Nil]));
    };
    let found = (offset + position) as i64;
    Ok(MultiValue::from_vec(vec![
        Value::Integer(found + 1),
        Value::Integer(found + needle.len() as i64),
    ]))
}

impl Runtime {
    pub(super) fn new(control: Arc<Control>) -> Result<Self> {
        let lua = Lua::new_with(
            StdLib::TABLE | StdLib::STRING | StdLib::MATH,
            LuaOptions::new(),
        )?;
        lua.set_memory_limit(MEMORY)?;
        let globals = lua.globals();
        for name in [
            "collectgarbage",
            "dofile",
            "getfenv",
            "load",
            "loadfile",
            "loadstring",
            "module",
            "newproxy",
            "print",
            "require",
            "setfenv",
        ] {
            globals.raw_set(name, Value::Nil)?;
        }
        let string: mlua::Table = globals.raw_get("string")?;
        // Lua pattern matching can spend unbounded work inside a single VM instruction.
        for name in ["dump", "gfind", "gmatch", "gsub", "match"] {
            string.raw_set(name, Value::Nil)?;
        }
        string.raw_set("find", lua.create_function(plain_find)?)?;
        let table: mlua::Table = globals.raw_get("table")?;
        table.raw_set("foreach", Value::Nil)?;
        table.raw_set("foreachi", Value::Nil)?;
        lua.load(r#"
            local raw_next, raw_tostring = next, tostring
            local kind, sort, get, raise = type, table.sort, rawget, error
            local rep = string.rep
            string.rep = function(s,n)
                if s == "" and kind(n) == "number" then return "" end
                return rep(s,n)
            end
            table.sort = function(t, compare)
                return sort(t, compare or function(a,b) return a < b end)
            end
            local function check_key(key)
                local t = kind(key)
                if t ~= "number" and t ~= "string" and t ~= "boolean" then
                    raise("script iteration requires scalar table keys", 3)
                end
                return t
            end
            local function less(a, b)
                local ta, tb = check_key(a), check_key(b)
                if ta ~= tb then return ta < tb end
                if ta == "boolean" then return not a and b end
                return a < b
            end
            pairs = function(t)
                local keys = {}
                for k in raw_next, t do
                    check_key(k)
                    keys[#keys+1] = k
                end
                sort(keys, less)
                local i = 0
                return function()
                    repeat i = i+1 until keys[i] == nil or get(t, keys[i]) ~= nil
                    local key = keys[i]
                    if key ~= nil then return key, get(t, key) end
                end
            end
            next = function(t, previous)
                local first
                if previous ~= nil then check_key(previous) end
                for key in raw_next, t do
                    check_key(key)
                    if (previous == nil or less(previous, key)) and (first == nil or less(key, first)) then
                        first = key
                    end
                end
                if first ~= nil then return first, get(t, first) end
            end
            tostring = function(value)
                local t = kind(value)
                if t == "table" or t == "function" or t == "userdata" or t == "thread" then
                    return t
                end
                return raw_tostring(value)
            end
        "#).exec()?;
        let budget = Cell::new(INSTRUCTIONS);
        let failure = Rc::new(Cell::new(None));
        let hook_failure = failure.clone();
        let hook_control = control.clone();
        lua.set_hook(
            HookTriggers::new().every_nth_instruction(HOOK_INTERVAL),
            move |_, _| {
                if let Some(message) = hook_failure.get() {
                    return Err(error(message));
                }
                if hook_control.killed() {
                    return Err(error("Script killed by user"));
                }
                let remaining = budget.get().saturating_sub(HOOK_INTERVAL);
                budget.set(remaining);
                if remaining == 0 {
                    hook_failure.set(Some("Kvslate script instruction limit exceeded"));
                    return Err(error("Kvslate script instruction limit exceeded"));
                }
                Ok(VmState::Continue)
            },
        )?;

        let math: mlua::Table = globals.raw_get("math")?;
        let seed = Rc::new(Cell::new(0x330e_u64));
        let random_state = seed.clone();
        math.raw_set(
            "random",
            lua.create_function(move |_, args: MultiValue| {
                let next = random_state
                    .get()
                    .wrapping_mul(0x5deece66d)
                    .wrapping_add(0xb)
                    & ((1 << 48) - 1);
                random_state.set(next);
                let number = (next >> 17) as f64 / 2147483648.0;
                match args.len() {
                    0 => Ok(number),
                    1 | 2 => {
                        let integer = |index| match args.get(index) {
                            Some(Value::Number(n))
                                if n.is_finite() && n.abs() <= i32::MAX as f64 =>
                            {
                                Ok(n.trunc())
                            }
                            Some(Value::Integer(n)) if i32::try_from(*n).is_ok() => Ok(*n as f64),
                            _ => Err(error("math.random expects integer bounds")),
                        };
                        let (min, max) = if args.len() == 1 {
                            (1.0, integer(0)?)
                        } else {
                            (integer(0)?, integer(1)?)
                        };
                        if max < min {
                            return Err(error("math.random interval is empty"));
                        }
                        Ok(min + (number * (max - min + 1.0)).floor())
                    }
                    _ => Err(error("math.random expects at most two bounds")),
                }
            })?,
        )?;
        math.raw_set(
            "randomseed",
            lua.create_function(move |_, next: i32| {
                seed.set((u64::from(next as u32) << 16) | 0x330e);
                Ok(())
            })?,
        )?;

        let protocol = Rc::new(Cell::new(Protocol::Resp2));
        let set_protocol = protocol.clone();
        let redis = lua.create_table()?;
        redis.raw_set(
            "setresp",
            lua.create_function(move |_, version: i32| {
                set_protocol.set(match version {
                    2 => Protocol::Resp2,
                    3 => Protocol::Resp3,
                    _ => return Err(error("RESP version must be 2 or 3")),
                });
                Ok(())
            })?,
        )?;
        redis.raw_set(
            "sha1hex",
            lua.create_function(|_, bytes: mlua::String| Ok(digest(&bytes.as_bytes())))?,
        )?;
        globals.raw_set("redis", redis)?;
        let protected: Function = lua.load(r#"
            local raw_pcall = pcall
            local raise, select, unpack = error, select, unpack
            local function pack(...) return {n=select('#', ...), ...} end
            return function(check)
                local function guarded(fn, ...)
                    local values = pack(raw_pcall(fn, ...))
                    if not values[1] and values[2] == "not enough memory" then
                        check(true)
                    end
                    check(false)
                    return unpack(values, 1, values.n)
                end
                pcall = guarded
                xpcall = function(fn, handler)
                    local values = pack(guarded(fn))
                    if values[1] then return unpack(values, 1, values.n) end
                    local _, message = guarded(handler, values[2])
                    return false, message
                end
                return function(invoke, redis)
                    redis.pcall = function(...) local _, result = invoke(...); return result end
                    redis.call = function(...)
                        local success, result = invoke(...)
                        if not success then raise(result.err, 2) end
                        return result
                    end
                    redis.status_reply = function(s)
                        if type(s) ~= "string" then return {err="ERR redis.status_reply() requires a string"} end
                        return {ok=s}
                    end
                    redis.error_reply = function(s)
                        if type(s) ~= "string" then return {err="ERR redis.error_reply() requires a string"} end
                        if string.byte(s, 1) == 45 then s = string.sub(s, 2) end
                        if not string.find(s, " ", 1, true) then s = "ERR " .. s end
                        return {err=s}
                    end
                end
            end
        "#).eval()?;
        let check = failure.clone();
        let protect = lua.create_function(move |_, memory: bool| {
            if memory {
                check.set(Some("Kvslate script memory limit exceeded"));
            }
            if let Some(message) = check.get() {
                Err(error(message))
            } else if control.killed() {
                Err(error("Script killed by user"))
            } else {
                Ok(())
            }
        })?;
        let bridge: Function = protected.call(protect)?;
        lua.set_named_registry_value("kvslate_bridge", bridge)?;
        Ok(Self {
            lua,
            protocol,
            failure,
        })
    }

    pub(super) fn arguments(&self, bytes: &[Bytes]) -> Result<mlua::Table> {
        let table = self.lua.create_table_with_capacity(bytes.len(), 0)?;
        for (index, bytes) in bytes.iter().enumerate() {
            table.raw_set(index + 1, self.lua.create_string(bytes)?)?;
        }
        Ok(table)
    }

    pub(super) fn install_bridge(&self, calls: mpsc::Sender<Call>) -> Result<()> {
        self.protocol.set(Protocol::Resp2);
        let protocol = self.protocol.clone();
        let failure = self.failure.clone();
        let attempts = Cell::new(0);
        let invoke = self.lua.create_function(move |lua, values: MultiValue| {
            if attempts.get() == MAX_COMMANDS {
                failure.set(Some(COMMAND_LIMIT));
                return Err(error(COMMAND_LIMIT));
            }
            attempts.set(attempts.get() + 1);
            let run = || -> Result<Reply> {
                if values.len() > MAX_ARGS {
                    return Ok(Reply::error(
                        "ERR Kvslate script command argument limit exceeded",
                    ));
                }
                let mut args = Vec::with_capacity(values.len());
                let mut size = 0;
                for value in values {
                    let bytes = match value {
                        Value::String(value) => value,
                        Value::Integer(_) | Value::Number(_) => lua
                            .coerce_string(value)?
                            .expect("Lua string conversion for numbers"),
                        _ => {
                            return Ok(Reply::error(
                                "ERR Lua redis lib command arguments must be strings or integers",
                            ));
                        }
                    };
                    let bytes = bytes.as_bytes();
                    size += bytes.len();
                    if size > MAX_FRAME {
                        return Ok(Reply::error(
                            "ERR Kvslate script command argument limit exceeded",
                        ));
                    }
                    args.push(Bytes::copy_from_slice(&bytes));
                }
                let (reply, receiver) = oneshot::channel();
                calls
                    .blocking_send(Call { args, reply })
                    .map_err(|_| error("script execution closed"))?;
                match receiver
                    .blocking_recv()
                    .map_err(|_| error("script execution closed"))?
                {
                    Ok(reply) => Ok(reply),
                    Err(limit) => {
                        failure.set(Some(limit));
                        Err(error(limit))
                    }
                }
            };
            let command_reply = run()?;
            let success = !matches!(&command_reply, Reply::Error(_));
            Ok((
                success,
                replies::to_lua(lua, command_reply, protocol.get())?,
            ))
        })?;
        let bridge: Function = self.lua.named_registry_value("kvslate_bridge")?;
        let redis: mlua::Table = self.lua.globals().raw_get("redis")?;
        bridge.call((invoke, redis))
    }

    pub(super) fn compile(&self, name: &str, source: &[u8]) -> Result<Function> {
        self.lua
            .load(source)
            .set_name(name)
            .set_mode(ChunkMode::Text)
            .into_function()
    }

    pub(super) fn run(&self, function: Function, args: impl mlua::IntoLuaMulti) -> Result<Reply> {
        let result = function.call::<Value>(args);
        self.check()?;
        replies::from_lua(result?, self.protocol.get())
    }

    pub(super) fn check(&self) -> Result<()> {
        match self.failure.get() {
            Some(message) => Err(error(message)),
            None => Ok(()),
        }
    }
}
