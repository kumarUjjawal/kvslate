use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

use mlua::{Lua, MultiValue, Result, Table, Value};

use super::{Control, runtime::error};

mod json;
mod msgpack;

const MAX_BYTES: usize = 256 * 1024;
const MAX_NODES: usize = 4096;
const MAX_DEPTH: usize = 32;
const INSTRUCTION_LIMIT: &str = "Kvslate script instruction limit exceeded";

#[derive(Clone)]
pub(super) struct Budget {
    pub(super) instructions: Rc<Cell<u32>>,
    pub(super) failure: Rc<Cell<Option<&'static str>>>,
    pub(super) control: Arc<Control>,
}

impl Budget {
    pub(super) fn charge(&self, work: u32) -> Result<()> {
        if let Some(message) = self.failure.get() {
            return Err(error(message));
        }
        if self.control.killed() {
            return Err(error("Script killed by user"));
        }
        let remaining = self.instructions.get().saturating_sub(work);
        self.instructions.set(remaining);
        if remaining == 0 {
            self.failure.set(Some(INSTRUCTION_LIMIT));
            return Err(error(INSTRUCTION_LIMIT));
        }
        Ok(())
    }

    fn bytes(&self, len: usize) -> Result<()> {
        if len > MAX_BYTES {
            return Err(error("Lua helper byte limit exceeded"));
        }
        self.charge(1 + (len / 16) as u32)
    }
}

struct Work<'a> {
    budget: &'a Budget,
    nodes: usize,
}

impl<'a> Work<'a> {
    fn new(budget: &'a Budget) -> Result<Self> {
        budget.charge(1)?;
        Ok(Self {
            budget,
            nodes: MAX_NODES,
        })
    }

    fn node(&mut self, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH || self.nodes == 0 {
            return Err(error("Lua helper nesting or element limit exceeded"));
        }
        self.nodes -= 1;
        self.budget.charge(1)
    }
}

struct Output<'a> {
    bytes: Vec<u8>,
    budget: &'a Budget,
}

impl<'a> Output<'a> {
    fn new(budget: &'a Budget) -> Self {
        Self {
            bytes: Vec::new(),
            budget,
        }
    }

    fn extend(&mut self, bytes: &[u8]) -> Result<()> {
        if self.bytes.len() + bytes.len() > MAX_BYTES {
            return Err(error("Lua helper output limit exceeded"));
        }
        self.budget.bytes(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}

pub(super) fn install(lua: &Lua, redis: &Table, budget: Budget) -> Result<()> {
    let globals = lua.globals();
    globals.raw_set("cjson", json::library(lua, budget.clone())?)?;
    globals.raw_set("cmsgpack", msgpack::library(lua, budget.clone())?)?;
    globals.raw_set("bit", bit_library(lua, budget.clone())?)?;
    for (level, name) in ["LOG_DEBUG", "LOG_VERBOSE", "LOG_NOTICE", "LOG_WARNING"]
        .into_iter()
        .enumerate()
    {
        redis.raw_set(name, level)?;
    }
    redis.raw_set(
        "log",
        lua.create_function(move |lua, (level, args): (i32, MultiValue)| {
            if !matches!(level, 0..=3) || args.is_empty() {
                return Err(error("Invalid debug level or missing log message"));
            }
            budget.charge(args.len() as u32 + 1)?;
            let mut message = Vec::new();
            for arg in args {
                if let Some(part) = lua.coerce_string(arg)? {
                    let bytes = part.as_bytes();
                    if message.len() + bytes.len() + 1 > 4096 {
                        return Err(error("Lua log message limit exceeded"));
                    }
                    budget.bytes(bytes.len())?;
                    if !message.is_empty() {
                        message.push(b' ');
                    }
                    message.extend_from_slice(&bytes);
                }
            }
            let message = String::from_utf8_lossy(&message);
            match level {
                0 => tracing::debug!(%message, "Lua script"),
                1 => tracing::info!(%message, "Lua script verbose"),
                2 => tracing::info!(%message, "Lua script"),
                _ => tracing::warn!(%message, "Lua script"),
            }
            Ok(())
        })?,
    )?;
    Ok(())
}

fn bit_library(lua: &Lua, budget: Budget) -> Result<Table> {
    let table = lua.create_table()?;
    let word = |lua: &Lua, value: Value| -> Result<u32> {
        let n = lua
            .coerce_number(value)?
            .ok_or_else(|| error("bit argument must be a number"))?;
        Ok(n.round_ties_even().rem_euclid(4294967296.0) as u32)
    };
    for name in [
        "tobit", "bnot", "bswap", "band", "bor", "bxor", "lshift", "rshift", "arshift", "rol",
        "ror", "tohex",
    ] {
        let budget = budget.clone();
        table.raw_set(
            name,
            lua.create_function(move |lua, mut args: MultiValue| {
                budget.charge(args.len() as u32 + 1)?;
                let first = word(lua, args.pop_front().unwrap_or(Value::Nil))?;
                let second =
                    |args: &mut MultiValue| word(lua, args.pop_front().unwrap_or(Value::Nil));
                let result = match name {
                    "tobit" => first,
                    "bnot" => !first,
                    "bswap" => first.swap_bytes(),
                    "band" | "bor" | "bxor" => {
                        let mut result = first;
                        for arg in args {
                            let next = word(lua, arg)?;
                            result = match name {
                                "band" => result & next,
                                "bor" => result | next,
                                _ => result ^ next,
                            };
                        }
                        result
                    }
                    "lshift" => first << (second(&mut args)? & 31),
                    "rshift" => first >> (second(&mut args)? & 31),
                    "arshift" => ((first as i32) >> (second(&mut args)? & 31)) as u32,
                    "rol" => first.rotate_left(second(&mut args)?),
                    "ror" => first.rotate_right(second(&mut args)?),
                    "tohex" => {
                        let count = if args.is_empty() {
                            8
                        } else {
                            second(&mut args)? as i32
                        };
                        let width = count.unsigned_abs().min(8) as usize;
                        let hex = if count < 0 {
                            format!("{first:08X}")
                        } else {
                            format!("{first:08x}")
                        };
                        return Ok(Value::String(lua.create_string(&hex[8 - width..])?));
                    }
                    _ => unreachable!(),
                };
                Ok(Value::Integer(i64::from(result as i32)))
            })?,
        )?;
    }
    Ok(table)
}

fn sequence_index(key: &Value) -> Option<usize> {
    match *key {
        Value::Integer(n) => usize::try_from(n).ok().filter(|&n| n > 0),
        Value::Number(n) if n >= 1.0 && n < usize::MAX as f64 && n.fract() == 0.0 => {
            Some(n as usize)
        }
        _ => None,
    }
}
