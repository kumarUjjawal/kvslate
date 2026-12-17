use std::collections::BTreeMap;

use mlua::{Lua, MultiValue, Result, Table, Value};

use super::{Budget, MAX_BYTES, MAX_NODES, Output, Work, error, sequence_index};

const PACK_DEPTH: usize = 16;

pub(super) fn library(lua: &Lua, budget: Budget) -> Result<Table> {
    let table = lua.create_table()?;
    let pack_budget = budget.clone();
    table.raw_set(
        "pack",
        lua.create_function(move |lua, values: MultiValue| {
            if values.is_empty() {
                return Err(error("MessagePack pack requires an argument"));
            }
            let mut work = Work::new(&pack_budget)?;
            let mut output = Output::new(&pack_budget);
            for value in values {
                pack(value, &mut output, &mut work, 0)?;
            }
            lua.create_string(&output.bytes)
        })?,
    )?;
    let unpack_budget = budget.clone();
    table.raw_set(
        "unpack",
        lua.create_function(move |lua, bytes: mlua::String| {
            unpack(lua, bytes, 0, None, &unpack_budget)
        })?,
    )?;
    let one_budget = budget.clone();
    table.raw_set(
        "unpack_one",
        lua.create_function(move |lua, (bytes, at): (mlua::String, Option<usize>)| {
            unpack(lua, bytes, at.unwrap_or_default(), Some(1), &one_budget)
        })?,
    )?;
    table.raw_set(
        "unpack_limit",
        lua.create_function(
            move |lua, (bytes, limit, at): (mlua::String, usize, Option<usize>)| {
                unpack(lua, bytes, at.unwrap_or_default(), Some(limit), &budget)
            },
        )?,
    )?;
    Ok(table)
}

fn pack(value: Value, out: &mut Output<'_>, work: &mut Work<'_>, depth: usize) -> Result<()> {
    work.node(depth)?;
    match value {
        Value::Boolean(value) => out.extend(&[if value { 0xc3 } else { 0xc2 }]),
        Value::Integer(n) => integer(out, n),
        Value::Number(n) if n.fract() == 0.0 && n >= i64::MIN as f64 && n < -(i64::MIN as f64) => {
            integer(out, n as i64)
        }
        Value::Number(n) if n.is_finite() && f64::from(n as f32) == n => {
            out.extend(&[0xca])?;
            out.extend(&(n as f32).to_be_bytes())
        }
        Value::Number(n) if n.is_finite() => {
            out.extend(&[0xcb])?;
            out.extend(&n.to_be_bytes())
        }
        Value::Number(_) => Err(error("non-finite MessagePack number")),
        Value::String(s) => {
            let bytes = s.as_bytes();
            let len = bytes.len();
            if len < 32 {
                out.extend(&[0xa0 | len as u8])?;
            } else if let Ok(len) = u8::try_from(len) {
                out.extend(&[0xd9, len])?;
            } else {
                length(out, len, 0xda, 0xdb)?;
            }
            out.extend(&bytes)
        }
        Value::Table(table) if depth < PACK_DEPTH => {
            let mut max = 0;
            let mut count = 0;
            let mut sequence = true;
            for pair in table.pairs::<Value, Value>() {
                let (key, _) = pair?;
                work.node(depth)?;
                count += 1;
                if let Some(index) = sequence_index(&key) {
                    max = max.max(index);
                } else {
                    sequence = false;
                }
            }
            if sequence && max == count {
                container(out, count, 0x90, 0xdc, 0xdd)?;
                for index in 1..=count {
                    pack(table.raw_get(index)?, out, work, depth + 1)?;
                }
            } else {
                let mut entries = BTreeMap::new();
                let mut key_bytes = 0;
                for pair in table.pairs::<Value, Value>() {
                    let (key, value) = pair?;
                    if !matches!(
                        key,
                        Value::Boolean(_) | Value::Integer(_) | Value::Number(_) | Value::String(_)
                    ) {
                        return Err(error("MessagePack map keys must be scalar"));
                    }
                    let mut encoded = Output::new(work.budget);
                    pack(key, &mut encoded, work, depth + 1)?;
                    key_bytes += encoded.bytes.len();
                    if key_bytes > MAX_BYTES {
                        return Err(error("MessagePack map key limit exceeded"));
                    }
                    work.budget.bytes(encoded.bytes.len())?;
                    entries.insert(encoded.bytes, value);
                }
                container(out, entries.len(), 0x80, 0xde, 0xdf)?;
                for (key, value) in entries {
                    out.extend(&key)?;
                    pack(value, out, work, depth + 1)?;
                }
            }
            Ok(())
        }
        _ => out.extend(&[0xc0]),
    }
}

fn integer(out: &mut Output<'_>, n: i64) -> Result<()> {
    match n {
        -32..=127 => out.extend(&[n as u8]),
        128..=255 => out.extend(&[0xcc, n as u8]),
        256..=65535 => {
            out.extend(&[0xcd])?;
            out.extend(&(n as u16).to_be_bytes())
        }
        65536..=4294967295 => {
            out.extend(&[0xce])?;
            out.extend(&(n as u32).to_be_bytes())
        }
        4294967296.. => {
            out.extend(&[0xcf])?;
            out.extend(&(n as u64).to_be_bytes())
        }
        -128..=-33 => out.extend(&[0xd0, n as u8]),
        -32768..=-129 => {
            out.extend(&[0xd1])?;
            out.extend(&(n as i16).to_be_bytes())
        }
        -2147483648..=-32769 => {
            out.extend(&[0xd2])?;
            out.extend(&(n as i32).to_be_bytes())
        }
        _ => {
            out.extend(&[0xd3])?;
            out.extend(&n.to_be_bytes())
        }
    }
}

fn container(out: &mut Output<'_>, n: usize, fix: u8, medium: u8, large: u8) -> Result<()> {
    if n < 16 {
        out.extend(&[fix | n as u8])
    } else {
        length(out, n, medium, large)
    }
}

fn length(out: &mut Output<'_>, n: usize, medium: u8, large: u8) -> Result<()> {
    if let Ok(n) = u16::try_from(n) {
        out.extend(&[medium])?;
        out.extend(&n.to_be_bytes())
    } else {
        out.extend(&[large])?;
        out.extend(&(n as u32).to_be_bytes())
    }
}

fn unpack(
    lua: &Lua,
    bytes: mlua::String,
    at: usize,
    limit: Option<usize>,
    budget: &Budget,
) -> Result<MultiValue> {
    let bytes = bytes.as_bytes();
    budget.bytes(bytes.len())?;
    let mut input = Input {
        bytes: bytes
            .get(at..)
            .ok_or_else(|| error("invalid MessagePack offset"))?,
    };
    let mut values = MultiValue::new();
    let mut work = Work::new(budget)?;
    for _ in 0..limit.unwrap_or(MAX_NODES + 1) {
        if input.bytes.is_empty() {
            break;
        }
        values.push_back(input.value(lua, &mut work, 0)?);
    }
    if limit.is_some() {
        let next = if input.bytes.is_empty() {
            -1
        } else {
            (bytes.len() - input.bytes.len()) as i64
        };
        values.push_front(Value::Integer(next));
    }
    Ok(values)
}

struct Input<'a> {
    bytes: &'a [u8],
}

impl<'a> Input<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (item, rest) = self
            .bytes
            .split_at_checked(n)
            .ok_or_else(|| error("truncated MessagePack value"))?;
        self.bytes = rest;
        Ok(item)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }

    fn size(&mut self, bytes: usize) -> Result<usize> {
        Ok(match bytes {
            1 => self.fixed::<1>()?[0] as usize,
            2 => u16::from_be_bytes(self.fixed()?) as usize,
            4 => u32::from_be_bytes(self.fixed()?) as usize,
            _ => unreachable!(),
        })
    }

    fn value(&mut self, lua: &Lua, work: &mut Work<'_>, depth: usize) -> Result<Value> {
        work.node(depth)?;
        let marker = self.fixed::<1>()?[0];
        Ok(match marker {
            0..=0x7f => Value::Integer(i64::from(marker)),
            0x80..=0x8f => self.table(lua, (marker & 15) as usize, true, work, depth)?,
            0x90..=0x9f => self.table(lua, (marker & 15) as usize, false, work, depth)?,
            0xa0..=0xbf => Value::String(lua.create_string(self.take((marker & 31) as usize)?)?),
            0xc0 => Value::Nil,
            0xc2 | 0xc3 => Value::Boolean(marker == 0xc3),
            0xca => Value::Number(f64::from(f32::from_be_bytes(self.fixed()?))),
            0xcb => Value::Number(f64::from_be_bytes(self.fixed()?)),
            0xcc => Value::Integer(self.size(1)? as i64),
            0xcd => Value::Integer(self.size(2)? as i64),
            0xce => Value::Integer(self.size(4)? as i64),
            0xcf => Value::Number(u64::from_be_bytes(self.fixed()?) as f64),
            0xd0 => Value::Integer(i64::from(self.fixed::<1>()?[0] as i8)),
            0xd1 => Value::Integer(i64::from(i16::from_be_bytes(self.fixed()?))),
            0xd2 => Value::Integer(i64::from(i32::from_be_bytes(self.fixed()?))),
            0xd3 => Value::Integer(i64::from_be_bytes(self.fixed()?)),
            0xc4..=0xc6 | 0xd9..=0xdb => {
                let len_bytes = 1
                    << (if marker < 0xd9 {
                        marker - 0xc4
                    } else {
                        marker - 0xd9
                    });
                let n = self.size(len_bytes)?;
                Value::String(lua.create_string(self.take(n)?)?)
            }
            0xdc..=0xdf => {
                let n = self.size(if marker & 1 == 0 { 2 } else { 4 })?;
                self.table(lua, n, marker >= 0xde, work, depth)?
            }
            0xe0..=0xff => Value::Integer(i64::from(marker as i8)),
            _ => return Err(error("unsupported MessagePack value")),
        })
    }

    fn table(
        &mut self,
        lua: &Lua,
        n: usize,
        map: bool,
        work: &mut Work<'_>,
        depth: usize,
    ) -> Result<Value> {
        if n > work.nodes / if map { 2 } else { 1 } {
            return Err(error("MessagePack element limit exceeded"));
        }
        let table = if map {
            lua.create_table_with_capacity(0, n)?
        } else {
            lua.create_table_with_capacity(n, 0)?
        };
        for index in 1..=n {
            let key = if map {
                let key = self.value(lua, work, depth + 1)?;
                if !matches!(
                    key,
                    Value::Boolean(_) | Value::Integer(_) | Value::Number(_) | Value::String(_)
                ) {
                    return Err(error("MessagePack map keys must be scalar"));
                }
                key
            } else {
                Value::Integer(index as i64)
            };
            let value = self.value(lua, work, depth + 1)?;
            table.raw_set(key, value)?;
        }
        Ok(Value::Table(table))
    }
}
