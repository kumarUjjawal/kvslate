use bytes::Bytes;
use mlua::{Lua, Result, Table, Value};

use crate::resp::{MAX_REPLY, Protocol, Reply, score_text};

use super::runtime::error;

const MAX_DEPTH: usize = 32;
const OUTPUT_LIMIT: &str = "Kvslate script output limit exceeded";

fn tagged(lua: &Lua, tag: &str, value: impl mlua::IntoLua) -> Result<Value> {
    let table = lua.create_table_with_capacity(0, 1)?;
    table.raw_set(tag, value)?;
    Ok(Value::Table(table))
}

fn verbatim(lua: &Lua, format: &[u8], value: &[u8]) -> Result<Value> {
    let data = lua.create_table_with_capacity(0, 2)?;
    data.raw_set("format", lua.create_string(format)?)?;
    data.raw_set("string", lua.create_string(value)?)?;
    tagged(lua, "verbatim_string", data)
}

pub(super) fn to_lua(lua: &Lua, reply: Reply, protocol: Protocol) -> Result<Value> {
    let resp3 = protocol == Protocol::Resp3;
    let value = match reply {
        Reply::Bulk(None) | Reply::NullArray | Reply::RawNull => {
            if resp3 {
                Value::Nil
            } else {
                Value::Boolean(false)
            }
        }
        Reply::Bulk(Some(value)) => Value::String(lua.create_string(value)?),
        Reply::Text(value) if resp3 => verbatim(lua, b"txt", &value)?,
        Reply::Text(value) => Value::String(lua.create_string(value)?),
        Reply::Verbatim(format, value) if resp3 => verbatim(lua, &format, &value)?,
        Reply::Verbatim(_, value) => Value::String(lua.create_string(value)?),
        Reply::Simple(value) => tagged(lua, "ok", value)?,
        Reply::ScriptStatus(value) => tagged(lua, "ok", lua.create_string(value)?)?,
        Reply::Error(value) => tagged(lua, "err", value)?,
        Reply::Integer(value) => Value::Number(value as f64),
        Reply::Boolean(value) if resp3 => Value::Boolean(value),
        Reply::Boolean(value) => Value::Number(f64::from(u8::from(value))),
        Reply::Score(value) if resp3 => tagged(lua, "double", value)?,
        Reply::Score(value) => Value::String(lua.create_string(score_text(value))?),
        Reply::Double(value) | Reply::RawDouble(value) if resp3 => tagged(
            lua,
            "double",
            value.parse::<f64>().map_err(mlua::Error::external)?,
        )?,
        Reply::Double(value) | Reply::RawDouble(value) => Value::String(lua.create_string(value)?),
        Reply::BigNumber(value) if resp3 => tagged(lua, "big_number", lua.create_string(value)?)?,
        Reply::BigNumber(value) => Value::String(lua.create_string(value)?),
        Reply::Array(items) | Reply::Push(items) => sequence(lua, items, protocol)?,
        Reply::ScoredArray(items) if resp3 => sequence(
            lua,
            items
                .into_iter()
                .map(|(member, score)| Reply::Array(vec![member, Reply::Score(score)])),
            protocol,
        )?,
        Reply::ScoredArray(items) => sequence(
            lua,
            items
                .into_iter()
                .flat_map(|(member, score)| [member, Reply::Score(score)]),
            protocol,
        )?,
        Reply::Map(items) if resp3 => {
            let map = lua.create_table_with_capacity(0, items.len())?;
            for (k, v) in items {
                map.raw_set(to_lua(lua, k, protocol)?, to_lua(lua, v, protocol)?)?;
            }
            tagged(lua, "map", map)?
        }
        Reply::Map(items) => sequence(lua, items.into_iter().flat_map(|(k, v)| [k, v]), protocol)?,
        Reply::Set(items) if resp3 => {
            let set = lua.create_table_with_capacity(0, items.len())?;
            for item in items {
                set.raw_set(to_lua(lua, item, protocol)?, true)?;
            }
            tagged(lua, "set", set)?
        }
        Reply::Set(items) => sequence(lua, items, protocol)?,
        Reply::Silent => Value::Nil,
        Reply::EncodedCollection(_) => unreachable!("scripts use the inline collection budget"),
    };
    Ok(value)
}

fn sequence(
    lua: &Lua,
    items: impl IntoIterator<Item = Reply>,
    protocol: Protocol,
) -> Result<Value> {
    let iter = items.into_iter();
    let table = lua.create_table_with_capacity(iter.size_hint().0, 0)?;
    for (i, item) in iter.enumerate() {
        table.raw_set(i + 1, to_lua(lua, item, protocol)?)?;
    }
    Ok(Value::Table(table))
}

pub(super) fn from_lua(value: Value, protocol: Protocol) -> Result<Reply> {
    let mut remaining = MAX_REPLY;
    convert(value, protocol, 0, &mut remaining)
}

fn consume(remaining: &mut usize, bytes: usize) -> Result<()> {
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or_else(|| error(OUTPUT_LIMIT))?;
    Ok(())
}

pub(super) fn line(value: &[u8]) -> String {
    String::from_utf8_lossy(value).replace(['\r', '\n'], " ")
}

fn convert(value: Value, protocol: Protocol, depth: usize, remaining: &mut usize) -> Result<Reply> {
    if depth == MAX_DEPTH {
        return Err(error(OUTPUT_LIMIT));
    }
    let result = match value {
        Value::Nil => Reply::Bulk(None),
        Value::Boolean(value) if protocol == Protocol::Resp3 => Reply::Boolean(value),
        Value::Boolean(true) => Reply::Integer(1),
        Value::Boolean(false) => Reply::Bulk(None),
        Value::Integer(value) => Reply::Integer(value),
        Value::Number(value) => Reply::Integer(
            if value < i64::MIN as f64 || value >= -(i64::MIN as f64) || value.is_nan() {
                i64::MIN
            } else {
                value as i64
            },
        ),
        Value::String(value) => {
            let bytes = value.as_bytes();
            consume(remaining, 16 + bytes.len())?;
            return Ok(Reply::bulk(Bytes::copy_from_slice(&bytes)));
        }
        Value::Table(table) => return convert_table(table, protocol, depth, remaining),
        _ => Reply::Bulk(None),
    };
    consume(remaining, result.encoded_upper_bound())?;
    Ok(result)
}

fn convert_table(
    table: Table,
    protocol: Protocol,
    depth: usize,
    remaining: &mut usize,
) -> Result<Reply> {
    consume(remaining, 24)?;
    if let Value::String(value) = table.raw_get("err")? {
        consume(remaining, value.as_bytes().len().saturating_mul(3))?;
        let error = line(&value.as_bytes());
        return Ok(Reply::error(error));
    }
    if let Value::String(value) = table.raw_get("ok")? {
        consume(remaining, value.as_bytes().len())?;
        return Ok(Reply::ScriptStatus(
            value
                .as_bytes()
                .iter()
                .map(|&b| if matches!(b, b'\r' | b'\n') { b' ' } else { b })
                .collect(),
        ));
    }
    if let Value::Number(double) = table.raw_get("double")? {
        consume(remaining, 32)?;
        return Ok(Reply::Double(score_text(double)));
    }
    if let Value::String(value) = table.raw_get("big_number")? {
        let bytes = value.as_bytes();
        consume(remaining, bytes.len())?;
        if bytes.is_empty()
            || !bytes
                .strip_prefix(b"-")
                .unwrap_or(&bytes)
                .iter()
                .all(u8::is_ascii_digit)
            || bytes.as_ref() == b"-"
        {
            return Err(error("invalid script big number"));
        }
        return Ok(Reply::BigNumber(Bytes::copy_from_slice(&bytes)));
    }
    if let Value::Table(value) = table.raw_get("verbatim_string")?
        && let (Value::String(format), Value::String(text)) =
            (value.raw_get("format")?, value.raw_get("string")?)
    {
        consume(remaining, text.as_bytes().len())?;
        let format: [u8; 3] = format
            .as_bytes()
            .as_ref()
            .try_into()
            .map_err(|_| error("invalid script verbatim format"))?;
        if !format.iter().all(u8::is_ascii_alphanumeric) {
            return Err(error("invalid script verbatim format"));
        }
        return Ok(Reply::Verbatim(
            format,
            Bytes::copy_from_slice(&text.as_bytes()),
        ));
    }
    let mut child = |value| convert(value, protocol, depth + 1, remaining);
    if let Value::Table(map) = table.raw_get("map")? {
        let mut items = Vec::new();
        for pair in map.pairs::<Value, Value>() {
            let (key, value) = pair?;
            items.push((child(key)?, child(value)?));
        }
        return Ok(Reply::Map(items));
    }
    if let Value::Table(set) = table.raw_get("set")? {
        let mut items = Vec::new();
        for pair in set.pairs::<Value, Value>() {
            items.push(child(pair?.0)?);
        }
        return Ok(Reply::Set(items));
    }
    let mut items = Vec::new();
    for value in table.sequence_values::<Value>() {
        items.push(child(value?)?);
    }
    Ok(Reply::Array(items))
}
