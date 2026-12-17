use std::collections::BTreeMap;

use mlua::{Lua, Result, Table, Value};

use super::{Budget, MAX_BYTES, MAX_DEPTH, MAX_NODES, Output, Work, error, sequence_index};

pub(super) fn library(lua: &Lua, budget: Budget) -> Result<Table> {
    let table = lua.create_table()?;
    table.raw_set("null", Value::NULL)?;
    table.raw_set("_NAME", "cjson")?;
    let encode_budget = budget.clone();
    table.raw_set(
        "encode",
        lua.create_function(move |lua, value: Value| {
            let mut work = Work::new(&encode_budget)?;
            let mut out = Output::new(&encode_budget);
            encode(value, &mut out, &mut work, 0)?;
            lua.create_string(&out.bytes)
        })?,
    )?;
    table.raw_set(
        "decode",
        lua.create_function(move |lua, text: mlua::String| {
            let text = text.as_bytes();
            budget.bytes(text.len())?;
            check_shape(&text)?;
            let json =
                serde_json::from_slice(&text).map_err(|e| error(format!("invalid JSON: {e}")))?;
            decode(lua, json, &mut Work::new(&budget)?, 0)
        })?,
    )?;
    Ok(table)
}

fn check_shape(bytes: &[u8]) -> Result<()> {
    let mut quoted = false;
    let mut escaped = false;
    let mut depth = 0usize;
    let mut tokens = 0;
    for byte in bytes {
        if escaped {
            escaped = false;
        } else if quoted && *byte == b'\\' {
            escaped = true;
        } else if *byte == b'"' {
            quoted = !quoted;
        } else if !quoted {
            match byte {
                b'{' | b'[' => {
                    depth += 1;
                    tokens += 1;
                }
                b'}' | b']' => depth = depth.saturating_sub(1),
                b',' | b':' => tokens += 1,
                _ => {}
            }
            if depth > MAX_DEPTH || tokens > MAX_NODES {
                return Err(error("JSON nesting or element limit exceeded"));
            }
        }
    }
    Ok(())
}

fn decode(lua: &Lua, json: serde_json::Value, work: &mut Work<'_>, depth: usize) -> Result<Value> {
    use serde_json::Value as Json;
    work.node(depth)?;
    Ok(match json {
        Json::Null => Value::NULL,
        Json::Bool(value) => Value::Boolean(value),
        Json::Number(value) => {
            Value::Number(value.as_f64().ok_or_else(|| error("invalid JSON number"))?)
        }
        Json::String(value) => Value::String(lua.create_string(value)?),
        Json::Array(values) => {
            let table = lua.create_table_with_capacity(values.len(), 0)?;
            for (i, value) in values.into_iter().enumerate() {
                table.raw_set(i + 1, decode(lua, value, work, depth + 1)?)?;
            }
            Value::Table(table)
        }
        Json::Object(values) => {
            let table = lua.create_table_with_capacity(0, values.len())?;
            for (key, value) in values {
                table.raw_set(key, decode(lua, value, work, depth + 1)?)?;
            }
            Value::Table(table)
        }
    })
}

fn encode(value: Value, out: &mut Output<'_>, work: &mut Work<'_>, depth: usize) -> Result<()> {
    work.node(depth)?;
    match value {
        Value::Nil => out.extend(b"null"),
        Value::LightUserData(data) if data.0.is_null() => out.extend(b"null"),
        Value::Boolean(true) => out.extend(b"true"),
        Value::Boolean(false) => out.extend(b"false"),
        Value::String(s) => write_string(&s.as_bytes(), out),
        Value::Integer(n) => out.extend(number(n as f64)?.as_bytes()),
        Value::Number(n) => out.extend(number(n)?.as_bytes()),
        Value::Table(table) => {
            let mut size = 0;
            let mut count = 0;
            let mut numeric = true;
            for pair in table.pairs::<Value, Value>() {
                let (key, _) = pair?;
                work.node(depth)?;
                count += 1;
                if let Some(index) = sequence_index(&key) {
                    size = size.max(index);
                } else {
                    numeric = false;
                }
            }
            if numeric && count > 0 {
                if size > MAX_NODES || (size > 10 && size > count * 2) {
                    return Err(error("excessively sparse JSON array"));
                }
                out.extend(b"[")?;
                for index in 1..=size {
                    if index != 1 {
                        out.extend(b",")?;
                    }
                    encode(table.raw_get(index)?, out, work, depth + 1)?;
                }
                out.extend(b"]")
            } else {
                let mut entries = BTreeMap::new();
                let mut key_bytes = 0;
                for pair in table.pairs::<Value, Value>() {
                    let (key, value) = pair?;
                    let key = match key {
                        Value::String(key) => {
                            let bytes = key.as_bytes();
                            key_bytes += bytes.len();
                            if key_bytes > MAX_BYTES {
                                return Err(error("JSON object key limit exceeded"));
                            }
                            work.budget.bytes(bytes.len())?;
                            bytes.to_vec()
                        }
                        Value::Integer(n) => number(n as f64)?.into_bytes(),
                        Value::Number(n) => number(n)?.into_bytes(),
                        _ => return Err(error("JSON object keys must be strings or numbers")),
                    };
                    if entries.insert(key, value).is_some() {
                        return Err(error("duplicate JSON object key"));
                    }
                }
                out.extend(b"{")?;
                for (index, (key, value)) in entries.into_iter().enumerate() {
                    if index != 0 {
                        out.extend(b",")?;
                    }
                    write_string(&key, out)?;
                    out.extend(b":")?;
                    encode(value, out, work, depth + 1)?;
                }
                out.extend(b"}")
            }
        }
        _ => Err(error("unsupported JSON value")),
    }
}

fn write_string(input: &[u8], out: &mut Output<'_>) -> Result<()> {
    out.budget.bytes(input.len())?;
    out.extend(b"\"")?;
    let mut start = 0;
    for (i, &byte) in input.iter().enumerate() {
        let escape: &[u8] = match byte {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'/' => b"\\/",
            8 => b"\\b",
            9 => b"\\t",
            10 => b"\\n",
            12 => b"\\f",
            13 => b"\\r",
            0..=31 => {
                out.extend(&input[start..i])?;
                out.extend(format!("\\u{byte:04x}").as_bytes())?;
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        out.extend(&input[start..i])?;
        out.extend(escape)?;
        start = i + 1;
    }
    out.extend(&input[start..])?;
    out.extend(b"\"")
}

fn number(n: f64) -> Result<String> {
    if !n.is_finite() {
        return Err(error("invalid JSON number"));
    }
    // Lua CJSON writes 14 significant digits by default.
    let scientific = format!("{:.13e}", n.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let exponent: i32 = exponent.parse().unwrap();
    let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
    let mut out = String::new();
    if n.is_sign_negative() {
        out.push('-');
    }
    if !(-4..14).contains(&exponent) {
        out.push_str(mantissa);
        out.push_str(&format!("e{exponent:+03}"));
    } else {
        let digits = mantissa.replace('.', "");
        let at = exponent + 1;
        if at <= 0 {
            out.push_str("0.");
            out.push_str(&"0".repeat((-at) as usize));
            out.push_str(&digits);
        } else if at as usize >= digits.len() {
            out.push_str(&digits);
            out.push_str(&"0".repeat(at as usize - digits.len()));
        } else {
            out.push_str(&digits[..at as usize]);
            out.push('.');
            out.push_str(&digits[at as usize..]);
        }
    }
    Ok(out)
}
