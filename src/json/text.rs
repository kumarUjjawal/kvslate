use std::borrow::Cow;

use bytes::Bytes;
use serde_json::{Number, Value};

use super::{JsonResult, MAX_DEPTH, MAX_FRAME, MAX_NODES, invalid, limit, reply_limit};

pub(super) fn parse(bytes: &[u8]) -> JsonResult<Value> {
    if bytes.len() > MAX_FRAME {
        return Err(limit());
    }
    let bytes = normalize_integers(bytes)?;
    let mut deserializer = serde_json::Deserializer::from_slice(&bytes);
    let mut remaining = MAX_NODES;
    use serde::de::DeserializeSeed;
    let value = Seed {
        remaining: &mut remaining,
        depth: 0,
    }
    .deserialize(&mut deserializer)
    .and_then(|value| deserializer.end().map(|()| value))
    .map_err(|error| {
        if error.to_string().starts_with("JSON work limit") {
            limit()
        } else {
            invalid(format!(
                "JSON syntax_error at line {} and column {}",
                error.line().max(1),
                error.column().max(1)
            ))
        }
    })?;
    Ok(value)
}

// Check integer tokens before serde converts large integers to binary64.
// Replacing the minus of integer -0 with whitespace preserves error offsets.
fn normalize_integers(bytes: &[u8]) -> JsonResult<Cow<'_, [u8]>> {
    let mut result = Cow::Borrowed(bytes);
    let mut i = 0;
    while let Some(&byte) = bytes.get(i) {
        if byte == b'"' {
            i += 1;
            while let Some(&byte) = bytes.get(i) {
                i += 1;
                if byte == b'"' {
                    break;
                }
                if byte == b'\\' && i < bytes.len() {
                    i += 1;
                }
            }
        } else if byte == b'-' || byte.is_ascii_digit() {
            let start = i;
            i += 1;
            while bytes.get(i).is_some_and(|byte| {
                byte.is_ascii_digit() || matches!(byte, b'.' | b'e' | b'E' | b'-' | b'+')
            }) {
                i += 1;
            }
            let token = &bytes[start..i];
            if token == b"-0" {
                result.to_mut()[start] = b' ';
            } else if token.len() >= 19 && token[1..].iter().all(u8::is_ascii_digit) {
                let token = std::str::from_utf8(token).unwrap();
                let fits = if byte == b'-' {
                    token.parse::<i64>().is_ok()
                } else {
                    token.parse::<u64>().is_ok()
                };
                if !fits {
                    return Err(invalid("JSON integer is outside the supported range"));
                }
            }
        } else {
            i += 1;
        }
    }
    Ok(result)
}

struct Seed<'a> {
    remaining: &'a mut usize,
    depth: usize,
}

impl<'de> serde::de::DeserializeSeed<'de> for Seed<'_> {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        use serde::de::Error;
        if self.depth > MAX_DEPTH || *self.remaining == 0 {
            return Err(D::Error::custom("JSON work limit"));
        }
        *self.remaining -= 1;
        deserializer.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for Seed<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON document")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }
    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Value, E> {
        let value = if value == 0.0 { 0.0 } else { value };
        Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }
    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }
    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = access.next_element_seed(Seed {
            remaining: self.remaining,
            depth: self.depth + 1,
        })? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        let mut fields = serde_json::Map::new();
        while let Some(key) = access.next_key::<String>()? {
            let value = access.next_value_seed(Seed {
                remaining: self.remaining,
                depth: self.depth + 1,
            })?;
            fields.entry(key).or_insert(value);
        }
        Ok(Value::Object(fields))
    }
}

pub(super) fn nodes(value: &Value) -> usize {
    1 + match value {
        Value::Object(fields) => fields.values().map(nodes).sum(),
        Value::Array(array) => array.iter().map(nodes).sum(),
        _ => 0,
    }
}

pub(super) fn store(value: &Value) -> JsonResult<Bytes> {
    fn validate(value: &Value, depth: usize, nodes: &mut usize) -> JsonResult<()> {
        if *nodes == 0 || depth > MAX_DEPTH {
            return Err(limit());
        }
        *nodes -= 1;
        match value {
            Value::Object(map) => {
                for value in map.values() {
                    validate(value, depth + 1, nodes)?;
                }
            }
            Value::Array(array) => {
                for value in array {
                    validate(value, depth + 1, nodes)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut nodes = MAX_NODES;
    validate(value, 0, &mut nodes)?;
    let mut writer = Writer::new(Format::default(), MAX_FRAME);
    writer.value(value, 0).map_err(|_| limit())?;
    Ok(writer.finish())
}

#[derive(Clone, Copy, Default)]
pub(super) struct Format<'a> {
    indent: usize,
    newline: &'a [u8],
    space: bool,
}

impl<'a> Format<'a> {
    pub(super) fn options(mut args: &'a [Bytes]) -> JsonResult<(Self, &'a [Bytes])> {
        let mut format = Self::default();
        while let Some((option, tail)) = args.split_first() {
            let indent = option.eq_ignore_ascii_case(b"INDENT");
            let space = option.eq_ignore_ascii_case(b"SPACE");
            if !indent && !space && !option.eq_ignore_ascii_case(b"NEWLINE") {
                break;
            }
            let (arg, tail) = tail
                .split_first()
                .ok_or_else(|| Reply::error("ERR The number of arguments is less than expected"))?;
            if indent {
                if !arg.iter().all(|&byte| byte == b' ') {
                    return Err(Reply::error(
                        "ERR Currently only all-space INDENT is supported",
                    ));
                }
                format.indent = usize::from(arg.len() as u8);
            } else if space {
                if !matches!(arg.as_ref(), b"" | b" ") {
                    return Err(Reply::error("ERR Currently only SPACE ' ' is supported"));
                }
                format.space = !arg.is_empty();
            } else {
                format.newline = arg;
            }
            args = tail;
        }
        Ok((format, args))
    }
}

use crate::resp::Reply;

pub(super) struct Writer<'a> {
    result: Vec<u8>,
    format: Format<'a>,
    limit: usize,
}

impl<'a> Writer<'a> {
    pub(super) fn new(format: Format<'a>, limit: usize) -> Self {
        Self {
            result: Vec::new(),
            format,
            limit,
        }
    }

    pub(super) fn finish(self) -> Bytes {
        self.result.into()
    }

    fn reserve(&self, len: usize) -> JsonResult<()> {
        if len > self.limit - self.result.len() {
            return Err(reply_limit());
        }
        Ok(())
    }

    pub(super) fn push(&mut self, bytes: &[u8]) -> JsonResult<()> {
        self.reserve(bytes.len())?;
        self.result.extend_from_slice(bytes);
        Ok(())
    }

    fn line(&mut self, depth: usize) -> JsonResult<()> {
        self.push(self.format.newline)?;
        let pad = self.format.indent * depth;
        self.reserve(pad)?;
        self.result.resize(self.result.len() + pad, b' ');
        Ok(())
    }

    pub(super) fn item(&mut self, index: usize, depth: usize) -> JsonResult<()> {
        if index > 0 {
            self.push(b",")?;
        }
        self.line(depth)
    }

    pub(super) fn close(&mut self, token: &[u8], nonempty: bool, depth: usize) -> JsonResult<()> {
        if nonempty {
            self.line(depth)?;
        }
        self.push(token)
    }

    pub(super) fn string(&mut self, text: &str) -> JsonResult<()> {
        self.push(b"\"")?;
        let mut start = 0;
        for (i, &byte) in text.as_bytes().iter().enumerate() {
            let escaped: &[u8] = match byte {
                b'"' => b"\\\"",
                b'\\' => b"\\\\",
                b'\n' => b"\\n",
                b'\r' => b"\\r",
                b'\t' => b"\\t",
                8 => b"\\b",
                12 => b"\\f",
                0..=31 => {
                    self.push(&text.as_bytes()[start..i])?;
                    let hex = b"0123456789ABCDEF";
                    self.push(&[
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        hex[(byte >> 4) as usize],
                        hex[(byte & 15) as usize],
                    ])?;
                    start = i + 1;
                    continue;
                }
                _ => continue,
            };
            self.push(&text.as_bytes()[start..i])?;
            self.push(escaped)?;
            start = i + 1;
        }
        self.push(&text.as_bytes()[start..])?;
        self.push(b"\"")
    }

    pub(super) fn colon(&mut self) -> JsonResult<()> {
        self.push(if self.format.space { b": " } else { b":" })
    }

    pub(super) fn array<'v>(
        &mut self,
        values: impl IntoIterator<Item = &'v Value>,
        depth: usize,
    ) -> JsonResult<()> {
        self.push(b"[")?;
        let mut nonempty = false;
        for (i, value) in values.into_iter().enumerate() {
            self.item(i, depth + 1)?;
            self.value(value, depth + 1)?;
            nonempty = true;
        }
        self.close(b"]", nonempty, depth)
    }

    pub(super) fn value(&mut self, value: &Value, depth: usize) -> JsonResult<()> {
        match value {
            Value::Array(values) => self.array(values, depth),
            Value::Object(fields) => {
                self.push(b"{")?;
                for (i, (key, value)) in fields.iter().enumerate() {
                    self.item(i, depth + 1)?;
                    self.string(key)?;
                    self.colon()?;
                    self.value(value, depth + 1)?;
                }
                self.close(b"}", !fields.is_empty(), depth)
            }
            Value::Number(n) => self.push(number(n).as_bytes()),
            Value::Null => self.push(b"null"),
            Value::Bool(true) => self.push(b"true"),
            Value::Bool(false) => self.push(b"false"),
            Value::String(value) => self.string(value),
        }
    }
}

pub(super) fn number(number: &Number) -> String {
    let Some(value) = number.as_f64().filter(|_| number.is_f64()) else {
        return number.to_string();
    };
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let exponent = exponent.parse::<i32>().unwrap();
    if !(-4..=16).contains(&exponent) {
        return format!("{mantissa}e{exponent:+03}");
    }
    if value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        value.to_string()
    }
}
