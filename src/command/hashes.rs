use super::keys::{Expiration, TimeUnit};
use super::{Command, DataCommand, MANY, Spec, integer, invalid_int, pairs, syntax};
use crate::resp::Reply;
use bytes::Bytes;
use std::num::ParseIntError;
use std::ops::Bound;
use std::str::FromStr;

#[derive(Debug)]
pub(crate) enum HashCommand {
    Get(Bytes),
    Set(Vec<(Bytes, Bytes)>),
    SetNx(Vec<(Bytes, Bytes)>),
    Mset(Vec<(Bytes, Bytes)>),
    Increment(Bytes, Increment),
    Del(Vec<Bytes>),
    Len,
    Exists(Bytes),
    Mget(Vec<Bytes>),
    Enumerate(Projection),
    ValueLen(Bytes),
    RandomField(Option<i64>, bool),
    RangeByLex(LexRange),
    SetExpire(u64, Vec<(Bytes, Bytes)>),
    FieldExpire(Expiration, FieldCondition, Vec<Bytes>, &'static str),
    FieldTtl(FieldTime, Vec<Bytes>),
    FieldPersist(Vec<Bytes>),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum FieldCondition {
    Always,
    Nx,
    Xx,
    Gt,
    Lt,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum FieldTime {
    RemainingSeconds,
    RemainingMillis,
    UnixSeconds,
    UnixMillis,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Projection {
    Pairs,
    Keys,
    Values,
}

#[derive(Debug)]
pub(crate) enum Increment {
    Integer(i64),
    Float(f64),
}

#[derive(Debug)]
pub(crate) struct LexRange {
    pub(crate) min: Bound<Bytes>,
    pub(crate) max: Bound<Bytes>,
    pub(crate) reverse: bool,
    pub(crate) offset: u64,
    pub(crate) count: Option<u64>,
}

pub(super) static SPECS: &[Spec] = &[
    spec!("hget", 3, 2, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Get(a[1].clone())
    )))),
    spec!("hset", -4, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        Ok(Data(Hash(key, HashCommand::Set(pairs(a, "hset")?))))
    }),
    spec!("hdel", -3, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        Ok(Data(Hash(key, HashCommand::Del(a))))
    }),
    spec!("hlen", 2, 1, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Len
    )))),
    spec!("hexists", 3, 2, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Exists(a[1].clone())
    )))),
    spec!("hmget", -3, MANY, 1, 1, false, |mut a| {
        let key = a.remove(0);
        Ok(Data(Hash(key, HashCommand::Mget(a))))
    }),
    spec!("hgetall", 2, 1, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Enumerate(Projection::Pairs)
    )))),
    spec!("hsetnx", -4, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        Ok(Data(Hash(key, HashCommand::SetNx(pairs(a, "hsetnx")?))))
    }),
    spec!("hincrby", 4, 3, 1, 1, true, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Increment(
            a[1].clone(),
            Increment::Integer(hash_integer(&a[2]).map_err(|_| invalid_int())?)
        )
    )))),
    spec!("hincrbyfloat", 4, 3, 1, 1, true, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Increment(
            a[1].clone(),
            Increment::Float(
                hash_float(&a[2]).ok_or_else(|| Reply::error("ERR value is not a valid float"))?
            )
        )
    )))),
    spec!("hkeys", 2, 1, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Enumerate(Projection::Keys)
    )))),
    spec!("hvals", 2, 1, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::Enumerate(Projection::Values)
    )))),
    spec!("hmset", -4, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        Ok(Data(Hash(key, HashCommand::Mset(pairs(a, "hmset")?))))
    }),
    spec!("hstrlen", 3, 2, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::ValueLen(a[1].clone())
    )))),
    spec!("hrandfield", -2, MANY, 1, 1, false, |a| {
        let count = a
            .get(1)
            .map(|arg| hash_integer(arg).map_err(|_| invalid_int()))
            .transpose()?;
        let with_values = match &a[1..] {
            [] | [_] => false,
            [_, flag] if flag.eq_ignore_ascii_case(b"withvalues") => true,
            _ => return Err(syntax()),
        };
        Ok(Data(Hash(
            a[0].clone(),
            HashCommand::RandomField(count, with_values),
        )))
    }),
    spec!("hrangebylex", -4, MANY, 1, 1, false, |a| Ok(Data(Hash(
        a[0].clone(),
        HashCommand::RangeByLex(lex_range(&a[1], &a[2], &a[3..])?)
    )))),
    spec!("hsetexpire", -5, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        let seconds =
            decimal(&a.remove(0), false).map_err(|msg| Reply::error(format!("ERR {msg}")))?;
        let fields = pairs(a, "hsetexpire").map_err(|_| {
            Reply::error("ERR Invalid number of arguments: field-value pairs must be complete")
        })?;
        Ok(Data(Hash(key, HashCommand::SetExpire(seconds, fields))))
    }),
    spec!("hexpire", -6, MANY, 1, 1, true, |args| field_expire(
        args,
        TimeUnit::Seconds,
        "hexpire"
    )),
    spec!("hpexpire", -6, MANY, 1, 1, true, |args| field_expire(
        args,
        TimeUnit::Millis,
        "hpexpire"
    )),
    spec!("hexpireat", -6, MANY, 1, 1, true, |args| field_expire(
        args,
        TimeUnit::UnixSeconds,
        "hexpireat"
    )),
    spec!("hpexpireat", -6, MANY, 1, 1, true, |args| field_expire(
        args,
        TimeUnit::UnixMillis,
        "hpexpireat"
    )),
    spec!("httl", -5, MANY, 1, 1, false, |args| field_ttl(
        args,
        FieldTime::RemainingSeconds
    )),
    spec!("hpttl", -5, MANY, 1, 1, false, |args| field_ttl(
        args,
        FieldTime::RemainingMillis
    )),
    spec!("hexpiretime", -5, MANY, 1, 1, false, |args| field_ttl(
        args,
        FieldTime::UnixSeconds
    )),
    spec!("hpexpiretime", -5, MANY, 1, 1, false, |args| field_ttl(
        args,
        FieldTime::UnixMillis
    )),
    spec!("hpersist", -5, MANY, 1, 1, true, |mut args| {
        let key = args.remove(0);
        Ok(Data(Hash(
            key,
            HashCommand::FieldPersist(parse_fields(args)?),
        )))
    }),
];

use Command::Data;
use DataCommand::Hash;

fn field_expire(
    mut args: Vec<Bytes>,
    unit: TimeUnit,
    name: &'static str,
) -> Result<Command, Reply> {
    let key = args.remove(0);
    let value = integer(&args.remove(0))?;
    if value < 0 {
        return Err(Reply::error("ERR invalid expire time, must be >= 0"));
    }
    let condition = match args[0].to_ascii_lowercase().as_slice() {
        b"nx" => FieldCondition::Nx,
        b"xx" => FieldCondition::Xx,
        b"gt" => FieldCondition::Gt,
        b"lt" => FieldCondition::Lt,
        _ => FieldCondition::Always,
    };
    if !matches!(condition, FieldCondition::Always) {
        args.remove(0);
    }
    let fields = parse_fields(args)?;
    Ok(Data(Hash(
        key,
        HashCommand::FieldExpire(Expiration { value, unit }, condition, fields, name),
    )))
}

fn field_ttl(mut args: Vec<Bytes>, mode: FieldTime) -> Result<Command, Reply> {
    let key = args.remove(0);
    Ok(Data(Hash(
        key,
        HashCommand::FieldTtl(mode, parse_fields(args)?),
    )))
}

fn parse_fields(mut args: Vec<Bytes>) -> Result<Vec<Bytes>, Reply> {
    if !args
        .first()
        .is_some_and(|token| token.eq_ignore_ascii_case(b"fields"))
    {
        return Err(Reply::error(
            "ERR Mandatory argument FIELDS is missing or not at the right position",
        ));
    }
    let count = args
        .get(1)
        .and_then(|count| integer(count).ok())
        .filter(|count| *count > 0)
        .ok_or_else(|| Reply::error("ERR Number of fields must be a positive integer"))?;
    if count as usize != args.len() - 2 {
        return Err(Reply::error(
            "ERR The `numfields` parameter must match the number of arguments",
        ));
    }
    Ok(args.split_off(2))
}

// Kvrocks accepts leading zeros and a minus sign in signed hash arguments.
pub(crate) fn hash_integer(bytes: &[u8]) -> Result<i64, &'static str> {
    decimal(bytes, true)
}

fn decimal<T: FromStr<Err = ParseIntError>>(bytes: &[u8], signed: bool) -> Result<T, &'static str> {
    let digits = if signed {
        bytes.strip_prefix(b"-").unwrap_or(bytes)
    } else {
        bytes
    };
    if !digits.first().is_some_and(u8::is_ascii_digit) {
        return Err("not started as an integer");
    }
    let end = bytes.len() - digits.len() + digits.iter().take_while(|b| b.is_ascii_digit()).count();
    let value = std::str::from_utf8(&bytes[..end])
        .expect("decimal prefix is ASCII")
        .parse()
        .map_err(|_| "out of range of integer type")?;
    if end != bytes.len() {
        return Err("encounter non-integer characters");
    }
    Ok(value)
}

pub(crate) fn hash_float(bytes: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(bytes).ok()?;
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    if unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity") {
        return Some(if text.starts_with('-') {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        });
    }
    if unsigned
        .get(..4)
        .is_some_and(|s| s.eq_ignore_ascii_case("nan("))
        && unsigned.strip_suffix(')').is_some_and(|s| {
            s.as_bytes()[4..]
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
        })
    {
        return Some(f64::NAN);
    }
    let value: f64 = text.parse().ok()?;
    let significand = unsigned.split(['e', 'E']).next()?;
    if value.is_infinite() || value == 0.0 && significand.bytes().any(|b| matches!(b, b'1'..=b'9'))
    {
        return None;
    }
    Some(value)
}

fn lex_range(first: &Bytes, second: &Bytes, mut options: &[Bytes]) -> Result<LexRange, Reply> {
    let mut reverse = false;
    let mut offset = 0;
    let mut count = None;
    while let Some((flag, args)) = options.split_first() {
        if flag.eq_ignore_ascii_case(b"rev") {
            reverse = true;
            options = args;
        } else if flag.eq_ignore_ascii_case(b"limit") {
            let [skip, take, rest @ ..] = args else {
                return Err(Reply::error("ERR no more item to parse"));
            };
            let limit_int =
                |arg: &[u8]| hash_integer(arg).map_err(|msg| Reply::error(format!("ERR {msg}")));
            offset = limit_int(skip)?.max(0) as u64;
            count = u64::try_from(limit_int(take)?).ok();
            options = rest;
        } else {
            return Err(syntax());
        }
    }
    let (min, max) = if reverse {
        (second, first)
    } else {
        (first, second)
    };
    Ok(LexRange {
        min: lex_bound(min, true)?,
        max: lex_bound(max, false)?,
        reverse,
        offset,
        count,
    })
}

fn lex_bound(value: &Bytes, minimum: bool) -> Result<Bound<Bytes>, Reply> {
    match value.as_ref() {
        b"-" if minimum => Ok(Bound::Unbounded),
        b"+" if !minimum => Ok(Bound::Unbounded),
        b"-" | b"+" => Err(Reply::error("ERR min > max")),
        [b'[', ..] => Ok(Bound::Included(value.slice(1..))),
        [b'(', ..] => Ok(Bound::Excluded(value.slice(1..))),
        _ if minimum => Err(Reply::error("ERR the min is illegal")),
        _ => Err(Reply::error("ERR the max is illegal")),
    }
}
