use std::ops::RangeInclusive;

use bytes::Bytes;

use super::{Command, DataCommand, MANY, Spec, invalid_int, syntax};
use crate::resp::Reply;

#[derive(Debug)]
pub(crate) enum SortedInt {
    Modify { add: bool, ids: Vec<u64> },
    Exists(Vec<u64>),
    Card,
    Range(Range),
}

#[derive(Clone, Debug)]
pub(crate) struct Range {
    pub(crate) bounds: RangeInclusive<u64>,
    pub(crate) offset: u64,
    pub(crate) limit: Option<u64>,
    pub(crate) reverse: bool,
}

fn number<T: std::str::FromStr>(arg: &[u8]) -> Result<T, Reply> {
    if arg.starts_with(b"+") {
        return Err(invalid_int());
    }
    std::str::from_utf8(arg)
        .ok()
        .and_then(|arg| arg.parse().ok())
        .ok_or_else(invalid_int)
}

fn command(key: Bytes, op: SortedInt) -> Result<Command, Reply> {
    Ok(Command::Data(DataCommand::SortedInt(key, op)))
}

fn ids(mut args: Vec<Bytes>, op: fn(Vec<u64>) -> SortedInt) -> Result<Command, Reply> {
    let key = args.remove(0);
    let args = args
        .iter()
        .map(|arg| number(arg))
        .collect::<Result<_, _>>()?;
    command(key, op(args))
}

fn parse_rank(mut args: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    let key = args.remove(0);
    let offset = number(&args[0])?;
    let limit = number::<u64>(&args[1])?;
    let cursor = match &args[2..] {
        [] => 0,
        [option, value] if option.eq_ignore_ascii_case(b"CURSOR") => number(value)?,
        _ => return Err(syntax()),
    };
    // Kvrocks's implicit cursor is the value zero, excluded in either direction.
    let bounds = match (reverse, cursor) {
        (_, 0) => 1..=u64::MAX,
        (true, cursor) => 0..=cursor - 1,
        (false, u64::MAX) => empty_bounds(),
        (false, cursor) => cursor + 1..=u64::MAX,
    };
    command(
        key,
        SortedInt::Range(Range {
            bounds,
            offset,
            limit: (limit != 0).then_some(limit),
            reverse,
        }),
    )
}

fn empty_bounds() -> RangeInclusive<u64> {
    RangeInclusive::new(u64::MAX, 0)
}

fn bound(arg: &[u8], minimum: bool) -> Result<Option<u64>, Reply> {
    if (minimum && arg == b"-inf") || (!minimum && arg == b"+inf") {
        return Ok(Some(if minimum { 0 } else { u64::MAX }));
    }
    let value = arg.strip_prefix(b"(");
    let parsed: u64 = number(value.unwrap_or(arg)).map_err(|_| {
        Reply::error(if minimum {
            "ERR the min isn't integer"
        } else {
            "ERR the max isn't integer"
        })
    })?;
    Ok(match (minimum, value.is_some()) {
        (true, true) => parsed.checked_add(1),
        (false, true) => parsed.checked_sub(1),
        _ => Some(parsed),
    })
}

fn parse_value(mut args: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    let key = args.remove(0);
    let (minimum, maximum) = if reverse {
        (&args[1], &args[0])
    } else {
        (&args[0], &args[1])
    };
    if minimum == b"+inf".as_slice() || maximum == b"-inf".as_slice() {
        return Err(Reply::error("ERR min > max"));
    }
    let lower = bound(minimum, true)?;
    let upper = bound(maximum, false)?;
    let bounds = match (lower, upper) {
        (Some(lower), Some(upper)) => lower..=upper,
        _ => empty_bounds(),
    };
    let (offset, limit) = match &args[2..] {
        [] => (0, None),
        [option, offset, count] if option.eq_ignore_ascii_case(b"LIMIT") => {
            let offset = number::<i32>(offset)?.max(0) as u64;
            let count = number::<i32>(count)?;
            (offset, (count > 0).then_some(count as u64))
        }
        _ => return Err(syntax()),
    };
    command(
        key,
        SortedInt::Range(Range {
            bounds,
            offset,
            limit,
            reverse,
        }),
    )
}

pub(super) static SPECS: &[Spec] = &[
    spec!("siadd", -3, MANY, 1, 1, true, |args| ids(args, |ids| {
        SortedInt::Modify { add: true, ids }
    })),
    spec!("sirem", -3, MANY, 1, 1, true, |args| ids(args, |ids| {
        SortedInt::Modify { add: false, ids }
    })),
    spec!("siexists", -3, MANY, 1, 1, false, |args| ids(
        args,
        SortedInt::Exists
    )),
    spec!("sicard", 2, 1, 1, 1, false, |mut args| command(
        args.remove(0),
        SortedInt::Card
    )),
    spec!("sirange", -4, MANY, 1, 1, false, |args| parse_rank(
        args, false
    )),
    spec!("sirevrange", -4, MANY, 1, 1, false, |args| parse_rank(
        args, true
    )),
    spec!("sirangebyvalue", -4, MANY, 1, 1, false, |args| parse_value(
        args, false
    )),
    spec!("sirevrangebyvalue", -4, MANY, 1, 1, false, |args| {
        parse_value(args, true)
    }),
];
