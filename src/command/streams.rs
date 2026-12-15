pub(crate) mod groups;

use super::blocking::{self, Blocking, Operation};
use super::{Command, DataCommand, MANY, Spec, arity, integer, invalid_int, syntax};
use crate::resp::Reply;
use crate::streams::Id;
use bytes::Bytes;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

#[derive(Debug)]
pub(crate) enum StreamCommand {
    Add {
        nomkstream: bool,
        id: AddId,
        trim: Option<Trim>,
        fields: Vec<Bytes>,
    },
    Range {
        bounds: IdRange,
        reverse: bool,
        count: Option<u64>,
    },
    Len(Option<(Id, bool)>),
    Trim(Trim),
    Delete(Vec<Id>),
    Read {
        first: Option<Id>,
        rest: Vec<(Bytes, Option<Id>)>,
        count: Option<u64>,
    },
    SetId {
        last: Id,
        entries_added: Option<u64>,
        max_deleted: Option<Id>,
    },
    Info(Option<u64>),
    Group(Box<groups::GroupCommand>),
}

#[derive(Debug)]
pub(crate) enum AddId {
    Auto,
    Sequence(u64),
    Explicit(Id),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Threshold {
    MaxLen(u64),
    MinId(Id),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Trim {
    pub(crate) threshold: Threshold,
    pub(crate) limit: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct IdRange(pub(crate) Bound<Id>, pub(crate) Bound<Id>);

impl IdRange {
    pub(crate) const ALL: Self = Self(Unbounded, Unbounded);

    pub(crate) fn is_empty(self) -> bool {
        match (self.0, self.1) {
            (Included(start), Included(end)) => start > end,
            (Included(start) | Excluded(start), Included(end) | Excluded(end)) => start >= end,
            _ => false,
        }
    }
}

pub(super) static SPECS: &[Spec] = &[
    spec!("xadd", -5, MANY, 1, 1, true, add),
    spec!("xrange", -4, 5, 1, 1, false, |a| range(a, false)),
    spec!("xrevrange", -4, 5, 1, 1, false, |a| range(a, true)),
    spec!("xlen", -2, 3, 1, 1, false, len),
    spec!("xtrim", -4, 6, 1, 1, true, trim),
    spec!("xdel", -3, MANY, 1, 1, true, delete),
    Spec {
        key_query: Some(get_keys),
        blocking: true,
        ..spec!("xread", -4, MANY, 0, 0, false, read)
    },
    Spec {
        blocking: true,
        key_query: Some(blocking::get_keys),
        ..spec!("xreadgroup", -7, MANY, 0, 0, true, groups::xreadgroup)
    },
    Spec {
        key_query: Some(get_keys),
        ..spec!("xgroup", -2, MANY, 0, 0, true, groups::xgroup)
    },
    spec!("xack", -4, MANY, 1, 1, true, groups::xack),
    spec!("xpending", -3, 8, 1, 1, false, groups::xpending),
    spec!("xclaim", -6, MANY, 1, 1, true, groups::xclaim),
    spec!("xautoclaim", -6, 8, 1, 1, true, groups::xautoclaim),
    spec!("xsetid", -3, MANY, 1, 1, true, set_id),
    Spec {
        key_query: Some(get_keys),
        ..spec!("xinfo", -2, 5, 0, 0, false, info)
    },
];

fn stream(key: Bytes, command: StreamCommand) -> Result<Command, Reply> {
    Ok(Command::Data(DataCommand::Stream(key, command)))
}

fn unsigned(bytes: &[u8]) -> Result<u64, Reply> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return Err(invalid_int());
    }
    std::str::from_utf8(bytes)
        .unwrap()
        .parse()
        .map_err(|_| invalid_int())
}

fn invalid_id() -> Reply {
    Reply::error("ERR Invalid stream ID specified as stream command argument")
}

fn id(bytes: &[u8], default_seq: u64) -> Result<Id, Reply> {
    let Some(sep) = bytes.iter().position(|&byte| byte == b'-') else {
        return Ok(Id::new(
            unsigned(bytes).map_err(|_| invalid_id())?,
            default_seq,
        ));
    };
    let ms = unsigned(&bytes[..sep]).map_err(|_| invalid_id())?;
    let seq = unsigned(&bytes[sep + 1..]).map_err(|_| invalid_id())?;
    Ok(Id::new(ms, seq))
}

fn trim_strategy(option: &[u8]) -> bool {
    option.eq_ignore_ascii_case(b"MAXLEN") || option.eq_ignore_ascii_case(b"MINID")
}

fn trim_options(args: &[Bytes], index: &mut usize) -> Result<Trim, Reply> {
    let strategy = &args[*index];
    *index += 1;
    let approximate = match args.get(*index).map(Bytes::as_ref) {
        Some(b"~") => {
            *index += 1;
            true
        }
        Some(b"=") => {
            *index += 1;
            false
        }
        _ => false,
    };
    let value = args.get(*index).ok_or_else(syntax)?;
    *index += 1;
    let threshold = if strategy.eq_ignore_ascii_case(b"MAXLEN") {
        Threshold::MaxLen(unsigned(value)?)
    } else {
        Threshold::MinId(id(value, 0)?)
    };
    let mut limit = None;
    if args
        .get(*index)
        .is_some_and(|arg| arg.eq_ignore_ascii_case(b"LIMIT"))
    {
        if !approximate {
            return Err(Reply::error(
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }
        let value = args.get(*index + 1).ok_or_else(syntax)?;
        let count = integer(value)?;
        if count < 0 {
            return Err(Reply::error("ERR The LIMIT argument must be >= 0."));
        }
        limit = (count > 0).then_some(count as u64);
        *index += 2;
    }
    Ok(Trim { threshold, limit })
}

fn add(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let key = args.remove(0);
    let mut index = 0;
    let mut nomkstream = false;
    let mut trim = None;
    let add_id = loop {
        let arg = args.get(index).ok_or_else(|| arity("xadd"))?;
        if arg.eq_ignore_ascii_case(b"NOMKSTREAM") {
            nomkstream = true;
            index += 1;
        } else if trim_strategy(arg) {
            if trim.is_some() {
                return Err(Reply::error(
                    "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
                ));
            }
            trim = Some(trim_options(&args, &mut index)?);
        } else {
            index += 1;
            break match arg.as_ref() {
                b"*" => AddId::Auto,
                arg => match arg.strip_suffix(b"-*") {
                    Some(ms) => AddId::Sequence(unsigned(ms).map_err(|_| invalid_id())?),
                    None => AddId::Explicit(id(arg, 0)?),
                },
            };
        }
    };
    let fields = args.split_off(index);
    if fields.is_empty() || !fields.len().is_multiple_of(2) {
        return Err(arity("xadd"));
    }
    stream(
        key,
        StreamCommand::Add {
            nomkstream,
            id: add_id,
            trim,
            fields,
        },
    )
}

fn trim(args: Vec<Bytes>) -> Result<Command, Reply> {
    if !trim_strategy(&args[1]) {
        return Err(syntax());
    }
    let mut index = 1;
    let trim = trim_options(&args, &mut index)?;
    if index != args.len() {
        return Err(syntax());
    }
    stream(args[0].clone(), StreamCommand::Trim(trim))
}

fn endpoint(bytes: &[u8], upper: bool) -> Result<Bound<Id>, Reply> {
    let default_seq = if upper { u64::MAX } else { 0 };
    Ok(match bytes {
        b"-" => Included(Id::MIN),
        b"+" => Included(Id::MAX),
        _ => match bytes.strip_prefix(b"(") {
            Some(bytes) => Excluded(id(bytes, default_seq)?),
            None => Included(id(bytes, default_seq)?),
        },
    })
}

fn range(args: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    let (lower, upper) = if reverse { (2, 1) } else { (1, 2) };
    let bounds = IdRange(
        endpoint(&args[lower], false)?,
        endpoint(&args[upper], true)?,
    );
    let count = match args.get(3) {
        None => None,
        Some(option) if args.len() == 5 && option.eq_ignore_ascii_case(b"COUNT") => {
            Some(unsigned(&args[4])?)
        }
        _ => return Err(syntax()),
    };
    stream(
        args[0].clone(),
        StreamCommand::Range {
            bounds,
            reverse,
            count,
        },
    )
}

fn len(args: Vec<Bytes>) -> Result<Command, Reply> {
    let range = if let Some(pivot) = args.get(1) {
        let before = match args.get(2).map(Bytes::as_ref) {
            Some(b"-") => true,
            None | Some(b"+") => false,
            _ => return Err(syntax()),
        };
        Some((id(pivot, 0)?, before))
    } else {
        None
    };
    stream(args[0].clone(), StreamCommand::Len(range))
}

fn delete(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let key = args.remove(0);
    let ids = args
        .iter()
        .map(|arg| id(arg, 0))
        .collect::<Result<_, _>>()?;
    stream(key, StreamCommand::Delete(ids))
}

fn read(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut count = None;
    let mut timeout = None;
    let mut index = 0;
    let entries = loop {
        let option = args.get(index).ok_or_else(syntax)?;
        if option.eq_ignore_ascii_case(b"STREAMS") {
            break &args[index + 1..];
        } else if option.eq_ignore_ascii_case(b"COUNT") {
            count = Some(unsigned(args.get(index + 1).ok_or_else(syntax)?)?);
            index += 2;
        } else if option.eq_ignore_ascii_case(b"BLOCK") {
            timeout = Some(blocking::millis(args.get(index + 1).ok_or_else(syntax)?)?);
            index += 2;
        } else {
            return Err(syntax());
        }
    };
    if entries.is_empty() || !entries.len().is_multiple_of(2) {
        return Err(Reply::error(
            "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.",
        ));
    }
    let (keys, ids) = entries.split_at(entries.len() / 2);
    let after = ids
        .iter()
        .map(|arg| {
            if arg.as_ref() == b"$" {
                Ok(None)
            } else {
                id(arg, 0).map(Some)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(timeout) = timeout {
        return Blocking::parse(
            keys.to_vec(),
            timeout,
            Operation::StreamRead { after, count },
        );
    }
    let mut sources = keys.iter().cloned().zip(after);
    let (key, first) = sources.next().unwrap();
    let rest = sources.collect();
    stream(key, StreamCommand::Read { first, rest, count })
}

fn set_id(args: Vec<Bytes>) -> Result<Command, Reply> {
    let last = id(&args[1], 0)?;
    let mut entries_added = None;
    let mut max_deleted = None;
    let mut options = args[2..].chunks_exact(2);
    for pair in &mut options {
        if pair[0].eq_ignore_ascii_case(b"ENTRIESADDED") {
            let count = integer(&pair[1])?;
            if count < 0 {
                return Err(Reply::error("ERR entries_added must be positive"));
            }
            entries_added = Some(count as u64);
        } else if pair[0].eq_ignore_ascii_case(b"MAXDELETEDID") {
            let deleted = id(&pair[1], 0)?;
            if deleted > last {
                return Err(Reply::error(
                    "ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id",
                ));
            }
            max_deleted = (deleted != Id::MIN).then_some(deleted);
        } else {
            return Err(syntax());
        }
    }
    if !options.remainder().is_empty() {
        return Err(syntax());
    }
    stream(
        args[0].clone(),
        StreamCommand::SetId {
            last,
            entries_added,
            max_deleted,
        },
    )
}

fn info(args: Vec<Bytes>) -> Result<Command, Reply> {
    if let Some(command) = groups::xinfo(&args) {
        return command;
    }
    let full = match args.as_slice() {
        [sub, _] if sub.eq_ignore_ascii_case(b"STREAM") => None,
        [sub, _, full]
            if sub.eq_ignore_ascii_case(b"STREAM") && full.eq_ignore_ascii_case(b"FULL") =>
        {
            Some(10)
        }
        [sub, _, full, count, limit]
            if sub.eq_ignore_ascii_case(b"STREAM")
                && full.eq_ignore_ascii_case(b"FULL")
                && count.eq_ignore_ascii_case(b"COUNT") =>
        {
            Some(unsigned(limit)?)
        }
        _ => {
            return Err(Reply::error(
                "ERR unknown subcommand or wrong number of arguments for 'xinfo'",
            ));
        }
    };
    stream(args[1].clone(), StreamCommand::Info(full))
}

fn get_keys(spec: &Spec, args: &[Bytes]) -> Reply {
    let (first, command) = match (spec.parse)(args.to_vec()) {
        Ok(Command::Data(DataCommand::Stream(first, command))) => (first, command),
        Ok(Command::Data(DataCommand::Blocking(command))) => {
            return Reply::Array(command.keys.into_iter().map(Reply::bulk).collect());
        }
        _ => return Reply::error("ERR Invalid arguments specified for command"),
    };
    if matches!(&command, StreamCommand::Group(command) if matches!(**command, groups::GroupCommand::Help(_)))
    {
        return Reply::error("ERR The command has no key arguments");
    }
    let mut keys = vec![Reply::bulk(first)];
    if let StreamCommand::Read { rest, .. } = command {
        keys.extend(rest.into_iter().map(|(key, _)| Reply::bulk(key)));
    }
    Reply::Array(keys)
}
