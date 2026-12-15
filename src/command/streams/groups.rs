use super::{Id, IdRange, endpoint, id, stream};
use crate::command::blocking::{self, Blocking, Operation};
use crate::command::{Command, arity, integer, invalid_int, syntax};
use crate::resp::Reply;
use bytes::Bytes;

pub(crate) const MAX_NAME: usize = 128;
pub(crate) const MAX_IDS: usize = 1024;

#[derive(Debug)]
pub(crate) enum GroupCommand {
    Help(bool),
    Groups,
    Named(Bytes, GroupOp),
}

#[derive(Debug)]
pub(crate) enum GroupOp {
    Create {
        last: Option<Id>,
        entries_read: Option<i64>,
        mkstream: bool,
    },
    SetId {
        last: Option<Id>,
        entries_read: Option<i64>,
    },
    Destroy,
    CreateConsumer(Bytes),
    DeleteConsumer(Bytes),
    Ack(Vec<Id>),
    Pending(Option<PendingQuery>),
    Claim(Claim),
    AutoClaim(AutoClaim),
    Consumers,
}

#[derive(Debug)]
pub(crate) struct GroupRead {
    pub(crate) group: Bytes,
    pub(crate) consumer: Bytes,
    pub(crate) after: Vec<Option<Id>>,
    pub(crate) count: Option<usize>,
    pub(crate) noack: bool,
    pub(crate) blocking: bool,
}

#[derive(Debug)]
pub(crate) struct PendingQuery {
    pub(crate) range: IdRange,
    pub(crate) count: usize,
    pub(crate) idle: Option<i64>,
    pub(crate) consumer: Option<Bytes>,
}

#[derive(Debug)]
pub(crate) struct Claim {
    pub(crate) consumer: Bytes,
    pub(crate) ids: Vec<Id>,
    pub(crate) min_idle: i64,
    pub(crate) time: Option<ClaimTime>,
    pub(crate) retry_count: Option<i64>,
    pub(crate) force: bool,
    pub(crate) just_id: bool,
    pub(crate) last: Option<Id>,
}

#[derive(Debug)]
pub(crate) enum ClaimTime {
    Idle(i64),
    Absolute(i64),
}

#[derive(Debug)]
pub(crate) struct AutoClaim {
    pub(crate) consumer: Bytes,
    pub(crate) min_idle: i64,
    pub(crate) start: Id,
    pub(crate) exclusive: bool,
    pub(crate) count: usize,
    pub(crate) just_id: bool,
}

fn named(key: &Bytes, group: &Bytes, op: GroupOp) -> Result<Command, Reply> {
    group_command(key.clone(), GroupCommand::Named(name(group)?, op))
}

pub(super) fn group_command(key: Bytes, command: GroupCommand) -> Result<Command, Reply> {
    stream(key, super::StreamCommand::Group(Box::new(command)))
}

fn name(value: &Bytes) -> Result<Bytes, Reply> {
    if value.len() > MAX_NAME {
        return Err(Reply::error(
            "ERR Kvslate stream group or consumer name exceeds its size limit",
        ));
    }
    Ok(value.clone())
}

fn ids(raw: &[Bytes]) -> Result<Vec<Id>, Reply> {
    if raw.len() > MAX_IDS {
        return Err(Reply::error("ERR Kvslate stream group ID limit"));
    }
    raw.iter().map(|arg| id(arg, 0)).collect()
}

fn group_id(raw: &[u8]) -> Result<Option<Id>, Reply> {
    if raw == b"$" {
        Ok(None)
    } else {
        id(raw, 0).map(Some)
    }
}

fn entries_read(raw: &[u8]) -> Result<Option<i64>, Reply> {
    match integer(raw)? {
        -1 => Ok(None),
        value if value >= 0 => Ok(Some(value)),
        _ => Err(Reply::error("ERR value is out of range, must be positive")),
    }
}

pub(super) fn xgroup(args: Vec<Bytes>) -> Result<Command, Reply> {
    let op = &args[0];
    if op.eq_ignore_ascii_case(b"HELP") && args.len() == 1 {
        return group_command(Bytes::new(), GroupCommand::Help(false));
    }
    let [_, key, group, rest @ ..] = args.as_slice() else {
        return Err(group_syntax());
    };
    if op.eq_ignore_ascii_case(b"CREATE") || op.eq_ignore_ascii_case(b"SETID") {
        let Some((last, options)) = rest.split_first() else {
            return Err(group_syntax());
        };
        let last = group_id(last)?;
        let create = op.eq_ignore_ascii_case(b"CREATE");
        let mut mkstream = false;
        let mut read = None;
        let mut options = options.iter();
        while let Some(option) = options.next() {
            if create && option.eq_ignore_ascii_case(b"MKSTREAM") {
                mkstream = true;
            } else if option.eq_ignore_ascii_case(b"ENTRIESREAD") {
                read = entries_read(options.next().ok_or_else(syntax)?)?;
            } else {
                return Err(syntax());
            }
        }
        return named(
            key,
            group,
            if create {
                GroupOp::Create {
                    last,
                    entries_read: read,
                    mkstream,
                }
            } else {
                GroupOp::SetId {
                    last,
                    entries_read: read,
                }
            },
        );
    }
    let command = match rest {
        [] if op.eq_ignore_ascii_case(b"DESTROY") => GroupOp::Destroy,
        [consumer] if op.eq_ignore_ascii_case(b"CREATECONSUMER") => {
            GroupOp::CreateConsumer(name(consumer)?)
        }
        [consumer] if op.eq_ignore_ascii_case(b"DELCONSUMER") => {
            GroupOp::DeleteConsumer(name(consumer)?)
        }
        _ => return Err(group_syntax()),
    };
    named(key, group, command)
}

fn group_syntax() -> Reply {
    Reply::error(
        "ERR unknown subcommand or wrong number of arguments for 'xgroup'. Try XGROUP HELP.",
    )
}

pub(super) fn xreadgroup(args: Vec<Bytes>) -> Result<Command, Reply> {
    if !args[0].eq_ignore_ascii_case(b"GROUP") {
        return Err(syntax());
    }
    let group = name(&args[1])?;
    let consumer = name(&args[2])?;
    let mut options = args[3..].iter();
    let mut timeout = None;
    let mut count = None;
    let mut noack = false;
    let entries = loop {
        let option = options.next().ok_or_else(syntax)?;
        if option.eq_ignore_ascii_case(b"STREAMS") {
            break options.as_slice();
        } else if option.eq_ignore_ascii_case(b"COUNT") {
            let limit = integer(options.next().ok_or_else(syntax)?)?;
            count = (limit > 0).then_some(limit as usize);
        } else if option.eq_ignore_ascii_case(b"BLOCK") {
            timeout = Some(blocking::millis(options.next().ok_or_else(syntax)?)?);
        } else if option.eq_ignore_ascii_case(b"NOACK") {
            noack = true;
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
        .map(|raw| match raw.as_ref() {
            b">" => Ok(None),
            b"$" => Err(Reply::error(
                "ERR The $ ID is meaningless in the context of XREADGROUP",
            )),
            _ => id(raw, 0).map(Some),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let blocking = timeout.is_some() && after.iter().all(Option::is_none);
    Blocking::parse(
        keys.to_vec(),
        timeout.unwrap_or_default(),
        Operation::GroupRead(GroupRead {
            group,
            consumer,
            after,
            count,
            noack,
            blocking,
        }),
    )
}

pub(super) fn xack(args: Vec<Bytes>) -> Result<Command, Reply> {
    named(&args[0], &args[1], GroupOp::Ack(ids(&args[2..])?))
}

pub(super) fn xpending(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut rest = &args[2..];
    if rest.is_empty() {
        return named(&args[0], &args[1], GroupOp::Pending(None));
    }
    let mut idle = None;
    if rest[0].eq_ignore_ascii_case(b"IDLE") {
        let value = integer(rest.get(1).ok_or_else(syntax)?)?;
        idle = Some(value.max(0));
        rest = &rest[2..];
    }
    let [start, end, count, tail @ ..] = rest else {
        return Err(syntax());
    };
    if tail.len() > 1 {
        return Err(syntax());
    }
    named(
        &args[0],
        &args[1],
        GroupOp::Pending(Some(PendingQuery {
            range: IdRange(endpoint(start, false)?, endpoint(end, true)?),
            count: integer(count)?.max(0) as usize,
            idle,
            consumer: tail.first().map(name).transpose()?,
        })),
    )
}

pub(super) fn xclaim(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut claim = Claim {
        consumer: name(&args[2])?,
        ids: Vec::new(),
        min_idle: integer(&args[3])?.max(0),
        time: None,
        retry_count: None,
        force: false,
        just_id: false,
        last: None,
    };
    let rest = &args[4..];
    let id_count = rest
        .iter()
        .position(|arg| {
            [
                b"IDLE".as_slice(),
                b"TIME",
                b"RETRYCOUNT",
                b"FORCE",
                b"JUSTID",
                b"LASTID",
            ]
            .iter()
            .any(|option| arg.eq_ignore_ascii_case(option))
        })
        .unwrap_or(rest.len());
    if id_count == 0 {
        return Err(arity("xclaim"));
    }
    claim.ids = ids(&rest[..id_count])?;
    let mut options = rest[id_count..].iter();
    while let Some(option) = options.next() {
        if option.eq_ignore_ascii_case(b"FORCE") {
            claim.force = true;
        } else if option.eq_ignore_ascii_case(b"JUSTID") {
            claim.just_id = true;
        } else {
            let value = options.next().ok_or_else(syntax)?;
            if option.eq_ignore_ascii_case(b"IDLE") {
                claim.time = Some(ClaimTime::Idle(integer(value)?));
            } else if option.eq_ignore_ascii_case(b"TIME") {
                claim.time = Some(ClaimTime::Absolute(integer(value)?));
            } else if option.eq_ignore_ascii_case(b"RETRYCOUNT") {
                let count = integer(value)?;
                claim.retry_count = (count >= 0).then_some(count);
            } else if option.eq_ignore_ascii_case(b"LASTID") {
                claim.last = Some(id(value, 0)?);
            } else {
                return Err(syntax());
            }
        }
    }
    named(&args[0], &args[1], GroupOp::Claim(claim))
}

pub(super) fn xautoclaim(args: Vec<Bytes>) -> Result<Command, Reply> {
    let (start, exclusive) = match args[4].strip_prefix(b"(") {
        Some(raw) => (id(raw, 0)?, true),
        None => (id(&args[4], 0)?, false),
    };
    let mut claim = AutoClaim {
        consumer: name(&args[2])?,
        min_idle: integer(&args[3])?.max(0),
        start,
        exclusive,
        count: 100,
        just_id: false,
    };
    let mut options = args[5..].iter();
    while let Some(option) = options.next() {
        if option.eq_ignore_ascii_case(b"JUSTID") {
            claim.just_id = true;
        } else if option.eq_ignore_ascii_case(b"COUNT") {
            let count = integer(options.next().ok_or_else(syntax)?)?;
            if count <= 0 {
                return Err(invalid_int());
            }
            claim.count = count as usize;
        } else {
            return Err(syntax());
        }
    }
    named(&args[0], &args[1], GroupOp::AutoClaim(claim))
}

pub(super) fn xinfo(args: &[Bytes]) -> Option<Result<Command, Reply>> {
    let result = match args {
        [sub] if sub.eq_ignore_ascii_case(b"HELP") => {
            group_command(Bytes::new(), GroupCommand::Help(true))
        }
        [sub, key] if sub.eq_ignore_ascii_case(b"GROUPS") => {
            group_command(key.clone(), GroupCommand::Groups)
        }
        [sub, key, group] if sub.eq_ignore_ascii_case(b"CONSUMERS") => {
            named(key, group, GroupOp::Consumers)
        }
        _ => return None,
    };
    Some(result)
}
