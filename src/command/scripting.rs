use super::{Command, MANY, Spec, arity, integer};
use crate::resp::Reply;
use bytes::Bytes;

const MAX_KEYS: usize = 32;

pub(crate) enum Request {
    Eval(Invocation),
    Load(Bytes),
    Exists(Vec<Bytes>),
    Flush,
    Kill,
}

pub(crate) struct Invocation {
    pub(crate) script: Bytes,
    pub(crate) keys: Vec<Bytes>,
    pub(crate) args: Vec<Bytes>,
    pub(crate) digest: bool,
    pub(crate) read_only: bool,
}

pub(super) static SPECS: &[Spec] = &[
    eval("eval", false, false),
    eval("evalsha", true, false),
    eval("eval_ro", false, true),
    eval("evalsha_ro", true, true),
    spec!("script", -2, MANY, 0, 0, true, script),
];

const fn eval(name: &'static str, digest: bool, read_only: bool) -> Spec {
    let parse: fn(Vec<Bytes>) -> Result<Command, Reply> = match (digest, read_only) {
        (false, false) => |args| invocation(args, false, false),
        (true, false) => |args| invocation(args, true, false),
        (false, true) => |args| invocation(args, false, true),
        (true, true) => |args| invocation(args, true, true),
    };
    Spec {
        key_query: Some(get_keys),
        name,
        arity: -3,
        max: MANY,
        first_key: 0,
        last_key: 0,
        step: 0,
        writes: !read_only,
        blocking: false,
        parse,
    }
}

fn key_count(args: &[Bytes]) -> Result<usize, Reply> {
    let count = integer(&args[1])?;
    let count =
        usize::try_from(count).map_err(|_| Reply::error("ERR Number of keys can't be negative"))?;
    if count > args.len() - 2 {
        return Err(Reply::error(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    if count > MAX_KEYS {
        return Err(Reply::error("ERR Kvslate script key limit exceeded"));
    }
    Ok(count)
}

fn get_keys(_spec: &Spec, args: &[Bytes]) -> Reply {
    match key_count(args) {
        Ok(count) if count > 0 => Reply::Array(
            args[2..2 + count]
                .iter()
                .cloned()
                .map(Reply::bulk)
                .collect(),
        ),
        Ok(_) => Reply::error("ERR The command has no key arguments"),
        Err(reply) => reply,
    }
}

fn invocation(mut args: Vec<Bytes>, digest: bool, read_only: bool) -> Result<Command, Reply> {
    let count = key_count(&args)?;
    let args_after_keys = args.split_off(count + 2);
    let keys = args.split_off(2);
    Ok(Command::Script(Request::Eval(Invocation {
        script: args.remove(0),
        keys,
        args: args_after_keys,
        digest,
        read_only,
    })))
}

fn script(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let sub = args.remove(0);
    let request = if sub.eq_ignore_ascii_case(b"load") {
        if args.len() != 1 {
            return Err(arity("script|load"));
        }
        Request::Load(args.remove(0))
    } else if sub.eq_ignore_ascii_case(b"exists") {
        if args.is_empty() {
            return Err(arity("script|exists"));
        }
        Request::Exists(args)
    } else if sub.eq_ignore_ascii_case(b"flush") {
        flush_mode(&args)?;
        Request::Flush
    } else if sub.eq_ignore_ascii_case(b"kill") && args.is_empty() {
        Request::Kill
    } else {
        return Err(Reply::error(
            "ERR Unknown SCRIPT subcommand or wrong number of arguments",
        ));
    };
    Ok(Command::Script(request))
}

pub(super) fn flush_mode(args: &[Bytes]) -> Result<(), Reply> {
    match args {
        [] => Ok(()),
        [mode] if mode.eq_ignore_ascii_case(b"sync") || mode.eq_ignore_ascii_case(b"async") => {
            Ok(())
        }
        _ => Err(Reply::error(
            "ERR SCRIPT FLUSH only support SYNC|ASYNC option",
        )),
    }
}

use super::connection::ConnectionCommand;
use super::keys::{KeyCommand, Relocation};
use super::lists::{List, SortPattern};
use super::{DataCommand, connection, lookup, parse_request};
use crate::collections::Collection;

pub(crate) enum Nested {
    Data(DataCommand, bool),
    Immediate(Reply),
    Time,
}

pub(crate) fn nested(args: Vec<Bytes>, keys: &[Bytes], read_only: bool) -> Result<Nested, Reply> {
    let unavailable = || Reply::error("ERR This Redis command is not allowed from script");
    let name = args
        .first()
        .ok_or_else(|| Reply::error("ERR Please specify at least one argument for redis.call()"))?;
    let spec =
        lookup(name).ok_or_else(|| Reply::error("ERR Unknown Redis command called from script"))?;
    if spec.blocking
        || spec.name.starts_with("ts.")
        || matches!(
            spec.name,
            "keys" | "randomkey" | "srandmember" | "spop" | "hrandfield" | "zrandmember"
        )
    {
        return Err(unavailable());
    }
    let access = (spec.step != 0 || spec.key_query.is_some()).then(|| connection::get_keys(&args));
    let command = parse_request(args).map_err(|(reply, _)| reply)?;
    let command = match command {
        Command::Connection(ConnectionCommand::Time) => return Ok(Nested::Time),
        Command::Connection(ConnectionCommand::Ping(msg)) => {
            return Ok(Nested::Immediate(
                msg.map(Reply::bulk).unwrap_or(Reply::Simple("PONG")),
            ));
        }
        Command::Connection(ConnectionCommand::Echo(msg)) => {
            return Ok(Nested::Immediate(Reply::bulk(msg)));
        }
        Command::Data(
            DataCommand::Key(
                KeyCommand::Flush { .. }
                | KeyCommand::Namespace { .. }
                | KeyCommand::Move(..)
                | KeyCommand::MoveX { .. }
                | KeyCommand::Relocate {
                    mode:
                        Relocation::Copy {
                            database: Some(_), ..
                        },
                    ..
                },
            )
            | DataCommand::Blocking(_)
            | DataCommand::Inspect(..),
        ) => return Err(unavailable()),
        Command::Data(DataCommand::Collection(_, Collection::List(List::Sort(ref options))))
            if options
                .by
                .iter()
                .chain(&options.get)
                .any(|pattern| matches!(pattern, SortPattern::Lookup { .. })) =>
        {
            return Err(unavailable());
        }
        Command::Data(command) => command,
        _ => return Err(unavailable()),
    };
    if read_only && spec.writes {
        return Err(Reply::error(
            "ERR Write commands are not allowed from read-only scripts.",
        ));
    }
    if let Some(access) = access {
        match access {
            Reply::Array(access)
                if access
                    .iter()
                    .all(|item| matches!(item, Reply::Bulk(Some(key)) if keys.contains(key))) => {}
            Reply::Array(_) => return Err(Reply::error("ERR script attempted an undeclared key")),
            error => return Err(error),
        }
    }
    Ok(Nested::Data(command, spec.writes))
}
