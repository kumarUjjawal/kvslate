use super::{Command, MANY, Spec, arity, integer};
use crate::resp::Reply;
use crate::scan::Glob;
use bytes::Bytes;

const MAX_KEYS: usize = 32;

pub(crate) enum Request {
    Invoke(Invocation),
    Function(Function),
    Load(Bytes),
    Exists(Vec<Bytes>),
    Flush,
    Kill { function: bool },
}

pub(crate) struct Invocation {
    pub(crate) target: Target,
    pub(crate) keys: Vec<Bytes>,
    pub(crate) args: Vec<Bytes>,
    pub(crate) read_only: bool,
}

pub(crate) enum Target {
    Script(Bytes),
    Digest(Bytes),
    Function(Bytes),
}

pub(crate) enum Function {
    Load {
        source: Bytes,
        replace: bool,
    },
    Delete(Bytes),
    List {
        pattern: Option<Glob>,
        with_code: bool,
    },
    Flush,
    Dump,
    Restore {
        data: Bytes,
        policy: RestorePolicy,
    },
    Stats,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RestorePolicy {
    Append,
    Replace,
    Flush,
}

pub(super) static SPECS: &[Spec] = &[
    eval("eval", false, |a| invocation(a, Target::Script, false)),
    eval("evalsha", false, |a| invocation(a, Target::Digest, false)),
    eval("eval_ro", true, |a| invocation(a, Target::Script, true)),
    eval("evalsha_ro", true, |a| invocation(a, Target::Digest, true)),
    eval("fcall", false, |a| invocation(a, Target::Function, false)),
    eval("fcall_ro", true, |a| invocation(a, Target::Function, true)),
    spec!("function", -2, MANY, 0, 0, true, function),
    spec!("script", -2, MANY, 0, 0, true, script),
];

const fn eval(
    name: &'static str,
    read_only: bool,
    parse: fn(Vec<Bytes>) -> Result<Command, Reply>,
) -> Spec {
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

fn invocation(
    mut args: Vec<Bytes>,
    target: fn(Bytes) -> Target,
    read_only: bool,
) -> Result<Command, Reply> {
    let count = key_count(&args)?;
    let args_after_keys = args.split_off(count + 2);
    let keys = args.split_off(2);
    Ok(Command::Script(Request::Invoke(Invocation {
        target: target(args.remove(0)),
        keys,
        args: args_after_keys,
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
        flush_mode("SCRIPT", &args)?;
        Request::Flush
    } else if sub.eq_ignore_ascii_case(b"kill") && args.is_empty() {
        Request::Kill { function: false }
    } else {
        return Err(Reply::error(
            "ERR Unknown SCRIPT subcommand or wrong number of arguments",
        ));
    };
    Ok(Command::Script(request))
}

fn flush_mode(command: &str, args: &[Bytes]) -> Result<(), Reply> {
    match args {
        [] => Ok(()),
        [mode] if mode.eq_ignore_ascii_case(b"sync") || mode.eq_ignore_ascii_case(b"async") => {
            Ok(())
        }
        _ => Err(Reply::error(format!(
            "ERR {command} FLUSH only support SYNC|ASYNC option"
        ))),
    }
}

fn function(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let sub = args.remove(0);
    let request = if sub.eq_ignore_ascii_case(b"load") {
        let replace = matches!(args.as_slice(), [mode, _] if mode.eq_ignore_ascii_case(b"replace"));
        if args.len() != 1 && !replace {
            return Err(arity("function|load"));
        }
        Function::Load {
            source: args.pop().unwrap(),
            replace,
        }
    } else if sub.eq_ignore_ascii_case(b"delete") && args.len() == 1 {
        Function::Delete(args.remove(0))
    } else if sub.eq_ignore_ascii_case(b"list") {
        let mut with_code = false;
        let mut pattern = None;
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            if arg.eq_ignore_ascii_case(b"withcode") {
                with_code = true;
            } else if arg.eq_ignore_ascii_case(b"libraryname") {
                let raw = args.next().ok_or_else(|| arity("function|list"))?;
                pattern = Some(Glob::compile(&raw.to_ascii_lowercase())?);
            } else {
                return Err(Reply::error(format!(
                    "ERR Unknown argument {}",
                    String::from_utf8_lossy(&arg[..arg.len().min(256)]).replace(['\r', '\n'], " ")
                )));
            }
        }
        Function::List { pattern, with_code }
    } else if sub.eq_ignore_ascii_case(b"flush") {
        flush_mode("FUNCTION", &args)?;
        Function::Flush
    } else if sub.eq_ignore_ascii_case(b"dump") && args.is_empty() {
        Function::Dump
    } else if sub.eq_ignore_ascii_case(b"restore") && (1..=2).contains(&args.len()) {
        let policy = match args.get(1) {
            None => RestorePolicy::Append,
            Some(mode) if mode.eq_ignore_ascii_case(b"append") => RestorePolicy::Append,
            Some(mode) if mode.eq_ignore_ascii_case(b"replace") => RestorePolicy::Replace,
            Some(mode) if mode.eq_ignore_ascii_case(b"flush") => RestorePolicy::Flush,
            _ => {
                return Err(Reply::error(
                    "ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.",
                ));
            }
        };
        Function::Restore {
            data: args.remove(0),
            policy,
        }
    } else if sub.eq_ignore_ascii_case(b"stats") && args.is_empty() {
        Function::Stats
    } else if sub.eq_ignore_ascii_case(b"kill") && args.is_empty() {
        return Ok(Command::Script(Request::Kill { function: true }));
    } else {
        return Err(Reply::error(
            "ERR Unknown FUNCTION subcommand or wrong number of arguments",
        ));
    };
    Ok(Command::Script(Request::Function(request)))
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

pub(crate) const UNDECLARED_KEY: &str = "ERR script attempted an undeclared key";

pub(crate) fn nested(args: Vec<Bytes>, keys: &[Bytes], read_only: bool) -> Result<Nested, Reply> {
    let unavailable = || Reply::error("ERR This Redis command is not allowed from script");
    let name = args
        .first()
        .ok_or_else(|| Reply::error("ERR Please specify at least one argument for redis.call()"))?;
    let spec =
        lookup(name).ok_or_else(|| Reply::error("ERR Unknown Redis command called from script"))?;
    if super::search::ddl(name).is_some()
        || spec.blocking
        || spec.name.starts_with("ts.")
        || matches!(
            spec.name,
            "keys" | "randomkey" | "srandmember" | "spop" | "hrandfield" | "zrandmember"
        )
    {
        return Err(unavailable());
    }
    let access = (spec.step != 0 || spec.key_query.is_some()).then(|| connection::get_keys(&args));
    let command =
        parse_request(args, connection::RegistryMode::Standalone).map_err(|(reply, _)| reply)?;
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
            Reply::Array(_) => return Err(Reply::error(UNDECLARED_KEY)),
            error => return Err(error),
        }
    }
    Ok(Nested::Data(command, spec.writes))
}
