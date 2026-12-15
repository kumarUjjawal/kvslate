use super::{Command, DataCommand, MANY, Spec, integer, syntax};
use crate::resp::Reply;
use bytes::Bytes;

#[derive(Debug)]
pub(crate) enum KeyCommand {
    DbSize {
        scan: bool,
    },
    RandomKey,
    Namespace {
        request: NamespaceCommand,
        reserved: [Option<Bytes>; 2],
    },
    Flush {
        all: bool,
    },
    Move(Bytes, u64),
    MoveX {
        key: Bytes,
        token: Bytes,
        default_password: Option<Bytes>,
    },
    Dump(Bytes),
    Restore {
        key: Bytes,
        ttl: i64,
        payload: Bytes,
        replace: bool,
        absolute: bool,
    },
    Relocate {
        source: Bytes,
        destination: Bytes,
        mode: Relocation,
    },
    Del(Vec<Bytes>),
    Exists(Vec<Bytes>),
    Type(Bytes),
    Ttl(Bytes, bool),
    ExpireTime(Bytes),
    PexpireTime(Bytes),
    Expire(Bytes, Expiration, ExpireOptions, &'static str),
    Persist(Bytes),
}

#[derive(Debug)]
pub(crate) enum NamespaceCommand {
    Current,
    Get(Bytes),
    Delete(Bytes),
    Write {
        name: Bytes,
        token: Bytes,
        add: bool,
    },
}

#[derive(Debug)]
pub(crate) enum Relocation {
    Rename,
    RenameNx,
    Move,
    MoveX,
    Copy {
        replace: bool,
        database: Option<u64>,
    },
}

pub(crate) fn database(raw: &[u8]) -> Result<u64, Reply> {
    match integer(raw)? {
        index @ 0..=15 => Ok(index as u64),
        _ => Err(Reply::error("ERR DB index is out of range")),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum TimeUnit {
    Seconds,
    Millis,
    UnixSeconds,
    UnixMillis,
}

#[derive(Debug)]
pub(crate) struct Expiration {
    pub(crate) unit: TimeUnit,
    pub(crate) value: i64,
}

impl Expiration {
    pub(crate) fn deadline(&self, now: i64) -> Option<i64> {
        use TimeUnit::*;
        match self.unit {
            Seconds => self.value.checked_mul(1000)?.checked_add(now),
            Millis => self.value.checked_add(now),
            UnixSeconds => self.value.checked_mul(1000),
            UnixMillis => Some(self.value),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ExpireOptions {
    pub(crate) nx: bool,
    pub(crate) xx: bool,
    pub(crate) gt: bool,
    pub(crate) lt: bool,
}

pub(super) static SPECS: &[Spec] = &[
    spec!("dbsize", -1, MANY, 0, 0, false, |a| match a.as_slice() {
        [] => data(DbSize { scan: false }),
        [option] if option.eq_ignore_ascii_case(b"SCAN") => data(DbSize { scan: true }),
        _ => Err(Reply::error("ERR DBSIZE subcommand only supports scan")),
    }),
    spec!("randomkey", 1, 0, 0, 0, false, |_| data(RandomKey)),
    spec!("flushdb", -1, 1, 0, 0, true, |a| flush(a, false)),
    spec!("flushall", -1, 1, 0, 0, true, |a| flush(a, true)),
    spec!("namespace", -2, MANY, 0, 0, true, |a| namespace(&a)),
    spec!("rename", 3, 2, 2, 1, true, |a| relocate(
        a,
        Relocation::Rename
    )),
    spec!("renamenx", 3, 2, 2, 1, true, |a| relocate(
        a,
        Relocation::RenameNx
    )),
    spec!("copy", -3, MANY, 2, 1, true, copy),
    spec!("move", 3, 2, 1, 1, true, |a| data(Move(
        a[0].clone(),
        database(&a[1])?
    ))),
    spec!("movex", 3, 2, 1, 1, true, |a| data(MoveX {
        key: a[0].clone(),
        token: a[1].clone(),
        default_password: None,
    })),
    spec!("dump", 2, 1, 1, 1, false, |a| data(Dump(a[0].clone()))),
    spec!("restore", -4, MANY, 1, 1, true, restore),
    spec!("del", -2, MANY, -1, 1, true, |a| data(Del(a))),
    spec!("unlink", -2, MANY, -1, 1, true, |a| data(Del(a))),
    spec!("exists", -2, MANY, -1, 1, false, |a| data(Exists(a))),
    spec!("type", 2, 1, 1, 1, false, |a| data(Type(a[0].clone()))),
    spec!("ttl", 2, 1, 1, 1, false, |a| data(Ttl(a[0].clone(), false))),
    spec!("pttl", 2, 1, 1, 1, false, |a| data(Ttl(a[0].clone(), true))),
    spec!("expiretime", 2, 1, 1, 1, false, |a| data(ExpireTime(
        a[0].clone()
    ))),
    spec!("pexpiretime", 2, 1, 1, 1, false, |a| data(PexpireTime(
        a[0].clone()
    ))),
    spec!("expire", -3, MANY, 1, 1, true, |a| parse_expire(
        a, Seconds, "expire"
    )),
    spec!("pexpire", -3, MANY, 1, 1, true, |a| parse_expire(
        a, Millis, "pexpire"
    )),
    spec!("expireat", -3, MANY, 1, 1, true, |a| parse_expire(
        a,
        UnixSeconds,
        "expireat"
    )),
    spec!("pexpireat", -3, MANY, 1, 1, true, |a| parse_expire(
        a,
        UnixMillis,
        "pexpireat"
    )),
    spec!("persist", 2, 1, 1, 1, true, |a| data(Persist(a[0].clone()))),
];

use KeyCommand::*;
use TimeUnit::*;

fn data(command: KeyCommand) -> Result<Command, Reply> {
    Ok(Command::Data(DataCommand::Key(command)))
}

fn parse_expire(args: Vec<Bytes>, unit: TimeUnit, name: &'static str) -> Result<Command, Reply> {
    let mut options = ExpireOptions::default();
    for flag in &args[2..] {
        if flag.eq_ignore_ascii_case(b"NX") {
            options.nx = true;
        } else if flag.eq_ignore_ascii_case(b"XX") {
            options.xx = true;
        } else if flag.eq_ignore_ascii_case(b"GT") {
            options.gt = true;
        } else if flag.eq_ignore_ascii_case(b"LT") {
            options.lt = true;
        } else {
            return Err(Reply::error("ERR Unsupported option"));
        }
    }
    if options.nx && (options.xx || options.gt || options.lt) {
        return Err(Reply::error(
            "ERR NX and XX, GT or LT options at the same time are not compatible",
        ));
    }
    if options.gt && options.lt {
        return Err(Reply::error(
            "ERR GT and LT options at the same time are not compatible",
        ));
    }
    let expiry = Expiration {
        unit,
        value: integer(&args[1])?,
    };
    data(Expire(args[0].clone(), expiry, options, name))
}

fn flush(args: Vec<Bytes>, all: bool) -> Result<Command, Reply> {
    if args.first().is_some_and(|flag| {
        !flag.eq_ignore_ascii_case(b"SYNC") && !flag.eq_ignore_ascii_case(b"ASYNC")
    }) {
        return Err(syntax());
    }
    data(Flush { all })
}

fn relocate(args: Vec<Bytes>, mode: Relocation) -> Result<Command, Reply> {
    let mut args = args.into_iter();
    data(Relocate {
        source: args.next().unwrap(),
        destination: args.next().unwrap(),
        mode,
    })
}

fn copy(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut replace = false;
    let mut target = None;
    let mut options = args[2..].iter();
    while let Some(flag) = options.next() {
        if flag.eq_ignore_ascii_case(b"REPLACE") {
            replace = true;
        } else if flag.eq_ignore_ascii_case(b"DB") {
            target = Some(database(options.next().ok_or_else(syntax)?)?);
        } else {
            return Err(syntax());
        }
    }
    relocate(
        args,
        Relocation::Copy {
            replace,
            database: target,
        },
    )
}

fn restore(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut replace = false;
    let mut absolute = false;
    for flag in &args[3..] {
        if flag.eq_ignore_ascii_case(b"REPLACE") {
            replace = true;
        } else if flag.eq_ignore_ascii_case(b"ABSTTL") {
            absolute = true;
        } else if flag.eq_ignore_ascii_case(b"IDLETIME") || flag.eq_ignore_ascii_case(b"FREQ") {
            return Err(Reply::error(
                "ERR Kvslate RESTORE does not support access metadata",
            ));
        } else {
            return Err(syntax());
        }
    }
    data(Restore {
        key: args[0].clone(),
        ttl: integer(&args[1])?,
        payload: args[2].clone(),
        replace,
        absolute,
    })
}

fn namespace(args: &[Bytes]) -> Result<Command, Reply> {
    let request = match args {
        [op] if op.eq_ignore_ascii_case(b"CURRENT") => NamespaceCommand::Current,
        [op, name] if op.eq_ignore_ascii_case(b"GET") => NamespaceCommand::Get(name.clone()),
        [op, name] if op.eq_ignore_ascii_case(b"DEL") => NamespaceCommand::Delete(name.clone()),
        [op, name, token] if op.eq_ignore_ascii_case(b"ADD") || op.eq_ignore_ascii_case(b"SET") => {
            NamespaceCommand::Write {
                name: name.clone(),
                token: token.clone(),
                add: op.eq_ignore_ascii_case(b"ADD"),
            }
        }
        _ => {
            return Err(Reply::error(
                "ERR NAMESPACE subcommand must be one of GET, SET, DEL, ADD and CURRENT",
            ));
        }
    };
    data(Namespace {
        request,
        reserved: [None, None],
    })
}
