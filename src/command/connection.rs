use super::{Command, DataCommand, MANY, Spec, arity, integer, lookup, specs, syntax};
use crate::resp::Reply;
use bytes::Bytes;

pub(crate) enum ConnectionCommand {
    Ping(Option<Bytes>),
    Echo(Bytes),
    Quit,
    Time,
    Admin(crate::admin::Command),
    Compatibility(Reply),
    DisabledPsync,
    Reset,
    Info(Vec<Bytes>),
    Diagnostic(DiagnosticCommand),
    Config(ConfigCommand),
    Monitor,
    Select(Bytes),
    Auth(Vec<Bytes>),
    Hello(Vec<Bytes>),
    Client(ClientCommand),
    Registry(CommandQuery),
    Multi,
    Exec,
    Discard,
    Watch(Vec<Bytes>),
    Unwatch,
}

use ConnectionCommand::*;

fn connection(command: ConnectionCommand) -> Result<Command, Reply> {
    Ok(Command::Connection(command))
}

pub(super) static SPECS: &[Spec] = &[
    spec!("ping", -1, 1, 0, 0, false, |a| connection(Ping(
        a.into_iter().next()
    ))),
    spec!("echo", 2, 1, 0, 0, false, |a| connection(Echo(
        a[0].clone()
    ))),
    spec!("quit", 1, 0, 0, 0, false, |_a| connection(Quit)),
    spec!("shutdown", -1, MANY, 0, 0, false, |a| connection(Admin(
        crate::admin::Command::shutdown(&a)?
    ))),
    spec!("bgsave", -1, MANY, 0, 0, false, |a| connection(Admin(
        crate::admin::Command::bgsave(&a)?
    ))),
    spec!("lastsave", 1, 0, 0, 0, false, |_| connection(Admin(
        crate::admin::Command::LastSave
    ))),
    spec!("time", 1, 0, 0, 0, false, |_| connection(Time)),
    spec!("reset", 1, 0, 0, 0, false, |_| connection(Reset)),
    spec!("info", -1, MANY, 0, 0, false, |a| connection(Info(a))),
    Spec {
        first_key: 2,
        ..spec!("memory", -3, 4, 2, 1, false, parse_memory)
    },
    Spec {
        first_key: 2,
        ..spec!("object", 3, 2, 2, 1, false, parse_object)
    },
    spec!("stats", 1, 0, 0, 0, false, |_| connection(Diagnostic(
        DiagnosticCommand::Stats
    ))),
    spec!("slowlog", -2, 2, 0, 0, false, parse_slowlog),
    spec!("latency", -2, MANY, 0, 0, false, parse_latency),
    spec!("monitor", 1, 0, 0, 0, false, |_| connection(Monitor)),
    spec!("config", -2, MANY, 0, 0, false, parse_config),
    spec!("select", 2, 1, 0, 0, false, |a| connection(Select(
        a[0].clone()
    ))),
    spec!("auth", -2, 2, 0, 0, false, |a| connection(Auth(a))),
    spec!("hello", -1, MANY, 0, 0, false, |a| connection(Hello(a))),
    spec!("client", -2, MANY, 0, 0, false, parse_client),
    spec!("command", -1, MANY, 0, 0, false, |a| parse_command(
        a, false
    )),
    spec!("multi", 1, 0, 0, 0, false, |_| connection(Multi)),
    spec!("exec", 1, 0, 0, 0, false, |_| connection(Exec)),
    spec!("discard", 1, 0, 0, 0, false, |_| connection(Discard)),
    spec!("watch", -2, MANY, -1, 1, false, |a| connection(Watch(a))),
    spec!("unwatch", 1, 0, 0, 0, false, |_| connection(Unwatch)),
];

#[derive(Clone, Copy)]
pub(crate) enum ReplyMode {
    On,
    Off,
    Skip,
}

pub(crate) enum ClientCommand {
    GetName,
    SetName(Bytes),
    SetInfo {
        library_name: bool,
        value: Bytes,
    },
    List {
        normal: bool,
        ids: Vec<i64>,
    },
    Info,
    Kill(KillFilter),
    Reply(ReplyMode),
    Pause {
        milliseconds: u64,
        writes_only: bool,
    },
    Unpause,
    Unblock {
        client: i64,
        as_error: bool,
    },
}

#[derive(Default)]
pub(crate) struct KillFilter {
    pub(crate) id: Option<i64>,
    pub(crate) address: Option<Bytes>,
    pub(crate) local_address: Option<Bytes>,
    pub(crate) user: Option<Bytes>,
    pub(crate) skip_self: bool,
    pub(crate) other_type: bool,
    pub(crate) legacy: bool,
}

fn eq(value: &[u8], name: &[u8]) -> bool {
    value.eq_ignore_ascii_case(name)
}

fn client_type(value: &[u8]) -> Result<bool, Reply> {
    if eq(value, b"normal") {
        Ok(true)
    } else if [b"master".as_slice(), b"replica", b"slave", b"pubsub"]
        .iter()
        .any(|kind| eq(value, kind))
    {
        Ok(false)
    } else {
        Err(syntax())
    }
}

fn parse_client(args: Vec<Bytes>) -> Result<Command, Reply> {
    use ClientCommand::*;
    let sub = &args[0];
    let command = match &args[1..] {
        [] if eq(sub, b"GETNAME") => GetName,
        [value] if eq(sub, b"SETNAME") => SetName(value.clone()),
        [attr, value] if eq(sub, b"SETINFO") => {
            if !eq(attr, b"LIB-NAME") && !eq(attr, b"LIB-VER") {
                return Err(syntax());
            }
            SetInfo {
                library_name: eq(attr, b"LIB-NAME"),
                value: value.clone(),
            }
        }
        [] if eq(sub, b"INFO") => Info,
        [] if eq(sub, b"LIST") => List {
            normal: true,
            ids: Vec::new(),
        },
        [kind, name] if eq(sub, b"LIST") && eq(kind, b"TYPE") => List {
            normal: client_type(name)?,
            ids: Vec::new(),
        },
        [kind, ids @ ..] if eq(sub, b"LIST") && eq(kind, b"ID") && !ids.is_empty() => {
            let ids = ids.iter().map(|id| integer(id)).collect::<Result<_, _>>()?;
            List { normal: true, ids }
        }
        filters if eq(sub, b"KILL") && !filters.is_empty() => Kill(parse_kill(filters)?),
        [mode] if eq(sub, b"REPLY") => Reply(if eq(mode, b"ON") {
            ReplyMode::On
        } else if eq(mode, b"OFF") {
            ReplyMode::Off
        } else if eq(mode, b"SKIP") {
            ReplyMode::Skip
        } else {
            return Err(syntax());
        }),
        [duration, mode @ ..] if eq(sub, b"PAUSE") && mode.len() <= 1 => {
            let milliseconds = u64::try_from(integer(duration)?)
                .map_err(|_| crate::resp::Reply::error("ERR timeout is negative"))?;
            let writes_only = match mode {
                [] => false,
                [value] if eq(value, b"ALL") => false,
                [value] if eq(value, b"WRITE") => true,
                _ => return Err(syntax()),
            };
            Pause {
                milliseconds,
                writes_only,
            }
        }
        [] if eq(sub, b"UNPAUSE") => Unpause,
        [id, mode @ ..] if eq(sub, b"UNBLOCK") && mode.len() <= 1 => Unblock {
            client: integer(id)?,
            as_error: match mode {
                [] => false,
                [value] if eq(value, b"TIMEOUT") => false,
                [value] if eq(value, b"ERROR") => true,
                _ => return Err(syntax()),
            },
        },
        _ => {
            return Err(crate::resp::Reply::error(
                "ERR unknown subcommand or wrong number of arguments for CLIENT",
            ));
        }
    };
    connection(Client(command))
}

fn parse_kill(args: &[Bytes]) -> Result<KillFilter, Reply> {
    if let [address] = args {
        return Ok(KillFilter {
            address: Some(address.clone()),
            legacy: true,
            ..KillFilter::default()
        });
    }
    let pairs = args.chunks_exact(2);
    if !pairs.remainder().is_empty() {
        return Err(syntax());
    }
    let mut filter = KillFilter {
        skip_self: true,
        ..KillFilter::default()
    };
    for pair in pairs {
        let [key, value] = pair else { unreachable!() };
        if eq(key, b"ID") {
            let id = integer(value)?;
            if id <= 0 {
                return Err(Reply::error("ERR client-id should be greater than 0"));
            }
            filter.id = Some(id);
        } else if eq(key, b"ADDR") {
            filter.address = Some(value.clone());
        } else if eq(key, b"LADDR") {
            filter.local_address = Some(value.clone());
        } else if eq(key, b"TYPE") {
            filter.other_type = !client_type(value)?;
        } else if eq(key, b"USER") {
            filter.user = Some(value.clone());
        } else if eq(key, b"SKIPME") && (eq(value, b"YES") || eq(value, b"NO")) {
            filter.skip_self = eq(value, b"YES");
        } else {
            return Err(syntax());
        }
    }
    Ok(filter)
}

pub(crate) fn metadata(name: &[u8]) -> (&'static str, bool) {
    lookup(name).map_or(("unknown", false), |spec| (spec.name, spec.writes))
}

pub(crate) enum ConfigCommand {
    Get(Vec<Bytes>),
    Set(Vec<(Bytes, Bytes)>),
    Rewrite,
}

fn parse_config(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let method = args.remove(0);
    let command = if eq(&method, b"GET") {
        if args.is_empty() {
            return Err(arity("config|get"));
        }
        ConfigCommand::Get(args)
    } else if eq(&method, b"SET") {
        if args.is_empty() {
            return Err(arity("config|set"));
        }
        ConfigCommand::Set(super::pairs(args, "config|set")?)
    } else if eq(&method, b"REWRITE") && args.is_empty() {
        ConfigCommand::Rewrite
    } else {
        return Err(Reply::error(
            "ERR unsupported CONFIG subcommand or wrong number of arguments",
        ));
    };
    connection(Config(command))
}

pub(crate) enum DiagnosticCommand {
    Stats,
    SlowlogGet(usize),
    SlowlogLen,
    SlowlogReset,
    LatencyHistogram(Vec<Bytes>),
    LatencyHistory(Bytes),
    LatencyLatest,
    LatencyReset(Vec<Bytes>),
}

fn parse_slowlog(args: Vec<Bytes>) -> Result<Command, Reply> {
    use DiagnosticCommand::*;
    let method = &args[0];
    let diagnostic = match &args[1..] {
        [] if eq(method, b"LEN") => SlowlogLen,
        [] if eq(method, b"RESET") => SlowlogReset,
        count if eq(method, b"GET") => {
            let count = count.first().map_or(Ok(10), |value| integer(value))?;
            if count < -1 {
                return Err(Reply::error(
                    "ERR count should be greater than or equal to -1",
                ));
            }
            SlowlogGet(usize::try_from(count).unwrap_or(usize::MAX))
        }
        _ => {
            return Err(Reply::error(
                "ERR unknown SLOWLOG subcommand or wrong number of arguments",
            ));
        }
    };
    connection(Diagnostic(diagnostic))
}

fn parse_latency(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    use DiagnosticCommand::*;
    let method = args.remove(0);
    let diagnostic = if eq(&method, b"HISTOGRAM") {
        LatencyHistogram(args)
    } else if eq(&method, b"RESET") {
        LatencyReset(args)
    } else if eq(&method, b"HISTORY") && args.len() == 1 {
        LatencyHistory(args.remove(0))
    } else if eq(&method, b"LATEST") && args.is_empty() {
        LatencyLatest
    } else {
        return Err(Reply::error(
            "ERR unknown LATENCY subcommand or wrong number of arguments",
        ));
    };
    connection(Diagnostic(diagnostic))
}

#[derive(Debug)]
pub(crate) enum Inspection {
    Memory,
    Encoding,
    Dump,
}

fn parse_memory(args: Vec<Bytes>) -> Result<Command, Reply> {
    if !eq(&args[0], b"USAGE") {
        return Err(Reply::error("ERR Kvslate supports MEMORY USAGE"));
    }
    match &args[2..] {
        [] => {}
        [name, count] if eq(name, b"SAMPLES") => {
            if integer(count)? != 0 {
                return Err(Reply::error(
                    "ERR Kvslate MEMORY USAGE supports exact measurement with SAMPLES 0",
                ));
            }
        }
        _ => return Err(syntax()),
    }
    Ok(Command::Data(DataCommand::Inspect(
        args[1].clone(),
        Inspection::Memory,
    )))
}

fn parse_object(args: Vec<Bytes>) -> Result<Command, Reply> {
    let inspection = if eq(&args[0], b"DUMP") {
        Inspection::Dump
    } else if eq(&args[0], b"ENCODING") {
        Inspection::Encoding
    } else {
        return Err(Reply::error(
            "ERR Kvslate OBJECT supports DUMP and ENCODING; Redis eviction and allocator metadata are unavailable",
        ));
    };
    Ok(Command::Data(DataCommand::Inspect(
        args[1].clone(),
        inspection,
    )))
}

pub(crate) enum CommandQuery {
    Describe(Vec<Bytes>),
    Docs(Vec<Bytes>),
    Count,
    GetKeys(Vec<Bytes>),
}

#[derive(Clone, Copy)]
pub(crate) enum RegistryMode {
    Standalone,
    Replication,
    Cluster { replication: bool },
}

impl RegistryMode {
    fn extra(self) -> impl Iterator<Item = &'static Spec> {
        let cluster = match self {
            Self::Standalone | Self::Cluster { .. } => super::cluster::SPECS,
            Self::Replication => &[],
        };
        let replication = match self {
            Self::Standalone => super::replication::STANDALONE_SPECS,
            Self::Replication | Self::Cluster { replication: true } => super::replication::SPECS,
            Self::Cluster { replication: false } => &[],
        };
        cluster
            .iter()
            .filter(move |spec| !matches!(self, Self::Standalone) || spec.name != "clusterx")
            .chain(replication)
    }

    fn contains(self, spec: &Spec) -> bool {
        !matches!(self, Self::Cluster { .. }) || !spec.name.starts_with("ft.")
    }

    pub(super) fn lookup(self, name: &[u8]) -> Option<&'static Spec> {
        lookup(name).filter(|spec| self.contains(spec)).or_else(|| {
            self.extra()
                .find(|spec| name.eq_ignore_ascii_case(spec.name.as_bytes()))
        })
    }

    pub(crate) fn metadata(self, name: &[u8]) -> (&'static str, bool) {
        self.lookup(name)
            .map_or(("unknown", false), |spec| (spec.name, spec.writes))
    }

    pub(super) fn disabled_extension(self, name: &[u8]) -> Option<Reply> {
        if !matches!(self, Self::Standalone) {
            return None;
        }
        if eq(name, b"clusterx") {
            Some(Reply::error("ERR CLUSTERX requires KVSLATE_CLUSTER=1"))
        } else if eq(name, b"kvslate.changes") {
            Some(Reply::error(
                "ERR KVSLATE.CHANGES requires KVSLATE_CHANGE_CAPTURE=1",
            ))
        } else {
            None
        }
    }

    fn specs(self) -> impl Iterator<Item = &'static Spec> {
        specs()
            .filter(move |spec| self.contains(spec))
            .chain(self.extra())
    }
}

impl CommandQuery {
    pub(crate) fn reply(self, mode: RegistryMode) -> Reply {
        match self {
            Self::Describe(names) => describe(&names, mode),
            Self::Docs(names) => docs(&names, mode),
            Self::Count => Reply::Integer(mode.specs().count() as i64),
            Self::GetKeys(args)
                if matches!(mode, RegistryMode::Cluster { .. }) && eq(&args[0], b"ssubscribe") =>
            {
                Reply::Array(args[1..].iter().cloned().map(Reply::bulk).collect())
            }
            Self::GetKeys(args)
                if matches!(mode, RegistryMode::Standalone) && eq(&args[0], b"spublish") =>
            {
                Reply::error("ERR The command has no key arguments")
            }
            Self::GetKeys(args) => mode.lookup(&args[0]).map_or_else(
                || Reply::error("ERR Invalid command specified"),
                |spec| get_keys_for(spec, &args),
            ),
        }
    }
}

pub(super) fn parse_command(mut args: Vec<Bytes>, standalone: bool) -> Result<Command, Reply> {
    if args.is_empty() {
        return connection(Registry(CommandQuery::Describe(args)));
    }
    let subcommand = args.remove(0);
    let query = if subcommand.eq_ignore_ascii_case(b"INFO") {
        CommandQuery::Describe(args)
    } else if standalone && subcommand.eq_ignore_ascii_case(b"DOCS") {
        CommandQuery::Docs(args)
    } else if subcommand.eq_ignore_ascii_case(b"COUNT") {
        if !args.is_empty() {
            return Err(arity("command|count"));
        }
        CommandQuery::Count
    } else if subcommand.eq_ignore_ascii_case(b"GETKEYS") {
        if args.is_empty() {
            return Err(arity("command|getkeys"));
        }
        CommandQuery::GetKeys(args)
    } else {
        return Err(Reply::error("ERR unsupported COMMAND subcommand"));
    };
    connection(Registry(query))
}

fn docs(names: &[Bytes], mode: RegistryMode) -> Reply {
    // Report the available names. The command registry has no inline documentation.
    let entry = |spec: &Spec| (Reply::bulk(spec.name), Reply::Map(vec![]));
    Reply::Map(if names.is_empty() {
        mode.specs().map(entry).collect()
    } else {
        names
            .iter()
            .filter_map(|name| mode.lookup(name))
            .map(entry)
            .collect()
    })
}

pub(super) fn get_keys(args: &[Bytes]) -> Reply {
    let Some(spec) = lookup(&args[0]) else {
        return Reply::error("ERR Invalid command specified");
    };
    get_keys_for(spec, args)
}

pub(super) fn get_keys_for(spec: &Spec, args: &[Bytes]) -> Reply {
    if spec.step == 0 && spec.key_query.is_none() {
        return Reply::error("ERR The command has no key arguments");
    }
    if !(spec.arity.unsigned_abs() as usize - 1..=spec.max).contains(&(args.len() - 1)) {
        return Reply::error("ERR Invalid number of arguments specified for command");
    }
    if let Some(query) = spec.key_query {
        return query(spec, &args[1..]);
    }
    get_keys_with_step(spec, args, spec.step as usize)
}

pub(super) fn get_keys_with_step(spec: &Spec, args: &[Bytes], step: usize) -> Reply {
    let last = if spec.last_key < 0 {
        args.len()
            .saturating_sub(spec.last_key.unsigned_abs() as usize)
    } else {
        spec.last_key as usize
    };
    Reply::Array(
        (spec.first_key as usize..=last)
            .step_by(step)
            .map(|position| Reply::bulk(args[position].clone()))
            .collect(),
    )
}

fn describe(names: &[Bytes], mode: RegistryMode) -> Reply {
    fn info(spec: &Spec) -> Reply {
        let mut flags = Vec::new();
        let search = spec.name.starts_with("ft.");
        if search || spec.last_key != 0 || spec.key_query.is_some() {
            flags.push(Reply::Simple(if spec.writes {
                "write"
            } else {
                "readonly"
            }));
        }
        if search {
            if spec.writes {
                flags.extend([
                    Reply::Simple("exclusive"),
                    Reply::Simple("no-multi"),
                    Reply::Simple("no-script"),
                ]);
            }
            if matches!(spec.name, "ft.create" | "ft.tagvals") {
                flags.push(Reply::Simple("slow"));
            }
        }
        if spec.blocking {
            flags.push(Reply::Simple("blocking"));
            if spec.last_key == 0 && spec.name != "wait" {
                flags.push(Reply::Simple("movablekeys"));
            }
        }
        Reply::Array(vec![
            Reply::bulk(spec.name),
            Reply::Integer(spec.arity),
            Reply::Array(flags),
            Reply::Integer(spec.first_key),
            Reply::Integer(spec.last_key),
            Reply::Integer(spec.step),
            Reply::Array(vec![]),
            Reply::Array(vec![]),
            Reply::Array(vec![]),
            Reply::Array(vec![]),
        ])
    }
    Reply::Array(if names.is_empty() {
        let mut entries: Vec<_> = mode.specs().collect();
        entries.sort_by_key(|spec| {
            LEGACY_ORDER
                .iter()
                .position(|name| *name == spec.name)
                .unwrap_or(usize::MAX)
        });
        entries.into_iter().map(info).collect()
    } else {
        names
            .iter()
            .map(|name| mode.lookup(name).map_or(Reply::Bulk(None), info))
            .collect()
    })
}

// Preserve the order already returned by COMMAND. New entries follow in family order.
const LEGACY_ORDER: &[&str] = &[
    "ping",
    "echo",
    "quit",
    "select",
    "auth",
    "hello",
    "client",
    "command",
    "get",
    "set",
    "del",
    "exists",
    "type",
    "mget",
    "mset",
    "incr",
    "incrby",
    "decr",
    "decrby",
    "ttl",
    "pttl",
    "pexpiretime",
    "expire",
    "pexpire",
    "expireat",
    "pexpireat",
    "persist",
    "hget",
    "hset",
    "hdel",
    "hlen",
    "hexists",
    "hmget",
    "hgetall",
    "scan",
    "keys",
    "hscan",
    "multi",
    "exec",
    "discard",
    "watch",
    "unwatch",
    "sadd",
    "srem",
    "sismember",
    "scard",
    "smembers",
    "lpush",
    "rpush",
    "lpop",
    "rpop",
    "llen",
    "lrange",
    "ltrim",
    "lrem",
    "zadd",
    "zrem",
    "zscore",
    "zcard",
    "zrange",
];

pub(crate) fn time() -> Reply {
    let now = std::time::UNIX_EPOCH.elapsed().unwrap_or_default();
    Reply::Array(vec![
        Reply::bulk(now.as_secs().to_string()),
        Reply::bulk(now.subsec_micros().to_string()),
    ])
}

pub(super) fn review_error(name: &[u8]) -> Option<Reply> {
    const DECISIONS: &[(&[u8], &str)] = &[
        (
            b"APPLYBATCH",
            "APPLYBATCH is unsupported because SlateDB cannot apply RocksDB write batches",
        ),
        (
            b"COMPACT",
            "COMPACT is unsupported because SlateDB manages compaction in the background",
        ),
        (
            b"DEBUG",
            "DEBUG is unsupported because Kvslate exposes no wire fault injection or RocksDB internals",
        ),
        (
            b"DIGEST",
            "DIGEST is unsupported because Kvslate has no per-key digest codec",
        ),
        (
            b"DISK",
            "DISK is unsupported because physical object bytes cannot be attributed to one key",
        ),
        (
            b"FLUSHBACKUP",
            "FLUSHBACKUP is unsupported because Kvslate has no wire checkpoint deletion",
        ),
        (
            b"FLUSHBLOCKCACHE",
            "FLUSHBLOCKCACHE is unsupported because Kvslate does not expose a live cache purge",
        ),
        (
            b"FLUSHMEMTABLE",
            "FLUSHMEMTABLE is unsupported because Kvslate does not expose a wire flush control",
        ),
        (
            b"KMETADATA",
            "KMETADATA is unsupported for SlateDB metadata. Use OBJECT DUMP for live key details",
        ),
        (
            b"KPROFILE",
            "KPROFILE is unsupported for RocksDB profiling. Use LATENCY and SLOWLOG for command timing",
        ),
        (
            b"PERFLOG",
            "PERFLOG is unsupported for RocksDB events. Use LATENCY, SLOWLOG and STATS",
        ),
        (
            b"POLLUPDATES",
            "POLLUPDATES is unsupported because Kvslate exposes no compatible update stream",
        ),
        (
            b"RDB",
            "RDB is unsupported because Kvslate checkpoints are SlateDB data",
        ),
        (
            b"SST",
            "SST is unsupported because Kvslate has no RocksDB SST ingestion",
        ),
        (
            b"_DB_NAME",
            "_DB_NAME is unsupported because Kvslate publishes no internal RocksDB database name",
        ),
        (
            b"_FETCH_FILE",
            "_FETCH_FILE is unsupported because Kvslate exposes no replication file service",
        ),
        (
            b"_FETCH_META",
            "_FETCH_META is unsupported because Kvslate exposes no replication metadata service",
        ),
    ];
    DECISIONS.iter().find_map(|(candidate, reason)| {
        name.eq_ignore_ascii_case(candidate)
            .then(|| Reply::error(format!("ERR {reason}")))
    })
}
