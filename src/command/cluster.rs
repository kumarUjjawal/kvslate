use bytes::Bytes;

use super::{Command, DataCommand, MANY, Spec, arity, connection, integer};
use crate::cluster;
use crate::resp::Reply;

pub(super) static SPECS: &[Spec] = &[
    spec!("cluster", -2, MANY, 0, 0, false, control_disabled),
    spec!("clusterx", -2, MANY, 0, 0, false, control_in_session),
    spec!("asking", 1, 0, 0, 0, false, control_disabled),
    spec!("readonly", 1, 0, 0, 0, false, control_disabled),
    spec!("readwrite", 1, 0, 0, 0, false, control_disabled),
    spec!("spublish", 3, 2, 1, 1, false, publish),
];

fn control_in_session(_: Vec<Bytes>) -> Result<Command, Reply> {
    unreachable!("cluster control is parsed by the session")
}

fn control_disabled(_: Vec<Bytes>) -> Result<Command, Reply> {
    Ok(Command::Connection(
        connection::ConnectionCommand::Compatibility(Reply::error(
            "ERR This instance has cluster support disabled",
        )),
    ))
}

// Redis checks subcommand names and arity before it checks cluster mode.
pub(super) fn validate_disabled_subcommand(args: &[Bytes]) -> Result<(), Reply> {
    const FORMS: &[(&str, i32)] = &[
        ("addslots", -3),
        ("addslotsrange", -4),
        ("bumpepoch", 2),
        ("count-failure-reports", 3),
        ("countkeysinslot", 3),
        ("delslots", -3),
        ("delslotsrange", -4),
        ("failover", -2),
        ("flushslots", 2),
        ("forget", 3),
        ("getkeysinslot", 4),
        ("help", 2),
        ("info", 2),
        ("keyslot", 3),
        ("links", 2),
        ("meet", -4),
        ("myid", 2),
        ("myshardid", 2),
        ("nodes", 2),
        ("replicas", 3),
        ("replicate", 3),
        ("reset", -2),
        ("saveconfig", 2),
        ("set-config-epoch", 3),
        ("setslot", -4),
        ("shards", 2),
        ("slaves", 3),
        ("slots", 2),
    ];
    let Some(&(name, count)) = FORMS
        .iter()
        .find(|(name, _)| args[0].eq_ignore_ascii_case(name.as_bytes()))
    else {
        let name =
            String::from_utf8_lossy(&args[0][..args[0].len().min(128)]).replace(['\r', '\n'], " ");
        return Err(Reply::error(format!(
            "ERR unknown subcommand '{name}'. Try CLUSTER HELP."
        )));
    };
    let total = args.len() + 1;
    let min = count.unsigned_abs() as usize;
    if total < min || count > 0 && total != min {
        return Err(arity(&format!("cluster|{name}")));
    }
    Ok(())
}

pub(super) fn lookup(name: &[u8]) -> Option<&'static Spec> {
    SPECS
        .iter()
        .find(|spec| name.eq_ignore_ascii_case(spec.name.as_bytes()))
}

pub(crate) fn metadata(name: &[u8]) -> Option<&'static str> {
    lookup(name).map(|spec| spec.name)
}

pub(crate) enum Request {
    Transfer(cluster::transfer::Request),
    Live(cluster::live::Request),
    Version,
    MyId,
    SetNodeId(String),
    SetNodes {
        description: Bytes,
        version: i64,
    },
    SetSlot {
        first: u16,
        last: u16,
        id: Bytes,
        version: i64,
    },
    Slots,
    Shards,
    Nodes,
    Info,
    KeySlot(Bytes),
    SlotKeys {
        slot: u16,
        count: Option<usize>,
    },
}

pub(crate) enum CommandMode {
    Inspect(Request),
    Manage(Request),
    Connection(Option<bool>),
    Import {
        slot: u16,
        source: String,
        mode: cluster::transfer::ImportMode,
    },
    Release {
        slot: u16,
        id: String,
    },
    FetchChunk(cluster::transfer::Fetch),
    LiveRead(cluster::live::Read),
    LiveImport {
        slot: u16,
        source: String,
        mode: cluster::transfer::ImportMode,
    },
}

pub(crate) fn parse(args: &[Bytes]) -> Option<Result<CommandMode, Reply>> {
    let name = &args[0];
    let args = &args[1..];
    if name.eq_ignore_ascii_case(b"cluster") {
        Some(cluster_request(args).map(CommandMode::Inspect))
    } else if name.eq_ignore_ascii_case(b"clusterx") {
        Some(operator_request(args))
    } else if [b"asking".as_slice(), b"readonly", b"readwrite"]
        .iter()
        .any(|known| name.eq_ignore_ascii_case(known))
    {
        Some(if args.is_empty() {
            Ok(CommandMode::Connection(
                if name.eq_ignore_ascii_case(b"asking") {
                    None
                } else {
                    Some(name.eq_ignore_ascii_case(b"readonly"))
                },
            ))
        } else {
            Err(Reply::error(
                "ERR wrong number of arguments for cluster connection command",
            ))
        })
    } else {
        None
    }
}

fn cluster_request(args: &[Bytes]) -> Result<Request, Reply> {
    let sub = args.first().ok_or_else(|| super::arity("cluster"))?;
    let is = |name: &[u8]| sub.eq_ignore_ascii_case(name);
    Ok(match &args[1..] {
        [] if is(b"slots") => Request::Slots,
        [] if is(b"shards") => Request::Shards,
        [] if is(b"nodes") => Request::Nodes,
        [] if is(b"info") => Request::Info,
        [] if is(b"myid") => Request::MyId,
        [key] if is(b"keyslot") => Request::KeySlot(key.clone()),
        [slot] if is(b"countkeysinslot") => Request::SlotKeys {
            slot: parse_slot(slot, "ERR Invalid slot")?,
            count: None,
        },
        [slot, count] if is(b"getkeysinslot") => Request::SlotKeys {
            slot: parse_slot(slot, "ERR Invalid slot or number of keys")?,
            count: Some(usize::try_from(integer(count)?).map_err(|_| invalid_slot())?),
        },
        _ => {
            return Err(Reply::error(
                "ERR unsupported CLUSTER subcommand or wrong number of arguments",
            ));
        }
    })
}

fn parse_slot(slot: &[u8], error: &'static str) -> Result<u16, Reply> {
    match integer(slot)? {
        slot @ 0..=16383 => Ok(slot as u16),
        _ => Err(Reply::error(error)),
    }
}

fn invalid_slot() -> Reply {
    Reply::error("ERR Invalid slot or number of keys")
}

fn operator_request(args: &[Bytes]) -> Result<CommandMode, Reply> {
    let help = || {
        Reply::error(
            "ERR CLUSTERX command, CLUSTERX VERSION|MYID|SETNODEID|SETNODES|SETSLOT|MIGRATE|FLUSHSLOTS",
        )
    };
    let sub = args.first().ok_or_else(help)?;
    let is = |name: &[u8]| sub.eq_ignore_ascii_case(name);
    use cluster::live::{Read, Request as Live};
    use cluster::transfer::{ImportMode, Request as Transfer};
    let id = |raw: &Bytes| {
        std::str::from_utf8(raw)
            .ok()
            .filter(|id| cluster::valid_id(id))
            .map(str::to_owned)
            .ok_or_else(help)
    };
    let token = |raw: &Bytes| {
        uuid::Uuid::try_parse_ascii(raw)
            .map(|value| value.to_string())
            .map_err(|_| help())
    };
    let slot = |raw: &Bytes| parse_slot(raw, "ERR Invalid slot");
    Ok(match &args[1..] {
        [number, target, mode] if is(b"migrate") && mode.eq_ignore_ascii_case(b"live") => {
            CommandMode::Manage(Request::Live(Live::Begin {
                slot: slot(number)?,
                target: id(target)?,
            }))
        }
        [number, source, live, rest @ ..]
            if is(b"import") && live.eq_ignore_ascii_case(b"live") =>
        {
            let mode = match rest {
                [] => ImportMode::Copy,
                [flag] if flag.eq_ignore_ascii_case(b"prepare") => ImportMode::Prepare,
                [flag] if flag.eq_ignore_ascii_case(b"abort") => ImportMode::Abort,
                [flag] if flag.eq_ignore_ascii_case(b"step") => ImportMode::Step,
                _ => return Err(help()),
            };
            CommandMode::LiveImport {
                slot: slot(number)?,
                source: id(source)?,
                mode,
            }
        }
        [number, proof] if is(b"abort") => CommandMode::Manage(Request::Live(Live::Abort {
            slot: slot(number)?,
            token: token(proof)?,
        })),
        [number, target] if is(b"slotlivecopy") => CommandMode::LiveRead(Read::Copy {
            slot: slot(number)?,
            target: id(target)?,
        }),
        [number, proof, next] if is(b"slotlivecatch") || is(b"slotlivefence") => {
            let slot = slot(number)?;
            let token = token(proof)?;
            let next = std::str::from_utf8(next)
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .filter(|next| *next > 0)
                .ok_or_else(help)?;
            if is(b"slotlivecatch") {
                CommandMode::LiveRead(Read::Catch {
                    slot,
                    token,
                    next,
                    skip: 0,
                })
            } else {
                CommandMode::Manage(Request::Live(Live::Fence { slot, token, next }))
            }
        }
        [number, proof, next, skip] if is(b"slotlivecatch") => {
            let next = std::str::from_utf8(next)
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|value| *value > 0)
                .ok_or_else(help)?;
            let skip = std::str::from_utf8(skip)
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .ok_or_else(help)?;
            CommandMode::LiveRead(Read::Catch {
                slot: slot(number)?,
                token: token(proof)?,
                next,
                skip,
            })
        }
        [number, target] if is(b"migrate") => {
            CommandMode::Manage(Request::Transfer(Transfer::Seal {
                slot: slot(number)?,
                target: id(target)?,
            }))
        }
        [number, source, rest @ ..] if is(b"import") => {
            let mode = match rest {
                [] => ImportMode::Copy,
                [flag] if flag.eq_ignore_ascii_case(b"prepare") => ImportMode::Prepare,
                [flag] if flag.eq_ignore_ascii_case(b"abort") => ImportMode::Abort,
                [flag] if flag.eq_ignore_ascii_case(b"step") => ImportMode::Step,
                _ => return Err(help()),
            };
            CommandMode::Import {
                slot: slot(number)?,
                source: id(source)?,
                mode,
            }
        }
        [number, target] if is(b"slotfetch") => {
            CommandMode::Manage(Request::Transfer(Transfer::Fetch {
                slot: slot(number)?,
                target: id(target)?,
            }))
        }
        [number, target, cursor] if is(b"slotfetch2") => {
            CommandMode::FetchChunk(cluster::transfer::Fetch {
                slot: slot(number)?,
                target: id(target)?,
                number: std::str::from_utf8(cursor)
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .ok_or_else(help)?,
            })
        }
        [number, proof] if is(b"slotready") || is(b"slotready2") => {
            CommandMode::Manage(Request::Transfer(Transfer::Ready {
                chunked: is(b"slotready2"),
                slot: slot(number)?,
                id: token(proof)?,
            }))
        }
        [number, proof] if is(b"slotrelease") => CommandMode::Release {
            slot: slot(number)?,
            id: token(proof)?,
        },
        [number, rest @ ..] if is(b"migration") => {
            let progress = match rest {
                [] => false,
                [flag] if flag.eq_ignore_ascii_case(b"progress") => true,
                _ => return Err(help()),
            };
            CommandMode::Manage(Request::Transfer(Transfer::Status {
                slot: slot(number)?,
                progress,
            }))
        }
        [] if is(b"version") => CommandMode::Inspect(Request::Version),
        [] if is(b"myid") => CommandMode::Inspect(Request::MyId),
        [id] if is(b"setnodeid") => {
            let id = std::str::from_utf8(id)
                .ok()
                .filter(|value| cluster::valid_id(value))
                .ok_or_else(help)?;
            CommandMode::Manage(Request::SetNodeId(id.to_owned()))
        }
        [description, version] if is(b"setnodes") => {
            let version = integer(version)
                .ok()
                .filter(|version| *version >= 0)
                .ok_or_else(|| Reply::error("ERR Invalid cluster version"))?;
            CommandMode::Manage(Request::SetNodes {
                description: description.clone(),
                version,
            })
        }
        [span, node, id, version] if is(b"setslot") && node.eq_ignore_ascii_case(b"node") => {
            let sep = span.iter().position(|byte| *byte == b'-');
            let (first, last) = sep.map_or((span.as_ref(), span.as_ref()), |at| {
                (&span[..at], &span[at + 1..])
            });
            let first = parse_slot(first, "ERR Invalid slot")?;
            let last = parse_slot(last, "ERR Invalid slot")?;
            if first > last {
                return Err(Reply::error("ERR Invalid slot"));
            }
            let version =
                integer(version).map_err(|_| Reply::error("ERR Invalid cluster version"))?;
            CommandMode::Manage(Request::SetSlot {
                first,
                last,
                id: id.clone(),
                version,
            })
        }
        _ if is(b"migrate") || is(b"flushslots") || is(b"setnodes") => {
            return Err(Reply::error(
                "ERR cluster slot migration and forced topology changes are unsupported",
            ));
        }
        _ => return Err(help()),
    })
}

pub(crate) fn slot_for(command: &Command, args: &[Bytes]) -> Result<Option<u16>, Reply> {
    use super::keys::{KeyCommand, Relocation};
    use super::lists::{List, SortPattern};
    use super::pubsub::{Action, Kind};
    use crate::collections::Collection;

    let mut route = None;
    match command {
        Command::Data(DataCommand::Key(
            KeyCommand::Namespace { .. }
            | KeyCommand::Move(..)
            | KeyCommand::MoveX { .. }
            | KeyCommand::Flush { .. }
            | KeyCommand::Relocate {
                mode:
                    Relocation::Copy {
                        database: Some(1..),
                        ..
                    },
                ..
            },
        )) => return Err(cluster::unsupported()),
        Command::Data(DataCommand::Collection(_, Collection::List(List::Sort(options))))
            if options
                .by
                .iter()
                .chain(&options.get)
                .any(|pattern| matches!(pattern, SortPattern::Lookup { .. })) =>
        {
            return Err(Reply::error(
                "ERR SORT BY and GET key lookups are unsupported in Kvslate cluster mode",
            ));
        }
        Command::Subscription(subscription) if subscription.kind == Kind::Shard => {
            if subscription.add {
                for name in &subscription.names {
                    add_key(&mut route, name)?;
                }
            }
            return Ok(route);
        }
        Command::Subscription(_)
        | Command::PubSub(Action::Publish {
            kind: Kind::Channel,
            ..
        }) => {
            return Err(Reply::error(
                "ERR global Pub/Sub is unsupported in Kvslate cluster mode; use SSUBSCRIBE and SPUBLISH",
            ));
        }
        _ => {}
    }
    let spec = lookup(&args[0])
        .or_else(|| super::lookup(&args[0]))
        .expect("validated command has a registry entry");
    if spec.name.starts_with("ft.")
        || matches!(
            spec.name,
            "ts.queryindex" | "ts.mget" | "ts.mrange" | "ts.mrevrange"
        )
    {
        return Err(cluster::unsupported());
    }
    if spec.step != 0 || spec.key_query.is_some() {
        let access = if spec.name == "ts.madd" {
            // Each complete tuple contributes one key. Keep standalone COMMAND GETKEYS unchanged.
            connection::get_keys_with_step(spec, args, 3)
        } else {
            connection::get_keys_for(spec, args)
        };
        match access {
            Reply::Array(keys) => {
                for key in keys {
                    let Reply::Bulk(Some(key)) = key else {
                        unreachable!("registry returned a non-key");
                    };
                    add_key(&mut route, &key)?;
                }
            }
            reply => return Err(reply),
        }
    }
    Ok(route)
}

fn add_key(route: &mut Option<u16>, key: &[u8]) -> Result<(), Reply> {
    let slot = cluster::slot(key);
    if route.is_some_and(|current| current != slot) {
        return Err(cluster::cross_slot());
    }
    *route = Some(slot);
    Ok(())
}

fn publish(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let message = args.pop().unwrap();
    let channel = args.pop().unwrap();
    Ok(Command::PubSub(super::pubsub::Action::Publish {
        kind: super::pubsub::Kind::Shard,
        channel,
        messages: vec![message],
    }))
}

pub(crate) fn shard_publish(args: &[Bytes]) -> Option<Result<Command, Reply>> {
    let spec = lookup(&args[0]).filter(|spec| spec.name == "spublish")?;
    Some(if args.len() == spec.arity as usize {
        (spec.parse)(args[1..].to_vec())
    } else {
        Err(super::arity(spec.name))
    })
}

pub(crate) fn disabled_in_cluster(name: &[u8]) -> Option<Reply> {
    if name
        .get(..3)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"ft."))
    {
        Some(Reply::error(
            "ERR search commands are unsupported in Kvslate cluster mode",
        ))
    } else if [
        b"replicaof".as_slice(),
        b"slaveof",
        b"wait",
        b"psync",
        b"replconf",
    ]
    .iter()
    .any(|known| name.eq_ignore_ascii_case(known))
    {
        Some(Reply::error(
            "ERR shard replication requires KVSLATE_REPLICATION=1 and TLS",
        ))
    } else {
        None
    }
}
