use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use uuid::Uuid;

use super::blocking::{Blocking, Operation};
use super::connection::ConnectionCommand::{Compatibility, DisabledPsync};
use super::{Command, Spec, arity, integer, syntax};
use crate::{replication::Endpoint, resp::Reply};

pub(crate) const VERSION: &[u8] = b"kvslate-v1";

pub(crate) enum Request {
    Follow(Endpoint),
    Promote,
    Role,
    Wait { replicas: usize, timeout_ms: u64 },
    Capability,
    Identity(Option<crate::cluster::ShardBinding>),
    Fence(Uuid),
    Replconf,
    UnsupportedSync,
}

pub(super) static SPECS: &[Spec] = &[
    spec!("replicaof", 3, 2, 0, 0, false, |a| follow(&a)
        .map(Command::Replication)),
    spec!("slaveof", 3, 2, 0, 0, false, |a| follow(&a)
        .map(Command::Replication)),
    spec!("role", 1, 0, 0, 0, false, |_| Ok(Command::Replication(
        Request::Role
    ))),
    Spec {
        blocking: true,
        ..spec!("wait", 3, 2, 0, 0, false, |a| wait(&a)
            .map(Command::Replication))
    },
    spec!("replconf", -2, super::MANY, 0, 0, false, |a| replconf(&a)
        .map(Command::Replication)),
    spec!("psync", -3, 4, 0, 0, false, |_| Ok(Command::Replication(
        Request::UnsupportedSync
    ))),
];

pub(super) static STANDALONE_SPECS: &[Spec] = &[
    spec!("replicaof", 3, 2, 0, 0, false, standalone_follow),
    spec!("slaveof", 3, 2, 0, 0, false, standalone_follow),
    spec!("role", 1, 0, 0, 0, false, |_| Ok(Command::Connection(
        Compatibility(Reply::Array(vec![
            Reply::bulk("master"),
            Reply::Integer(0),
            Reply::Array(vec![]),
        ]))
    ))),
    Spec {
        blocking: true,
        ..spec!("wait", 3, 2, 0, 0, false, standalone_wait)
    },
    spec!("replconf", -1, super::MANY, 0, 0, false, |_| Ok(
        Command::Connection(Compatibility(disabled("REPLCONF")))
    )),
    spec!("psync", -3, super::MANY, 0, 0, false, |_| Ok(
        Command::Connection(DisabledPsync)
    )),
];

pub(crate) const STANDALONE_INFO: &str = concat!(
    "# Replication\r\n",
    "role:master\r\nconnected_slaves:0\r\nmaster_failover_state:no-failover\r\n",
    "master_replid:0000000000000000000000000000000000000000\r\n",
    "master_replid2:0000000000000000000000000000000000000000\r\n",
    "master_repl_offset:0\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:0\r\n",
    "repl_backlog_size:0\r\nrepl_backlog_first_byte_offset:0\r\nrepl_backlog_histlen:0\r\n\r\n",
);

pub(crate) fn disabled(name: &str) -> Reply {
    Reply::error(format!("ERR {name} requires KVSLATE_REPLICATION=1"))
}

fn standalone_follow(args: Vec<Bytes>) -> Result<Command, Reply> {
    let reply = if args[0].eq_ignore_ascii_case(b"no") && args[1].eq_ignore_ascii_case(b"one") {
        Reply::Simple("OK")
    } else {
        disabled("Replication")
    };
    Ok(Command::Connection(Compatibility(reply)))
}

fn standalone_wait(args: Vec<Bytes>) -> Result<Command, Reply> {
    // Redis parses a signed integer, then stores the count in a C int.
    let replicas = integer(&args[0])? as i32;
    let timeout = integer(&args[1])
        .map_err(|_| Reply::error("ERR timeout is not an integer or out of range"))?;
    let timeout = u64::try_from(timeout).map_err(|_| Reply::error("ERR timeout is negative"))?;
    if UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() + u128::from(timeout) > i64::MAX as u128
    {
        return Err(Reply::error("ERR timeout is out of range"));
    }
    if replicas <= 0 {
        Ok(Command::Connection(Compatibility(Reply::Integer(0))))
    } else {
        Blocking::parse(
            vec![],
            Duration::from_millis(timeout),
            Operation::ReplicaAcknowledgements,
        )
    }
}

pub(crate) fn metadata(name: &[u8]) -> Option<&'static str> {
    lookup(name).map(|spec| spec.name)
}

pub(super) fn lookup(name: &[u8]) -> Option<&'static Spec> {
    SPECS
        .iter()
        .find(|spec| name.eq_ignore_ascii_case(spec.name.as_bytes()))
}

pub(crate) fn parse(args: &[Bytes]) -> Option<Result<Request, Reply>> {
    let [name, tail @ ..] = args else { return None };
    let spec = lookup(name)?;
    let min = spec.arity.unsigned_abs() as usize - 1;
    Some(if (min..=spec.max).contains(&tail.len()) {
        (spec.parse)(tail.to_vec()).map(|command| match command {
            Command::Replication(request) => request,
            _ => unreachable!(),
        })
    } else {
        Err(arity(spec.name))
    })
}

fn follow(args: &[Bytes]) -> Result<Request, Reply> {
    let [host, port] = args else {
        return Err(syntax());
    };
    if host.eq_ignore_ascii_case(b"no") && port.eq_ignore_ascii_case(b"one") {
        return Ok(Request::Promote);
    }
    let port = u16::try_from(integer(port)?).map_err(|_| super::invalid_int())?;
    Endpoint::new(host, port)
        .map(Request::Follow)
        .ok_or_else(|| Reply::error("ERR invalid replication host or port"))
}

fn wait(args: &[Bytes]) -> Result<Request, Reply> {
    let [replicas, timeout] = args else {
        return Err(arity("wait"));
    };
    let replicas = usize::try_from(integer(replicas)?).map_err(|_| super::invalid_int())?;
    let timeout_ms =
        u64::try_from(integer(timeout)?).map_err(|_| Reply::error("ERR timeout is negative"))?;
    Ok(Request::Wait {
        replicas,
        timeout_ms,
    })
}

fn replconf(args: &[Bytes]) -> Result<Request, Reply> {
    let [kind, rest @ ..] = args else {
        return Err(arity("replconf"));
    };
    if kind.eq_ignore_ascii_case(b"kvslate-id") {
        let binding = match rest {
            [] => None,
            [primary, replica] => {
                Some(crate::cluster::ShardBinding::parse(primary, replica).ok_or_else(syntax)?)
            }
            _ => return Err(syntax()),
        };
        return Ok(Request::Identity(binding));
    }
    if kind.eq_ignore_ascii_case(b"capa")
        && !rest.is_empty()
        && rest
            .chunks_exact(2)
            .all(|pair| pair[1].eq_ignore_ascii_case(b"capa"))
        && rest.len() % 2 == 1
    {
        return Ok(if rest.len() == 1 && rest[0].as_ref() == VERSION {
            Request::Capability
        } else {
            Request::Replconf
        });
    }
    let [value] = rest else { return Err(syntax()) };
    if kind.eq_ignore_ascii_case(b"listening-port") {
        u16::try_from(integer(value)?).map_err(|_| super::invalid_int())?;
        Ok(Request::Replconf)
    } else if kind.eq_ignore_ascii_case(b"ip-address") {
        Ok(Request::Replconf)
    } else if kind.eq_ignore_ascii_case(b"kvslate-fence") {
        Uuid::try_parse_ascii(value)
            .map(Request::Fence)
            .map_err(|_| syntax())
    } else {
        Err(Reply::error("ERR unsupported REPLCONF option"))
    }
}

pub(crate) fn is_wait(name: &[u8]) -> bool {
    name.eq_ignore_ascii_case(b"wait")
}
