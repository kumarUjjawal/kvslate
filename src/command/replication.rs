use bytes::Bytes;
use uuid::Uuid;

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
