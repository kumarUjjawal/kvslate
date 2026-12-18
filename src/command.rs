use bytes::Bytes;

use crate::collections::Collection;
use crate::resp::Reply;

pub(crate) enum Command {
    Connection(connection::ConnectionCommand),
    Data(DataCommand),
    Scan(scans::ScanCommand),
    Subscription(pubsub::Subscription),
    PubSub(pubsub::Action),
    Script(scripting::Request),
    Replication(replication::Request),
}

#[derive(Debug)]
pub(crate) enum DataCommand {
    String(strings::StringCommand),
    Key(keys::KeyCommand),
    Inspect(Bytes, connection::Inspection),
    Hash(Bytes, hashes::HashCommand),
    Collection(Bytes, Collection),
    TDigest(Bytes, tdigest::TDigestCommand),
    TimeSeries(timeseries::TimeSeriesCommand),
    Json(json::JsonCommand),
    Search(search::Request),
    Bloom(Bytes, bloom::Bloom),
    SortedInt(Bytes, sortedint::SortedInt),
    Stream(Bytes, streams::StreamCommand),
    Blocking(blocking::Blocking),
}

struct Spec {
    name: &'static str,
    arity: i64,
    max: usize,
    first_key: i64,
    last_key: i64,
    step: i64,
    writes: bool,
    blocking: bool,
    parse: fn(Vec<Bytes>) -> Result<Command, Reply>,
    key_query: Option<fn(&Spec, &[Bytes]) -> Reply>,
}

const MANY: usize = crate::resp::MAX_ARGS - 1;

macro_rules! spec {
    ($name:literal, $arity:expr, $max:expr, $last:expr, $step:expr, $writes:expr, $parse:expr) => {
        Spec {
            name: $name,
            arity: $arity,
            max: $max,
            first_key: if $last == 0 { 0 } else { 1 },
            last_key: $last,
            step: $step,
            writes: $writes,
            blocking: false,
            parse: $parse,
            key_query: None,
        }
    };
}

pub(crate) mod blocking;
pub(crate) mod bloom;
pub(crate) mod cluster;
pub(crate) mod connection;
pub(crate) mod hashes;
pub(crate) mod json;
pub(crate) mod keys;
pub(crate) mod lists;
pub(crate) mod pubsub;
pub(crate) mod replication;
pub(crate) mod scans;
pub(crate) mod scripting;
pub(crate) mod search;
pub(crate) mod sets;
pub(crate) mod sortedint;
pub(crate) mod streams;
pub(crate) mod strings;
pub(crate) mod tdigest;
pub(crate) mod timeseries;
pub(crate) mod zsets;

fn specs() -> impl Iterator<Item = &'static Spec> {
    [
        strings::SPECS,
        keys::SPECS,
        hashes::SPECS,
        sets::SPECS,
        lists::SPECS,
        zsets::SPECS,
        tdigest::SPECS,
        timeseries::SPECS,
        streams::SPECS,
        connection::SPECS,
        scans::SPECS,
        json::SPECS,
        bloom::SPECS,
        sortedint::SPECS,
        pubsub::SPECS,
        scripting::SPECS,
        search::SPECS,
    ]
    .into_iter()
    .flatten()
}

pub(crate) fn may_block(name: &[u8]) -> bool {
    lookup(name).is_some_and(|spec| spec.blocking)
}

pub(crate) fn pipeline_command(name: &[u8]) -> bool {
    // Keyed writes can join a group if they cannot park the connection.
    lookup(name).is_some_and(|spec| {
        spec.name == "get" || spec.writes && spec.first_key != 0 && !spec.blocking
    })
}

fn lookup(name: &[u8]) -> Option<&'static Spec> {
    specs().find(|spec| name.eq_ignore_ascii_case(spec.name.as_bytes()))
}

#[cfg(test)]
pub(crate) fn parse(args: Vec<Bytes>) -> Result<Command, Reply> {
    parse_request(args, connection::RegistryMode::Standalone).map_err(|(reply, _)| reply)
}

/// Redis queues commands with valid names and arity before evaluating their arguments.
pub(crate) fn parse_request(
    mut args: Vec<Bytes>,
    mode: connection::RegistryMode,
) -> Result<Command, (Reply, bool)> {
    let name = args.remove(0);
    let spec = mode.lookup(&name).ok_or_else(|| {
        let reply = mode
            .disabled_extension(&name)
            .or_else(|| connection::review_error(&name))
            .unwrap_or_else(|| Reply::error("ERR unknown command"));
        (reply, false)
    })?;
    let min = spec.arity.unsigned_abs() as usize - 1;
    if !(min..=spec.max).contains(&args.len()) {
        let reply = if spec.name.starts_with("ft.") {
            Reply::error("ERR wrong number of arguments")
        } else {
            arity(spec.name)
        };
        return Err((reply, false));
    }
    if matches!(mode, connection::RegistryMode::Standalone) {
        if spec.name == "command" {
            return connection::parse_command(args, true).map_err(|reply| (reply, true));
        }
        if spec.name == "cluster" {
            cluster::validate_disabled_subcommand(&args).map_err(|reply| (reply, false))?;
        }
    }
    (spec.parse)(args).map_err(|reply| (reply, true))
}

pub(crate) fn arity(name: &str) -> Reply {
    Reply::error(format!(
        "ERR wrong number of arguments for '{name}' command"
    ))
}

pub(crate) fn syntax() -> Reply {
    Reply::error("ERR syntax error")
}

pub(crate) fn invalid_int() -> Reply {
    Reply::error("ERR value is not an integer or out of range")
}

pub(crate) fn integer(bytes: &[u8]) -> Result<i64, Reply> {
    let digits = bytes.strip_prefix(b"-").unwrap_or(bytes);
    if bytes == b"0"
        || matches!(digits.first(), Some(b'1'..=b'9')) && digits.iter().all(u8::is_ascii_digit)
    {
        std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(invalid_int)
    } else {
        Err(invalid_int())
    }
}

fn pairs(args: Vec<Bytes>, command: &str) -> Result<Vec<(Bytes, Bytes)>, Reply> {
    if !args.len().is_multiple_of(2) {
        return Err(arity(command));
    }
    let mut args = args.into_iter();
    Ok(std::iter::from_fn(|| Some((args.next()?, args.next()?))).collect())
}

fn collection(key: Bytes, command: Collection) -> Result<Command, Reply> {
    Ok(Command::Data(DataCommand::Collection(key, command)))
}
