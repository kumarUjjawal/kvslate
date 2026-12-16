use bytes::Bytes;

use super::{Command, MANY, Spec};
use crate::resp::Reply;
use crate::scan::Glob;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    Channel,
    Pattern,
    Shard,
}

pub(crate) struct Subscription {
    pub(crate) kind: Kind,
    pub(crate) add: bool,
    pub(crate) names: Vec<Bytes>,
}

impl Subscription {
    pub(crate) fn name(&self) -> &'static str {
        match (self.kind, self.add) {
            (Kind::Channel, true) => "subscribe",
            (Kind::Channel, false) => "unsubscribe",
            (Kind::Pattern, true) => "psubscribe",
            (Kind::Pattern, false) => "punsubscribe",
            (Kind::Shard, true) => "ssubscribe",
            (Kind::Shard, false) => "sunsubscribe",
        }
    }
}

pub(crate) enum Action {
    Publish {
        kind: Kind,
        channel: Bytes,
        messages: Vec<Bytes>,
    },
    Channels(Kind, Option<Glob>),
    Count(Kind, Vec<Bytes>),
    Patterns,
}

impl Action {
    pub(crate) fn subcommand(&self) -> Option<&'static str> {
        match self {
            Self::Publish { .. } => None,
            Self::Channels(Kind::Shard, _) => Some("pubsub|shardchannels"),
            Self::Channels(..) => Some("pubsub|channels"),
            Self::Count(Kind::Shard, _) => Some("pubsub|shardnumsub"),
            Self::Count(..) => Some("pubsub|numsub"),
            Self::Patterns => Some("pubsub|numpat"),
        }
    }
}

fn subscription(kind: Kind, add: bool, names: Vec<Bytes>) -> Result<Command, Reply> {
    Ok(Command::Subscription(Subscription { kind, add, names }))
}

fn publish(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut args = args.into_iter();
    let channel = args.next().unwrap();
    Ok(Command::PubSub(Action::Publish {
        kind: Kind::Channel,
        channel,
        messages: args.collect(),
    }))
}

fn pubsub(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut args = args.into_iter();
    let sub = args.next().unwrap();
    let known = |name: &[u8]| sub.eq_ignore_ascii_case(name);
    let action = if (known(b"channels") || known(b"shardchannels")) && args.len() <= 1 {
        let pattern = args
            .next()
            .map(|pattern| Glob::compile(&pattern))
            .transpose()?;
        let kind = if known(b"channels") {
            Kind::Channel
        } else {
            Kind::Shard
        };
        Action::Channels(kind, pattern)
    } else if known(b"numsub") || known(b"shardnumsub") {
        let kind = if known(b"numsub") {
            Kind::Channel
        } else {
            Kind::Shard
        };
        Action::Count(kind, args.collect())
    } else if known(b"numpat") && args.len() == 0 {
        Action::Patterns
    } else {
        return Err(Reply::error(
            "ERR Unknown subcommand or wrong number of arguments",
        ));
    };
    Ok(Command::PubSub(action))
}

pub(super) const SPECS: &[Spec] = &[
    spec!("subscribe", -2, MANY, 0, 0, false, |a| subscription(
        Kind::Channel,
        true,
        a
    )),
    spec!("unsubscribe", -1, MANY, 0, 0, false, |a| subscription(
        Kind::Channel,
        false,
        a
    )),
    spec!("psubscribe", -2, MANY, 0, 0, false, |a| subscription(
        Kind::Pattern,
        true,
        a
    )),
    spec!("punsubscribe", -1, MANY, 0, 0, false, |a| subscription(
        Kind::Pattern,
        false,
        a
    )),
    spec!("ssubscribe", -2, MANY, 0, 0, false, |a| subscription(
        Kind::Shard,
        true,
        a
    )),
    spec!("sunsubscribe", -1, MANY, 0, 0, false, |a| subscription(
        Kind::Shard,
        false,
        a
    )),
    spec!("publish", 3, 2, 0, 0, false, publish),
    spec!("mpublish", -3, MANY, 0, 0, false, publish),
    spec!("pubsub", -2, MANY, 0, 0, false, pubsub),
];
