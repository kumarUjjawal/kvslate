use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering::Relaxed},
};

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};

use crate::command::pubsub::{Action, Kind, Subscription};
use crate::keyspace::{Access, Effects};
use crate::resp::{MAX_REPLY, Reply};
use crate::scan::Glob;

const MAX_SUBSCRIPTIONS: usize = 32;
const MAX_CHANNEL_BYTES: usize = 256;
pub(crate) const QUEUE_ENTRIES: usize = 64;
const QUEUE_BYTES: usize = MAX_REPLY;

type Subscriptions = BTreeMap<(Kind, Bytes), Option<Glob>>;

// Pub/Sub ignores the selected logical database. Token revisions fence old subscribers.
pub(crate) fn scope(access: Access) -> Access {
    if access.revision.is_some() {
        access
    } else {
        Access::default()
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    clients: Mutex<BTreeMap<i64, Client>>,
    pub(crate) slow_disconnects: AtomicU64,
}

struct Client {
    subscriptions: Subscriptions,
    scope: Access,
    generation: Arc<AtomicU64>,
    output: mpsc::Sender<Delivery>,
    bytes: Arc<Semaphore>,
    kill: watch::Sender<()>,
}

pub(crate) struct Inbox {
    output: mpsc::Receiver<Delivery>,
    generation: Arc<AtomicU64>,
}

impl Inbox {
    pub(crate) async fn recv(&mut self) -> Delivery {
        loop {
            let Some(delivery) = self.output.recv().await else {
                return std::future::pending().await;
            };
            if delivery.generation == self.generation.load(Relaxed) {
                return delivery;
            }
        }
    }

    pub(crate) fn try_recv(&mut self) -> Option<Delivery> {
        while let Ok(delivery) = self.output.try_recv() {
            if delivery.generation == self.generation.load(Relaxed) {
                return Some(delivery);
            }
        }
        None
    }
}

pub(crate) struct Delivery {
    generation: u64,
    pub(crate) frames: Vec<Reply>,
    _bytes: OwnedSemaphorePermit,
}

struct Target {
    id: i64,
    generation: u64,
    pattern: Option<Bytes>,
}

pub(crate) struct Push(Pending);

enum Pending {
    Ack(Target, Vec<Reply>),
    Messages {
        kind: Kind,
        targets: Vec<Target>,
        channel: Bytes,
        messages: Vec<Bytes>,
    },
}

impl Registry {
    pub(crate) fn attach(&self, id: i64, kill: watch::Sender<()>) -> Inbox {
        let (output, receive) = mpsc::channel(QUEUE_ENTRIES);
        let generation = Arc::new(AtomicU64::new(0));
        self.clients.lock().unwrap().insert(
            id,
            Client {
                subscriptions: BTreeMap::new(),
                scope: Access::default(),
                generation: generation.clone(),
                output,
                bytes: Arc::new(Semaphore::new(QUEUE_BYTES)),
                kill,
            },
        );
        Inbox {
            output: receive,
            generation,
        }
    }

    pub(crate) fn subscribed(&self, id: i64) -> bool {
        self.clients
            .lock()
            .unwrap()
            .get(&id)
            .is_some_and(|client| !client.subscriptions.is_empty())
    }

    pub(crate) fn clear(&self, id: i64) {
        if let Some(client) = self.clients.lock().unwrap().get_mut(&id) {
            client.subscriptions.clear();
            client.generation.fetch_add(1, Relaxed);
        }
    }

    pub(crate) fn detach(&self, id: i64) {
        self.clients.lock().unwrap().remove(&id);
    }

    pub(crate) fn subscribe(&self, id: i64, namespace: Access, command: Subscription) -> Effects {
        let mut clients = self.clients.lock().unwrap();
        let Some(client) = clients.get_mut(&id) else {
            return Reply::Silent.into();
        };
        let Subscription {
            kind,
            add,
            ref names,
        } = command;
        if names.iter().any(|name| name.len() > MAX_CHANNEL_BYTES) {
            return channel_limit().into();
        }
        if add {
            let new: BTreeSet<_> = names
                .iter()
                .filter(|name| !client.subscriptions.contains_key(&(kind, (*name).clone())))
                .collect();
            if client.subscriptions.len() + new.len() > MAX_SUBSCRIPTIONS {
                return Reply::error("ERR Kvslate subscription limit").into();
            }
            if kind == Kind::Pattern && new.iter().any(|name| name.len() > 127) {
                return Reply::error("ERR Kvslate MATCH patterns are limited to 127 bytes").into();
            }
        }
        client.scope = namespace;
        let subscriptions = &mut client.subscriptions;
        let mut acks = Vec::new();
        let names = if names.is_empty() {
            subscriptions
                .keys()
                .filter(|(k, _)| *k == kind)
                .map(|(_, name)| name.clone())
                .collect()
        } else {
            // A parsed bulk string can retain the entire request buffer.
            names
                .iter()
                .map(|name| Bytes::copy_from_slice(name))
                .collect::<Vec<_>>()
        };
        for name in names {
            if add {
                subscriptions
                    .entry((kind, name.clone()))
                    .or_insert_with(|| {
                        (kind == Kind::Pattern)
                            .then(|| Glob::compile(&name).expect("preflight checked length"))
                    });
            } else {
                subscriptions.remove(&(kind, name.clone()));
            }
            acks.push(ack(command.name(), kind, Some(name), subscriptions));
        }
        if acks.is_empty() {
            acks.push(ack(command.name(), kind, None, subscriptions));
        }
        let mut effects = Effects::from(Reply::Silent);
        effects.pushes.push(Push(Pending::Ack(
            Target {
                id,
                generation: client.generation.load(Relaxed),
                pattern: None,
            },
            acks,
        )));
        effects
    }

    pub(crate) fn evaluate(&self, namespace: Access, action: Action) -> Effects {
        let clients = self.clients.lock().unwrap();
        let scoped = clients
            .iter()
            .filter(|(_, client)| client.scope == namespace);
        match action {
            Action::Publish {
                kind,
                channel,
                messages,
            } => {
                if channel.len() > MAX_CHANNEL_BYTES {
                    return channel_limit().into();
                }
                let targets: Vec<_> = scoped
                    .flat_map(|(&id, client)| {
                        let channel = &channel;
                        client.subscriptions.iter().filter_map(
                            move |((subscription, name), matcher)| {
                                let pattern = match *subscription {
                                    subscription if subscription == kind && name == channel => None,
                                    Kind::Pattern
                                        if kind == Kind::Channel
                                            && matcher.as_ref().unwrap().matches(channel) =>
                                    {
                                        Some(name.clone())
                                    }
                                    _ => return None,
                                };
                                Some(Target {
                                    id,
                                    generation: client.generation.load(Relaxed),
                                    pattern,
                                })
                            },
                        )
                    })
                    .collect();
                let mut effects =
                    Effects::from(Reply::Integer((targets.len() * messages.len()) as i64));
                if !targets.is_empty() {
                    effects.pushes.push(Push(Pending::Messages {
                        kind,
                        targets,
                        channel: Bytes::copy_from_slice(&channel),
                        messages: messages
                            .iter()
                            .map(|message| Bytes::copy_from_slice(message))
                            .collect(),
                    }));
                }
                effects
            }
            Action::Channels(kind, pattern) => {
                let names: BTreeSet<_> = scoped
                    .flat_map(|(_, client)| client.subscriptions.keys())
                    .filter(|(k, name)| {
                        *k == kind && pattern.as_ref().is_none_or(|glob| glob.matches(name))
                    })
                    .map(|(_, name)| name.clone())
                    .collect();
                Reply::Array(names.into_iter().map(Reply::bulk).collect()).into()
            }
            Action::Count(kind, names) => {
                if names.iter().any(|name| name.len() > MAX_CHANNEL_BYTES) {
                    return channel_limit().into();
                }
                Reply::Array(
                    names
                        .into_iter()
                        .flat_map(|name| {
                            let count = scoped
                                .clone()
                                .filter(|(_, client)| {
                                    client.subscriptions.contains_key(&(kind, name.clone()))
                                })
                                .count();
                            [Reply::bulk(name), Reply::Integer(count as i64)]
                        })
                        .collect(),
                )
                .into()
            }
            Action::Patterns => {
                let patterns: BTreeSet<_> = scoped
                    .flat_map(|(_, client)| client.subscriptions.keys())
                    .filter_map(|(kind, name)| (*kind == Kind::Pattern).then_some(name))
                    .collect();
                Reply::Integer(patterns.len() as i64).into()
            }
        }
    }

    pub(crate) fn deliver(&self, pushes: Vec<Push>) {
        let mut clients = self.clients.lock().unwrap();
        for Push(push) in pushes {
            match push {
                Pending::Ack(target, frames) => self.enqueue(&mut clients, &target, frames),
                Pending::Messages {
                    kind,
                    mut targets,
                    channel,
                    messages,
                } => {
                    for message in messages {
                        targets.retain(|target| clients.contains_key(&target.id));
                        if targets.is_empty() {
                            break;
                        }
                        for target in &targets {
                            let mut items = if let Some(pattern) = &target.pattern {
                                vec![Reply::bulk("pmessage"), Reply::bulk(pattern.clone())]
                            } else {
                                vec![Reply::bulk(if kind == Kind::Shard {
                                    "smessage"
                                } else {
                                    "message"
                                })]
                            };
                            items.extend([
                                Reply::bulk(channel.clone()),
                                Reply::bulk(message.clone()),
                            ]);
                            self.enqueue(&mut clients, target, vec![Reply::Push(items)]);
                        }
                    }
                }
            }
        }
    }

    fn enqueue(&self, clients: &mut BTreeMap<i64, Client>, target: &Target, frames: Vec<Reply>) {
        let Some(client) = clients.get(&target.id) else {
            return;
        };
        if client.generation.load(Relaxed) != target.generation {
            return;
        }
        let size: usize = frames.iter().map(Reply::encoded_upper_bound).sum();
        let result = client.bytes.clone().try_acquire_many_owned(size as u32);
        if let Ok(bytes) = result {
            match client.output.try_send(Delivery {
                generation: target.generation,
                frames,
                _bytes: bytes,
            }) {
                Ok(()) => return,
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    clients.remove(&target.id);
                    return;
                }
                Err(mpsc::error::TrySendError::Full(_)) => {}
            }
        }
        let client = clients.remove(&target.id).unwrap();
        self.slow_disconnects.fetch_add(1, Relaxed);
        client.kill.send_replace(());
    }
}

fn channel_limit() -> Reply {
    Reply::error("ERR Kvslate Pub/Sub channel names are limited to 256 bytes")
}

fn ack(
    command: &'static str,
    kind: Kind,
    name: Option<Bytes>,
    subscriptions: &Subscriptions,
) -> Reply {
    let count = subscriptions
        .keys()
        .filter(|(current, _)| (*current == Kind::Shard) == (kind == Kind::Shard))
        .count();
    Reply::Push(vec![
        Reply::bulk(command),
        Reply::Bulk(name),
        Reply::Integer(count as i64),
    ])
}
