use std::collections::HashMap;
use std::sync::{
    Arc, Weak,
    atomic::{AtomicU64, Ordering},
};

use bytes::Bytes;
use tokio::sync::oneshot;

use crate::command::{DataCommand, scans::Scan};
use crate::keyspace::{self, Effects, NamespaceId, Scope, WorkBudget};
use crate::resp::{MAX_REPLY, Reply};
use crate::scan::Cursors;
use crate::storage::{RootChanges, StorageError, Txn};

pub(crate) enum Queued {
    Data(DataCommand),
    Scan(Scan),
    PubSub(crate::command::pubsub::Action),
    Script(crate::command::scripting::Request),
    Immediate(Reply),
    Select(u64),
    Time,
    BgSave,
    LastSave,
    Command(
        crate::command::connection::CommandQuery,
        crate::command::connection::RegistryMode,
    ),
}

pub(crate) struct Batch {
    pub(crate) commands: Vec<Queued>,
    pub(crate) watched: Vec<WatchedKey>,
    pub(crate) selected: Option<oneshot::Sender<u64>>,
}

#[derive(Default)]
struct Revision {
    writes: AtomicU64,
    expirations: AtomicU64,
}

pub(crate) struct WatchedKey {
    pub(crate) key: Bytes,
    pub(crate) namespace: u64,
    epoch: u64,
    revision: Arc<Revision>,
    initial_writes: u64,
    initial_expirations: u64,
    live: bool,
    next_field_deadline: Option<i64>,
}

#[derive(Default)]
pub(crate) struct Watches(HashMap<(u64, Bytes), Weak<Revision>>);

impl Watches {
    pub(crate) async fn register(
        &mut self,
        txn: &Txn,
        keys: Vec<Bytes>,
        namespace: u64,
        now: i64,
    ) -> Result<Vec<WatchedKey>, StorageError> {
        self.0.retain(|_, revision| revision.strong_count() > 0);
        let mut watches = Vec::with_capacity(keys.len());
        for key in keys {
            let slot = self.0.entry((txn.epoch(), key.clone())).or_default();
            let revision = slot.upgrade().unwrap_or_else(|| {
                let revision = Arc::new(Revision::default());
                *slot = Arc::downgrade(&revision);
                revision
            });
            let root = txn.load_live(&key, now).await?;
            watches.push(WatchedKey {
                key: key.clone(),
                namespace,
                epoch: txn.epoch(),
                live: root.is_some(),
                next_field_deadline: root.and_then(|r| r.next_hash_field_deadline(now)),
                initial_writes: revision.writes.load(Ordering::Relaxed),
                initial_expirations: revision.expirations.load(Ordering::Relaxed),
                revision,
            });
        }
        Ok(watches)
    }

    pub(crate) fn invalidate(&self) {
        for revision in self.0.values().filter_map(Weak::upgrade) {
            revision.writes.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record(&self, changes: RootChanges) {
        for (key, expiration) in changes {
            if let Some(revision) = self.0.get(&key).and_then(Weak::upgrade) {
                let counter = if expiration {
                    &revision.expirations
                } else {
                    &revision.writes
                };
                counter.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

pub(crate) async fn evaluate(
    txn: &Txn,
    mut scope: Scope,
    batch: Batch,
    now: i64,
    cursors: &mut Cursors,
    pubsub: (&crate::pubsub::Registry, keyspace::Access),
    scripting: &crate::scripting::Scripting,
) -> Result<Option<Effects>, StorageError> {
    for watch in batch.watched {
        let epoch = if watch.namespace == scope.namespace.0 {
            txn.epoch()
        } else {
            txn.resolve_epoch(watch.namespace).await?
        };
        if watch.epoch != epoch
            || watch.revision.writes.load(Ordering::Relaxed) != watch.initial_writes
            || watch.next_field_deadline.is_some_and(|t| t <= now)
            || watch.live
                && (watch.revision.expirations.load(Ordering::Relaxed) != watch.initial_expirations
                    || txn
                        .get_root_at(epoch, &watch.key)
                        .await?
                        .is_none_or(|root| !root.is_live(now)))
        {
            return Ok(Some(Reply::NullArray.into()));
        }
    }
    let mut items = Vec::with_capacity(batch.commands.len());
    let mut size = 16;
    let mut effects = Effects::from(Reply::NullArray);
    // The engine commits all resolved writes together, including changes staged
    // by scripts. Discarding this transaction also discards its capture record.
    // A discarded EXEC must leave the input cursor usable and publish no new cursors.
    let mut staged_cursors = None;
    let mut script_budget = crate::scripting::Budget::default();
    for command in batch.commands {
        let mut command_effects = match command {
            Queued::Data(command) => {
                keyspace::evaluate(
                    txn,
                    Scope {
                        epoch: txn.epoch(),
                        ..scope
                    },
                    command,
                    now,
                    &mut WorkBudget::default(),
                )
                .await?
            }
            Queued::PubSub(action) => pubsub.0.evaluate(pubsub.1, action),
            Queued::Script(request) => {
                let scope = Scope {
                    epoch: txn.epoch(),
                    ..scope
                };
                scripting
                    .evaluate(txn, scope, pubsub.1, request, now, &mut script_budget)
                    .await?
            }
            Queued::Scan(scan) => staged_cursors
                .get_or_insert_with(|| cursors.clone())
                .page(txn, scan, now)
                .await?
                .into(),
            Queued::Immediate(reply) => reply.into(),
            Queued::Select(namespace) => {
                if scope.namespace.0 != namespace {
                    scope.namespace = NamespaceId(namespace);
                    txn.set_epoch(txn.resolve_epoch(namespace).await?);
                }
                Reply::Simple("OK").into()
            }
            Queued::BgSave | Queued::LastSave => {
                unreachable!("engine resolves administration replies")
            }
            Queued::Time => crate::command::connection::time().into(),
            Queued::Command(query, mode) => query.reply(mode).into(),
        };
        let reply = command_effects.reply;
        size += reply.encoded_upper_bound();
        if size > MAX_REPLY {
            return Ok(None);
        }
        items.push(reply);
        effects.wake.append(&mut command_effects.wake);
        effects.pushes.append(&mut command_effects.pushes);
    }
    if let Some(staged) = staged_cursors {
        *cursors = staged;
    }
    if let Some(selected) = batch.selected {
        let _ = selected.send(scope.namespace.0);
    }
    effects.reply = Reply::Array(items);
    Ok(Some(effects))
}
