mod lists;
pub(crate) use lists::blocking_list;
mod sets;
pub(crate) mod zsets;

use crate::command::{lists::List, sets::Set, zsets::SortedSet};
use crate::keyspace::{Effects, Scope, WorkBudget};
use crate::storage::{Root, StorageError, Txn, Value};

#[derive(Debug)]
pub(crate) enum Collection {
    Set(Set),
    List(List),
    SortedSet(SortedSet),
}

pub(crate) async fn evaluate(
    txn: &Txn,
    scope: Scope,
    key: &[u8],
    command: Collection,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    let collection = Context::load(txn, key, now).await?;
    match command {
        Collection::Set(command) => sets::evaluate(collection, scope, command, work).await,
        Collection::List(command) => lists::evaluate(collection, scope, command, work).await,
        Collection::SortedSet(command) => zsets::evaluate(collection, scope, command, work).await,
    }
}

struct Context<'a> {
    txn: &'a Txn,
    key: &'a [u8],
    previous: Option<Root>,
    now: i64,
}

impl<'a> Context<'a> {
    async fn load(txn: &'a Txn, key: &'a [u8], now: i64) -> Result<Self, StorageError> {
        Ok(Self {
            txn,
            key,
            previous: txn.get_root(key).await?,
            now,
        })
    }

    fn live(&self) -> Option<&Root> {
        self.previous.as_ref().filter(|root| root.is_live(self.now))
    }

    async fn generation(&self, current: Option<u64>) -> Result<u64, StorageError> {
        match current {
            Some(generation) => Ok(generation),
            None => self.txn.allocate_generation().await,
        }
    }

    fn replace(&self, value: Option<Value>) -> Result<(), StorageError> {
        let root = value.map(|value| Root {
            deadline: self.live().and_then(|root| root.deadline),
            value,
        });
        self.txn
            .replace_root(self.key, self.previous.as_ref(), root.as_ref())
    }
}

/// Normalize Redis's inclusive, possibly negative indices into an ascending rank range.
fn ranks(start: i64, end: i64, count: i64) -> std::ops::Range<i64> {
    let adjust = |index| if index < 0 { count + index } else { index };
    let start = adjust(start).max(0);
    let end = adjust(end).min(count - 1);
    if end < start { 0..0 } else { start..end + 1 }
}

fn add_count(count: u64, added: u64) -> Result<u64, StorageError> {
    count
        .checked_add(added)
        .filter(|count| *count <= i64::MAX as u64)
        .ok_or(StorageError::Format)
}
