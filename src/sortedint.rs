use bytes::Bytes;

use crate::command::sortedint::{Range, SortedInt};
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit, wrong_type};
use crate::resp::Reply;
use crate::storage::{Root, StorageError, Txn, Value};

const WORK_LIMIT: &str = "ERR Kvslate sorted-integer command exceeds its work limit";

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    key: &[u8],
    command: SortedInt,
    now: i64,
    work: &WorkBudget,
) -> Result<Effects, StorageError> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let (generation, count) = match live.map(|root| &root.value) {
        Some(Value::SortedInt { generation, count }) => (Some(*generation), *count),
        None => (None, 0),
        Some(_) => return Ok(wrong_type().into()),
    };
    // The escaped parent key is repeated in each point operation or scanned row.
    let rows = (work.rows as usize).min(work.temporary_bytes / (key.len() * 2 + 48));
    let reply = match command {
        SortedInt::Card => Reply::Integer(count as i64),
        SortedInt::Range(range) => {
            if let Some(generation) =
                generation.filter(|_| range.offset < count && !range.bounds.is_empty())
            {
                read_range(txn, key, generation, range, rows, work.reply_bytes).await?
            } else {
                Reply::Array(Vec::new())
            }
        }
        SortedInt::Exists(ids) => {
            if ids.len() > rows {
                return Ok(Reply::error(WORK_LIMIT).into());
            }
            let mut replies = Vec::with_capacity(ids.len());
            for id in ids {
                let present = if let Some(generation) = generation {
                    exists(txn, key, generation, id).await?
                } else {
                    false
                };
                replies.push(Reply::Integer(i64::from(present)));
            }
            Reply::Array(replies)
        }
        SortedInt::Modify { add, mut ids } => {
            ids.sort_unstable();
            ids.dedup();
            if ids.len() > rows.min(work.mutations as usize) {
                return Ok(Reply::error(WORK_LIMIT).into());
            }
            let mut changed = Vec::with_capacity(ids.len());
            for id in ids {
                let present = if let Some(generation) = generation {
                    exists(txn, key, generation, id).await?
                } else {
                    false
                };
                if add != present {
                    changed.push(id);
                }
            }
            let affected = changed.len() as u64;
            if affected == 0 {
                txn.mark_changed(key);
            } else if !add && affected == count {
                txn.replace_root(key, previous.as_ref(), None)?;
            } else {
                let next_count = if add {
                    let next = count + affected;
                    if next > i64::MAX as u64 {
                        return Ok(Reply::error(WORK_LIMIT).into());
                    }
                    next
                } else {
                    count.checked_sub(affected).ok_or(StorageError::Format)?
                };
                let generation = match generation {
                    Some(generation) => generation,
                    None => txn.allocate_generation().await?,
                };
                for id in changed {
                    let field = id.to_be_bytes();
                    if add {
                        txn.put_field(key, generation, &field, Bytes::new())?;
                    } else {
                        txn.delete_field(key, generation, &field)?;
                    }
                }
                let root = Root {
                    deadline: live.and_then(|root| root.deadline),
                    value: Value::SortedInt {
                        generation,
                        count: next_count,
                    },
                };
                txn.replace_root(key, previous.as_ref(), Some(&root))?;
            }
            Reply::Integer(affected as i64)
        }
    };
    Ok(reply.into())
}

async fn exists(txn: &Txn, key: &[u8], generation: u64, id: u64) -> Result<bool, StorageError> {
    match txn.get_field(key, generation, &id.to_be_bytes()).await? {
        None => Ok(false),
        Some(value) if value.is_empty() => Ok(true),
        Some(_) => Err(StorageError::Format),
    }
}

pub(crate) fn decode_member(field: &[u8], value: &[u8]) -> Result<u64, StorageError> {
    if !value.is_empty() {
        return Err(StorageError::Format);
    }
    Ok(u64::from_be_bytes(
        field.try_into().map_err(|_| StorageError::Format)?,
    ))
}

async fn read_range(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    range: Range,
    rows: usize,
    max_reply: usize,
) -> Result<Reply, StorageError> {
    if range.offset >= rows as u64 {
        return Ok(Reply::error(WORK_LIMIT));
    }
    let start = range.bounds.start().to_be_bytes();
    let end = range.bounds.end().to_be_bytes();
    let mut iter = txn
        .scan_field_range(key, generation, &start, &end, range.reverse)
        .await?;
    let mut replies = Vec::new();
    let mut reply_bytes = 16;
    let mut visited = 0;
    while let Some((field, value)) = iter.next().await? {
        if visited == rows {
            return Ok(Reply::error(WORK_LIMIT));
        }
        visited += 1;
        let id = decode_member(&field, &value)?;
        if visited as u64 <= range.offset {
            continue;
        }
        let item = Reply::bulk(id.to_string());
        reply_bytes += item.encoded_upper_bound();
        if reply_bytes > max_reply {
            return Ok(reply_limit());
        }
        replies.push(item);
        if range.limit == Some(replies.len() as u64) {
            break;
        }
    }
    Ok(Reply::Array(replies))
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::Db;
    use slatedb::object_store::memory::InMemory;
    use std::sync::Arc;

    #[tokio::test]
    async fn reclaim_finishes_retired_integers_without_touching_replacement() {
        let db = Db::builder("sortedint-reclaim", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        crate::storage::initialize(&db, std::time::Duration::from_secs(5))
            .await
            .unwrap();
        let key = b"integer\0\xff";
        let txn = Txn::begin(&db).unwrap();
        for (add, ids) in [
            (true, vec![0, u64::MAX]),
            (false, vec![u64::MAX, 0]),
            (true, vec![u64::MAX]),
        ] {
            let count = ids.len() as i64;
            let reply = evaluate(
                &txn,
                Scope::DEFAULT,
                key,
                SortedInt::Modify { add, ids },
                0,
                &WorkBudget::default(),
            )
            .await
            .unwrap()
            .into_reply();
            assert_eq!(reply, Reply::Integer(count));
        }
        let new_generation = txn
            .get_root(key)
            .await
            .unwrap()
            .unwrap()
            .generation()
            .unwrap();
        txn.commit().await.unwrap();

        let page = Txn::begin(&db).unwrap();
        assert_eq!(page.reclaim_page(1).await.unwrap().rows, 1);
        page.commit().await.unwrap();
        let page = Txn::begin(&db).unwrap();
        let reclaimed = page.reclaim_page(2).await.unwrap();
        let old_generation = reclaimed.completed_generation.unwrap();
        assert_eq!(reclaimed.rows, 1);
        assert_ne!(old_generation, new_generation);
        page.commit().await.unwrap();

        let txn = Txn::begin(&db).unwrap();
        assert!(!exists(&txn, key, old_generation, u64::MAX).await.unwrap());
        assert!(exists(&txn, key, new_generation, u64::MAX).await.unwrap());
        db.close().await.unwrap();
    }
}
