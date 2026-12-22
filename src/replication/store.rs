use slatedb::Db;

use super::{
    FORMAT_ID,
    state::{DATA_END, KEY, State},
};
use crate::{
    changes::{Effect, Position},
    engine::WORK_BUDGET,
    storage::{FORMAT, RESTORE_IN_PROGRESS, StorageError, Txn, known_format},
};

pub(super) async fn load(db: &Db) -> Result<Option<State>, StorageError> {
    use slatedb::config::ReadOptions;
    db.get_with_options(KEY, &ReadOptions::default().with_cache_blocks(false))
        .await?
        .map(State::decode)
        .transpose()
}

pub(super) fn stage(txn: &Txn, state: &State) -> Result<(), StorageError> {
    txn.raw_put(KEY, state.encode())?;
    txn.require_format(FORMAT_ID);
    Ok(())
}

pub(super) async fn commit(txn: Txn, db: &Db) -> Result<(), StorageError> {
    let seq = txn.commit().await?;
    crate::wait_durable(db.subscribe(), seq, WORK_BUDGET).await?;
    Ok(())
}

pub(super) async fn capture_position(txn: &Txn) -> Result<Position, StorageError> {
    Ok(crate::changes::transaction_position(txn.raw()).await?)
}

pub(super) async fn wipe(txn: &Txn) -> Result<bool, StorageError> {
    let mut rows = txn.raw().scan(..DATA_END).await?;
    let mut bytes = 0;
    for _ in 0..256 {
        let Some(row) = rows.next().await? else {
            return Ok(true);
        };
        if row.key.as_ref() != FORMAT {
            bytes += row.key.len() + row.value.len();
            txn.raw_delete(&row.key)?;
        }
        if bytes >= 1024 * 1024 {
            break;
        }
    }
    Ok(false)
}

pub(super) async fn apply(txn: &Txn, rows: Vec<Effect>) -> Result<(), StorageError> {
    for Effect { key, value } in rows {
        if !crate::changes::is_data_row(&key) || key.as_ref() == RESTORE_IN_PROGRESS {
            return Err(StorageError::Format);
        }
        match value {
            Some(value) if key.as_ref() == FORMAT => {
                if !known_format(&value) {
                    return Err(StorageError::Format);
                }
                // The source's data format can change when a new family is
                // first written. Preserve the local shard admission marker.
                let shard_format = crate::cluster::failover::FORMAT_ID;
                if txn
                    .raw()
                    .get(FORMAT)
                    .await?
                    .is_some_and(|marker| marker.contains(&shard_format))
                {
                    txn.require_format(shard_format);
                }
                txn.raw_put(FORMAT, crate::changes::data_format(value))?;
                txn.require_format(FORMAT_ID);
            }
            Some(value) => txn.raw_put(&key, value)?,
            None if key.as_ref() != FORMAT => txn.raw_delete(&key)?,
            None => return Err(StorageError::Format),
        }
    }
    Ok(())
}

pub(crate) async fn validate_restore(
    reader: &slatedb::DbReader,
) -> Result<(), crate::operations::Error> {
    if let Some(raw) = reader.get(KEY).await?
        && !matches!(State::decode(raw)?.mode, super::state::Mode::Primary)
    {
        return Err("restoring a replica or fenced writer checkpoint is unsupported".into());
    }
    Ok(())
}
