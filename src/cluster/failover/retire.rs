use std::sync::Arc;

use bytes::Bytes;
use slatedb::{Db, DbReader, DbReaderMode, object_store::ObjectStoreExt};

use super::{ClusterControl, FORMAT_ID, SHARD_GRANT, STATE_KEY, STATE_LIMIT, State, Topology};
use crate::cluster::{Cluster, stage};
use crate::failover::{
    Config, Journal, Result, Store, check_shard_binding, has_shard_binding, prefix, shard_binding,
};
use crate::storage::{FORMAT, Txn, known_format};

pub async fn prepare_detach(config: &Config, journal: &Journal) -> Result<()> {
    let (id, topology) = detached_topology(config, journal).await?;
    let path = prefix(&config.prefix)?;
    let store = config.writer_store()?;
    check_shard_binding(store.as_ref(), &path, journal).await?;
    // No writer can get a grant after retirement. Wait out any earlier grant.
    tokio::time::sleep(SHARD_GRANT).await;
    let db = Arc::new(Db::open(path, store).await?);
    let result = prepare(&db, journal.fingerprint(), id, topology).await;
    let closed = db.close().await;
    result?;
    closed?;
    Ok(())
}

async fn prepare(db: &Arc<Db>, fingerprint: &str, id: &str, topology: Topology) -> Result<()> {
    let cluster = Cluster::open(db, true, None, Some(fingerprint))
        .await?
        .ok_or("missing cluster state")?;
    let mut state = cluster.state.read().unwrap().clone();
    if state.id.as_deref() != Some(id) || state.pending_move().is_some() {
        return Err("prefix identity or slot state conflicts with retirement".into());
    }
    if state.binding.is_none() {
        return verify_prepared(&state, id, &topology);
    }
    state.binding = None;
    state.topology = Some(topology);
    let txn = Txn::begin(db)?;
    let marker = txn
        .raw()
        .get(FORMAT)
        .await?
        .ok_or("missing format marker")?;
    let formats = marker
        .iter()
        .copied()
        .filter(|&format| format != FORMAT_ID)
        .collect::<Vec<_>>();
    txn.raw_put(FORMAT, Bytes::from(formats))?;
    stage(&txn, &state)?;
    let sequence = txn.commit().await?;
    db.flush().await?;
    crate::wait_durable(db.subscribe(), sequence, crate::engine::WORK_BUDGET).await?;
    Ok(())
}

pub async fn release_detached(config: &Config, journal: &Journal) -> Result<()> {
    let (id, topology) = detached_topology(config, journal).await?;
    let path = prefix(&config.prefix)?;
    let store = config.writer_store()?;
    if !has_shard_binding(store.as_ref(), &path).await? {
        return Ok(());
    }
    check_shard_binding(store.as_ref(), &path, journal).await?;
    let reader = DbReader::builder(path.clone(), store.clone())
        .with_reader_mode(DbReaderMode::FollowLatest)
        .build()
        .await?;
    let verified = async {
        let marker = reader.get(FORMAT).await?.ok_or("missing format marker")?;
        if !known_format(&marker) || marker.contains(&FORMAT_ID) {
            return Err("prefix has not been prepared for detachment".into());
        }
        let bytes = reader
            .get(STATE_KEY)
            .await?
            .filter(|bytes| bytes.len() <= STATE_LIMIT)
            .ok_or("missing cluster state")?;
        let state: State = serde_json::from_slice(&bytes)?;
        verify_prepared(&state, id, &topology)
    }
    .await;
    let closed = reader.close().await;
    verified?;
    closed?;
    let binding = shard_binding(&path);
    store.delete(&binding).await?;
    if let Store::Local { directory } = config.writer_backend() {
        let file = directory.join(binding.as_ref());
        std::fs::File::open(file.parent().ok_or("missing prefix guard directory")?)?.sync_all()?;
    }
    Ok(())
}

fn verify_prepared(state: &State, id: &str, topology: &Topology) -> Result<()> {
    if state.binding.is_some()
        || state.id.as_deref() != Some(id)
        || state.pending_move().is_some()
        || state.topology.as_ref() != Some(topology)
    {
        return Err("prefix has not been prepared with the retired cluster topology".into());
    }
    Ok(())
}

async fn detached_topology<'a>(
    config: &'a Config,
    journal: &Journal,
) -> Result<(&'a str, Topology)> {
    let id = config
        .selected_shard()
        .ok_or("detachment requires a primary in the shared cluster journal")?;
    let final_view = journal.retired_topology().await?;
    let control = ClusterControl::new(config, journal.clone(), id.to_owned(), None)?;
    let topology = control.project(
        final_view.version,
        &final_view.moves,
        final_view
            .targets
            .iter()
            .map(|(node, &target)| (node.as_str(), target)),
    )?;
    Ok((id, topology))
}
