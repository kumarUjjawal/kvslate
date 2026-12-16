//! Writer recovery and object-store qualification operations for the daemon CLI.

use std::sync::Arc;

use futures::TryStreamExt;
use slatedb::config::{CheckpointOptions, CheckpointScope, PutOptions, Ttl};
use slatedb::object_store::{
    ObjectStore, ObjectStoreExt, PutMode,
    aws::{AmazonS3Builder, S3ConditionalPut},
    path::Path,
};
use slatedb::{Db, DbReader, DbReaderMode, WriteBatch};
use uuid::Uuid;

pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;

/// Configure the signed HTTPS store used by the daemon and AWS qualification tests.
pub fn s3_store(bucket: &str, region: &str) -> Result<Arc<dyn ObjectStore>, Error> {
    if bucket.is_empty() || region.is_empty() {
        return Err("S3 mode requires a nonempty bucket and region".into());
    }
    Ok(Arc::new(
        AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_region(region)
            .with_allow_http(false)
            .with_skip_signature(false)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()?,
    ))
}

pub async fn checkpoint(store: Arc<dyn ObjectStore>, prefix: Path) -> Result<Uuid, Error> {
    let db = Db::open(prefix, store).await?;
    let result = async {
        crate::server::initialize(&db).await?;
        create_checkpoint(&db).await
    }
    .await;
    let closed = db.close().await;
    let id = result?;
    closed?;
    Ok(id)
}

pub(crate) async fn create_checkpoint(db: &Db) -> Result<Uuid, Error> {
    Ok(begin_checkpoint(db).await?.wait().await?.id)
}

pub(crate) async fn begin_checkpoint(db: &Db) -> Result<slatedb::CheckpointHandle, slatedb::Error> {
    db.begin_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
        .await
}

/// Materialize a pinned physical snapshot so the restored writer owns its own SSTs.
pub async fn restore(
    source_store: Arc<dyn ObjectStore>,
    source: Path,
    checkpoint: Uuid,
    destination_store: Arc<dyn ObjectStore>,
    destination: Path,
) -> Result<u64, Error> {
    if source.as_ref().is_empty()
        || destination.as_ref().is_empty()
        || Arc::ptr_eq(&source_store, &destination_store)
            && (source.prefix_matches(&destination) || destination.prefix_matches(&source))
    {
        return Err("restore needs two distinct non-overlapping prefixes".into());
    }
    if destination_store
        .list(Some(&destination))
        .try_next()
        .await?
        .is_some()
    {
        return Err("restore destination is occupied".into());
    }
    let reader = DbReader::builder(source, source_store)
        .with_reader_mode(DbReaderMode::Checkpoint(checkpoint))
        .build()
        .await?;
    let result = async {
        let marker = reader
            .get(crate::storage::FORMAT)
            .await?
            .filter(|marker| crate::storage::known_format(marker))
            .ok_or("unknown Kvslate checkpoint format")?;
        crate::cluster::validate_restore(&reader).await?;
        crate::replication::validate_restore(&reader).await?;
        let target = Db::open(destination, destination_store).await?;
        let copied = copy_rows(&reader, &target, marker).await;
        let closed = target.close().await;
        let count = copied?;
        closed?;
        Ok::<_, Error>(count)
    }
    .await;
    let closed = reader.close().await;
    let count = result?;
    closed?;
    Ok(count)
}

async fn copy_rows(reader: &DbReader, target: &Db, marker: bytes::Bytes) -> Result<u64, Error> {
    let mut pending = WriteBatch::new();
    pending.put(crate::storage::RESTORE_IN_PROGRESS, [1]);
    flush_batch(target, pending).await?;
    let mut rows = reader.scan(..).await?;
    let mut batch = WriteBatch::new();
    let mut count = 0u64;
    let mut bytes = 0;
    let options = PutOptions { ttl: Ttl::NoExpiry };
    while let Some(row) = rows.next().await? {
        if row.key.as_ref() == crate::storage::FORMAT || !crate::changes::is_data_row(&row.key) {
            continue;
        }
        bytes += row.key.len() + row.value.len();
        count += 1;
        batch.put_bytes_with_options(row.key, row.value, &options);
        if bytes >= 4 * 1024 * 1024 || count.is_multiple_of(1024) {
            flush_batch(target, std::mem::take(&mut batch)).await?;
            bytes = 0;
        }
    }
    // A restored database is admissible only after all copied rows are durable.
    if !batch.is_empty() {
        flush_batch(target, batch).await?;
    }
    batch = WriteBatch::new();
    batch.put_with_options(
        crate::storage::FORMAT,
        crate::changes::data_format(marker),
        &options,
    );
    batch.delete(crate::storage::RESTORE_IN_PROGRESS);
    flush_batch(target, batch).await?;
    Ok(count)
}

async fn flush_batch(target: &Db, batch: WriteBatch) -> Result<(), Error> {
    let handle = target.write(batch).await?;
    target.flush().await?;
    handle.await_durable().await?;
    Ok(())
}

pub async fn conditional_create_probe(
    store: Arc<dyn ObjectStore>,
    prefix: Path,
) -> Result<(), Error> {
    let key = prefix.join(format!("conditional-probe-{}", Uuid::new_v4()));
    store
        .put_opts(&key, "first".into(), PutMode::Create.into())
        .await?;
    match store
        .put_opts(&key, "duplicate".into(), PutMode::Create.into())
        .await
    {
        Err(
            slatedb::object_store::Error::AlreadyExists { .. }
            | slatedb::object_store::Error::Precondition { .. },
        ) => {}
        Err(error) => return Err(error.into()),
        Ok(_) => return Err("provider accepted a duplicate conditional create".into()),
    }
    if store.get(&key).await?.bytes().await? != "first" {
        return Err("provider changed a conditionally created object".into());
    }
    Ok(())
}

/// Inventory physical recovery inputs without starting or fencing a writer.
pub async fn inventory(
    store: Arc<dyn ObjectStore>,
    prefix: Path,
) -> Result<serde_json::Value, Error> {
    let mut objects = store.list(Some(&prefix));
    let (mut wal_objects, mut wal_bytes, mut sst_objects, mut sst_bytes, mut metadata_bytes) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    while let Some(object) = objects.try_next().await? {
        let subpath = object
            .location
            .as_ref()
            .strip_prefix(prefix.as_ref())
            .and_then(|path| path.strip_prefix('/'))
            .ok_or("object outside the requested prefix")?;
        match subpath.split('/').next() {
            Some("wal") => {
                wal_objects += 1;
                wal_bytes += object.size;
            }
            Some("compacted") => {
                sst_objects += 1;
                sst_bytes += object.size;
            }
            _ => metadata_bytes += object.size,
        }
    }
    Ok(serde_json::json!({
        "wal_objects": wal_objects, "wal_bytes": wal_bytes,
        "sst_objects": sst_objects, "sst_bytes": sst_bytes, "other_bytes": metadata_bytes,
    }))
}

/// Count durable backlog in one pinned snapshot, off the serving path.
pub async fn inspect_checkpoint(
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    checkpoint: Uuid,
) -> Result<serde_json::Value, Error> {
    let reader = DbReader::builder(prefix, store)
        .with_reader_mode(DbReaderMode::Checkpoint(checkpoint))
        .build()
        .await?;
    let result = inspect_backlog(&reader).await;
    let closed = reader.close().await;
    let result = result?;
    closed?;
    Ok(result)
}

async fn inspect_backlog(reader: &DbReader) -> Result<serde_json::Value, Error> {
    use crate::storage::codec::{
        EXPIRY, FIELD, RETIRED, collection_key, decode_expiry, retired_key,
    };
    let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    let now = i64::try_from(wall.as_millis())?;
    let mut expiry = reader.scan_prefix([EXPIRY], ..).await?;
    let mut expired = 0u64;
    let mut oldest_deadline = None;
    while let Some(row) = expiry.next().await? {
        let (_, deadline, _) = decode_expiry(&row.key)?;
        if deadline >= now {
            break;
        }
        oldest_deadline.get_or_insert(deadline);
        expired += 1;
    }
    let mut jobs = reader.scan_prefix([RETIRED], ..).await?;
    let (mut pending_jobs, mut pending_rows, mut pending_bytes) = (0u64, 0u64, 0u64);
    while let Some(job) = jobs.next().await? {
        pending_jobs += 1;
        let (epoch, key, generation) = retired_key(&job.key)?;
        let mut rows = reader
            .scan_prefix(collection_key(FIELD, epoch, &key, generation), ..)
            .await?;
        while let Some(row) = rows.next().await? {
            pending_rows += 1;
            pending_bytes += (row.key.len() + row.value.len()) as u64;
        }
    }
    Ok(serde_json::json!({
        "checkpoint_observed_unix_ms": now,
        "expired_index_rows": expired,
        "oldest_expiry_lag_ms": oldest_deadline.map_or(0, |deadline| now.saturating_sub(deadline)),
        "retired_jobs": pending_jobs,
        "retired_rows": pending_rows,
        "retired_logical_bytes": pending_bytes,
    }))
}

/// Read the continuation stored in the same checkpoint as its bootstrapped data.
pub async fn checkpoint_position(
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    checkpoint: Uuid,
) -> Result<crate::changes::Position, Error> {
    let reader = DbReader::builder(prefix, store)
        .with_reader_mode(DbReaderMode::Checkpoint(checkpoint))
        .build()
        .await?;
    let position = crate::changes::checkpoint_position(&reader).await;
    reader.close().await?;
    Ok(position?)
}

/// Offline diagnostic used by the wire/recovery tests. Opening the source can
/// fence a live writer, so the caller stops the serving process first.
pub async fn verify_changes(
    store: Arc<dyn ObjectStore>,
    source: Path,
    destination: Path,
) -> Result<u64, Error> {
    if source.as_ref().is_empty()
        || destination.as_ref().is_empty()
        || source.prefix_matches(&destination)
        || destination.prefix_matches(&source)
    {
        return Err("change verification needs distinct non-overlapping prefixes".into());
    }
    if store.list(Some(&destination)).try_next().await?.is_some() {
        return Err("change verification destination is occupied".into());
    }
    let source = Db::open(source, store.clone()).await?;
    let result = async {
        let budget = crate::engine::WORK_BUDGET;
        if source
            .get(crate::storage::FORMAT)
            .await?
            .is_some_and(|marker| marker.contains(&crate::cluster::FORMAT_ID))
        {
            return Err("verifying cluster capture into a standalone prefix is unsupported".into());
        }
        let snapshot = crate::changes::Snapshot::open(&source, budget).await?;
        let target = Db::open(destination, store).await?;
        let result = replay_from_empty(&snapshot, &target).await;
        target.close().await?;
        result
    }
    .await;
    source.close().await?;
    result
}

async fn replay_from_empty(snapshot: &crate::changes::Snapshot, target: &Db) -> Result<u64, Error> {
    use crate::changes::{Position, data_format};
    use crate::storage::FORMAT;
    crate::server::initialize(target).await?;
    let end = snapshot.next();
    let mut cursor = Position { next: 1, ..end };
    let options = PutOptions { ttl: Ttl::NoExpiry };
    while cursor != end {
        for record in snapshot.read(cursor, crate::changes::MAX_BATCH).await? {
            let mut effects = snapshot.effects(record).await?;
            let mut batch = WriteBatch::new();
            while let Some(effect) = effects.next().await? {
                if let Some(value) = effect.value {
                    let value = if effect.key.as_ref() == FORMAT {
                        data_format(value)
                    } else {
                        value
                    };
                    batch.put_bytes_with_options(effect.key, value, &options);
                } else {
                    batch.delete(effect.key);
                }
            }
            target.write(batch).await?;
            cursor.next = record.offset() + 1;
        }
    }
    target.flush().await?;
    let mut expected = snapshot.rows().await?;
    let mut replayed = target.scan(..).await?;
    while let Some(row) = expected.next().await? {
        let actual = replayed.next().await?.ok_or("missing replayed row")?;
        let expected = if row.key.as_ref() == FORMAT {
            data_format(row.value)
        } else {
            row.value
        };
        if row.key != actual.key || expected != actual.value {
            return Err("replayed row differs from source".into());
        }
    }
    if replayed.next().await?.is_some() {
        return Err("unexpected replayed row".into());
    }
    Ok(end.next - 1)
}
