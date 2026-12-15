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

type Error = Box<dyn std::error::Error + Send + Sync>;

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
        Ok::<_, Error>(
            db.create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
                .await?
                .id,
        )
    }
    .await;
    let closed = db.close().await;
    let id = result?;
    closed?;
    Ok(id)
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
        if row.key.as_ref() == crate::storage::FORMAT {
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
    batch.put_with_options(crate::storage::FORMAT, marker, &options);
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
