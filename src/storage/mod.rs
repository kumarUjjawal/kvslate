#[cfg(test)]
mod tests;

pub(crate) mod codec;
mod key_count;
pub(crate) use key_count::KeyCounts;
mod random_keys;
pub(crate) use random_keys::Samples;
mod slot_image;
pub(crate) use slot_image::{
    CAUGHT_UP, Delta, FINAL, HiddenSlot, ImageError as SlotImageError, LiveImageError,
    MAX_CHUNK_BYTES, MORE, SlotCounts, SlotCursor, StagePart, delta_progress, export_delta,
    export_slot_chunk, live_image, patch_image,
};

use bytes::Bytes;

use crate::changes::{self, Effects as ChangeEffects};
use slatedb::config::{PutOptions, ReadOptions, ScanOptions, TracingOptions, Ttl};
use slatedb::{Db, DbSnapshot, DbTransaction, IsolationLevel};
use std::collections::HashMap;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::Duration;

pub(crate) use codec::{HashDeadlines, Root, Value, live_hash_count, update_hash_deadline};

pub(crate) const CHUNK_FORMAT_ID: u8 = 23;
pub(crate) const RESTORE_IN_PROGRESS: [u8; 2] = [1, 2];
pub(crate) const FORMAT: [u8; 2] = [1, 0];
const EPOCH_FORMAT: u8 = 10;
const NAMESPACE_FORMAT: u8 = 11;
const HASH_DEADLINE_RECLAIM: u8 = 0x81;
const EPOCH_SEQUENCE: [u8; 2] = [1, 0x10];
const EPOCH_POINTER: [u8; 2] = [1, 0x11];
const RETIRED_EPOCH: [u8; 2] = [1, 0x12];

const NAMESPACES: [u8; 2] = [1, 0x13];
const FUNCTION_CATALOG: [u8; 2] = [1, 0x14];

pub(crate) const NAMESPACE_LIMIT: usize = 128;
pub(crate) const NAMESPACE_NAME_LIMIT: usize = 128;
pub(crate) const NAMESPACE_TOKEN_LIMIT: usize = 256;

pub(crate) struct NamespaceRecord {
    pub(crate) id: u64,
    pub(crate) revision: u64,
    pub(crate) name: Bytes,
    pub(crate) token: Bytes,
}

impl NamespaceRecord {
    fn decode(id: u64, row: Bytes) -> Result<Self, StorageError> {
        let revision = codec::read_u64(row.get(..8).ok_or(StorageError::Format)?)?;
        let length = u16::from_be_bytes(
            row.get(8..10)
                .ok_or(StorageError::Format)?
                .try_into()
                .unwrap(),
        ) as usize;
        let token = row
            .len()
            .checked_sub(10 + length)
            .ok_or(StorageError::Format)?;
        if id < 16
            || revision == 0
            || !(1..=NAMESPACE_NAME_LIMIT).contains(&length)
            || !(1..=NAMESPACE_TOKEN_LIMIT).contains(&token)
        {
            return Err(StorageError::Format);
        }
        Ok(Self {
            id,
            revision,
            name: row.slice(10..10 + length),
            token: row.slice(10 + length..),
        })
    }
}

pub(crate) use codec::STREAM_GROUPS_FORMAT;

pub(crate) type RootChanges = HashMap<(u64, Bytes), bool>;

fn epoch_record(prefix: [u8; 2], id: u64) -> [u8; 10] {
    let mut row = [0; 10];
    row[..2].copy_from_slice(&prefix);
    row[2..].copy_from_slice(&id.to_be_bytes());
    row
}

pub(crate) fn known_format(marker: &[u8]) -> bool {
    if marker.contains(&NAMESPACE_FORMAT) && !marker.contains(&EPOCH_FORMAT) {
        return false;
    }
    if marker.contains(&STREAM_GROUPS_FORMAT) && !marker.contains(&codec::STREAM_FORMAT) {
        return false;
    }
    matches!(marker, [1] | [EPOCH_FORMAT, codec::JSON_FORMAT])
        || (!marker.is_empty()
            && marker.iter().all(|&id| {
                matches!(
                    id,
                    2 | codec::JSON_FORMAT
                        | codec::BLOOM_FORMAT
                        | codec::SORTED_INT_FORMAT
                        | codec::STREAM_FORMAT
                        | codec::TDIGEST_FORMAT
                        | codec::TIMESERIES_FORMAT
                        | EPOCH_FORMAT
                        | NAMESPACE_FORMAT
                        | codec::HASH_FIELD_FORMAT
                        | STREAM_GROUPS_FORMAT
                        | codec::FUNCTION_FORMAT
                        | key_count::FORMAT_ID
                        | key_count::SAMPLE_FORMAT_ID
                        | changes::FORMAT_ID
                        | crate::replication::FORMAT_ID
                        | crate::search::FORMAT_ID
                        | crate::cluster::FORMAT_ID
                        | crate::cluster::TRANSFER_FORMAT_ID
                        | crate::cluster::LIVE_TRANSFER_FORMAT_ID
                        | crate::cluster::LIVE_CHUNKS_FORMAT_ID
                        | crate::cluster::failover::FORMAT_ID
                        | CHUNK_FORMAT_ID
                )
            })
            && marker.windows(2).all(|pair| pair[0] < pair[1]))
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum StorageError {
    #[error(transparent)]
    Slate(#[from] slatedb::Error),
    #[error(transparent)]
    Durability(#[from] crate::DurabilityError),
    #[error("unknown or invalid Kvslate storage format")]
    Format,
    #[error("replica transaction attempted to mutate application rows")]
    ReadOnly,
}

pub(crate) async fn initialize(db: &Db, budget: Duration) -> Result<(), StorageError> {
    let txn = Txn::begin(db)?;
    match txn.inner.get(FORMAT).await? {
        Some(marker) if known_format(&marker) => Ok(()),
        None if txn.inner.scan(..).await?.next().await?.is_none() => {
            txn.put(FORMAT, &[1u8][..])?;
            let seq = txn.commit().await?;
            tokio::time::timeout(budget, db.flush())
                .await
                .map_err(|_| crate::DurabilityError::Timeout)??;
            crate::wait_durable(db.subscribe(), seq, budget).await?;
            Ok(())
        }
        _ => Err(StorageError::Format),
    }
}

#[derive(Default)]
pub(crate) struct ExpiryPage {
    pub(crate) entries: usize,
    pub(crate) oldest_lag_ms: Option<u64>,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub(crate) struct ReclaimPage {
    pub(crate) completed_generation: Option<u64>,
    completed_epoch: bool,
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
}

impl ReclaimPage {
    pub(crate) fn worked(&self) -> bool {
        self.completed_generation.is_some() || self.completed_epoch || self.rows > 0
    }
}

static ROOT_READ_OPTIONS: LazyLock<ReadOptions> = LazyLock::new(|| {
    ReadOptions::default().with_tracing_options(
        crate::point_read_tracing_enabled().then(|| TracingOptions::new("kvslate.point_read")),
    )
});

// Maintenance revisits the heads of these indexes even when there is no work.
static MAINTENANCE_INDEX_SCAN: LazyLock<ScanOptions> =
    LazyLock::new(|| ScanOptions::default().with_cache_blocks(true));

pub(crate) struct PointView(Arc<DbSnapshot>);

impl PointView {
    pub(crate) fn capture(db: &Db) -> Result<Self, StorageError> {
        Ok(Self(db.snapshot()?))
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.0.seq()
    }

    pub(crate) async fn load_live(
        &self,
        epoch: u64,
        key: &[u8],
        now: i64,
    ) -> Result<Option<Root>, StorageError> {
        let row = self
            .0
            .get_with_options(codec::root_key(epoch, key), &ROOT_READ_OPTIONS)
            .await?;
        Ok(decode_root(row)?.filter(|root| root.is_live(now)))
    }
}

fn decode_root(row: Option<Bytes>) -> Result<Option<Root>, StorageError> {
    row.map(Root::decode).transpose()
}

pub(crate) struct Txn {
    inner: DbTransaction,
    captured: Option<Mutex<ChangeEffects>>,
    read_only: bool,
    slot_index: bool,
    cluster_script_rejected: std::sync::atomic::AtomicBool,
    changes: Mutex<RootChanges>,
    key_count_updates: Mutex<key_count::Updates>,
    seed_key_counts: bool,
    key_counts: Option<KeyCounts>,
    staged_key_counts: Mutex<HashMap<u64, Option<key_count::Summary>>>,
    samples: Option<Samples>,
    epoch: AtomicU64,
    new_default_epoch: Mutex<Option<u64>>,
    epoch_format: std::sync::atomic::AtomicBool,
    retired: Mutex<Vec<u64>>,
    ttl_rewrite_bytes: AtomicU64,
    required_formats: AtomicU32,
    search_writes: OnceLock<Box<Mutex<crate::search::Writes>>>,
}

impl Txn {
    pub(crate) fn begin(db: &Db) -> Result<Self, StorageError> {
        Self::begin_capturing(db, false)
    }

    pub(crate) fn begin_capturing(db: &Db, enabled: bool) -> Result<Self, StorageError> {
        Ok(Self {
            inner: db.begin(IsolationLevel::Snapshot)?,
            captured: enabled.then(Mutex::default),
            read_only: false,
            slot_index: false,
            cluster_script_rejected: Default::default(),
            changes: Mutex::default(),
            key_count_updates: Mutex::default(),
            seed_key_counts: false,
            key_counts: None,
            staged_key_counts: Mutex::default(),
            samples: None,
            epoch: AtomicU64::default(),
            new_default_epoch: Mutex::default(),
            epoch_format: std::sync::atomic::AtomicBool::default(),
            retired: Mutex::default(),
            ttl_rewrite_bytes: AtomicU64::default(),
            required_formats: AtomicU32::default(),
            search_writes: OnceLock::new(),
        })
    }

    pub(crate) fn begin_read_only(db: &Db) -> Result<Self, StorageError> {
        let mut txn = Self::begin(db)?;
        txn.read_only = true;
        Ok(txn)
    }

    pub(crate) fn cluster_index_enabled(&self) -> bool {
        self.slot_index
    }

    pub(crate) fn enable_slot_index(&mut self) {
        self.slot_index = true;
    }

    pub(crate) fn reject_cluster_script_key(&self) {
        if self.slot_index {
            self.cluster_script_rejected.store(true, Ordering::Relaxed);
        }
    }

    pub(crate) fn cluster_script_rejected(&self) -> bool {
        self.slot_index && self.cluster_script_rejected.load(Ordering::Relaxed)
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }

    pub(crate) fn set_epoch(&self, epoch: u64) {
        self.epoch.store(epoch, Ordering::Relaxed);
    }

    pub(crate) async fn resolve_epoch(&self, namespace: u64) -> Result<u64, StorageError> {
        Ok(self
            .inner
            .get(epoch_record(EPOCH_POINTER, namespace))
            .await?
            .as_deref()
            .map(codec::read_u64)
            .transpose()?
            .unwrap_or(namespace))
    }

    pub(crate) fn new_default_epoch(&self) -> Option<u64> {
        *self.new_default_epoch.lock().unwrap()
    }

    pub(crate) fn attach_search(&self, writes: crate::search::Writes) {
        self.search_writes
            .get_or_init(|| Box::new(Mutex::new(writes)));
    }

    pub(crate) fn search_activated(&self) -> bool {
        self.required_formats.load(Ordering::Relaxed) & (1 << crate::search::FORMAT_ID) != 0
    }

    pub(crate) async fn search_get(&self, key: Vec<u8>) -> Result<Option<Bytes>, StorageError> {
        Ok(self.inner.get(key).await?)
    }

    pub(crate) async fn search_scan(
        &self,
        prefix: &[u8],
    ) -> Result<crate::search::Scan, StorageError> {
        Ok(crate::search::Scan {
            iterator: self.inner.scan_prefix(prefix, ..).await?,
            prefix_len: prefix.len(),
        })
    }

    pub(crate) async fn search_root_exists(
        &self,
        epoch: u64,
        key: &[u8],
    ) -> Result<bool, StorageError> {
        Ok(self.inner.get(codec::root_key(epoch, key)).await?.is_some())
    }

    pub(crate) fn search_put(
        &self,
        key: Vec<u8>,
        value: impl Into<Bytes>,
    ) -> Result<(), StorageError> {
        self.put(key, value)
    }

    pub(crate) fn search_delete(&self, key: Vec<u8>) -> Result<(), StorageError> {
        self.delete(key)
    }

    pub(crate) async fn read_format(&self) -> Result<bool, StorageError> {
        let marker = self.inner.get(FORMAT).await?.unwrap_or_default();
        self.epoch_format
            .store(marker.contains(&EPOCH_FORMAT), Ordering::Relaxed);
        Ok(marker.contains(&crate::search::FORMAT_ID))
    }

    pub(crate) fn epoch_format(&self) -> bool {
        self.epoch_format.load(Ordering::Relaxed)
    }

    pub(crate) fn use_epoch_format(&self) {
        self.epoch_format.store(true, Ordering::Relaxed);
    }

    pub(crate) fn require_format(&self, format: u8) {
        self.required_formats
            .fetch_or(1 << format, Ordering::Relaxed);
    }

    pub(crate) async fn activate_epoch_format(&self) -> Result<(), StorageError> {
        if !self.epoch_format() {
            self.use_epoch_format();
            self.require_format(EPOCH_FORMAT);
            self.stage_required_formats().await?;
        }
        Ok(())
    }

    pub(crate) async fn allocate_epoch(&self) -> Result<u64, StorageError> {
        let epoch = self
            .inner
            .get(EPOCH_SEQUENCE)
            .await?
            .as_deref()
            .map(codec::read_u64)
            .transpose()?
            .unwrap_or(15)
            .checked_add(1)
            .ok_or(StorageError::Format)?;
        self.activate_epoch_format().await?;
        self.put(EPOCH_SEQUENCE, epoch.to_be_bytes().to_vec())?;
        Ok(epoch)
    }

    pub(crate) async fn rotate_epoch(&self, namespace: u64) -> Result<u64, StorageError> {
        let previous = self.resolve_epoch(namespace).await?;
        let next = self.allocate_epoch().await?;
        self.retire_key_count(previous).await?;
        self.put(epoch_record(RETIRED_EPOCH, previous), Bytes::new())?;
        self.put(
            epoch_record(EPOCH_POINTER, namespace),
            next.to_be_bytes().to_vec(),
        )?;
        if let Some(writes) = self.search_writes.get() {
            writes
                .lock()
                .unwrap()
                .rotate(self, namespace, previous, Some(next))?;
        }
        if namespace == 0 {
            *self.new_default_epoch.lock().unwrap() = Some(next);
        }
        Ok(next)
    }

    pub(crate) async fn namespaces(&self) -> Result<Vec<NamespaceRecord>, StorageError> {
        let mut scan = self.inner.scan_prefix(NAMESPACES, ..).await?;
        let mut namespaces = Vec::new();
        while let Some(row) = scan.next().await? {
            if namespaces.len() == NAMESPACE_LIMIT {
                return Err(StorageError::Format);
            }
            let id = codec::read_u64(&row.key[NAMESPACES.len()..])?;
            namespaces.push(NamespaceRecord::decode(id, row.value)?);
        }
        Ok(namespaces)
    }

    pub(crate) async fn namespace(&self, id: u64) -> Result<Option<NamespaceRecord>, StorageError> {
        self.inner
            .get(epoch_record(NAMESPACES, id))
            .await?
            .map(|row| NamespaceRecord::decode(id, row))
            .transpose()
    }

    pub(crate) async fn put_namespace(&self, record: &NamespaceRecord) -> Result<(), StorageError> {
        let mut bytes = record.revision.to_be_bytes().to_vec();
        bytes.extend_from_slice(&(record.name.len() as u16).to_be_bytes());
        bytes.extend_from_slice(&record.name);
        bytes.extend_from_slice(&record.token);
        self.required_formats.fetch_or(
            (1 << EPOCH_FORMAT) | (1 << NAMESPACE_FORMAT),
            Ordering::Relaxed,
        );
        self.stage_required_formats().await?;
        self.put(epoch_record(NAMESPACES, record.id), bytes)
    }

    pub(crate) async fn delete_namespace(&self, id: u64) -> Result<(), StorageError> {
        let epoch = self.resolve_epoch(id).await?;
        if let Some(writes) = self.search_writes.get() {
            writes.lock().unwrap().rotate(self, id, epoch, None)?;
        }
        self.delete(epoch_record(NAMESPACES, id))?;
        self.delete(epoch_record(FUNCTION_CATALOG, id))?;
        self.delete(epoch_record(EPOCH_POINTER, id))?;
        self.retire_key_count(epoch).await?;
        self.put(epoch_record(RETIRED_EPOCH, epoch), Bytes::new())
    }

    pub(crate) async fn function_catalog(
        &self,
        namespace: u64,
    ) -> Result<Option<Bytes>, StorageError> {
        Ok(self
            .inner
            .get(epoch_record(FUNCTION_CATALOG, namespace))
            .await?)
    }

    pub(crate) fn put_function_catalog(
        &self,
        namespace: u64,
        record: Option<Bytes>,
    ) -> Result<(), StorageError> {
        let key = epoch_record(FUNCTION_CATALOG, namespace);
        if let Some(record) = record {
            self.require_format(codec::FUNCTION_FORMAT);
            self.put(key, record)
        } else {
            self.delete(key)?;
            Ok(())
        }
    }

    pub(crate) async fn get_root(&self, key: &[u8]) -> Result<Option<Root>, StorageError> {
        self.get_root_at(self.epoch(), key).await
    }

    pub(crate) async fn get_root_at(
        &self,
        epoch: u64,
        key: &[u8],
    ) -> Result<Option<Root>, StorageError> {
        decode_root(
            self.inner
                .get_with_options(codec::root_key(epoch, key), &ROOT_READ_OPTIONS)
                .await?,
        )
    }

    pub(crate) async fn load_live(
        &self,
        key: &[u8],
        now: i64,
    ) -> Result<Option<Root>, StorageError> {
        Ok(self.get_root(key).await?.filter(|root| root.is_live(now)))
    }

    pub(crate) fn change_deadline(
        &self,
        key: &[u8],
        root: Root,
        deadline: Option<i64>,
    ) -> Result<(), StorageError> {
        let mut next = root.clone();
        next.deadline = deadline;
        self.replace_root(key, Some(&root), Some(&next))?;
        if let Value::String(value) | Value::Json(value) = root.value {
            self.ttl_rewrite_bytes
                .fetch_add(value.len() as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(crate) fn ttl_rewrite_bytes(&self) -> u64 {
        self.ttl_rewrite_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn replace_root(
        &self,
        key: &[u8],
        previous: Option<&Root>,
        next: Option<&Root>,
    ) -> Result<(), StorageError> {
        self.replace_root_at(self.epoch(), key, previous, next)
    }

    pub(crate) fn replace_root_at(
        &self,
        epoch: u64,
        key: &[u8],
        previous: Option<&Root>,
        next: Option<&Root>,
    ) -> Result<(), StorageError> {
        self.write_root_at(epoch, key, previous, next, true)
    }

    fn write_root_at(
        &self,
        epoch: u64,
        key: &[u8],
        previous: Option<&Root>,
        next: Option<&Root>,
        notify: bool,
    ) -> Result<(), StorageError> {
        if epoch != 0 && next.is_some() && !self.epoch_format() {
            self.use_epoch_format();
            self.required_formats
                .fetch_or(1 << EPOCH_FORMAT, Ordering::Relaxed);
        }
        let expiry = |root: &Root| root.deadline.map(|deadline| (deadline, root.generation()));
        let old_expiry = previous.and_then(expiry);
        let new_expiry = next.and_then(expiry);
        if old_expiry != new_expiry {
            if let Some((deadline, _)) = old_expiry {
                self.delete(codec::expiry_key(epoch, deadline, key))?;
            }
            if let Some((deadline, generation)) = new_expiry {
                self.put(
                    codec::expiry_key(epoch, deadline, key),
                    generation_bytes(generation),
                )?;
            }
        }
        if let Some(previous) = previous
            && let Some(generation) = previous.generation()
            && next.and_then(Root::generation) != Some(generation)
        {
            let job = codec::collection_key(codec::RETIRED, epoch, key, generation);
            let kind = match &previous.value {
                Value::Hash { deadlines, .. } if !deadlines.is_empty() => HASH_DEADLINE_RECLAIM,
                value => value.tag() - 1,
            };
            self.put(job, vec![kind])?;
            self.retired.lock().unwrap().push(generation);
        }
        if notify {
            self.mark_changed_at(epoch, key);
        }
        if previous.is_some() != next.is_some()
            && let Some(writes) = self.search_writes.get()
        {
            writes
                .lock()
                .unwrap()
                .root(self, epoch, key, next.is_some())?;
        }
        if self.slot_index {
            debug_assert_eq!(epoch, 0);
            let mut index = slot_prefix(crate::cluster::slot(key));
            codec::append_component(&mut index, key);
            if let Some(root) = next {
                self.put(index, slot_deadline(root))?;
            } else {
                self.delete(index)?;
            }
        }
        self.record_key_count(epoch, key, previous, next);
        let row = codec::root_key(epoch, key);
        if let Some(root) = next {
            let format = root.value.required_format();
            if format > 1 && previous.is_none_or(|old| old.value.required_format() != format) {
                self.required_formats
                    .fetch_or(1 << format, Ordering::Relaxed);
            }
            self.put(row, root.encode())?;
        } else {
            self.delete(row)?;
        }
        Ok(())
    }

    /// Rewrite a live inline root's internal representation, preserving its format,
    /// deadline, and WATCH revision. Callers must have loaded it in this transaction.
    pub(crate) fn rewrite_root(&self, key: &[u8], root: &Root) -> Result<(), StorageError> {
        if self.read_only {
            return Ok(());
        }
        self.put(codec::root_key(self.epoch(), key), root.encode())
    }

    pub(crate) async fn sweep_expired(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<ExpiryPage, StorageError> {
        let mut end = vec![codec::EXPIRY];
        end.extend_from_slice(&codec::deadline_bytes(now));
        let mut scan = self
            .inner
            .scan_with_options(vec![codec::EXPIRY]..end, &MAINTENANCE_INDEX_SCAN)
            .await?;
        let mut page = ExpiryPage::default();
        while page.entries < limit {
            let Some(row) = scan.next().await? else { break };
            let (epoch, deadline, key) = codec::decode_expiry(&row.key)?;
            page.oldest_lag_ms
                .get_or_insert(now.saturating_sub(deadline) as u64);
            page.entries += 1;
            if row.value.len() != 8 {
                return Err(StorageError::Format);
            }
            if let Some(root) = self.get_root_at(epoch, &key).await?
                && root.deadline == Some(deadline)
                && generation_bytes(root.generation()).as_slice() == row.value.as_ref()
            {
                self.replace_root_at(epoch, &key, Some(&root), None)?;
                self.changes
                    .lock()
                    .unwrap()
                    .insert((epoch, key.into()), true);
            } else {
                self.delete(&row.key)?;
            }
        }
        let fields = self.sweep_expired_fields(now, limit).await?;
        page.entries += fields.entries;
        page.oldest_lag_ms = page.oldest_lag_ms.max(fields.oldest_lag_ms);
        Ok(page)
    }

    async fn sweep_expired_fields(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<ExpiryPage, StorageError> {
        let start = vec![codec::FIELD_EXPIRY];
        let end = if let Some(next_ms) = now.checked_add(1) {
            let mut end = start.clone();
            end.extend_from_slice(&codec::deadline_bytes(next_ms));
            end
        } else {
            vec![codec::FIELD_EXPIRY + 1]
        };
        let mut scan = self
            .inner
            .scan_with_options(start..end, &MAINTENANCE_INDEX_SCAN)
            .await?;
        let mut page = ExpiryPage::default();
        while page.entries < limit {
            let Some(row) = scan.next().await? else { break };
            let entry = codec::decode_field_expiry(&row.key)?;
            page.oldest_lag_ms
                .get_or_insert(now.saturating_sub(entry.deadline) as u64);
            page.entries += 1;
            let previous = self.get_root_at(entry.epoch, &entry.key).await?;
            if let Some(mut next) = previous.clone()
                && let Value::Hash {
                    generation,
                    count,
                    deadlines,
                } = &mut next.value
                && *generation == entry.generation
                && self
                    .hash_field_deadline_at(entry.epoch, &entry.key, *generation, &entry.field)
                    .await?
                    == Some(entry.deadline)
            {
                update_hash_deadline(deadlines, Some(entry.deadline), None)?;
                self.change_hash_field_deadline_at(
                    entry.epoch,
                    &entry.key,
                    *generation,
                    &entry.field,
                    Some(entry.deadline),
                    None,
                )?;
                self.delete(codec::field_key(
                    entry.epoch,
                    &entry.key,
                    *generation,
                    &entry.field,
                ))?;
                *count = count.checked_sub(1).ok_or(StorageError::Format)?;
                let root = (*count > 0).then_some(&next);
                // WATCH records the first deadline that was live at registration.
                self.write_root_at(entry.epoch, &entry.key, previous.as_ref(), root, false)?;
            } else {
                self.delete(&row.key)?;
            }
        }
        Ok(page)
    }

    pub(crate) async fn allocate_generation(&self) -> Result<u64, StorageError> {
        let previous = self.inner.get(codec::GENERATION).await?;
        let generation = previous
            .as_deref()
            .map(codec::read_u64)
            .transpose()?
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(StorageError::Format)?;
        self.put(codec::GENERATION, generation.to_be_bytes().to_vec())?;
        Ok(generation)
    }

    pub(crate) async fn get_field(
        &self,
        key: &[u8],
        generation: u64,
        field: &[u8],
    ) -> Result<Option<Bytes>, StorageError> {
        let value = self
            .inner
            .get(codec::field_key(self.epoch(), key, generation, field))
            .await?;
        if value
            .as_ref()
            .is_some_and(|value| value.len() > codec::MAX_VALUE)
        {
            return Err(StorageError::Format);
        }
        Ok(value)
    }

    pub(crate) async fn hash_field_deadline(
        &self,
        key: &[u8],
        generation: u64,
        field: &[u8],
    ) -> Result<Option<i64>, StorageError> {
        self.hash_field_deadline_at(self.epoch(), key, generation, field)
            .await
    }

    async fn hash_field_deadline_at(
        &self,
        epoch: u64,
        key: &[u8],
        generation: u64,
        field: &[u8],
    ) -> Result<Option<i64>, StorageError> {
        self.inner
            .get(codec::field_deadline_key(epoch, key, generation, field))
            .await?
            .as_deref()
            .map(|bytes| {
                let deadline = codec::read_u64(bytes)? as i64;
                (deadline > 0)
                    .then_some(deadline)
                    .ok_or(StorageError::Format)
            })
            .transpose()
    }

    pub(crate) async fn get_live_hash_field(
        &self,
        key: &[u8],
        generation: u64,
        field: &[u8],
        now: i64,
    ) -> Result<Option<Bytes>, StorageError> {
        if self
            .hash_field_deadline(key, generation, field)
            .await?
            .is_some_and(|deadline| deadline <= now)
        {
            return Ok(None);
        }
        self.get_field(key, generation, field).await
    }

    pub(crate) fn change_hash_field_deadline(
        &self,
        key: &[u8],
        generation: u64,
        field: &[u8],
        old: Option<i64>,
        new: Option<i64>,
    ) -> Result<(), StorageError> {
        self.change_hash_field_deadline_at(self.epoch(), key, generation, field, old, new)
    }

    fn change_hash_field_deadline_at(
        &self,
        epoch: u64,
        key: &[u8],
        generation: u64,
        field: &[u8],
        old: Option<i64>,
        new: Option<i64>,
    ) -> Result<(), StorageError> {
        if old == new {
            return Ok(());
        }
        if let Some(old) = old {
            self.delete(codec::field_expiry_key(epoch, old, key, generation, field))?;
        }
        let row = codec::field_deadline_key(epoch, key, generation, field);
        if let Some(new) = new {
            self.put(row, new.to_be_bytes().to_vec())?;
            self.put(
                codec::field_expiry_key(epoch, new, key, generation, field),
                Bytes::new(),
            )?;
        } else {
            self.delete(row)?;
        }
        Ok(())
    }

    pub(crate) fn put_field(
        &self,
        key: &[u8],
        generation: u64,
        field: &[u8],
        value: Bytes,
    ) -> Result<(), StorageError> {
        self.put(
            codec::field_key(self.epoch(), key, generation, field),
            value,
        )
    }

    pub(crate) fn delete_field(
        &self,
        key: &[u8],
        generation: u64,
        field: &[u8],
    ) -> Result<(), StorageError> {
        self.delete(codec::field_key(self.epoch(), key, generation, field))
    }

    pub(crate) async fn scan_fields(
        &self,
        key: &[u8],
        generation: u64,
    ) -> Result<FieldScan, StorageError> {
        let prefix = codec::collection_key(codec::FIELD, self.epoch(), key, generation);
        let iter = self.inner.scan_prefix(&prefix, ..).await?;
        Ok(FieldScan { iter, prefix })
    }

    pub(crate) async fn slot_keys(
        &self,
        slot: u16,
        count: Option<usize>,
        now: i64,
        scan_slots: &tokio::sync::Semaphore,
    ) -> Result<crate::resp::Reply, StorageError> {
        use crate::resp::{MAX_REPLY, Reply};

        let mut keys = Vec::new();
        if count == Some(0) || self.hidden_slot(slot).await?.is_some() {
            return Ok(count.map_or(Reply::Integer(0), |_| Reply::Array(keys)));
        }
        let prefix = slot_prefix(slot);
        let options = ScanOptions::default().with_read_ahead_bytes(32 * 1024);
        let mut scan = self
            .inner
            .scan_prefix_with_options(prefix.as_slice(), .., &options)
            .await?;
        let mut live = 0;
        let mut bytes = 16;
        let mut examined = 0;
        let mut _permit = None;
        while let Some(row) = scan.next().await? {
            if examined == 128 {
                _permit = Some(
                    scan_slots
                        .acquire()
                        .await
                        .expect("key scan slots remain open"),
                );
            }
            examined += 1;
            if !row.value.is_empty()
                && now
                    > i64::from_be_bytes(
                        row.value
                            .as_ref()
                            .try_into()
                            .map_err(|_| StorageError::Format)?,
                    )
            {
                continue;
            }
            live += 1;
            if let Some(count) = count {
                let (key, tail) = codec::decode_component(&row.key[prefix.len()..])?;
                if !tail.is_empty() {
                    return Err(StorageError::Format);
                }
                let digits = key.len().max(1).ilog10() as usize + 1;
                bytes += key.len() + digits + 5;
                if bytes > MAX_REPLY {
                    break;
                }
                keys.push(Reply::bulk(key));
                if keys.len() == count {
                    break;
                }
            }
        }
        Ok(count.map_or(Reply::Integer(live), |_| Reply::Array(keys)))
    }

    pub(crate) async fn scan_roots(
        &self,
        after: Option<&[u8]>,
    ) -> Result<Components, StorageError> {
        self.scan_epoch_roots(self.epoch(), after).await
    }

    async fn scan_epoch_roots(
        &self,
        epoch: u64,
        after: Option<&[u8]>,
    ) -> Result<Components, StorageError> {
        self.scan_components(codec::row_prefix(codec::ROOT, epoch), after)
            .await
    }

    pub(crate) async fn scan_field_range(
        &self,
        key: &[u8],
        generation: u64,
        first: &[u8],
        last: &[u8],
        reverse: bool,
    ) -> Result<FieldScan, StorageError> {
        let prefix = codec::collection_key(codec::FIELD, self.epoch(), key, generation);
        let mut start = Vec::new();
        let mut end = Vec::new();
        codec::append_component(&mut start, first);
        codec::append_component(&mut end, last);
        let options = ScanOptions {
            order: if reverse {
                slatedb::IterationOrder::Descending
            } else {
                slatedb::IterationOrder::Ascending
            },
            ..Default::default()
        };
        let iter = self
            .inner
            .scan_prefix_with_options(&prefix, (Included(start), Included(end)), &options)
            .await?;
        Ok(FieldScan { iter, prefix })
    }

    async fn scan_components(
        &self,
        prefix: Vec<u8>,
        after: Option<&[u8]>,
    ) -> Result<Components, StorageError> {
        let start = after.map_or(Unbounded, Excluded);
        let iterator = self.inner.scan_prefix(&prefix, (start, Unbounded)).await?;
        Ok(Components {
            iterator,
            prefix_len: prefix.len(),
        })
    }

    pub(crate) async fn scan_hash_components(
        &self,
        key: &[u8],
        generation: u64,
        after: Option<&[u8]>,
    ) -> Result<Components, StorageError> {
        self.scan_components(
            codec::collection_key(codec::FIELD, self.epoch(), key, generation),
            after,
        )
        .await
    }

    pub(crate) async fn scan_sorted_members(
        &self,
        key: &[u8],
        generation: u64,
        after: Option<&[u8]>,
    ) -> Result<Components, StorageError> {
        let mut prefix = codec::collection_key(codec::FIELD, self.epoch(), key, generation);
        prefix.push(b'm');
        self.scan_components(prefix, after).await
    }

    pub(crate) async fn sorted_index(
        &self,
        key: &[u8],
        generation: u64,
        reverse: bool,
    ) -> Result<Components, StorageError> {
        let mut prefix = codec::collection_key(codec::FIELD, self.epoch(), key, generation);
        let prefix_len = prefix.len();
        prefix.push(b's');
        let iterator = self
            .inner
            .scan_prefix_with_options(
                &prefix,
                ..,
                &slatedb::config::ScanOptions {
                    order: if reverse {
                        slatedb::IterationOrder::Descending
                    } else {
                        slatedb::IterationOrder::Ascending
                    },
                    ..Default::default()
                },
            )
            .await?;
        Ok(Components {
            iterator,
            prefix_len,
        })
    }

    pub(crate) async fn stream_entries(
        &self,
        key: &[u8],
        generation: u64,
        bounds: crate::command::streams::IdRange,
        reverse: bool,
    ) -> Result<Components, StorageError> {
        let mut prefix = codec::collection_key(codec::FIELD, self.epoch(), key, generation);
        prefix.push(crate::streams::ENTRY_ROW);
        let encode = |id: crate::streams::Id| {
            let mut component = Vec::new();
            codec::append_component(&mut component, &id.bytes());
            component
        };
        let iterator = self
            .inner
            .scan_prefix_with_options(
                &prefix,
                (bounds.0.map(encode), bounds.1.map(encode)),
                &ScanOptions {
                    order: if reverse {
                        slatedb::IterationOrder::Descending
                    } else {
                        slatedb::IterationOrder::Ascending
                    },
                    ..Default::default()
                },
            )
            .await?;
        Ok(Components {
            iterator,
            prefix_len: prefix.len(),
        })
    }

    pub(crate) async fn live_record_bytes(
        &self,
        key: &[u8],
        root: &Root,
        rows: u64,
        now: i64,
        byte_limit: usize,
    ) -> Result<Option<usize>, StorageError> {
        let mut bytes = codec::root_key(self.epoch(), key).len() + root.encode().len();
        if bytes > byte_limit {
            return Ok(None);
        }
        if let Some(generation) = root.generation() {
            let prefix = codec::collection_key(codec::FIELD, self.epoch(), key, generation);
            let mut children = self.inner.scan_prefix(&prefix, ..).await?;
            let (physical_count, timed) = match &root.value {
                Value::Hash {
                    count, deadlines, ..
                } => (*count, !deadlines.is_empty()),
                _ => (rows, false),
            };
            for _ in 0..physical_count {
                let row = children.next().await?.ok_or(StorageError::Format)?;
                if timed {
                    let (field, _) = codec::decode_component(&row.key[prefix.len()..])?;
                    if let Some(deadline) =
                        self.hash_field_deadline(key, generation, &field).await?
                    {
                        if deadline <= now {
                            continue;
                        }
                        bytes += codec::field_deadline_key(self.epoch(), key, generation, &field)
                            .len()
                            + 8;
                        bytes += codec::field_expiry_key(
                            self.epoch(),
                            deadline,
                            key,
                            generation,
                            &field,
                        )
                        .len();
                    }
                }
                bytes += row.key.len() + row.value.len();
                if bytes > byte_limit {
                    return Ok(None);
                }
            }
        }
        Ok(Some(bytes))
    }

    /// Visit at most one retired generation per tick and persist its exclusive cursor.
    pub(crate) async fn reclaim_page(&self, limit: usize) -> Result<ReclaimPage, StorageError> {
        let mut jobs = self
            .inner
            .scan_prefix_with_options([codec::RETIRED], .., &MAINTENANCE_INDEX_SCAN)
            .await?;
        let Some(job) = jobs.next().await? else {
            return self.reclaim_epoch(limit).await;
        };
        let (epoch, key, generation) = codec::retired_key(&job.key)?;
        if self
            .get_root_at(epoch, &key)
            .await?
            .and_then(|root| root.generation())
            == Some(generation)
        {
            return Err(StorageError::Format);
        }
        let prefix = codec::collection_key(codec::FIELD, epoch, &key, generation);
        let Some((&kind @ (1..=4 | 6..=8 | HASH_DEADLINE_RECLAIM), resume)) =
            job.value.split_first()
        else {
            return Err(StorageError::Format);
        };
        let mut fields = if resume.is_empty() {
            self.inner.scan_prefix(&prefix, ..).await?
        } else {
            let suffix = resume
                .strip_prefix(prefix.as_slice())
                .ok_or(StorageError::Format)?;
            let (_, tail) = codec::decode_component(suffix)?;
            if !tail.is_empty() {
                return Err(StorageError::Format);
            }
            self.inner
                .scan_prefix(&prefix, (Excluded(suffix), Unbounded))
                .await?
        };
        let mut page = ReclaimPage::default();
        let mut last = Vec::new();
        while page.rows < limit as u64 {
            let Some(row) = fields.next().await? else {
                self.delete(&job.key)?;
                page.completed_generation = Some(generation);
                return Ok(page);
            };
            if kind == HASH_DEADLINE_RECLAIM {
                let suffix = row
                    .key
                    .strip_prefix(prefix.as_slice())
                    .ok_or(StorageError::Format)?;
                let (field, _) = codec::decode_component(suffix)?;
                let deadline = self
                    .hash_field_deadline_at(epoch, &key, generation, &field)
                    .await?;
                self.change_hash_field_deadline_at(
                    epoch, &key, generation, &field, deadline, None,
                )?;
            }
            self.delete(&row.key)?;
            last.clear();
            last.extend_from_slice(&row.key);
            page.bytes += (row.key.len() + row.value.len()) as u64;
            page.rows += 1;
        }
        let mut marker = vec![kind];
        marker.extend_from_slice(&last);
        self.put(&job.key, marker)?;
        Ok(page)
    }

    async fn reclaim_epoch(&self, limit: usize) -> Result<ReclaimPage, StorageError> {
        let mut jobs = self
            .inner
            .scan_prefix_with_options(RETIRED_EPOCH, .., &MAINTENANCE_INDEX_SCAN)
            .await?;
        let Some(job) = jobs.next().await? else {
            return Ok(ReclaimPage::default());
        };
        let epoch = codec::read_u64(&job.key[RETIRED_EPOCH.len()..])?;
        let prefix = codec::row_prefix(codec::ROOT, epoch);
        let prefix_len = prefix.len();
        let mut rows = self.scan_components(prefix, None).await?;
        let mut page = ReclaimPage::default();
        while page.rows < limit as u64 && page.bytes < crate::resp::MAX_REPLY as u64 {
            let Some((key, suffix, value)) = rows.next().await? else {
                self.finish_key_count(epoch).await?;
                self.delete(&job.key)?;
                page.completed_epoch = true;
                break;
            };
            page.rows += 1;
            page.bytes += (prefix_len + suffix.len() + value.len()) as u64;
            self.replace_root_at(epoch, &key, Some(&Root::decode(value)?), None)?;
        }
        Ok(page)
    }

    pub(crate) fn raw(&self) -> &DbTransaction {
        &self.inner
    }

    pub(crate) fn put_cluster_record(&self, key: &[u8], value: Bytes) -> Result<(), StorageError> {
        Ok(self.inner.put_bytes_with_options(
            Bytes::copy_from_slice(key),
            value,
            &PutOptions { ttl: Ttl::NoExpiry },
        )?)
    }

    pub(crate) fn delete_cluster_record(&self, key: &[u8]) -> Result<(), StorageError> {
        Ok(self.inner.delete(key)?)
    }

    pub(crate) fn raw_put(&self, key: impl AsRef<[u8]>, value: Bytes) -> Result<(), StorageError> {
        self.put(key, value)
    }

    pub(crate) fn raw_delete(&self, key: &[u8]) -> Result<(), StorageError> {
        self.delete(key)
    }

    fn put(&self, key: impl AsRef<[u8]>, value: impl Into<Bytes>) -> Result<(), StorageError> {
        if self.read_only {
            return Err(StorageError::ReadOnly);
        }
        let key = Bytes::copy_from_slice(key.as_ref());
        let value = value.into();
        if let Some(effects) = &self.captured {
            effects
                .lock()
                .unwrap()
                .insert(key.clone(), Some(value.clone()));
        }
        Ok(self
            .inner
            .put_bytes_with_options(key, value, &PutOptions { ttl: Ttl::NoExpiry })?)
    }

    fn delete(&self, key: impl AsRef<[u8]>) -> Result<(), StorageError> {
        if self.read_only {
            return Err(StorageError::ReadOnly);
        }
        if let Some(effects) = &self.captured {
            effects
                .lock()
                .unwrap()
                .insert(Bytes::copy_from_slice(key.as_ref()), None);
        }
        Ok(self.inner.delete(key)?)
    }

    pub(crate) async fn configure_capture(&self, enabled: bool) -> Result<bool, StorageError> {
        let configured = changes::configure(&self.inner, enabled).await?;
        if enabled {
            self.require_format(changes::FORMAT_ID);
        }
        Ok(configured)
    }

    pub(crate) async fn trim_capture(
        &self,
        now: i64,
        keep_window: bool,
    ) -> Result<(), StorageError> {
        changes::trim(&self.inner, now, keep_window).await
    }

    pub(crate) async fn change_diagnostic(
        &self,
        request: changes::Request,
        now: i64,
    ) -> Result<crate::resp::Reply, StorageError> {
        changes::diagnostic(&self.inner, request, now).await
    }

    pub(crate) fn mark_changed(&self, key: &[u8]) {
        self.mark_changed_at(self.epoch(), key);
    }

    fn mark_changed_at(&self, epoch: u64, key: &[u8]) {
        self.changes
            .lock()
            .unwrap()
            .insert((epoch, Bytes::copy_from_slice(key)), false);
    }

    pub(crate) fn take_changes(&self) -> RootChanges {
        std::mem::take(&mut *self.changes.lock().unwrap())
    }

    pub(crate) fn take_retirements(&self) -> Vec<u64> {
        std::mem::take(&mut *self.retired.lock().unwrap())
    }

    pub(crate) fn snapshot_seq(&self) -> u64 {
        self.inner.seqnum()
    }

    async fn stage_required_formats(&self) -> Result<(), StorageError> {
        let requested = self.required_formats.load(Ordering::Relaxed);
        if requested != 0 {
            let marker = self.inner.get(FORMAT).await?;
            let active = match marker.as_deref() {
                Some(marker) if known_format(marker) => {
                    marker.iter().fold(0u32, |bits, id| bits | (1 << id))
                }
                None => 0,
                _ => return Err(StorageError::Format),
            };
            // Any later layout also supports baseline collections. All other
            // activated IDs must be preserved in order-independent upgrades.
            let combined = requested | active;
            let mut markers = (if combined >= 1 << 3 { 3 } else { 2 }..u32::BITS as u8)
                .filter(|id| combined & (1 << id) != 0)
                .collect::<Vec<_>>();
            // Preserve the JSON/epoch pair written by the first JSON release.
            if markers == [codec::JSON_FORMAT, EPOCH_FORMAT] {
                markers.reverse();
            }
            if marker.as_deref() != Some(&markers) {
                self.put(FORMAT, markers)?;
            }
        }
        Ok(())
    }

    pub(crate) async fn commit(self) -> Result<u64, StorageError> {
        self.commit_at(0).await
    }

    pub(crate) async fn commit_at(self, now: i64) -> Result<u64, StorageError> {
        Ok(self.commit_with_position(now).await?.0)
    }

    pub(crate) async fn commit_with_position(
        mut self,
        now: i64,
    ) -> Result<(u64, Option<changes::Position>), StorageError> {
        self.stage_key_counts().await?;
        self.stage_required_formats().await?;
        let position = if let Some(effects) = self.captured.take() {
            changes::append(&self.inner, effects.into_inner().unwrap(), now).await?
        } else {
            None
        };
        let snapshot = self.inner.seqnum();
        let sequence = self
            .inner
            .commit()
            .await?
            .map_or(snapshot, |commit| commit.seqnum());
        // The ordered engine may use this summary for its next transaction.
        // Publication still waits for the commit sequence to become durable.
        if let Some(counts) = self.key_counts {
            counts.publish(self.staged_key_counts.into_inner().unwrap());
        }
        Ok((sequence, position))
    }
}

fn slot_prefix(slot: u16) -> Vec<u8> {
    let [high, low] = slot.to_be_bytes();
    vec![crate::cluster::SLOT_INDEX, high, low]
}

fn slot_deadline(root: &Root) -> Bytes {
    let field_deadline = match &root.value {
        Value::Hash {
            count, deadlines, ..
        } if deadlines.values().sum::<u64>() == *count => deadlines
            .last_key_value()
            .map(|(deadline, _)| deadline.saturating_sub(1)),
        _ => None,
    };
    root.deadline
        .into_iter()
        .chain(field_deadline)
        .min()
        .map_or_else(Bytes::new, |deadline| {
            Bytes::copy_from_slice(&deadline.to_be_bytes())
        })
}

pub(crate) struct Components {
    iterator: slatedb::DbIterator,
    prefix_len: usize,
}

impl Components {
    pub(crate) async fn next(&mut self) -> Result<Option<(Bytes, Bytes, Bytes)>, StorageError> {
        let Some(row) = self.iterator.next().await? else {
            return Ok(None);
        };
        let suffix = row.key.slice(self.prefix_len..);
        let (component, tail) = codec::decode_component(&suffix)?;
        if !tail.is_empty() {
            return Err(StorageError::Format);
        }
        Ok(Some((component.into(), suffix, row.value)))
    }
}

pub(crate) struct FieldScan {
    iter: slatedb::DbIterator,
    prefix: Vec<u8>,
}

impl FieldScan {
    pub(crate) async fn next(&mut self) -> Result<Option<(Bytes, Bytes)>, StorageError> {
        let Some(row) = self.iter.next().await? else {
            return Ok(None);
        };
        let suffix = row
            .key
            .strip_prefix(self.prefix.as_slice())
            .ok_or(StorageError::Format)?;
        let (field, tail) = codec::decode_component(suffix)?;
        if !tail.is_empty() || row.value.len() > codec::MAX_VALUE {
            return Err(StorageError::Format);
        }
        Ok(Some((field.into(), row.value)))
    }
}

fn generation_bytes(generation: Option<u64>) -> Vec<u8> {
    generation.unwrap_or(0).to_be_bytes().to_vec()
}

#[cfg(feature = "fuzzing")]
pub(crate) fn fuzz_records(input: &[u8]) {
    if let Ok(root) = Root::decode(Bytes::copy_from_slice(input)) {
        assert_eq!(root.encode(), input);
    }
    if let Ok((component, tail)) = codec::decode_component(input) {
        let mut expected = Vec::new();
        codec::append_component(&mut expected, &component);
        expected.extend_from_slice(tail);
        assert_eq!(expected, input);
    }
    if let Ok((epoch, deadline, key)) = codec::decode_expiry(input) {
        assert_eq!(codec::expiry_key(epoch, deadline, &key), input);
    }
    if let Ok((epoch, key, generation)) = codec::retired_key(input) {
        assert_eq!(
            codec::collection_key(codec::RETIRED, epoch, &key, generation),
            input
        );
    }
}
