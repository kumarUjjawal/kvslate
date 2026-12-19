use bytes::Bytes;
use slatedb::{DbIterator, config::ScanOptions};
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::{Arc, LazyLock, Mutex};

use super::{HiddenSlot, Root, StorageError, Txn, codec};
use crate::resp::MAX_REPLY;

const SAMPLE: u8 = 0x11;
const SAMPLE_ROWS: u64 = 64;
static KEY_NAMES_SCAN: LazyLock<ScanOptions> =
    LazyLock::new(|| ScanOptions::default().with_cache_blocks(false));
type Position = (bool, Bytes);

#[derive(Clone, Default)]
pub(crate) struct Samples(Arc<Mutex<HashMap<u64, Position>>>);

impl Samples {
    fn position(&self, epoch: u64, indexed: bool) -> Option<Bytes> {
        self.0
            .lock()
            .unwrap()
            .get(&epoch)
            .filter(|(mode, _)| *mode == indexed)
            .map(|(_, position)| position.clone())
    }

    fn advance(&self, epoch: u64, indexed: bool, position: Bytes) {
        let mut positions = self.0.lock().unwrap();
        positions.remove(&epoch);
        if positions.len() >= 144
            || positions.values().map(|(_, p)| p.len()).sum::<usize>() + position.len() > MAX_REPLY
        {
            positions.clear();
        }
        if position.len() <= MAX_REPLY {
            positions.insert(epoch, (indexed, Bytes::copy_from_slice(&position)));
        }
    }
}

fn sample_key(epoch: u64, key: &[u8], visible_through: i64) -> Vec<u8> {
    let mut row = codec::row_prefix(SAMPLE, epoch);
    row.extend_from_slice(&codec::deadline_bytes(visible_through));
    codec::append_component(&mut row, key);
    row
}

impl Txn {
    pub(crate) fn attach_samples(&mut self, samples: Samples) {
        self.samples = Some(samples);
    }

    pub(super) fn change_sample_index(
        &self,
        epoch: u64,
        key: &[u8],
        previous: Option<i64>,
        next: Option<i64>,
    ) -> Result<(), StorageError> {
        if previous != next {
            if let Some(deadline) = previous {
                self.delete(sample_key(epoch, key, deadline))?;
            }
            if let Some(deadline) = next {
                self.put(sample_key(epoch, key, deadline), Bytes::new())?;
            }
        }
        Ok(())
    }

    pub(crate) async fn random_key(
        &self,
        epoch: u64,
        now: i64,
    ) -> Result<Option<Bytes>, StorageError> {
        let hidden = if self.slot_index {
            self.hidden_slots().await?
        } else {
            Vec::new()
        };
        if self.slot_visibility_has_no_keys(epoch, &hidden).await? {
            return Ok(None);
        }
        let indexed = self.sample_ready(epoch).await?;
        let from = codec::deadline_bytes(now);
        let start = if indexed {
            Included(from.as_slice())
        } else {
            Unbounded
        };
        let cursor = self
            .samples
            .as_ref()
            .and_then(|samples| samples.position(epoch, indexed));
        let cursor = cursor
            .as_deref()
            .filter(|position| !indexed || *position >= from.as_slice());
        let prefix = codec::row_prefix(if indexed { SAMPLE } else { codec::ROOT }, epoch);
        let mut last = None;
        let mut selected = None;
        let mut examined = 0;
        let mut sample = 0u64;
        let mut bytes = 0;
        let random = RandomState::new();
        let first = (cursor.map_or(start, Excluded), Unbounded);
        let wrap = cursor.map(|position| (start, Included(position)));
        for range in Some(first).into_iter().chain(wrap) {
            if examined == SAMPLE_ROWS || bytes >= MAX_REPLY {
                break;
            }
            let mut rows = self
                .inner
                .scan_prefix_with_options(&prefix, range, &super::MAINTENANCE_INDEX_SCAN)
                .await?;
            while examined < SAMPLE_ROWS && bytes < MAX_REPLY {
                let Some(row) = rows.next().await? else { break };
                examined += 1;
                bytes += row.key.len() + row.value.len();
                let suffix = row.key.slice(prefix.len()..);
                let eligible = indexed || Root::decode(row.value)?.is_live(now);
                if eligible {
                    let name = sample_name(&suffix, indexed)?;
                    if !hidden.iter().any(|hidden| hidden.contains(&name)) {
                        sample += 1;
                        if random.hash_one(sample).is_multiple_of(sample) {
                            selected = Some(name);
                        }
                    }
                }
                last = Some(suffix);
            }
        }
        if let Some(samples) = &self.samples
            && let Some(last) = last
        {
            samples.advance(epoch, indexed, last);
        }
        Ok(selected)
    }
}

// The indexed path reads names and visibility bounds without loading root values.
pub(crate) struct KeyNames {
    rows: Option<DbIterator>,
    prefix_len: usize,
    indexed: bool,
    now: i64,
    hidden: Vec<HiddenSlot>,
}

impl Txn {
    pub(crate) async fn scan_key_names(&self, now: i64) -> Result<KeyNames, StorageError> {
        let epoch = self.epoch();
        let hidden = if self.slot_index {
            self.hidden_slots().await?
        } else {
            Vec::new()
        };
        if self.slot_visibility_has_no_keys(epoch, &hidden).await? {
            return Ok(KeyNames {
                rows: None,
                prefix_len: 0,
                indexed: false,
                now,
                hidden,
            });
        }
        let indexed = self.sample_index_exists(epoch).await?;
        let prefix = codec::row_prefix(if indexed { SAMPLE } else { codec::ROOT }, epoch);
        let from = codec::deadline_bytes(now);
        let start = if indexed {
            Included(from.as_slice())
        } else {
            Unbounded
        };
        let rows = self
            .inner
            .scan_prefix_with_options(&prefix, (start, Unbounded), &KEY_NAMES_SCAN)
            .await?;
        Ok(KeyNames {
            rows: Some(rows),
            prefix_len: prefix.len(),
            indexed,
            now,
            hidden,
        })
    }
}

impl KeyNames {
    pub(crate) async fn next(&mut self) -> Result<Option<(Option<Bytes>, usize)>, StorageError> {
        let Some(rows) = &mut self.rows else {
            return Ok(None);
        };
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let bytes = row.key.len() + row.value.len();
        let key = if self.indexed || Root::decode(row.value)?.is_live(self.now) {
            let name = sample_name(&row.key[self.prefix_len..], self.indexed)?;
            (!self.hidden.iter().any(|hidden| hidden.contains(&name))).then_some(name)
        } else {
            None
        };
        Ok(Some((key, bytes)))
    }
}

fn sample_name(suffix: &[u8], indexed: bool) -> Result<Bytes, StorageError> {
    let encoded = suffix
        .get(if indexed { 8 } else { 0 }..)
        .ok_or(StorageError::Format)?;
    let (key, tail) = codec::decode_component(encoded)?;
    if !tail.is_empty() {
        return Err(StorageError::Format);
    }
    Ok(key.into())
}
