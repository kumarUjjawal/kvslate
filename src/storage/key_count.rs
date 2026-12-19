use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use super::{FORMAT, Root, StorageError, Txn, Value, codec, epoch_record};
use crate::resp::MAX_REPLY;

pub(super) const FORMAT_ID: u8 = 21;
pub(super) const SAMPLE_FORMAT_ID: u8 = 22;
const COUNTS: [u8; 2] = [1, 0x1a];
const BUILDS: [u8; 2] = [1, 0x1b];
const PAGE_ROWS: usize = 1024;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Count {
    pub(crate) keys: i64,
    pub(crate) expires: i64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Presence {
    expiring: bool,
    visible_through: i64,
}

impl Presence {
    fn of(root: &Root) -> Self {
        let mut visible_through = root.deadline.unwrap_or(i64::MAX);
        if let Value::Hash {
            count, deadlines, ..
        } = &root.value
            && let Some((&last, _)) = deadlines.last_key_value()
            && deadlines.values().sum::<u64>() == *count
        {
            visible_through = visible_through.min(last.saturating_sub(1));
        }
        Self {
            expiring: root.deadline.is_some(),
            visible_through,
        }
    }
}

type Changes = HashMap<Bytes, (Option<Presence>, Option<Presence>)>;
#[derive(Default)]
pub(super) struct Updates(HashMap<u64, Changes>);

impl Count {
    fn adjust(&mut self, before: Option<Presence>, after: Option<Presence>) {
        self.keys += i64::from(after.is_some()) - i64::from(before.is_some());
        self.expires += i64::from(after.is_some_and(|root| root.expiring))
            - i64::from(before.is_some_and(|root| root.expiring));
    }
}

#[derive(Clone, Copy)]
enum Layout {
    Count,
    BuildCount,
    Indexed,
    BuildIndex,
    BuildBoth,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BuildStep {
    Initial,
    Continue,
    LargeOnly,
}

#[derive(Clone)]
pub(super) struct Summary {
    count: Count,
    layout: Layout,
    cursor: Bytes,
}

#[derive(Clone, Default)]
pub(crate) struct KeyCounts(Arc<Mutex<HashMap<u64, Summary>>>);

impl KeyCounts {
    pub(crate) fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    fn get(&self, epoch: u64) -> Option<Summary> {
        self.0.lock().unwrap().get(&epoch).cloned()
    }

    pub(super) fn publish(&self, staged: HashMap<u64, Option<Summary>>) {
        let mut counts = self.0.lock().unwrap();
        for (epoch, summary) in staged {
            match summary {
                Some(summary) if summary.complete() => {
                    if counts.len() >= 144 && !counts.contains_key(&epoch) {
                        counts.clear();
                    }
                    counts.insert(epoch, summary);
                }
                _ => {
                    counts.remove(&epoch);
                }
            }
        }
    }
}

impl Summary {
    fn decode(value: Bytes) -> Result<Self, StorageError> {
        let keys = codec::read_u64(value.get(..8).ok_or(StorageError::Format)?)?;
        let keys = i64::try_from(keys).map_err(|_| StorageError::Format)?;
        let expires = codec::read_u64(value.get(8..16).ok_or(StorageError::Format)?)?;
        if expires > keys as u64 {
            return Err(StorageError::Format);
        }
        let (layout, cursor) = match value.get(16) {
            None => (Layout::Count, Bytes::new()),
            Some(1) => (Layout::BuildCount, value.slice(17..)),
            Some(2) if value.len() == 17 => (Layout::Indexed, Bytes::new()),
            Some(3) => (Layout::BuildIndex, value.slice(17..)),
            Some(4) => (Layout::BuildBoth, value.slice(17..)),
            _ => return Err(StorageError::Format),
        };
        Ok(Self {
            count: Count {
                keys,
                expires: expires as i64,
            },
            layout,
            cursor,
        })
    }

    fn complete(&self) -> bool {
        matches!(self.layout, Layout::Count | Layout::Indexed)
    }

    fn count_ready(&self) -> bool {
        !matches!(self.layout, Layout::BuildBoth | Layout::BuildCount)
    }

    fn index_ready(&self) -> bool {
        matches!(self.layout, Layout::Indexed)
    }
}

impl Txn {
    pub(crate) fn attach_key_counts(&mut self, counts: KeyCounts) {
        self.key_counts = Some(counts);
    }

    pub(crate) fn enable_key_counts(&mut self) {
        self.seed_key_counts = true;
    }

    pub(super) fn record_key_count(
        &self,
        epoch: u64,
        key: &[u8],
        previous: Option<&Root>,
        next: Option<&Root>,
    ) {
        let before = previous.map(Presence::of);
        let after = next.map(Presence::of);
        if before != after {
            self.key_count_updates
                .lock()
                .unwrap()
                .0
                .entry(epoch)
                .or_default()
                .entry(Bytes::copy_from_slice(key))
                .and_modify(|change| change.1 = after)
                .or_insert((before, after));
        }
    }

    async fn load_summary(&self, epoch: u64) -> Result<Option<Summary>, StorageError> {
        if let Some(cache) = &self.key_counts {
            if let Some(summary) = self.staged_key_counts.lock().unwrap().get(&epoch) {
                return Ok(summary.clone());
            }
            if let Some(summary) = cache.get(epoch) {
                return Ok(Some(summary));
            }
        }
        let summary = self
            .inner
            .get(epoch_record(COUNTS, epoch))
            .await?
            .map(Summary::decode)
            .transpose()?;
        if self.key_counts.is_some() && summary.as_ref().is_some_and(Summary::complete) {
            self.staged_key_counts
                .lock()
                .unwrap()
                .insert(epoch, summary.clone());
        }
        Ok(summary)
    }

    fn write_summary(&self, epoch: u64, summary: &Summary) -> Result<(), StorageError> {
        let count = summary.count;
        if !(0..=count.keys).contains(&count.expires) {
            return Err(StorageError::Format);
        }
        let mut encoded = Vec::with_capacity(17 + summary.cursor.len());
        encoded.extend_from_slice(&count.keys.to_be_bytes());
        encoded.extend_from_slice(&count.expires.to_be_bytes());
        match summary.layout {
            Layout::Count => {}
            Layout::BuildCount => encoded.push(1),
            Layout::Indexed => encoded.push(2),
            Layout::BuildIndex => encoded.push(3),
            Layout::BuildBoth => encoded.push(4),
        }
        encoded.extend_from_slice(&summary.cursor);
        self.put(epoch_record(COUNTS, epoch), encoded)?;
        if self.key_counts.is_some() {
            self.staged_key_counts
                .lock()
                .unwrap()
                .insert(epoch, Some(summary.clone()));
        }
        Ok(())
    }

    pub(super) async fn stage_key_counts(&self) -> Result<(), StorageError> {
        let Updates(updates) = std::mem::take(&mut *self.key_count_updates.lock().unwrap());
        for (epoch, changes) in updates {
            let mut summary = match self.load_summary(epoch).await? {
                Some(state) => state,
                None => {
                    // An unindexed epoch is empty before these writes if all
                    // roots in the transaction were created in it.
                    if !self.seed_key_counts
                        || !changes
                            .values()
                            .any(|(before, after)| before.is_none() && after.is_some())
                        || !self.only_new_roots(epoch, &changes).await?
                    {
                        continue;
                    }
                    self.require_format(FORMAT_ID);
                    Summary {
                        count: Count::default(),
                        layout: Layout::Count,
                        cursor: Bytes::new(),
                    }
                }
            };
            let old_count = summary.count;
            for (key, (before, after)) in changes {
                if summary.count_ready() || key <= summary.cursor {
                    summary.count.adjust(before, after);
                }
                if summary.index_ready()
                    || (matches!(summary.layout, Layout::BuildIndex | Layout::BuildBoth)
                        && key <= summary.cursor)
                {
                    self.change_sample_index(
                        epoch,
                        &key,
                        before.map(|root| root.visible_through),
                        after.map(|root| root.visible_through),
                    )?;
                }
            }
            if summary.count != old_count {
                self.write_summary(epoch, &summary)?;
            }
        }
        Ok(())
    }

    async fn only_new_roots(&self, epoch: u64, changes: &Changes) -> Result<bool, StorageError> {
        let mut rows = self.scan_epoch_roots(epoch, None).await?;
        while let Some((key, _, _)) = rows.next().await? {
            if !matches!(changes.get(&key), Some((None, Some(_)))) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) async fn key_count(&self, epoch: u64) -> Result<Option<Count>, StorageError> {
        self.stage_key_counts().await?;
        let summary = match self.load_summary(epoch).await? {
            Some(summary) => summary,
            None => self.start_key_build(epoch, None, false).await?,
        };
        if summary.count_ready() {
            Ok(Some(self.visible_count(summary.count).await?))
        } else {
            Ok(None)
        }
    }

    async fn visible_count(&self, mut count: Count) -> Result<Count, StorageError> {
        if self.slot_index {
            for hidden in self.hidden_slots().await? {
                count.keys -= hidden.counts.keys;
                count.expires -= hidden.counts.expires;
            }
        }
        Ok(count)
    }

    pub(crate) async fn slot_visibility_has_no_keys(
        &self,
        epoch: u64,
        hidden: &[super::HiddenSlot],
    ) -> Result<bool, StorageError> {
        if hidden.is_empty() {
            return Ok(false);
        }
        let hidden_count = hidden.iter().map(|slot| slot.counts.keys).sum::<i64>();
        Ok(self
            .load_summary(epoch)
            .await?
            .is_some_and(|summary| summary.count_ready() && summary.count.keys == hidden_count))
    }

    pub(super) async fn sample_index_exists(&self, epoch: u64) -> Result<bool, StorageError> {
        Ok(self
            .load_summary(epoch)
            .await?
            .is_some_and(|summary| summary.index_ready()))
    }

    pub(crate) async fn keyspace_info(
        &self,
        namespace: u64,
    ) -> Result<crate::resp::Reply, StorageError> {
        use std::fmt::Write;
        let mut text = String::from("# Keyspace\r\n");
        let logical = namespace < 16;
        let databases = if logical && !self.slot_index { 16 } else { 1 };
        let mut pending = Vec::new();
        for database in 0..databases {
            let id = if logical { database } else { namespace };
            let epoch = self.resolve_epoch(id).await?;
            match self.load_summary(epoch).await? {
                Some(summary) if summary.count_ready() => {
                    let Count { keys, expires } = self.visible_count(summary.count).await?;
                    if keys != 0 {
                        let _ = writeln!(
                            text,
                            "db{database}:keys={keys},expires={expires},avg_ttl=0\r"
                        );
                    }
                }
                Some(_) => pending.push(database.to_string()),
                None => {
                    let mut roots = self.scan_epoch_roots(epoch, None).await?;
                    if roots.next().await?.is_some() {
                        pending.push(database.to_string());
                    }
                }
            }
        }
        if !pending.is_empty() {
            let _ = writeln!(text, "kvslate_counts_pending:{}\r", pending.join(","));
        }
        text.push_str("\r\n");
        Ok(crate::resp::Reply::Text(text.into()))
    }

    pub(super) async fn sample_ready(&self, epoch: u64) -> Result<bool, StorageError> {
        self.stage_key_counts().await?;
        let summary = match self.load_summary(epoch).await? {
            Some(summary) => summary,
            None => self.start_key_build(epoch, None, false).await?,
        };
        if !matches!(summary.layout, Layout::Count) {
            return Ok(summary.index_ready());
        }
        if summary.count.keys == 0
            || (summary.count.expires == 0 && !self.has_hash_field_expiry().await?)
        {
            // Every root is live, so the root order is already a usable sample index.
            return Ok(false);
        }
        Ok(self
            .start_key_build(epoch, Some(summary.count), true)
            .await?
            .index_ready())
    }

    async fn has_hash_field_expiry(&self) -> Result<bool, StorageError> {
        if self
            .required_formats
            .load(std::sync::atomic::Ordering::Relaxed)
            & (1 << codec::HASH_FIELD_FORMAT)
            != 0
        {
            return Ok(true);
        }
        Ok(self
            .inner
            .get(FORMAT)
            .await?
            .is_some_and(|marker| marker.contains(&codec::HASH_FIELD_FORMAT)))
    }

    async fn start_key_build(
        &self,
        epoch: u64,
        count: Option<Count>,
        sample: bool,
    ) -> Result<Summary, StorageError> {
        let layout = match (sample && !self.read_only, count.is_some()) {
            (false, true) => Layout::Count,
            (false, false) => Layout::BuildCount,
            (true, true) => Layout::BuildIndex,
            (true, false) => Layout::BuildBoth,
        };
        let summary = Summary {
            count: count.unwrap_or_default(),
            layout,
            cursor: Bytes::new(),
        };
        if self.read_only && count.is_some() {
            return Ok(summary);
        }
        self.build_key_page(epoch, summary, BuildStep::Initial)
            .await
    }

    pub(crate) async fn key_count_scopes(
        &self,
        cluster: bool,
    ) -> Result<VecDeque<u64>, StorageError> {
        if cluster {
            return Ok(VecDeque::from([0]));
        }
        Ok((0..16)
            .chain(self.namespaces().await?.into_iter().map(|entry| entry.id))
            .collect())
    }

    pub(crate) async fn probe_large_keyspace(&self, scope: u64) -> Result<(), StorageError> {
        if scope >= 16 && self.namespace(scope).await?.is_none() {
            return Ok(());
        }
        let epoch = self.resolve_epoch(scope).await?;
        if self.load_summary(epoch).await?.is_some() {
            return Ok(());
        }
        let summary = Summary {
            count: Count::default(),
            layout: Layout::BuildCount,
            cursor: Bytes::new(),
        };
        self.build_key_page(epoch, summary, BuildStep::LargeOnly)
            .await?;
        Ok(())
    }

    pub(crate) async fn advance_key_count(&self) -> Result<bool, StorageError> {
        let mut jobs = self
            .inner
            .scan_prefix_with_options(BUILDS, .., &super::MAINTENANCE_INDEX_SCAN)
            .await?;
        let Some(job) = jobs.next().await? else {
            return Ok(false);
        };
        let epoch = codec::read_u64(&job.key[BUILDS.len()..])?;
        self.stage_key_counts().await?;
        let summary = self
            .load_summary(epoch)
            .await?
            .ok_or(StorageError::Format)?;
        self.build_key_page(epoch, summary, BuildStep::Continue)
            .await?;
        Ok(true)
    }

    async fn build_key_page(
        &self,
        epoch: u64,
        mut summary: Summary,
        step: BuildStep,
    ) -> Result<Summary, StorageError> {
        let continuing = step == BuildStep::Continue;
        let after = continuing.then(|| {
            let mut encoded = Vec::new();
            codec::append_component(&mut encoded, &summary.cursor);
            encoded
        });
        let mut rows = self.scan_epoch_roots(epoch, after.as_deref()).await?;
        let mut bytes = 0;
        let mut complete = true;
        let mut samples = Vec::new();
        for row in 0..=PAGE_ROWS {
            let Some((key, encoded, value)) = rows.next().await? else {
                break;
            };
            if row == PAGE_ROWS || bytes >= MAX_REPLY {
                complete = false;
                break;
            }
            bytes += encoded.len() + value.len();
            let root = Presence::of(&Root::decode(value)?);
            if !summary.count_ready() {
                summary.count.adjust(None, Some(root));
            }
            if matches!(summary.layout, Layout::BuildBoth | Layout::BuildIndex) {
                samples.push((key.clone(), root.visible_through));
            }
            summary.cursor = key;
        }

        if complete && step == BuildStep::LargeOnly {
            return Ok(summary);
        }
        for (key, deadline) in samples {
            self.change_sample_index(epoch, &key, None, Some(deadline))?;
        }
        if complete {
            summary.cursor = Bytes::new();
            summary.layout = match summary.layout {
                Layout::BuildCount => Layout::Count,
                Layout::BuildBoth | Layout::BuildIndex => Layout::Indexed,
                _ => return Err(StorageError::Format),
            };
        }
        if !self.read_only && (summary.count.keys != 0 || continuing) {
            if !continuing {
                let format = if matches!(summary.layout, Layout::Count | Layout::BuildCount) {
                    FORMAT_ID
                } else {
                    SAMPLE_FORMAT_ID
                };
                self.require_format(format);
            }
            self.write_summary(epoch, &summary)?;
            match (complete, continuing) {
                (true, true) => self.delete(epoch_record(BUILDS, epoch))?,
                (false, false) => self.put(epoch_record(BUILDS, epoch), Bytes::new())?,
                _ => {}
            }
        }
        Ok(summary)
    }

    pub(super) async fn retire_key_count(&self, epoch: u64) -> Result<(), StorageError> {
        let build = epoch_record(BUILDS, epoch);
        if self.inner.get(build).await?.is_some() {
            self.delete(build)?;
        }
        Ok(())
    }

    pub(super) async fn finish_key_count(&self, epoch: u64) -> Result<(), StorageError> {
        self.stage_key_counts().await?;
        let summary = epoch_record(COUNTS, epoch);
        if self.inner.get(summary).await?.is_some() {
            self.delete(summary)?;
            if self.key_counts.is_some() {
                self.staged_key_counts.lock().unwrap().insert(epoch, None);
            }
        }
        Ok(())
    }
}
