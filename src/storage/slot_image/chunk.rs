use std::ops::Bound::{Excluded, Included, Unbounded};

use slatedb::config::ScanOptions;
use slatedb::{DbIterator, KeyValue};

use super::*;

// A root value can be large independently of its name. A child name
// can take twice its input bytes after component encoding.
pub(crate) const MAX_CHUNK_BYTES: usize = 4 * crate::resp::MAX_FRAME;
const PAGE_ROWS: usize = 512;
const PAGE_BYTES: usize = 512 * 1024;

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct SlotCursor {
    // The index orders by the escaped key. The cursor stores the raw key so
    // it can also identify the root and the two current child prefixes.
    key: Bytes,
    class: u8,
    suffix: Bytes,
}

impl SlotCursor {
    pub(crate) fn encode(&self) -> Bytes {
        let mut bytes = BytesMut::with_capacity(9 + self.key.len() + self.suffix.len());
        bytes.put_u8(self.class);
        write_field(&mut bytes, &self.key);
        write_field(&mut bytes, &self.suffix);
        bytes.freeze()
    }

    pub(crate) fn decode(mut bytes: Bytes) -> Result<Self, StorageError> {
        if !bytes.has_remaining() {
            return Err(StorageError::Format);
        }
        let class = bytes.get_u8();
        let key = take(&mut bytes)?;
        let suffix = take(&mut bytes)?;
        if bytes.has_remaining()
            || !matches!(class, codec::ROOT | codec::FIELD | codec::FIELD_DEADLINE)
            || class == codec::ROOT && !suffix.is_empty()
        {
            return Err(StorageError::Format);
        }
        Ok(Self { key, class, suffix })
    }
}

struct Page {
    out: BytesMut,
    rows: usize,
    work_bytes: usize,
    last: Option<SlotCursor>,
}

impl Page {
    fn push(
        &mut self,
        class: u8,
        key: &Bytes,
        suffix: &[u8],
        value: &[u8],
    ) -> Result<bool, ImageError> {
        let bytes = 13 + key.len() + suffix.len() + value.len();
        let work = bytes + 3 * (2 * key.len() + suffix.len() + 32);
        if self.rows > 0 && (self.rows == PAGE_ROWS || self.work_bytes + work > PAGE_BYTES) {
            return Ok(false);
        }
        if self.out.len() + bytes > MAX_CHUNK_BYTES {
            return if self.rows > 0 {
                Ok(false)
            } else {
                Err(ImageError::Limit)
            };
        }
        self.out.put_u8(class);
        write_field(&mut self.out, key);
        write_field(&mut self.out, suffix);
        write_field(&mut self.out, value);
        self.rows += 1;
        self.work_bytes += work;
        self.last = Some(SlotCursor {
            key: key.clone(),
            class,
            suffix: Bytes::copy_from_slice(suffix),
        });
        Ok(true)
    }
}

fn write_field(out: &mut BytesMut, data: &[u8]) {
    out.put_u32(data.len() as u32);
    out.extend_from_slice(data);
}

// The slot index and root table order keys by the same escaped component.
// Keep one root iterator per part so dense slots read each block once.
// Seek over gaps so sparse slots do not scan the rest of the shard.
#[derive(Default)]
pub(super) struct RootReader {
    rows: Option<DbIterator>,
    next: Option<KeyValue>,
}

impl RootReader {
    pub(super) async fn find(
        &mut self,
        db: &(impl DbReadOps + Sync),
        key: &[u8],
    ) -> Result<Option<Bytes>, StorageError> {
        let wanted = codec::root_key(0, key);
        let rows = match &mut self.rows {
            Some(rows) => rows,
            None => {
                let prefix = codec::row_prefix(codec::ROOT, 0);
                let start = Included(&wanted[prefix.len()..]);
                self.rows.insert(
                    db.scan_prefix_with_options(
                        &prefix,
                        (start, Unbounded),
                        &ScanOptions::default(),
                    )
                    .await?,
                )
            }
        };
        if self.next.is_none() {
            self.next = rows.next().await?;
        }
        if self
            .next
            .as_ref()
            .is_some_and(|row| row.key.as_ref() < wanted.as_slice())
        {
            rows.seek(&wanted).await?;
            self.next = rows.next().await?;
        }
        Ok(self
            .next
            .take_if(|row| row.key.as_ref() == wanted)
            .map(|row| row.value))
    }
}

pub(crate) async fn export_slot_chunk(
    db: &(impl DbReadOps + Sync),
    slot: u16,
    after: Option<&SlotCursor>,
) -> Result<(Bytes, Option<SlotCursor>), ImageError> {
    let mut page = Page {
        out: BytesMut::with_capacity(PAGE_BYTES),
        rows: 0,
        work_bytes: 0,
        last: None,
    };
    page.out.put_u8(0);
    let high_water = db
        .get(codec::GENERATION)
        .await?
        .as_deref()
        .map(codec::read_u64)
        .transpose()?
        .unwrap_or(0);
    page.out.put_u64(high_water);
    let prefix = slot_prefix(slot);
    let start = after.map(|cursor| {
        let mut encoded = Vec::new();
        codec::append_component(&mut encoded, &cursor.key);
        encoded
    });
    let bound = start.as_deref().map_or(Unbounded, Included);
    let options = ScanOptions::default().with_cache_blocks(false);
    let mut roots = db
        .scan_prefix_with_options(&prefix, (bound, Unbounded), &options)
        .await?;
    let mut data_rows = RootReader::default();
    while let Some(row) = roots.next().await? {
        let (key, tail) = codec::decode_component(&row.key[prefix.len()..])?;
        if !tail.is_empty() {
            return Err(StorageError::Format.into());
        }
        let key = Bytes::from(key);
        let resume = after.filter(|cursor| cursor.key == key);
        let data = data_rows
            .find(db, &key)
            .await?
            .ok_or(StorageError::Format)?;
        let root = Root::decode(data.clone())?;
        if resume.is_none() && !page.push(codec::ROOT, &key, &[], &data)? {
            return Ok((page.out.freeze(), page.last));
        }
        if let Some(generation) = root.generation()
            && !export_slot_children(db, &mut page, &key, generation, resume, &options).await?
        {
            return Ok((page.out.freeze(), page.last));
        }
    }
    page.out[0] = 1;
    Ok((page.out.freeze(), None))
}

async fn export_slot_children(
    db: &(impl DbReadOps + Sync),
    page: &mut Page,
    key: &Bytes,
    generation: u64,
    resume: Option<&SlotCursor>,
    options: &ScanOptions,
) -> Result<bool, ImageError> {
    for (index, class) in [codec::FIELD, codec::FIELD_DEADLINE]
        .into_iter()
        .enumerate()
    {
        if index == 0 && resume.is_some_and(|cursor| cursor.class == codec::FIELD_DEADLINE) {
            continue;
        }
        let prefix = codec::collection_key(class, 0, key, generation);
        let start = resume
            .filter(|cursor| cursor.class == class)
            .map_or(Unbounded, |cursor| Excluded(cursor.suffix.as_ref()));
        let mut rows = db
            .scan_prefix_with_options(&prefix, (start, Unbounded), options)
            .await?;
        while let Some(row) = rows.next().await? {
            if !page.push(class, key, &row.key[prefix.len()..], &row.value)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(crate) enum StagePart {
    More,
    Complete,
    Reclaiming,
}

impl Txn {
    pub(crate) async fn install_slot_chunk(
        &mut self,
        slot: u16,
        mut bytes: Bytes,
        counts: &mut SlotCounts,
    ) -> Result<StagePart, StorageError> {
        if !(9..=MAX_CHUNK_BYTES).contains(&bytes.len()) || bytes[0] > 1 {
            return Err(StorageError::Format);
        }
        let complete = bytes.get_u8() == 1;
        let high_water = bytes.get_u64();
        if high_water > self.generation_high_water().await? {
            self.put(codec::GENERATION, high_water.to_be_bytes().to_vec())?;
        }
        self.enable_slot_index();
        self.enable_key_counts();
        let mut rows = 0;
        let mut current = None;
        let mut last_root: Option<Bytes> = None;
        let mut previous_rows = RootReader::default();
        while bytes.has_remaining() {
            rows += 1;
            if rows > PAGE_ROWS {
                return Err(StorageError::Format);
            }
            let class = bytes.get_u8();
            let key = take(&mut bytes)?;
            let suffix = take(&mut bytes)?;
            let value = take(&mut bytes)?;
            if crate::cluster::slot(&key) != slot {
                return Err(StorageError::Format);
            }
            if class == codec::ROOT {
                if !suffix.is_empty()
                    || last_root.as_ref().is_some_and(|last| last >= &key)
                    || previous_rows.find(&self.inner, &key).await?.is_some()
                {
                    return Err(StorageError::Format);
                }
                let root = Root::decode(value)?;
                if root
                    .generation()
                    .is_some_and(|generation| generation > high_water)
                {
                    return Err(StorageError::Format);
                }
                // An aborted import can retry with the same source generation.
                // Wait for its former child rows to be reclaimed before reuse.
                if let Some(generation) = root.generation()
                    && self
                        .inner
                        .get(codec::collection_key(codec::RETIRED, 0, &key, generation))
                        .await?
                        .is_some()
                {
                    return Ok(StagePart::Reclaiming);
                }
                self.replace_root_at(0, &key, None, Some(&root))?;
                if matches!(root.value, Value::Stream(_)) {
                    self.require_format(super::super::STREAM_GROUPS_FORMAT);
                }
                counts.add(&root);
                last_root = Some(key.clone());
                current = Some((key, root));
            } else {
                if current
                    .as_ref()
                    .is_none_or(|(previous, _)| previous != &key)
                {
                    let root = self
                        .get_root_at(0, &key)
                        .await?
                        .ok_or(StorageError::Format)?;
                    current = Some((key.clone(), root));
                }
                let (_, root) = current.as_ref().unwrap();
                self.install_slot_child(&key, root, class, &suffix, value)?;
            }
        }
        if !complete && rows == 0 {
            return Err(StorageError::Format);
        }
        Ok(if complete {
            StagePart::Complete
        } else {
            StagePart::More
        })
    }
}
