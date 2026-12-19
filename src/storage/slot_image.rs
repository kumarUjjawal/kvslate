use std::collections::BTreeSet;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use slatedb::DbReadOps;

mod chunk;
mod delta;
pub(crate) use chunk::{MAX_CHUNK_BYTES, SlotCursor, StagePart, export_slot_chunk};
pub(crate) use delta::{CAUGHT_UP, Delta, FINAL, MORE, delta_progress, export_delta};
mod visibility;
pub(crate) use visibility::{HiddenSlot, SlotCounts};
mod live;
pub(crate) use live::{LiveImageError, live_image, patch_image};

use super::{CHUNK_FORMAT_ID, Root, StorageError, Txn, Value, codec, slot_prefix};

pub(crate) const MAX_BYTES: usize = crate::resp::MAX_REPLY - 4096;
const MAX_ROWS: usize = 4096;

pub(crate) enum ImageError {
    Limit,
    Storage(StorageError),
}

impl From<StorageError> for ImageError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<slatedb::Error> for ImageError {
    fn from(error: slatedb::Error) -> Self {
        Self::Storage(error.into())
    }
}

impl Txn {
    /// Stream the slot's indexed roots and only their current generations into
    /// one bounded offline image. Epoch zero is the only cluster epoch.
    pub(crate) async fn export_slot(&self, slot: u16) -> Result<Bytes, ImageError> {
        let mut image = Builder::new(self.generation_high_water().await?);
        let mut roots = self.scan_components(slot_prefix(slot), None).await?;
        while let Some((key, _, _)) = roots.next().await? {
            image.add(&self.inner, &key, false).await?;
        }
        Ok(image.out.freeze())
    }

    pub(crate) async fn slot_empty(&self, slot: u16) -> Result<bool, StorageError> {
        let mut roots = self.scan_components(slot_prefix(slot), None).await?;
        Ok(roots.next().await?.is_none())
    }

    pub(crate) async fn install_slot(
        &mut self,
        slot: u16,
        mut image: Bytes,
    ) -> Result<(), StorageError> {
        if image.len() > MAX_BYTES || image.remaining() < 8 {
            return Err(StorageError::Format);
        }
        let high_water = image.get_u64();
        if high_water > self.generation_high_water().await? {
            self.put(codec::GENERATION, high_water.to_be_bytes().to_vec())?;
        }
        self.enable_slot_index();
        self.enable_key_counts();
        let mut keys = BTreeSet::new();
        let mut rows = 0;
        while image.has_remaining() {
            let key = take(&mut image)?;
            let root = Root::decode(take(&mut image)?)?;
            if crate::cluster::slot(&key) != slot
                || !keys.insert(key.clone())
                || image.remaining() < 4
            {
                return Err(StorageError::Format);
            }
            let count = image.get_u32() as usize;
            rows += count + 1;
            if rows > MAX_ROWS {
                return Err(StorageError::Format);
            }
            self.replace_root_at(0, &key, None, Some(&root))?;
            if matches!(root.value, Value::Stream(_)) {
                self.require_format(super::STREAM_GROUPS_FORMAT);
            }
            if count == 0 {
                continue;
            }
            if root
                .generation()
                .is_none_or(|generation| generation > high_water)
            {
                return Err(StorageError::Format);
            }
            for _ in 0..count {
                let class = take(&mut image)?;
                let suffix = take(&mut image)?;
                let value = take(&mut image)?;
                let [class] = class.as_ref() else {
                    return Err(StorageError::Format);
                };
                self.install_slot_child(&key, &root, *class, &suffix, value)?;
            }
        }
        Ok(())
    }

    fn install_slot_child(
        &self,
        key: &[u8],
        root: &Root,
        class: u8,
        suffix: &[u8],
        value: Bytes,
    ) -> Result<(), StorageError> {
        let generation = root.generation().ok_or(StorageError::Format)?;
        match class {
            codec::FIELD => {
                let mut row = codec::collection_key(class, 0, key, generation);
                row.extend_from_slice(suffix);
                self.put(row, value)
            }
            codec::FIELD_DEADLINE if matches!(root.value, Value::Hash { .. }) => {
                let (field, tail) = codec::decode_component(suffix)?;
                let deadline = i64::from_be_bytes(
                    value
                        .as_ref()
                        .try_into()
                        .map_err(|_| StorageError::Format)?,
                );
                if !tail.is_empty() || deadline <= 0 {
                    return Err(StorageError::Format);
                }
                self.change_hash_field_deadline_at(0, key, generation, &field, None, Some(deadline))
            }
            _ => Err(StorageError::Format),
        }
    }

    pub(crate) async fn remove_slot(&mut self, slot: u16) -> Result<(), StorageError> {
        self.enable_slot_index();
        let mut roots = self.scan_components(slot_prefix(slot), None).await?;
        for _ in 0..=MAX_ROWS {
            let Some((key, _, _)) = roots.next().await? else {
                return Ok(());
            };
            let root = self
                .get_root_at(0, &key)
                .await?
                .ok_or(StorageError::Format)?;
            self.replace_root_at(0, &key, Some(&root), None)?;
        }
        Err(StorageError::Format)
    }

    async fn generation_high_water(&self) -> Result<u64, StorageError> {
        Ok(self
            .inner
            .get(codec::GENERATION)
            .await?
            .as_deref()
            .map(codec::read_u64)
            .transpose()?
            .unwrap_or(0))
    }
}

struct Builder {
    out: BytesMut,
    rows: usize,
    encoded_keys: usize,
}

impl Builder {
    fn new(high_water: u64) -> Self {
        let mut out = BytesMut::new();
        out.put_u64(high_water);
        Self {
            out,
            rows: 0,
            encoded_keys: 0,
        }
    }

    async fn add(
        &mut self,
        db: &(impl DbReadOps + Sync),
        key: &[u8],
        allow_missing: bool,
    ) -> Result<(), ImageError> {
        let data = db.get(codec::root_key(0, key)).await?;
        let root = match data.as_ref() {
            Some(value) => Some(Root::decode(value.clone())?),
            None if allow_missing => None,
            None => return Err(StorageError::Format.into()),
        };
        append(
            &mut self.out,
            &mut self.rows,
            &[key, data.as_deref().unwrap_or_default()],
            4,
        )?;
        let count_at = self.out.len();
        self.out.put_u32(0);
        let mut count = 0u32;
        if let Some(generation) = root.and_then(|root| root.generation()) {
            for class in [codec::FIELD, codec::FIELD_DEADLINE] {
                let prefix = codec::collection_key(class, 0, key, generation);
                let mut children = db.scan_prefix(&prefix, ..).await?;
                while let Some(row) = children.next().await? {
                    let suffix = row
                        .key
                        .strip_prefix(prefix.as_slice())
                        .ok_or(StorageError::Format)?;
                    self.encoded_keys += prefix.len();
                    if self.encoded_keys > MAX_BYTES {
                        return Err(ImageError::Limit);
                    }
                    append(
                        &mut self.out,
                        &mut self.rows,
                        &[&[class], suffix, &row.value],
                        0,
                    )?;
                    count += 1;
                }
            }
        }
        self.out[count_at..count_at + 4].copy_from_slice(&count.to_be_bytes());
        Ok(())
    }
}

fn append(
    out: &mut BytesMut,
    rows: &mut usize,
    fields: &[&[u8]],
    reserved: usize,
) -> Result<(), ImageError> {
    let bytes = fields.iter().map(|field| field.len() + 4).sum::<usize>();
    if *rows >= MAX_ROWS || out.len() + bytes + reserved > MAX_BYTES {
        return Err(ImageError::Limit);
    }
    *rows += 1;
    for field in fields {
        out.put_u32(field.len() as u32);
        out.extend_from_slice(field);
    }
    Ok(())
}

fn take(bytes: &mut Bytes) -> Result<Bytes, StorageError> {
    if bytes.remaining() < 4 {
        return Err(StorageError::Format);
    }
    let len = bytes.get_u32() as usize;
    if len > bytes.remaining() {
        return Err(StorageError::Format);
    }
    Ok(bytes.split_to(len))
}
