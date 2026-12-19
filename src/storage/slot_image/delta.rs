use crate::changes::{Error as CaptureError, Position, Snapshot};

use super::*;

const DELTA_HEADER: usize = 13;
const MAX_DELTA_ROWS: usize = 4096;
const MAX_FINAL_ROWS: usize = 128;
const MAX_DELTA_PAGES: u64 = 128;
const MAX_RECORD_PAGES: u64 = 512;
const MAX_FINAL_BYTES: usize = 256 * 1024;

pub(crate) const MORE: u8 = 0;
pub(crate) const CAUGHT_UP: u8 = 1;
pub(crate) const FINAL: u8 = 2;

pub(crate) enum Delta {
    Part { next: u64, image: Bytes },
    Busy,
    Stale,
    Limit,
}

pub(crate) async fn export_delta(
    snapshot: &Snapshot,
    slot: u16,
    from: Position,
    skip: u32,
    limit: usize,
    fence: bool,
) -> Result<Delta, StorageError> {
    let end = snapshot.next();
    if from.stream != end.stream || from.next > end.next {
        return Ok(if fence { Delta::Busy } else { Delta::Stale });
    }
    if fence && (skip != 0 || end.next - from.next > limit as u64) {
        return Ok(Delta::Busy);
    }
    let records = match snapshot.read(from, limit).await {
        Ok(records) => records,
        Err(CaptureError::Resync) => return Ok(Delta::Stale),
        Err(error) => return Err(error.into()),
    };
    let high_water = snapshot
        .view()
        .get(codec::GENERATION)
        .await?
        .as_deref()
        .map(codec::read_u64)
        .transpose()?
        .unwrap_or(0);
    let mut image = BytesMut::new();
    image.put_u8(MORE);
    image.put_u32(0);
    image.put_u64(high_water);
    let mut next = from.next;
    let mut consumed = skip;
    let mut effects = 0;
    let mut pages = 0;
    let mut work = 0;
    let row_limit = if fence {
        MAX_FINAL_ROWS
    } else {
        MAX_DELTA_ROWS
    };
    let work_limit = if fence { MAX_FINAL_BYTES } else { MAX_BYTES };
    'records: for record in records {
        if record.pages() > MAX_RECORD_PAGES
            || pages != 0 && pages + record.pages() > MAX_DELTA_PAGES
        {
            break;
        }
        pages += record.pages();
        let mut rows = snapshot.effects(record).await?;
        // A record is already bounded by the replication payload limit.
        // The ordinal lets a target resume an interrupted record durably.
        for _ in 0..consumed {
            if rows.next().await?.is_none() {
                return Ok(Delta::Stale);
            }
        }
        while let Some(effect) = rows.next().await? {
            if effects == row_limit {
                break 'records;
            }
            let key = codec::change_slot_key(&effect.key)?;
            if key.is_some_and(|key| crate::cluster::slot(&key) == slot) {
                let bytes = 8 + effect.key.len() + effect.value.as_ref().map_or(0, Bytes::len);
                let next_work = work + bytes + 3 * effect.key.len() + 64;
                if (fence || work != 0) && next_work > work_limit
                    || image.len() + bytes > MAX_CHUNK_BYTES
                {
                    break 'records;
                }
                work = next_work;
                image.put_u32(effect.key.len() as u32);
                image.put_u32(
                    effect
                        .value
                        .as_ref()
                        .map_or(u32::MAX, |value| value.len() as u32),
                );
                image.extend_from_slice(&effect.key);
                if let Some(value) = &effect.value {
                    image.extend_from_slice(value);
                }
            }
            effects += 1;
            consumed += 1;
        }
        next = record.offset() + 1;
        consumed = 0;
    }
    if fence && next != end.next {
        return Ok(Delta::Busy);
    }
    if (next, consumed) == (from.next, skip) && next != end.next {
        return Ok(Delta::Limit);
    }
    image[1..5].copy_from_slice(&consumed.to_be_bytes());
    image[0] = if fence {
        FINAL
    } else if next == end.next {
        CAUGHT_UP
    } else {
        MORE
    };
    Ok(Delta::Part {
        next,
        image: image.freeze(),
    })
}

pub(crate) fn delta_progress(image: &[u8]) -> Option<(u8, u32)> {
    if !(DELTA_HEADER..=MAX_CHUNK_BYTES).contains(&image.len()) || image[0] > FINAL {
        return None;
    }
    let skip = u32::from_be_bytes(image[1..5].try_into().ok()?);
    let kind = image[0];
    (kind == MORE || skip == 0).then_some((kind, skip))
}

impl Txn {
    pub(crate) async fn apply_slot_delta(
        &mut self,
        slot: u16,
        mut image: Bytes,
        counts: &mut SlotCounts,
    ) -> Result<bool, StorageError> {
        let (kind, _) = delta_progress(&image).ok_or(StorageError::Format)?;
        let final_part = kind == FINAL;
        image.advance(5);
        let high_water = image.get_u64();
        if high_water > self.generation_high_water().await? {
            self.put(codec::GENERATION, high_water.to_be_bytes().to_vec())?;
        }
        self.enable_slot_index();
        self.enable_key_counts();
        let mut rows = 0;
        while image.has_remaining() {
            rows += 1;
            if image.remaining() < 8 || rows > MAX_DELTA_ROWS {
                return Err(StorageError::Format);
            }
            let key_len = image.get_u32() as usize;
            let value_len = image.get_u32();
            let local_value_len = if value_len == u32::MAX {
                0
            } else {
                value_len as usize
            };
            if key_len + local_value_len > image.remaining() {
                return Err(StorageError::Format);
            }
            let physical = image.split_to(key_len);
            let value = (value_len != u32::MAX).then(|| image.split_to(local_value_len));
            let key = codec::change_slot_key(&physical)?.ok_or(StorageError::Format)?;
            if crate::cluster::slot(&key) != slot {
                return Err(StorageError::Format);
            }
            let previous = self.get_root_at(0, &key).await?;
            if physical[0] == codec::ROOT {
                let root = value.map(Root::decode).transpose()?;
                if let Some(root) = &root {
                    if root
                        .generation()
                        .is_some_and(|generation| generation > high_water)
                    {
                        return Err(StorageError::Format);
                    }
                    if matches!(root.value, Value::Stream(_)) {
                        self.require_format(super::super::STREAM_GROUPS_FORMAT);
                    }
                }
                counts.replace(previous.as_ref(), root.as_ref());
                self.replace_root_at(0, &key, previous.as_ref(), root.as_ref())?;
            } else if let Some(root) = previous {
                self.apply_slot_child_delta(&key, &root, physical, value)
                    .await?;
            }
        }
        Ok(final_part)
    }

    async fn apply_slot_child_delta(
        &self,
        key: &[u8],
        root: &Root,
        physical: Bytes,
        value: Option<Bytes>,
    ) -> Result<(), StorageError> {
        let Some(generation) = root.generation() else {
            return Ok(());
        };
        let prefix = codec::collection_key(physical[0], 0, key, generation);
        let Some(suffix) = physical.strip_prefix(prefix.as_slice()) else {
            return Ok(());
        };
        match (physical[0], value) {
            (codec::FIELD, Some(value)) => self.put(physical, value),
            (codec::FIELD, None) => self.delete(physical),
            (codec::FIELD_DEADLINE, value) if matches!(root.value, Value::Hash { .. }) => {
                let (field, tail) = codec::decode_component(suffix)?;
                if !tail.is_empty() {
                    return Err(StorageError::Format);
                }
                let old = self
                    .hash_field_deadline_at(0, key, generation, &field)
                    .await?;
                let deadline = value
                    .as_deref()
                    .map(codec::read_u64)
                    .transpose()?
                    .map(|time| time as i64);
                if deadline.is_some_and(|deadline| deadline <= 0) {
                    return Err(StorageError::Format);
                }
                self.change_hash_field_deadline_at(0, key, generation, &field, old, deadline)
            }
            _ => Err(StorageError::Format),
        }
    }
}
