use std::collections::{BTreeMap, BTreeSet};

use crate::changes::{Error as CaptureError, Position, Snapshot};

use super::*;

const MAX_CAPTURE_PAGES: u64 = 128;

pub(crate) enum LiveImageError {
    Restart,
    Image(ImageError),
}

impl From<ImageError> for LiveImageError {
    fn from(error: ImageError) -> Self {
        Self::Image(error)
    }
}

impl From<StorageError> for LiveImageError {
    fn from(error: StorageError) -> Self {
        ImageError::Storage(error).into()
    }
}

impl From<slatedb::Error> for LiveImageError {
    fn from(error: slatedb::Error) -> Self {
        StorageError::from(error).into()
    }
}

impl From<CaptureError> for LiveImageError {
    fn from(error: CaptureError) -> Self {
        if matches!(error, CaptureError::Resync) {
            Self::Restart
        } else {
            StorageError::from(error).into()
        }
    }
}

pub(crate) async fn live_image(
    snapshot: &Snapshot,
    slot: u16,
    from: Option<(Position, usize)>,
) -> Result<Bytes, LiveImageError> {
    let db = snapshot.view();
    let high_water = db
        .get(codec::GENERATION)
        .await?
        .as_deref()
        .map(codec::read_u64)
        .transpose()?
        .unwrap_or_default();
    let mut image = Builder::new(high_water);
    if let Some((from, limit)) = from {
        let next = snapshot.next();
        if next.stream != from.stream
            || from.next > next.next
            || next.next - from.next > limit as u64
        {
            return Err(LiveImageError::Restart);
        }
        let records = snapshot.read(from, limit).await?;
        if records.iter().map(|record| record.pages()).sum::<u64>() > MAX_CAPTURE_PAGES {
            return Err(LiveImageError::Restart);
        }
        // Consume every record in order. Coalesce writes to the same key
        // against the view at the last consumed offset, including deletes.
        let mut keys = BTreeSet::new();
        let mut key_bytes = 0;
        for record in records {
            let mut effects = snapshot.effects(record).await?;
            while let Some(effect) = effects.next().await? {
                if let Some(key) = codec::change_slot_key(&effect.key)?
                    && crate::cluster::slot(&key) == slot
                {
                    let len = key.len();
                    if keys.insert(key) {
                        key_bytes += len;
                        if keys.len() > MAX_ROWS || key_bytes > MAX_BYTES {
                            return Err(LiveImageError::Restart);
                        }
                    }
                }
            }
        }
        for key in keys {
            image.add(db, &key, true).await?;
        }
    } else {
        let prefix = slot_prefix(slot);
        let mut rows = db.scan_prefix(&prefix, ..).await?;
        while let Some(row) = rows.next().await? {
            let (key, tail) = codec::decode_component(&row.key[prefix.len()..])?;
            if !tail.is_empty() {
                return Err(StorageError::Format.into());
            }
            image.add(db, &key, false).await?;
        }
    }
    Ok(image.out.freeze())
}

// The patch uses the slot image encoding with an empty root for a deleted key.
pub(crate) fn patch_image(base: Bytes, delta: Bytes) -> Result<Bytes, ImageError> {
    let mut roots = BTreeMap::new();
    let mut high_water = 0;
    for mut image in [base, delta] {
        if !(8..=MAX_BYTES).contains(&image.len()) {
            return Err(StorageError::Format.into());
        }
        high_water = high_water.max(image.get_u64());
        while image.has_remaining() {
            let start = image.clone();
            let key = take(&mut image)?;
            let root = take(&mut image)?;
            if image.remaining() < 4 {
                return Err(StorageError::Format.into());
            }
            let children = image.get_u32() as usize;
            if children >= MAX_ROWS || root.is_empty() && children != 0 {
                return Err(StorageError::Format.into());
            }
            let mut child_keys = 0;
            let prefix_len = codec::root_key(0, &key).len() + 8;
            for _ in 0..children {
                take(&mut image)?;
                take(&mut image)?;
                take(&mut image)?;
                child_keys += prefix_len;
                if child_keys > MAX_BYTES {
                    return Err(ImageError::Limit);
                }
            }
            if root.is_empty() {
                roots.remove(&key);
            } else {
                roots.insert(
                    key,
                    (
                        start.slice(..start.len() - image.len()),
                        children + 1,
                        child_keys,
                    ),
                );
            }
            if roots.len() > MAX_ROWS * 2 {
                return Err(ImageError::Limit);
            }
        }
    }
    let mut image = Builder::new(high_water);
    for (root, rows, keys) in roots.into_values() {
        image.rows += rows;
        image.encoded_keys += keys;
        if image.rows > MAX_ROWS
            || image.encoded_keys > MAX_BYTES
            || image.out.len() + root.len() > MAX_BYTES
        {
            return Err(ImageError::Limit);
        }
        image.out.extend_from_slice(&root);
    }
    Ok(image.out.freeze())
}
