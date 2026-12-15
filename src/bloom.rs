use bytes::Bytes;
use xxhash_rust::xxh64::xxh64;

use crate::command::bloom::{Bloom, Info};
use crate::keyspace::{Effects, Scope, WorkBudget, wrong_type};
use crate::resp::Reply;
use crate::storage::{Root, StorageError, Txn, Value};

const BLOCK_BYTES: usize = 32;
const MAX_FILTER_BYTES: usize = 512 * 1024;
const MAX_LAYERS: u16 = 16;
const MEMORY_LIMIT: &str = "ERR Kvslate Bloom filter exceeds its memory or work limit";
const MISSING: &str = "ERR key is not found";

#[derive(Clone, Copy, Debug)]
pub(crate) struct Options {
    pub(crate) capacity: u32,
    pub(crate) error: f64,
    pub(crate) expansion: u16,
    pub(crate) create: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            capacity: 100,
            error: 0.01,
            expansion: 2,
            create: true,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Metadata {
    base: u32,
    error: f64,
    expansion: u16,
    pub(crate) layers: u16,
    pub(crate) count: u64,
}

impl Metadata {
    fn new(options: Options) -> Self {
        Self {
            base: options.capacity,
            error: options.error,
            expansion: options.expansion,
            layers: 1,
            count: 0,
        }
    }

    pub(crate) fn encode(self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.base.to_be_bytes());
        bytes.extend_from_slice(&self.error.to_be_bytes());
        bytes.extend_from_slice(&self.expansion.to_be_bytes());
        bytes.extend_from_slice(&self.layers.to_be_bytes());
        bytes.extend_from_slice(&self.count.to_be_bytes());
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        if bytes.len() != 24 {
            return Err(StorageError::Format);
        }
        let metadata = Self {
            base: u32::from_be_bytes(bytes[..4].try_into().unwrap()),
            error: f64::from_be_bytes(bytes[4..12].try_into().unwrap()),
            expansion: u16::from_be_bytes(bytes[12..14].try_into().unwrap()),
            layers: u16::from_be_bytes(bytes[14..16].try_into().unwrap()),
            count: u64::from_be_bytes(bytes[16..].try_into().unwrap()),
        };
        let layout = metadata.layout().ok_or(StorageError::Format)?;
        if metadata.count > layout.capacity
            || (metadata.layers > 1
                && metadata.count <= layout.capacity - u64::from(layout.last_capacity))
        {
            return Err(StorageError::Format);
        }
        Ok(metadata)
    }

    fn layout(self) -> Option<Layout> {
        if self.base == 0
            || !(self.error > 0.0 && self.error < 1.0)
            || !(1..=MAX_LAYERS).contains(&self.layers)
        {
            return None;
        }
        let mut layout = Layout {
            capacity: 0,
            bytes: 0,
            last_capacity: self.base,
            sizes: Vec::with_capacity(usize::from(self.layers)),
        };
        for index in 0..self.layers {
            if index != 0 {
                layout.last_capacity = layout
                    .last_capacity
                    .checked_mul(u32::from(self.expansion))?;
                if layout.last_capacity == 0 {
                    return None;
                }
            }
            // Match Kvrocks 2.17's eight-probe block sizing and power-of-two rounding.
            let bits =
                -8.0 * f64::from(layout.last_capacity) / (1.0 - self.error.powf(1.0 / 8.0)).ln();
            if !bits.is_finite() || bits > (MAX_FILTER_BYTES * 8) as f64 + 1.0 {
                return None;
            }
            let size = (bits as usize).max(BLOCK_BYTES * 8).next_power_of_two() / 8;
            layout.bytes += size;
            if layout.bytes > MAX_FILTER_BYTES {
                return None;
            }
            layout.capacity += u64::from(layout.last_capacity);
            layout.sizes.push(size);
        }
        Some(layout)
    }
}

struct Layout {
    capacity: u64,
    bytes: usize,
    last_capacity: u32,
    sizes: Vec<usize>,
}

impl Layout {
    fn fits(&self, key: &[u8], work: &WorkBudget) -> bool {
        let layers = self.sizes.len();
        layers <= work.rows as usize
            && layers <= work.mutations as usize
            && self.bytes * 2 + (key.len() * 2 + 32) * layers <= work.temporary_bytes
    }

    fn info(&self, metadata: Metadata, field: Info) -> Reply {
        let capacity = Reply::Integer(self.capacity as i64);
        let size = Reply::Integer(self.bytes as i64);
        let filters = Reply::Integer(i64::from(metadata.layers));
        let items = Reply::Integer(metadata.count as i64);
        let expansion = if metadata.expansion == 0 {
            Reply::Bulk(None)
        } else {
            Reply::Integer(i64::from(metadata.expansion))
        };
        match field {
            Info::Capacity => capacity,
            Info::Size => size,
            Info::Filters => filters,
            Info::Items => items,
            Info::Expansion => expansion,
            Info::All => Reply::Array(vec![
                Reply::Simple("Capacity"),
                capacity,
                Reply::Simple("Size"),
                size,
                Reply::Simple("Number of filters"),
                filters,
                Reply::Simple("Number of items inserted"),
                items,
                Reply::Simple("Expansion rate"),
                expansion,
            ]),
        }
    }
}

struct Layer {
    bits: Vec<u8>,
    dirty: bool,
}

impl Layer {
    fn empty(size: usize) -> Self {
        Self {
            bits: vec![0; size],
            dirty: true,
        }
    }

    fn positions(&self, hash: u64) -> impl Iterator<Item = (usize, u8)> + use<> {
        // The block split layout uses the eight salts defined by the Parquet Bloom filter spec.
        const SALTS: [u32; 8] = [
            0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947,
            0x5c6bfb31,
        ];
        let blocks = self.bits.len() / BLOCK_BYTES;
        let offset = (((hash >> 32) * blocks as u64) >> 32) as usize * BLOCK_BYTES;
        SALTS.into_iter().enumerate().map(move |(word, salt)| {
            let bit = ((hash as u32).wrapping_mul(salt) >> 27) as usize;
            (offset + word * 4 + bit / 8, 1 << (bit % 8))
        })
    }

    fn contains(&self, hash: u64) -> bool {
        self.positions(hash)
            .all(|(byte, mask)| self.bits[byte] & mask != 0)
    }

    fn insert(&mut self, hash: u64) {
        for (byte, mask) in self.positions(hash) {
            self.bits[byte] |= mask;
        }
        self.dirty = true;
    }
}

async fn read_layers(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    layout: &Layout,
) -> Result<Vec<Layer>, StorageError> {
    let mut layers = Vec::with_capacity(layout.sizes.len());
    for (index, &size) in layout.sizes.iter().enumerate() {
        let bits = txn
            .get_field(key, generation, &(index as u16).to_be_bytes())
            .await?
            .filter(|value| value.len() == size)
            .ok_or(StorageError::Format)?;
        layers.push(Layer {
            bits: bits.to_vec(),
            dirty: false,
        });
    }
    Ok(layers)
}

fn contains(layers: &[Layer], hash: u64) -> bool {
    layers.iter().rev().any(|layer| layer.contains(hash))
}

fn item_replies(mut replies: Vec<Reply>, single: bool) -> Reply {
    if single {
        replies.pop().unwrap()
    } else {
        Reply::Array(replies)
    }
}

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    key: &[u8],
    command: Bloom,
    now: i64,
    work: &WorkBudget,
) -> Result<Effects, StorageError> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let (generation, existing) = match live.map(|root| &root.value) {
        Some(Value::Bloom {
            generation,
            metadata,
        }) => (Some(*generation), Some(*metadata)),
        Some(_) => return Ok(wrong_type().into()),
        None => (None, None),
    };

    let (mut metadata, items, single, reserved) = match command {
        Bloom::Card => {
            return Ok(Reply::Integer(existing.map_or(0, |metadata| metadata.count as i64)).into());
        }
        Bloom::Info(field) => {
            return Ok(match existing {
                Some(metadata) => metadata
                    .layout()
                    .ok_or(StorageError::Format)?
                    .info(metadata, field),
                None => Reply::error(MISSING),
            }
            .into());
        }
        Bloom::Exists(items, single) => {
            let layers = match (generation, existing) {
                (Some(generation), Some(metadata)) => {
                    let layout = metadata.layout().ok_or(StorageError::Format)?;
                    if !layout.fits(key, work) {
                        return Ok(Reply::error(MEMORY_LIMIT).into());
                    }
                    read_layers(txn, key, generation, &layout).await?
                }
                _ => Vec::new(),
            };
            let replies = items
                .iter()
                .map(|item| Reply::Integer(i64::from(contains(&layers, xxh64(item, 0)))))
                .collect();
            return Ok(item_replies(replies, single).into());
        }
        Bloom::Reserve(_) if existing.is_some() => {
            return Ok(Reply::error("ERR Invalid argument: the key already exists").into());
        }
        Bloom::Reserve(options) => (Metadata::new(options), Vec::new(), false, true),
        Bloom::Insert(options, items, single) => {
            if existing.is_none() && !options.create {
                return Ok(Reply::error(MISSING).into());
            }
            (
                existing.unwrap_or_else(|| Metadata::new(options)),
                items,
                single,
                false,
            )
        }
    };

    let Some(mut layout) = metadata.layout().filter(|layout| layout.fits(key, work)) else {
        return Ok(Reply::error(MEMORY_LIMIT).into());
    };
    let mut layers = if let Some(generation) = generation {
        read_layers(txn, key, generation, &layout).await?
    } else {
        vec![Layer::empty(layout.sizes[0])]
    };
    let mut replies = Vec::with_capacity(items.len());
    // Stage the whole operation in memory before allocating a generation or writing any rows.
    for item in items {
        let hash = xxh64(&item, 0);
        if contains(&layers, hash) {
            replies.push(Reply::Integer(0));
            continue;
        }
        if metadata.count == layout.capacity {
            if metadata.expansion == 0 {
                replies.push(Reply::error("ERR nonscaling filter is full"));
                continue;
            }
            metadata.layers += 1;
            let Some(next) = metadata.layout().filter(|layout| layout.fits(key, work)) else {
                return Ok(Reply::error(MEMORY_LIMIT).into());
            };
            layers.push(Layer::empty(*next.sizes.last().unwrap()));
            layout = next;
        }
        layers.last_mut().unwrap().insert(hash);
        metadata.count += 1;
        replies.push(Reply::Integer(1));
    }
    if layers.iter().any(|layer| layer.dirty) {
        let generation = match generation {
            Some(generation) => generation,
            None => txn.allocate_generation().await?,
        };
        for (index, layer) in layers
            .into_iter()
            .enumerate()
            .filter(|(_, layer)| layer.dirty)
        {
            txn.put_field(
                key,
                generation,
                &(index as u16).to_be_bytes(),
                Bytes::from(layer.bits),
            )?;
        }
        let root = Root {
            deadline: live.and_then(|root| root.deadline),
            value: Value::Bloom {
                generation,
                metadata,
            },
        };
        txn.replace_root(key, previous.as_ref(), Some(&root))?;
    } else {
        txn.mark_changed(key);
    }
    Ok(if reserved {
        Reply::Simple("OK")
    } else {
        item_replies(replies, single)
    }
    .into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::Db;
    use slatedb::object_store::memory::InMemory;
    use std::sync::Arc;

    #[tokio::test]
    async fn reclaim_resumes_at_old_layer_and_preserves_recreated_filter() {
        let db = Db::builder("bloom-reclaim", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        crate::storage::initialize(&db, std::time::Duration::from_secs(5))
            .await
            .unwrap();
        let key = b"filter\0\xff";
        let txn = Txn::begin(&db).unwrap();
        let options = Options {
            capacity: 1,
            ..Options::default()
        };
        let items = [b"old".as_slice(), b"other"]
            .map(Bytes::from_static)
            .to_vec();
        let reply = evaluate(
            &txn,
            Scope::DEFAULT,
            key,
            Bloom::Insert(options, items, false),
            0,
            &WorkBudget::default(),
        )
        .await
        .unwrap()
        .into_reply();
        assert_eq!(
            reply,
            Reply::Array(vec![Reply::Integer(1), Reply::Integer(1)])
        );
        let old = txn.get_root(key).await.unwrap().unwrap();
        let old_generation = old.generation().unwrap();
        txn.replace_root(key, Some(&old), None).unwrap();
        evaluate(
            &txn,
            Scope::DEFAULT,
            key,
            Bloom::Reserve(options),
            0,
            &WorkBudget::default(),
        )
        .await
        .unwrap();
        let new_generation = txn
            .get_root(key)
            .await
            .unwrap()
            .unwrap()
            .generation()
            .unwrap();
        txn.commit().await.unwrap();
        for (limit, expected, complete) in [(1, 1, None), (2, 1, Some(old_generation))] {
            let txn = Txn::begin(&db).unwrap();
            let page = txn.reclaim_page(limit).await.unwrap();
            assert_eq!((page.rows, page.completed_generation), (expected, complete));
            txn.commit().await.unwrap();
        }
        let txn = Txn::begin(&db).unwrap();
        assert!(
            txn.get_field(key, new_generation, &[0, 0])
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            txn.get_field(key, old_generation, &[0, 1])
                .await
                .unwrap()
                .is_none()
        );
        db.close().await.unwrap();
    }
}
