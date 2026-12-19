use super::{chunk::RootReader, *};

const PREFIX: [u8; 2] = [1, 0x1c];
const RECLAIM_ROWS: usize = 512;
const RECLAIM_BYTES: usize = 512 * 1024;

fn hidden_key(slot: u16) -> [u8; 4] {
    let [first, last] = slot.to_be_bytes();
    [PREFIX[0], PREFIX[1], first, last]
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SlotCounts {
    pub(crate) keys: i64,
    pub(crate) expires: i64,
}

impl SlotCounts {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        if bytes.len() != 16 {
            return Err(StorageError::Format);
        }
        let keys = i64::from_be_bytes(bytes[..8].try_into().unwrap());
        let expires = i64::from_be_bytes(bytes[8..].try_into().unwrap());
        if expires < 0 || keys < expires {
            return Err(StorageError::Format);
        }
        Ok(Self { keys, expires })
    }

    pub(crate) fn encode(self) -> Bytes {
        let mut bytes = BytesMut::with_capacity(16);
        bytes.put_i64(self.keys);
        bytes.put_i64(self.expires);
        bytes.freeze()
    }

    pub(super) fn add(&mut self, root: &Root) {
        self.replace(None, Some(root));
    }

    pub(super) fn replace(&mut self, previous: Option<&Root>, next: Option<&Root>) {
        self.keys += i64::from(next.is_some()) - i64::from(previous.is_some());
        self.expires += i64::from(next.is_some_and(|root| root.deadline.is_some()))
            - i64::from(previous.is_some_and(|root| root.deadline.is_some()));
    }
}

#[derive(Clone, Copy)]
pub(crate) struct HiddenSlot {
    pub(crate) slot: u16,
    pub(crate) counts: SlotCounts,
    pub(crate) reclaim: bool,
}

impl HiddenSlot {
    fn decode(slot: u16, bytes: &[u8]) -> Result<Self, StorageError> {
        if bytes.len() != 17 || bytes[0] > 1 {
            return Err(StorageError::Format);
        }
        if slot >= 16384 {
            return Err(StorageError::Format);
        }
        Ok(Self {
            slot,
            counts: SlotCounts::decode(&bytes[1..])?,
            reclaim: bytes[0] != 0,
        })
    }

    pub(crate) fn contains(self, key: &[u8]) -> bool {
        crate::cluster::slot(key) == self.slot
    }
}

impl Txn {
    pub(crate) async fn hidden_slot(&self, slot: u16) -> Result<Option<HiddenSlot>, StorageError> {
        self.inner
            .get(hidden_key(slot))
            .await?
            .as_deref()
            .map(|bytes| HiddenSlot::decode(slot, bytes))
            .transpose()
    }

    pub(crate) async fn hidden_slots(&self) -> Result<Vec<HiddenSlot>, StorageError> {
        let mut rows = self.inner.scan_prefix(PREFIX, ..).await?;
        let mut hidden = Vec::new();
        while let Some(row) = rows.next().await? {
            let slot =
                u16::from_be_bytes(row.key[2..].try_into().map_err(|_| StorageError::Format)?);
            if hidden.len() == crate::cluster::transfer::MAX_TRANSFERS {
                return Err(StorageError::Format);
            }
            hidden.push(HiddenSlot::decode(slot, &row.value)?);
        }
        Ok(hidden)
    }

    pub(crate) fn set_hidden_slot(&self, hidden: HiddenSlot) -> Result<(), StorageError> {
        self.require_format(CHUNK_FORMAT_ID);
        let mut value = BytesMut::with_capacity(17);
        value.put_u8(u8::from(hidden.reclaim));
        value.extend_from_slice(&hidden.counts.encode());
        self.put(hidden_key(hidden.slot), value.freeze())
    }

    pub(crate) fn reveal_slot(&self, slot: u16) -> Result<(), StorageError> {
        self.delete(hidden_key(slot))
    }

    pub(crate) async fn reclaim_hidden_slot(&mut self) -> Result<(), StorageError> {
        let Some(mut hidden) = self
            .hidden_slots()
            .await?
            .into_iter()
            .find(|slot| slot.reclaim)
        else {
            return Ok(());
        };
        self.enable_slot_index();
        self.enable_key_counts();
        let mut rows = self.scan_components(slot_prefix(hidden.slot), None).await?;
        let mut bytes = 0;
        let mut roots = RootReader::default();
        for _ in 0..RECLAIM_ROWS {
            let Some((key, _, _)) = rows.next().await? else {
                if hidden.counts != SlotCounts::default() {
                    return Err(StorageError::Format);
                }
                return self.reveal_slot(hidden.slot);
            };
            let value = roots
                .find(&self.inner, &key)
                .await?
                .ok_or(StorageError::Format)?;
            bytes += value.len() + key.len() * 8 + 128;
            let root = Root::decode(value)?;
            hidden.counts.keys -= 1;
            hidden.counts.expires -= i64::from(root.deadline.is_some());
            self.replace_root_at(0, &key, Some(&root), None)?;
            if bytes >= RECLAIM_BYTES {
                break;
            }
        }
        self.set_hidden_slot(hidden)
    }
}
