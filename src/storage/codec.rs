use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

use bytes::Bytes;

use super::StorageError;
use crate::streams::Metadata as StreamMetadata;

pub(super) const MAX_VALUE: usize = crate::resp::MAX_FRAME;

// Root value tags and store format markers. Root record version remains 1.
//
// Value                       Root tag   Format marker   Status
// String (including bitmap)       1            1         Active
// Hash                            2            1         Active
// Set                             3            2         Active
// List                            4            2         Active
// Sorted set (including geo)      5            2         Active
// JSON                            6            3         Active
// Bloom filter                    7            4         Active
// Sorted integers                 8            5         Active
// Stream                          9            6         Active
// t-digest                       10            7         Active
// Time series                    11            8         Active
// HyperLogLog                    12            9         Reserved if its layout needs a new type
// Namespace epochs                 —           10         Active
// Namespace credentials            —           11         Active
// Hash field deadlines             2           12         Active (optional hash payload)
// Stream consumer groups           —           13         Active (generation-scoped rows)
// Function catalogs                —           14         Active
// Change capture                   —           15         Active
//
// Formats are store-wide gates, not record tags. The integrator must preserve
// every enabled layout on open and record it atomically with the first write.
// Markers list enabled layouts above format 1.
// Reserved values are rejected by the current readers.
const STRING: u8 = 1;
const HASH: u8 = 2;
const SET: u8 = 3;
const LIST: u8 = 4;
const ZSET: u8 = 5;
const JSON: u8 = 6;
pub(super) const JSON_FORMAT: u8 = 3;
const BLOOM: u8 = 7;
pub(super) const BLOOM_FORMAT: u8 = 4;
const SORTED_INT: u8 = 8;
pub(super) const SORTED_INT_FORMAT: u8 = 5;
const STREAM: u8 = 9;
pub(super) const STREAM_FORMAT: u8 = 6;
const TDIGEST: u8 = 10;
pub(super) const TDIGEST_FORMAT: u8 = 7;
const TIMESERIES: u8 = 11;
pub(super) const TIMESERIES_FORMAT: u8 = 8;
pub(super) const HASH_FIELD_FORMAT: u8 = 12;
pub(crate) const STREAM_GROUPS_FORMAT: u8 = 13;
pub(super) const FUNCTION_FORMAT: u8 = 14;
pub(crate) const MAX_HASH_DEADLINES: usize = 512;
pub(crate) const MAX_TIMED_HASH_FIELDS: u64 = 4096;
pub(crate) type HashDeadlines = BTreeMap<i64, u64>;

pub(crate) fn live_hash_count(count: u64, deadlines: &HashDeadlines, now: i64) -> u64 {
    count - deadlines.range(..=now).map(|(_, count)| count).sum::<u64>()
}

#[derive(Clone, Debug)]
pub(crate) enum Value {
    String(Bytes),
    Json(Bytes),
    TDigest(Bytes),
    TimeSeries(Bytes),
    Hash {
        generation: u64,
        count: u64,
        deadlines: HashDeadlines,
    },
    Set {
        generation: u64,
        count: u64,
    },
    List {
        generation: u64,
        left: i64,
        right: i64,
    },
    Zset {
        generation: u64,
        count: u64,
    },
    Bloom {
        generation: u64,
        metadata: crate::bloom::Metadata,
    },
    SortedInt {
        generation: u64,
        count: u64,
    },
    Stream(StreamMetadata),
}

#[derive(Clone)]
pub(crate) struct Root {
    pub(crate) deadline: Option<i64>,
    pub(crate) value: Value,
}

impl Value {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Json(_) => "json",
            Self::TDigest(_) => "TDIS-TYPE",
            Self::TimeSeries(_) => "timeseries",
            Self::Hash { .. } => "hash",
            Self::Set { .. } => "set",
            Self::List { .. } => "list",
            Self::Zset { .. } => "zset",
            Self::Bloom { .. } => "MBbloom--",
            Self::SortedInt { .. } => "sortedint",
            Self::Stream(_) => "stream",
        }
    }
    pub(super) fn required_format(&self) -> u8 {
        match self {
            Self::Hash { deadlines, .. } if !deadlines.is_empty() => HASH_FIELD_FORMAT,
            Self::String(_) | Self::Hash { .. } => 1,
            Self::Set { .. } | Self::List { .. } | Self::Zset { .. } => 2,
            Self::Json(_) => JSON_FORMAT,
            Self::Bloom { .. } => BLOOM_FORMAT,
            Self::SortedInt { .. } => SORTED_INT_FORMAT,
            Self::Stream(_) => STREAM_FORMAT,
            Self::TDigest(_) => TDIGEST_FORMAT,
            Self::TimeSeries(_) => TIMESERIES_FORMAT,
        }
    }

    pub(super) fn tag(&self) -> u8 {
        match self {
            Self::String(_) => STRING,
            Self::Json(_) => JSON,
            Self::TDigest(_) => TDIGEST,
            Self::TimeSeries(_) => TIMESERIES,
            Self::Hash { .. } => HASH,
            Self::Set { .. } => SET,
            Self::List { .. } => LIST,
            Self::Zset { .. } => ZSET,
            Self::Bloom { .. } => BLOOM,
            Self::SortedInt { .. } => SORTED_INT,
            Self::Stream(_) => STREAM,
        }
    }
}

impl Root {
    pub(crate) fn string(value: Bytes) -> Self {
        Self {
            deadline: None,
            value: Value::String(value),
        }
    }

    pub(crate) fn is_live(&self, now: i64) -> bool {
        self.deadline.is_none_or(|deadline| now <= deadline)
            && match &self.value {
                Value::Hash {
                    count, deadlines, ..
                } => live_hash_count(*count, deadlines, now) > 0,
                _ => true,
            }
    }

    pub(crate) fn next_hash_field_deadline(&self, now: i64) -> Option<i64> {
        match &self.value {
            Value::Hash { deadlines, .. } => deadlines
                .range((Excluded(now), Unbounded))
                .next()
                .map(|(deadline, _)| *deadline),
            _ => None,
        }
    }

    pub(crate) fn generation(&self) -> Option<u64> {
        match self.value {
            Value::Bloom { generation, .. } | Value::SortedInt { generation, .. } => {
                Some(generation)
            }
            Value::String(_) | Value::Json(_) | Value::TDigest(_) | Value::TimeSeries(_) => None,
            Value::Hash { generation, .. }
            | Value::Set { generation, .. }
            | Value::List { generation, .. }
            | Value::Zset { generation, .. } => Some(generation),
            Value::Stream(metadata) => Some(metadata.generation),
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&[1, self.value.tag()]);
        match self.deadline {
            Some(deadline) => {
                bytes.push(1);
                bytes.extend_from_slice(&deadline.to_be_bytes());
            }
            None => bytes.push(0),
        }
        match &self.value {
            Value::String(value)
            | Value::Json(value)
            | Value::TDigest(value)
            | Value::TimeSeries(value) => bytes.extend_from_slice(value),
            Value::Hash {
                generation,
                count,
                deadlines,
            } => {
                bytes.extend_from_slice(&generation.to_be_bytes());
                bytes.extend_from_slice(&count.to_be_bytes());
                for (deadline, fields) in deadlines {
                    bytes.extend_from_slice(&deadline.to_be_bytes());
                    bytes.extend_from_slice(&fields.to_be_bytes());
                }
            }
            Value::Set { generation, count }
            | Value::Zset { generation, count }
            | Value::SortedInt { generation, count } => {
                bytes.extend_from_slice(&generation.to_be_bytes());
                bytes.extend_from_slice(&count.to_be_bytes());
            }
            Value::Bloom {
                generation,
                metadata,
            } => {
                bytes.extend_from_slice(&generation.to_be_bytes());
                metadata.encode(&mut bytes);
            }
            Value::List {
                generation,
                left,
                right,
            } => {
                bytes.extend_from_slice(&generation.to_be_bytes());
                bytes.extend_from_slice(&left.to_be_bytes());
                bytes.extend_from_slice(&right.to_be_bytes());
            }
            Value::Stream(metadata) => metadata.encode(&mut bytes),
        }
        bytes
    }

    pub(crate) fn decode(bytes: Bytes) -> Result<Self, StorageError> {
        let (tag, deadline, offset) = match bytes.as_ref() {
            [1, tag, 0, ..] => (*tag, None, 3),
            [1, tag, 1, a, b, c, d, e, f, g, h, ..] => (
                *tag,
                Some(i64::from_be_bytes([*a, *b, *c, *d, *e, *f, *g, *h])),
                11,
            ),
            _ => return Err(StorageError::Format),
        };
        let payload = bytes.slice(offset..);
        let value = match tag {
            STRING if payload.len() <= MAX_VALUE => Value::String(payload),
            JSON if (1..=MAX_VALUE).contains(&payload.len()) => Value::Json(payload),
            TDIGEST if payload.len() <= MAX_VALUE => Value::TDigest(payload),
            TIMESERIES if payload.len() <= MAX_VALUE => Value::TimeSeries(payload),
            HASH | SET | ZSET | SORTED_INT if payload.len() >= 16 => {
                let generation = read_u64(&payload[..8])?;
                let count = read_u64(&payload[8..16])?;
                if generation == 0 || count == 0 || count > i64::MAX as u64 {
                    return Err(StorageError::Format);
                }
                let suffix = &payload[16..];
                match tag {
                    HASH => Value::Hash {
                        generation,
                        count,
                        deadlines: decode_hash_deadlines(suffix, count)?,
                    },
                    SET if suffix.is_empty() => Value::Set { generation, count },
                    ZSET if suffix.is_empty() => Value::Zset { generation, count },
                    SORTED_INT if suffix.is_empty() => Value::SortedInt { generation, count },
                    _ => return Err(StorageError::Format),
                }
            }
            BLOOM if payload.len() == 32 => {
                let generation = read_u64(&payload[..8])?;
                if generation == 0 {
                    return Err(StorageError::Format);
                }
                let metadata = crate::bloom::Metadata::decode(&payload[8..])?;
                Value::Bloom {
                    generation,
                    metadata,
                }
            }
            LIST if payload.len() == 24 => {
                let generation = read_u64(&payload[..8])?;
                let left = read_u64(&payload[8..16])? as i64;
                let right = read_u64(&payload[16..])? as i64;
                if generation == 0
                    || right
                        .checked_sub(left)
                        .and_then(|diff| diff.checked_add(1))
                        .is_none_or(|count| count <= 0)
                {
                    return Err(StorageError::Format);
                }
                Value::List {
                    generation,
                    left,
                    right,
                }
            }
            STREAM => Value::Stream(StreamMetadata::decode(&payload)?),
            _ => return Err(StorageError::Format),
        };
        Ok(Self { deadline, value })
    }
}

fn decode_hash_deadlines(bytes: &[u8], count: u64) -> Result<HashDeadlines, StorageError> {
    if !bytes.len().is_multiple_of(16) || bytes.len() / 16 > MAX_HASH_DEADLINES {
        return Err(StorageError::Format);
    }
    let mut deadlines = HashDeadlines::new();
    let mut remaining = count;
    for pair in bytes.chunks_exact(16) {
        let deadline = read_u64(&pair[..8])? as i64;
        let fields = read_u64(&pair[8..])?;
        if deadline <= 0
            || fields == 0
            || deadlines
                .last_key_value()
                .is_some_and(|(d, _)| deadline <= *d)
        {
            return Err(StorageError::Format);
        }
        remaining = remaining.checked_sub(fields).ok_or(StorageError::Format)?;
        deadlines.insert(deadline, fields);
    }
    if count - remaining > MAX_TIMED_HASH_FIELDS {
        return Err(StorageError::Format);
    }
    Ok(deadlines)
}

pub(crate) fn update_hash_deadline(
    deadlines: &mut HashDeadlines,
    old: Option<i64>,
    new: Option<i64>,
) -> Result<(), StorageError> {
    if old == new {
        return Ok(());
    }
    if let Some(old) = old {
        let fields = deadlines.get_mut(&old).ok_or(StorageError::Format)?;
        *fields -= 1;
        if *fields == 0 {
            deadlines.remove(&old);
        }
    }
    if let Some(new) = new {
        *deadlines.entry(new).or_default() += 1;
    }
    Ok(())
}

pub(super) fn append_component(out: &mut Vec<u8>, component: &[u8]) {
    for &byte in component {
        out.push(byte);
        if byte == 0 {
            out.push(255);
        }
    }
    out.extend_from_slice(&[0, 0]);
}

pub(crate) const ROOT: u8 = 0x10;

pub(crate) fn row_prefix(tag: u8, epoch: u64) -> Vec<u8> {
    let mut out = vec![tag];
    append_epoch(&mut out, epoch);
    out
}

fn append_epoch(out: &mut Vec<u8>, epoch: u64) {
    if epoch == 0 {
        out.extend_from_slice(&[0, 0]);
    } else {
        out.extend_from_slice(&[0, 1]);
        out.extend_from_slice(&epoch.to_be_bytes());
    }
}

fn decode_epoch(bytes: &[u8]) -> Result<(u64, &[u8]), StorageError> {
    match bytes {
        [0, 0, rest @ ..] => Ok((0, rest)),
        [0, 1, rest @ ..] if rest.len() >= 8 => {
            let epoch = read_u64(&rest[..8])?;
            if epoch == 0 {
                return Err(StorageError::Format);
            }
            Ok((epoch, &rest[8..]))
        }
        _ => Err(StorageError::Format),
    }
}

pub(crate) fn change_root_key(row: &[u8]) -> Result<Option<(u64, Bytes)>, StorageError> {
    let Some(encoded) = row.strip_prefix(&[ROOT]) else {
        return Ok(None);
    };
    let (epoch, encoded) = decode_epoch(encoded)?;
    let (key, suffix) = decode_component(encoded)?;
    if !suffix.is_empty() {
        return Err(StorageError::Format);
    }
    Ok(Some((epoch, key.into())))
}

pub(super) fn change_slot_key(row: &[u8]) -> Result<Option<Bytes>, StorageError> {
    match row.first().copied() {
        Some(ROOT) => Ok(change_root_key(row)?
            .filter(|(epoch, _)| *epoch == 0)
            .map(|(_, key)| key)),
        Some(FIELD | FIELD_DEADLINE) => {
            let (epoch, suffix) = decode_epoch(&row[1..])?;
            let (key, tail) = decode_component(suffix)?;
            if tail.len() < 8 {
                return Err(StorageError::Format);
            }
            Ok((epoch == 0).then(|| key.into()))
        }
        _ => Ok(None),
    }
}

pub(super) fn root_key(epoch: u64, key: &[u8]) -> Vec<u8> {
    let mut out = row_prefix(ROOT, epoch);
    append_component(&mut out, key);
    out
}

pub(crate) const EXPIRY: u8 = 0x30;
pub(super) const FIELD_EXPIRY: u8 = 0x31;

pub(super) fn deadline_bytes(deadline: i64) -> [u8; 8] {
    ((deadline as u64) ^ (1 << 63)).to_be_bytes()
}

pub(super) fn expiry_key(epoch: u64, deadline: i64, key: &[u8]) -> Vec<u8> {
    deadline_key(EXPIRY, epoch, deadline, key)
}

fn deadline_key(tag: u8, epoch: u64, deadline: i64, key: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&deadline_bytes(deadline));
    append_epoch(&mut out, epoch);
    append_component(&mut out, key);
    out
}

pub(super) fn field_expiry_key(
    epoch: u64,
    deadline: i64,
    key: &[u8],
    generation: u64,
    field: &[u8],
) -> Vec<u8> {
    let mut out = deadline_key(FIELD_EXPIRY, epoch, deadline, key);
    out.extend_from_slice(&generation.to_be_bytes());
    append_component(&mut out, field);
    out
}

pub(super) struct FieldExpiry {
    pub(super) epoch: u64,
    pub(super) deadline: i64,
    pub(super) key: Vec<u8>,
    pub(super) generation: u64,
    pub(super) field: Vec<u8>,
}

pub(super) fn decode_field_expiry(bytes: &[u8]) -> Result<FieldExpiry, StorageError> {
    let (epoch, deadline, suffix) = decode_deadline_prefix(FIELD_EXPIRY, bytes)?;
    let (key, suffix) = decode_component(suffix)?;
    let (generation, suffix) = suffix.split_at_checked(8).ok_or(StorageError::Format)?;
    let generation = read_u64(generation)?;
    let (field, tail) = decode_component(suffix)?;
    if !tail.is_empty() || generation == 0 || deadline <= 0 {
        return Err(StorageError::Format);
    }
    Ok(FieldExpiry {
        epoch,
        deadline,
        key,
        generation,
        field,
    })
}

pub(super) fn decode_component(mut bytes: &[u8]) -> Result<(Vec<u8>, &[u8]), StorageError> {
    let mut out = Vec::new();
    while let Some((&byte, rest)) = bytes.split_first() {
        if out.len() > MAX_VALUE {
            return Err(StorageError::Format);
        }
        bytes = rest;
        if byte == 0 {
            match bytes.split_first() {
                Some((&0, tail)) => return Ok((out, tail)),
                Some((&255, tail)) => bytes = tail,
                _ => return Err(StorageError::Format),
            }
        }
        out.push(byte);
    }
    Err(StorageError::Format)
}

pub(crate) fn decode_expiry(bytes: &[u8]) -> Result<(u64, i64, Vec<u8>), StorageError> {
    let (epoch, deadline, suffix) = decode_deadline_prefix(EXPIRY, bytes)?;
    let (key, tail) = decode_component(suffix)?;
    if !tail.is_empty() {
        return Err(StorageError::Format);
    }
    Ok((epoch, deadline, key))
}

fn decode_deadline_prefix(tag: u8, bytes: &[u8]) -> Result<(u64, i64, &[u8]), StorageError> {
    if bytes.first() != Some(&tag) {
        return Err(StorageError::Format);
    }
    let numeric: [u8; 8] = bytes
        .get(1..9)
        .ok_or(StorageError::Format)?
        .try_into()
        .unwrap();
    let (epoch, suffix) = decode_epoch(&bytes[9..])?;
    Ok((
        epoch,
        (u64::from_be_bytes(numeric) ^ (1 << 63)) as i64,
        suffix,
    ))
}

pub(super) const GENERATION: [u8; 4] = [1, 1, 0, 0];
pub(crate) const FIELD: u8 = 0x20;
pub(super) const FIELD_DEADLINE: u8 = 0x21;
pub(crate) const RETIRED: u8 = 0x40;

pub(crate) fn collection_key(tag: u8, epoch: u64, key: &[u8], generation: u64) -> Vec<u8> {
    let mut out = row_prefix(tag, epoch);
    append_component(&mut out, key);
    out.extend_from_slice(&generation.to_be_bytes());
    out
}

pub(super) fn field_key(epoch: u64, key: &[u8], generation: u64, field: &[u8]) -> Vec<u8> {
    component_key(FIELD, epoch, key, generation, field)
}

pub(super) fn field_deadline_key(epoch: u64, key: &[u8], generation: u64, field: &[u8]) -> Vec<u8> {
    component_key(FIELD_DEADLINE, epoch, key, generation, field)
}

fn component_key(tag: u8, epoch: u64, key: &[u8], generation: u64, field: &[u8]) -> Vec<u8> {
    let mut out = collection_key(tag, epoch, key, generation);
    append_component(&mut out, field);
    out
}

pub(crate) fn retired_key(bytes: &[u8]) -> Result<(u64, Vec<u8>, u64), StorageError> {
    let Some(suffix) = bytes.strip_prefix(&[RETIRED]) else {
        return Err(StorageError::Format);
    };
    let (epoch, suffix) = decode_epoch(suffix)?;
    let (key, tail) = decode_component(suffix)?;
    let generation = read_u64(tail)?;
    if generation == 0 {
        return Err(StorageError::Format);
    }
    Ok((epoch, key, generation))
}

pub(crate) fn read_u64(bytes: &[u8]) -> Result<u64, StorageError> {
    Ok(u64::from_be_bytes(
        bytes.try_into().map_err(|_| StorageError::Format)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_root_golden_and_ordering() {
        assert_eq!(
            root_key(0, b"a\0\xff"),
            [0x10, 0, 0, b'a', 0, 255, 255, 0, 0]
        );
        let keys: &[&[u8]] = &[b"", b"\0", b"\0\0", b"\0\xff", b"a", b"a\0", b"\xff"];
        assert!(
            keys.windows(2)
                .all(|pair| root_key(0, pair[0]) < root_key(0, pair[1]))
        );
        let row = Root::string(Bytes::from_static(b"\0\xff"));
        assert_eq!(row.encode(), [1, 1, 0, 0, 255]);
        assert!(
            matches!(Root::decode(row.encode().into()).unwrap().value, Value::String(v) if v == b"\0\xff".as_slice())
        );
        assert!(Root::decode(Bytes::from_static(&[1, 1, 1, 0])).is_err());
    }

    #[test]
    fn mutated_records_either_reject_or_round_trip_canonically() {
        let roots = [
            Root {
                deadline: Some(0),
                value: Value::String(Bytes::from_static(b"\0\xff")),
            },
            Root {
                deadline: None,
                value: Value::Hash {
                    generation: 1,
                    count: 2,
                    deadlines: HashDeadlines::from([(10, 1), (50, 1)]),
                },
            },
        ];
        for original in roots.map(|root| root.encode()) {
            for length in 0..=original.len() {
                let record = &original[..length];
                if let Ok(root) = Root::decode(Bytes::copy_from_slice(record)) {
                    assert_eq!(root.encode(), record);
                }
            }
            for offset in 0..original.len() {
                for byte in 0..=u8::MAX {
                    let mut record = original.clone();
                    record[offset] = byte;
                    if let Ok(root) = Root::decode(Bytes::copy_from_slice(&record)) {
                        assert_eq!(root.encode(), record);
                    }
                }
            }
        }
        let deadlines = [i64::MIN, -1, 0, 1, i64::MAX];
        let keys = deadlines.map(|deadline| expiry_key(0, deadline, b"\0\xff"));
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        for (key, deadline) in keys.iter().zip(deadlines) {
            assert_eq!(
                decode_expiry(key).unwrap(),
                (0, deadline, b"\0\xff".to_vec())
            );
        }
    }
}
