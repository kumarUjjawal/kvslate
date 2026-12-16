//! Logical migration hooks for each type admitted by the importer.
//!
//! The server-side copy, dump and restore contracts live in the parity plan.
//! The importer reads through RESP, so these hooks depend on the wire connection.

use redis::{FromRedisValue, Value};
use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use super::{
    Connection, Data, Extraction, Fingerprint, HashField, Kind, Result, read_collection, read_hash,
};

pub(super) trait MigrationValue {
    type Payload: ?Sized;
    const KIND: Kind;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction>;

    /// Feed a canonical, length-delimited representation into the verifier.
    fn migration_verify(value: &Self::Payload, digest: &mut Sha256);
}

pub(super) fn fingerprint<T: MigrationValue>(value: &T::Payload, deadline: i64) -> Fingerprint {
    let mut digest = Sha256::new();
    T::migration_verify(value, &mut digest);
    Fingerprint {
        kind: T::KIND,
        deadline,
        digest: digest.finalize().into(),
    }
}

pub(super) fn add(digest: &mut Sha256, bytes: &[u8]) {
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(bytes);
}

pub(super) fn info_map(values: Vec<Value>) -> Result<BTreeMap<String, Value>> {
    let mut map = BTreeMap::new();
    let mut values = values.into_iter();
    while let Some(label) = values.next() {
        let label = String::from_redis_value(&label)?;
        let value = values.next().ok_or("odd information reply")?;
        if map.insert(label, value).is_some() {
            return Err("duplicate label in information reply".into());
        }
    }
    Ok(map)
}

pub(super) fn info_field<T: FromRedisValue>(
    info: &BTreeMap<String, Value>,
    name: &str,
) -> Result<T> {
    let value = info
        .get(name)
        .ok_or_else(|| format!("information reply omitted {name}"))?;
    Ok(T::from_redis_value(value)?)
}

pub(super) struct StringValue;

impl MigrationValue for StringValue {
    type Payload = [u8];
    const KIND: Kind = Kind::String;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        let value: Option<Vec<u8>> = redis::cmd("GET").arg(key).query(conn)?;
        Ok(match value {
            Some(value) => Extraction::Present(Data::String(value)),
            None => Extraction::Missing,
        })
    }

    fn migration_verify(value: &[u8], digest: &mut Sha256) {
        add(digest, value);
    }
}

pub(super) struct HashValue;

impl MigrationValue for HashValue {
    type Payload = std::collections::BTreeMap<Vec<u8>, HashField>;
    const KIND: Kind = Kind::Hash;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        let mut hash = read_hash(conn, key)?;
        if let Extraction::Present(Data::Hash(fields)) = &mut hash {
            read_field_deadlines(conn, key, fields.iter_mut())?;
            // These are the destination's per-hash storage limits.
            let mut deadlines = std::collections::BTreeSet::new();
            let mut timed = 0;
            for field in fields.values().filter(|field| field.deadline >= 0) {
                deadlines.insert(field.deadline);
                timed += 1;
                if deadlines.len() > 512 || timed > 4096 {
                    return Ok(Extraction::Oversize);
                }
            }
        }
        Ok(hash)
    }

    fn migration_verify(fields: &Self::Payload, digest: &mut Sha256) {
        for (field, value) in fields {
            add(digest, field);
            add(digest, &value.value);
            digest.update(value.deadline.to_be_bytes());
        }
    }
}

fn read_field_deadlines<'a>(
    conn: &mut Connection,
    key: &[u8],
    fields: impl Iterator<Item = (&'a Vec<u8>, &'a mut HashField)>,
) -> Result<()> {
    use super::{MAX_FRAME, bulk_size};

    let supported = if let Some(supported) = conn.hash_field_expiry {
        supported
    } else {
        let supported = super::namespaces::command_supported(conn, "HPEXPIRETIME")?;
        conn.hash_field_expiry = Some(supported);
        supported
    };
    if !supported {
        return Ok(());
    }
    let base = bulk_size(key.len()) + 64;
    let mut fields = fields.peekable();
    while fields.peek().is_some() {
        let mut batch = Vec::new();
        let mut bytes = base;
        while let Some((field, _)) = fields.peek() {
            let next = bytes + bulk_size(field.len());
            if batch.len() == 256 || (next > MAX_FRAME && !batch.is_empty()) {
                break;
            }
            if next > MAX_FRAME {
                return Err("hash field deadline probe exceeds the request budget".into());
            }
            bytes = next;
            batch.push(fields.next().unwrap());
        }
        let mut command = redis::cmd("HPEXPIRETIME");
        let times: Vec<i64> = command
            .arg(key)
            .arg("FIELDS")
            .arg(batch.len())
            .arg(
                batch
                    .iter()
                    .map(|(field, _)| field.as_slice())
                    .collect::<Vec<_>>(),
            )
            .query(conn)?;
        if times.len() != batch.len() || times.iter().any(|&time| time < -1) {
            return Err("hash fields changed during deadline verification".into());
        }
        for ((_, field), time) in batch.into_iter().zip(times) {
            field.deadline = time;
        }
    }
    Ok(())
}

pub(super) struct SetValue;
pub(super) struct ListValue;

impl MigrationValue for SetValue {
    type Payload = [Vec<u8>];
    const KIND: Kind = Kind::Set;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        read_collection(conn, key, true)
    }

    fn migration_verify(members: &Self::Payload, digest: &mut Sha256) {
        // Extraction already sorted the members by bytes and rejected duplicates.
        ListValue::migration_verify(members, digest);
    }
}

impl MigrationValue for ListValue {
    type Payload = [Vec<u8>];
    const KIND: Kind = Kind::List;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        read_collection(conn, key, false)
    }

    fn migration_verify(items: &Self::Payload, digest: &mut Sha256) {
        for item in items {
            add(digest, item);
        }
    }
}

pub(super) struct SortedSetValue;

impl MigrationValue for SortedSetValue {
    type Payload = std::collections::BTreeMap<Vec<u8>, u64>;
    const KIND: Kind = Kind::Zset;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        use super::{COLLECTION_ITEMS, COLLECTION_REPLY_BUDGET, MAX_PAGES, scan};

        let cardinality: usize = redis::cmd("ZCARD").arg(key).query(conn)?;
        if cardinality > COLLECTION_ITEMS {
            return Ok(Extraction::Oversize);
        }
        let mut cursor = b"0".to_vec();
        let mut members = Self::Payload::new();
        let mut bytes = 16;
        for _ in 0..MAX_PAGES {
            let (next, entries) = scan(conn, Some(("ZSCAN", key)), &cursor)?;
            let mut entries = entries.into_iter();
            while let Some(member) = entries.next() {
                let raw = entries
                    .next()
                    .ok_or("ZSCAN returned an odd member/score list")?;
                let score = std::str::from_utf8(&raw)?.parse::<f64>()?;
                if score.is_nan() {
                    return Err("ZSCAN returned a NaN score".into());
                }
                // Redis treats both signs of zero as the same score.
                let bits = if score == 0.0 { 0 } else { score.to_bits() };
                if let Some(previous) = members.get(&member) {
                    if *previous != bits {
                        return Err("ZSCAN returned conflicting scores for a member".into());
                    }
                    continue;
                }
                bytes += 64 + member.len();
                if bytes > COLLECTION_REPLY_BUDGET || members.len() == COLLECTION_ITEMS {
                    return Ok(Extraction::Oversize);
                }
                members.insert(member, bits);
            }
            if next == b"0" {
                if members.len() != cardinality || members.is_empty() {
                    return Err("sorted set cardinality changed during extraction".into());
                }
                return Ok(Extraction::Present(Data::Zset(members)));
            }
            cursor = next;
        }
        Err("ZSCAN exceeded the page budget".into())
    }

    fn migration_verify(members: &Self::Payload, digest: &mut Sha256) {
        for (member, bits) in members {
            add(digest, member);
            digest.update(bits.to_be_bytes());
        }
    }
}
