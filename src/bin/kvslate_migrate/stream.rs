use std::fmt;

use redis::{Cmd, Value};
use sha2::{Digest, Sha256};

use super::value_hooks::{MigrationValue, add, info_field, info_map};
use super::{
    Ack, COLLECTION_ITEMS, COLLECTION_REPLY_BUDGET, Connection, Data, Extraction, Kind, Result,
    bulk_size,
};

const PAGE_SIZE: usize = 16;

#[derive(Clone, Copy, Default, Eq, Ord, PartialEq, PartialOrd)]
struct Id(u64, u64);

impl Id {
    fn parse(raw: &[u8]) -> Result<Self> {
        let (ms, seq) = std::str::from_utf8(raw)?
            .split_once('-')
            .ok_or("invalid stream ID")?;
        Ok(Self(ms.parse()?, seq.parse()?))
    }

    fn digest(self, digest: &mut Sha256) {
        digest.update(self.0.to_be_bytes());
        digest.update(self.1.to_be_bytes());
    }
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.0, self.1)
    }
}

pub(super) struct StreamValue {
    last: Id,
    deleted: Id,
    added: u64,
    entries: Vec<(Id, Vec<Vec<u8>>)>,
}

impl StreamValue {
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn writes(
        &self,
        key: &[u8],
        emit: &mut impl FnMut(Cmd, Ack, usize, usize) -> Result<bool>,
    ) -> Result<bool> {
        let key_size = bulk_size(key.len());
        if self.entries.is_empty() {
            // MKSTREAM can install an empty root even when all history fields are zero.
            const PLACEHOLDER: &str = "kvslate-migrate";
            let base = bulk_size(6) + key_size + bulk_size(PLACEHOLDER.len());
            let mut create = redis::cmd("XGROUP");
            create
                .arg("CREATE")
                .arg(key)
                .arg(PLACEHOLDER)
                .arg("0-0")
                .arg("MKSTREAM");
            if !emit(
                create,
                Ack::Ok,
                6,
                base + bulk_size(6) + bulk_size(3) + bulk_size(8),
            )? {
                return Ok(false);
            }
            let mut destroy = redis::cmd("XGROUP");
            destroy.arg("DESTROY").arg(key).arg(PLACEHOLDER);
            if !emit(destroy, Ack::Count(1), 4, base + bulk_size(7))? {
                return Ok(false);
            }
        }
        for (id, fields) in &self.entries {
            let id = id.to_string();
            let mut append = redis::cmd("XADD");
            append.arg(key).arg(&id).arg(fields);
            let body = bulk_size(4)
                + key_size
                + bulk_size(id.len())
                + fields
                    .iter()
                    .map(|item| bulk_size(item.len()))
                    .sum::<usize>();
            if !emit(append, Ack::Bulk(id.into_bytes()), 3 + fields.len(), body)? {
                return Ok(false);
            }
        }
        let last = self.last.to_string();
        let deleted = self.deleted.to_string();
        let added = self.added.to_string();
        let mut set_id = redis::cmd("XSETID");
        set_id
            .arg(key)
            .arg(&last)
            .arg("ENTRIESADDED")
            .arg(&added)
            .arg("MAXDELETEDID")
            .arg(&deleted);
        emit(
            set_id,
            Ack::Ok,
            7,
            bulk_size(6)
                + key_size
                + bulk_size(last.len())
                + bulk_size(12)
                + bulk_size(added.len())
                + bulk_size(12)
                + bulk_size(deleted.len()),
        )
    }
}

impl MigrationValue for StreamValue {
    type Payload = Self;
    const KIND: Kind = Kind::Stream;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        let groups: Vec<Value> = redis::cmd("XINFO").arg("GROUPS").arg(key).query(conn)?;
        if !groups.is_empty() {
            return Ok(Extraction::Unsupported(
                "stream consumer groups have no exact export and restore for consumer activity and pending delivery timestamps",
            ));
        }
        let info = info_map(
            redis::cmd("XINFO")
                .arg("STREAM")
                .arg(key)
                .arg("FULL")
                .arg("COUNT")
                .arg(1)
                .query(conn)?,
        )?;
        let length: usize = info_field(&info, "length")?;
        if length > COLLECTION_ITEMS {
            return Ok(Extraction::Oversize);
        }
        let last = Id::parse(&info_field::<Vec<u8>>(&info, "last-generated-id")?)?;
        let deleted = Id::parse(&info_field::<Vec<u8>>(&info, "max-deleted-entry-id")?)?;
        let first = Id::parse(&info_field::<Vec<u8>>(&info, "recorded-first-entry-id")?)?;
        let added = u64::try_from(info_field::<i64>(&info, "entries-added")?)?;
        if added < length as u64 || deleted > last {
            return Ok(Extraction::Unsupported(
                "stream history is outside the destination's XSETID contract",
            ));
        }

        let mut entries = Vec::with_capacity(length);
        let mut previous = Id::default();
        let mut start = "-".to_owned();
        let mut bytes = 0;
        loop {
            let count = PAGE_SIZE.min(length + 1 - entries.len());
            let page: Vec<(Vec<u8>, Vec<Vec<u8>>)> = redis::cmd("XRANGE")
                .arg(key)
                .arg(&start)
                .arg("+")
                .arg("COUNT")
                .arg(count)
                .query(conn)?;
            if page.is_empty() {
                break;
            }
            for (raw_id, fields) in page {
                let id = Id::parse(&raw_id)?;
                if id <= previous
                    || id > last
                    || entries.len() >= length
                    || fields.is_empty()
                    || !fields.len().is_multiple_of(2)
                {
                    return Err("XRANGE data differs from live stream metadata".into());
                }
                bytes += 64 + fields.iter().map(|field| 24 + field.len()).sum::<usize>();
                if bytes > COLLECTION_REPLY_BUDGET {
                    return Ok(Extraction::Oversize);
                }
                entries.push((id, fields));
                previous = id;
            }
            start = format!("({previous}");
        }
        if entries.len() != length {
            return Err("XRANGE length differs from live stream metadata".into());
        }
        if entries.first().map(|(id, _)| *id).unwrap_or_default() != first {
            return Ok(Extraction::Unsupported(
                "stream recorded-first-entry-id cannot be reconstructed from live entries",
            ));
        }
        Ok(Extraction::Present(Data::Stream(Self {
            last,
            deleted,
            added,
            entries,
        })))
    }

    fn migration_verify(stream: &Self, digest: &mut Sha256) {
        stream.last.digest(digest);
        stream.deleted.digest(digest);
        digest.update(stream.added.to_be_bytes());
        digest.update((stream.entries.len() as u64).to_be_bytes());
        for (id, fields) in &stream.entries {
            id.digest(digest);
            digest.update((fields.len() as u64).to_be_bytes());
            for field in fields {
                add(digest, field);
            }
        }
    }
}
