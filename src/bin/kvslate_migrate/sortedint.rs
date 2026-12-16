use redis::Cmd;
use sha2::{Digest, Sha256};

use super::value_hooks::MigrationValue;
use super::{
    Ack, COLLECTION_ITEMS, COLLECTION_REPLY_BUDGET, Connection, Data, Extraction, Kind, Result,
    bulk_size,
};

const CARDINALITY_ERROR: &str = "SIRANGEBYVALUE count differs from live SICARD";

pub(super) struct SortedIntValue;

impl SortedIntValue {
    pub(super) fn writes(
        key: &[u8],
        values: &[u64],
        emit: &mut impl FnMut(Cmd, Ack, usize, usize) -> Result<bool>,
    ) -> Result<bool> {
        let page = page_size(key);
        if page == 0 {
            return Ok(false);
        }
        let base = bulk_size(5) + bulk_size(key.len());
        for chunk in values.chunks(page) {
            let mut command = redis::cmd("SIADD");
            command.arg(key);
            let mut body = base;
            for value in chunk {
                let value = value.to_string();
                body += bulk_size(value.len());
                command.arg(value);
            }
            if !emit(command, Ack::Count(chunk.len()), chunk.len() + 2, body)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

// The destination's sorted-integer work budget accounts for the escaped
// parent key on every row. Use equally bounded reads and writes.
fn page_size(key: &[u8]) -> usize {
    64.min(COLLECTION_REPLY_BUDGET / (2 * key.len() + 48))
}

impl MigrationValue for SortedIntValue {
    type Payload = [u64];
    const KIND: Kind = Kind::SortedInt;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        let length: usize = redis::cmd("SICARD").arg(key).query(conn)?;
        let count = page_size(key);
        if length > COLLECTION_ITEMS || count == 0 {
            return Ok(Extraction::Oversize);
        }
        let mut values = Vec::with_capacity(length);
        let mut lower = "0".to_owned();
        loop {
            let page: Vec<u64> = redis::cmd("SIRANGEBYVALUE")
                .arg(key)
                .arg(&lower)
                .arg(u64::MAX)
                .arg("LIMIT")
                .arg(0)
                .arg(count)
                .query(conn)?;
            if page.is_empty() {
                break;
            }
            if values.len() + page.len() > length {
                return Ok(Extraction::Unsupported(CARDINALITY_ERROR));
            }
            if page.len() > count
                || page.windows(2).any(|pair| pair[0] >= pair[1])
                || values.last().is_some_and(|last| *last >= page[0])
            {
                return Err("sorted integers changed during extraction".into());
            }
            let last = *page.last().unwrap();
            values.extend(page);
            if last == u64::MAX {
                break;
            }
            lower = format!("({last}");
        }
        if values.len() != length {
            return Ok(Extraction::Unsupported(CARDINALITY_ERROR));
        }
        if values.is_empty() {
            return Ok(Extraction::Unsupported(
                "empty sorted integer key has no destination representation",
            ));
        }
        Ok(Extraction::Present(Data::SortedInt(values)))
    }

    fn migration_verify(values: &[u64], digest: &mut Sha256) {
        digest.update((values.len() as u64).to_be_bytes());
        for value in values {
            digest.update(value.to_be_bytes());
        }
    }
}
