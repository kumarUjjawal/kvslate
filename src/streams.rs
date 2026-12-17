mod groups;

pub(crate) use groups::{is_group_field, read_group};

use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Unbounded};

use bytes::{Buf, BufMut, Bytes};

use crate::command::streams::{AddId, IdRange, StreamCommand, Threshold, Trim};
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit, wrong_type};
use crate::resp::{MAX_ARGS, MAX_FRAME, Reply};
use crate::storage::{Root, StorageError, Txn, Value};

pub(crate) const ENTRY_ROW: u8 = b'e';

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Id(u128);

impl Id {
    pub(crate) const MIN: Self = Self(0);
    pub(crate) const MAX: Self = Self(u128::MAX);

    pub(crate) fn new(ms: u64, seq: u64) -> Self {
        Self((u128::from(ms) << 64) | u128::from(seq))
    }

    fn ms(self) -> u64 {
        (self.0 >> 64) as u64
    }

    fn seq(self) -> u64 {
        self.0 as u64
    }

    pub(crate) fn bytes(self) -> [u8; 16] {
        self.0.to_be_bytes()
    }

    fn component(self) -> [u8; 17] {
        let mut name = [ENTRY_ROW; 17];
        name[1..].copy_from_slice(&self.bytes());
        name
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self, StorageError> {
        Ok(Self(u128::from_be_bytes(
            bytes.try_into().map_err(|_| StorageError::Format)?,
        )))
    }

    fn reply(self) -> Reply {
        Reply::bulk(format!("{}-{}", self.ms(), self.seq()))
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Metadata {
    pub(crate) generation: u64,
    pub(crate) count: u64,
    last_generated: Id,
    max_deleted: Id,
    entries_added: u64,
}

impl Metadata {
    pub(crate) fn encode(self, bytes: &mut Vec<u8>) {
        bytes.put_u64(self.generation);
        bytes.put_u64(self.count);
        bytes.put_u128(self.last_generated.0);
        bytes.put_u128(self.max_deleted.0);
        bytes.put_u64(self.entries_added);
    }

    pub(crate) fn decode(mut bytes: &[u8]) -> Result<Self, StorageError> {
        if bytes.len() != 56 {
            return Err(StorageError::Format);
        }
        let metadata = Self {
            generation: bytes.get_u64(),
            count: bytes.get_u64(),
            last_generated: Id(bytes.get_u128()),
            max_deleted: Id(bytes.get_u128()),
            entries_added: bytes.get_u64(),
        };
        if metadata.generation == 0
            || metadata.count > metadata.entries_added
            || metadata.entries_added > i64::MAX as u64
            || metadata.max_deleted > metadata.last_generated
            || (metadata.count > 0 && metadata.last_generated == Id::MIN)
        {
            return Err(StorageError::Format);
        }
        Ok(metadata)
    }
}

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    key: &[u8],
    command: StreamCommand,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    if let StreamCommand::Read { first, rest, count } = command {
        let sources =
            std::iter::once((key, first)).chain(rest.iter().map(|(key, id)| (key.as_ref(), *id)));
        return Ok(read(txn, sources, count, now, work).await?.into());
    }
    if matches!(command, StreamCommand::Range { count: Some(0), .. }) {
        return Ok(Reply::Bulk(None).into());
    }
    if let StreamCommand::Group(command) = command {
        return Ok(groups::evaluate(txn, key, *command, now, work)
            .await?
            .into());
    }
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let metadata = match live.map(|root| &root.value) {
        Some(Value::Stream(metadata)) => Some(*metadata),
        None => None,
        _ => return Ok(wrong_type().into()),
    };
    let stream = Stream {
        txn,
        key,
        deadline: live.and_then(|root| root.deadline),
        previous,
    };
    let reply = match command {
        StreamCommand::Add {
            nomkstream,
            id,
            trim,
            fields,
        } => {
            if nomkstream && metadata.is_none() {
                Reply::Bulk(None)
            } else {
                stream
                    .add(metadata.unwrap_or_default(), id, trim, fields, now, work)
                    .await?
            }
        }
        StreamCommand::Range {
            bounds,
            reverse,
            count,
        } => {
            stream
                .range(metadata.unwrap_or_default(), bounds, reverse, count, work)
                .await?
        }
        StreamCommand::Len(with_id) => {
            stream
                .len(metadata.unwrap_or_default(), with_id, work)
                .await?
        }
        StreamCommand::Trim(trim) => {
            stream
                .trim(metadata.unwrap_or_default(), trim, work)
                .await?
        }
        StreamCommand::Delete(ids) => {
            stream
                .delete(metadata.unwrap_or_default(), ids, work)
                .await?
        }
        StreamCommand::SetId {
            last,
            entries_added,
            max_deleted,
        } => {
            stream
                .set_id(metadata, last, entries_added, max_deleted)
                .await?
        }
        StreamCommand::Info(full) => match metadata {
            Some(metadata) => stream.info(metadata, full, work).await?,
            None => Reply::error("ERR no such key"),
        },
        StreamCommand::Read { .. } | StreamCommand::Group(_) => unreachable!(),
    };
    Ok(reply.into())
}

struct Stream<'a> {
    txn: &'a Txn,
    key: &'a [u8],
    previous: Option<Root>,
    deadline: Option<i64>,
}

impl Stream<'_> {
    fn save(&self, metadata: Metadata) -> Result<(), StorageError> {
        let next = Root {
            deadline: self.deadline,
            value: Value::Stream(metadata),
        };
        self.txn
            .replace_root(self.key, self.previous.as_ref(), Some(&next))
    }

    async fn add(
        &self,
        mut metadata: Metadata,
        id: AddId,
        trim: Option<Trim>,
        fields: Vec<Bytes>,
        now: i64,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        let id = match next_id(id, metadata.last_generated, now) {
            Ok(id) => id,
            Err(reply) => return Ok(reply),
        };
        if metadata.entries_added == i64::MAX as u64 {
            return Ok(Reply::error(
                "ERR Kvslate stream entries-added counter is exhausted",
            ));
        }
        let mut plan = Vec::new();
        let mut keep = true;
        if let Some(mut trim) = trim {
            let trim_new = match &mut trim.threshold {
                Threshold::MaxLen(max) if *max > 0 => {
                    *max -= 1;
                    false
                }
                Threshold::MaxLen(_) => true,
                Threshold::MinId(min) => id < *min,
            };
            let Some(ids) = self.plan_trim(metadata, trim, work, 1).await? else {
                return Ok(work_limit());
            };
            plan = ids;
            keep = !trim_new || trim.limit.is_some_and(|limit| plan.len() as u64 >= limit);
        }
        // Plan and validate all user-visible limits before staging any rows in EXEC.
        if metadata.generation == 0 {
            metadata.generation = self.txn.allocate_generation().await?;
        }
        self.remove(&mut metadata, &plan)?;
        if keep {
            self.txn.put_field(
                self.key,
                metadata.generation,
                &id.component(),
                encode_fields(fields),
            )?;
            metadata.count += 1;
        } else {
            metadata.max_deleted = id;
        }
        metadata.last_generated = id;
        metadata.entries_added += 1;
        self.save(metadata)?;
        Ok(id.reply())
    }

    async fn trim(
        &self,
        mut metadata: Metadata,
        trim: Trim,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        let Some(ids) = self.plan_trim(metadata, trim, work, 0).await? else {
            return Ok(work_limit());
        };
        if !ids.is_empty() {
            self.remove(&mut metadata, &ids)?;
            self.save(metadata)?;
        }
        Ok(Reply::Integer(ids.len() as i64))
    }

    async fn plan_trim(
        &self,
        metadata: Metadata,
        trim: Trim,
        work: &WorkBudget,
        reserve: i64,
    ) -> Result<Option<Vec<Id>>, StorageError> {
        let (wanted, bounds) = match trim.threshold {
            Threshold::MaxLen(max) => (metadata.count.saturating_sub(max), IdRange::ALL),
            Threshold::MinId(min) => (metadata.count, IdRange(Unbounded, Excluded(min))),
        };
        let wanted = wanted.min(trim.limit.unwrap_or(u64::MAX));
        if wanted == 0 {
            return Ok(Some(Vec::new()));
        }
        let ceiling = work.rows.min(work.mutations - reserve) as u64;
        if wanted > ceiling && matches!(trim.threshold, Threshold::MaxLen(_)) {
            return Ok(None);
        }
        let mut rows = self
            .txn
            .stream_entries(self.key, metadata.generation, bounds, false)
            .await?;
        let mut ids = Vec::new();
        let mut bytes = work.temporary_bytes;
        for _ in 0..wanted {
            let Some((id, suffix, fields)) = rows.next().await? else {
                break;
            };
            let cost = self.key.len() + suffix.len() + fields.len();
            if ids.len() as u64 == ceiling || cost > bytes {
                return Ok(None);
            }
            bytes -= cost;
            ids.push(Id::from_bytes(&id)?);
        }
        Ok(Some(ids))
    }

    fn remove(&self, metadata: &mut Metadata, ids: &[Id]) -> Result<(), StorageError> {
        if ids.len() as u64 > metadata.count {
            return Err(StorageError::Format);
        }
        for id in ids {
            self.txn
                .delete_field(self.key, metadata.generation, &id.component())?;
        }
        metadata.count -= ids.len() as u64;
        if let Some(id) = ids.last() {
            metadata.max_deleted = metadata.max_deleted.max(*id);
        }
        Ok(())
    }

    async fn delete(
        &self,
        mut metadata: Metadata,
        ids: Vec<Id>,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        if metadata.count == 0 {
            return Ok(Reply::Integer(0));
        }
        let ids: BTreeSet<_> = ids.into_iter().collect();
        if ids.len() as i64 > work.rows.min(work.mutations) {
            return Ok(work_limit());
        }
        let mut found = Vec::new();
        let mut bytes = work.temporary_bytes;
        for id in ids {
            let Some(row) = self
                .txn
                .get_field(self.key, metadata.generation, &id.component())
                .await?
            else {
                continue;
            };
            let cost = self.key.len() + row.len();
            if cost > bytes {
                return Ok(work_limit());
            }
            bytes -= cost;
            found.push(id);
        }
        if !found.is_empty() {
            self.remove(&mut metadata, &found)?;
            self.save(metadata)?;
        }
        Ok(Reply::Integer(found.len() as i64))
    }

    async fn set_id(
        &self,
        metadata: Option<Metadata>,
        last: Id,
        entries_added: Option<u64>,
        max_deleted: Option<Id>,
    ) -> Result<Reply, StorageError> {
        let mut next = metadata.unwrap_or_default();
        if last < next.max_deleted {
            return Ok(Reply::error(
                "ERR The ID specified in XSETID is smaller than current max_deleted_entry_id",
            ));
        }
        if next.count > 0 && last < next.last_generated {
            return Ok(Reply::error(
                "ERR The ID specified in XSETID is smaller than the target stream top item",
            ));
        }
        if let Some(count) = entries_added {
            if count < next.count {
                return Ok(Reply::error(
                    "ERR The entries_added specified in XSETID is smaller than the target stream length",
                ));
            }
            next.entries_added = count;
        }
        if let Some(deleted) = max_deleted {
            next.max_deleted = deleted;
        }
        if metadata.is_none() {
            if next.entries_added == 0 {
                return Ok(Reply::error(
                    "ERR an empty stream should have non-zero value of ENTRIESADDED",
                ));
            }
            if next.max_deleted == Id::MIN {
                return Ok(Reply::error("ERR an empty stream should have MAXDELETEDID"));
            }
            next.generation = self.txn.allocate_generation().await?;
        }
        next.last_generated = last;
        self.save(next)?;
        Ok(Reply::Simple("OK"))
    }

    async fn info(
        &self,
        metadata: Metadata,
        full: Option<u64>,
        work: &mut WorkBudget,
    ) -> Result<Reply, StorageError> {
        let first = self.edge(metadata, false).await?;
        let first_id = first.as_ref().map_or(Id::MIN, |(id, _)| *id);
        let mut info = vec![
            (Reply::bulk("length"), Reply::Integer(metadata.count as i64)),
            (
                Reply::bulk("last-generated-id"),
                metadata.last_generated.reply(),
            ),
            (
                Reply::bulk("max-deleted-entry-id"),
                metadata.max_deleted.reply(),
            ),
            (
                Reply::bulk("entries-added"),
                Reply::Integer(metadata.entries_added as i64),
            ),
            (Reply::bulk("recorded-first-entry-id"), first_id.reply()),
        ];
        let budget = work.reply_bytes.min(work.temporary_bytes);
        if let Some(count) = full {
            drop(first);
            let overhead = 16
                + Reply::bulk("entries").encoded_upper_bound()
                + info
                    .iter()
                    .map(|(key, value)| key.encoded_upper_bound() + value.encoded_upper_bound())
                    .sum::<usize>();
            work.reply_bytes = budget.saturating_sub(overhead);
            let entries = self
                .range(
                    metadata,
                    IdRange::ALL,
                    false,
                    (count != 0).then_some(count),
                    work,
                )
                .await?;
            if matches!(entries, Reply::Error(_)) {
                return Ok(entries);
            }
            info.push((Reply::bulk("entries"), entries));
        } else {
            let last = self.edge(metadata, true).await?;
            for (label, entry) in [("first-entry", first), ("last-entry", last)] {
                let entry = match entry {
                    Some((id, fields)) => entry_reply(id, fields)?,
                    None => Reply::Bulk(None),
                };
                info.push((Reply::bulk(label), entry));
            }
        }
        match groups::info(self, metadata, full, work).await? {
            Reply::Array(groups) if !groups.is_empty() => {
                info.push((Reply::bulk("groups"), Reply::Array(groups)));
            }
            Reply::Integer(count) if count > 0 => {
                info.push((Reply::bulk("groups"), Reply::Integer(count)));
            }
            Reply::Error(error) => return Ok(Reply::Error(error)),
            _ => {}
        }
        let reply = Reply::Map(info);
        if reply.encoded_upper_bound() > budget {
            return Ok(reply_limit());
        }
        Ok(reply)
    }

    async fn edge(
        &self,
        metadata: Metadata,
        reverse: bool,
    ) -> Result<Option<(Id, Bytes)>, StorageError> {
        if metadata.count == 0 {
            return Ok(None);
        }
        let mut rows = self
            .txn
            .stream_entries(self.key, metadata.generation, IdRange::ALL, reverse)
            .await?;
        let (id, _, value) = rows.next().await?.ok_or(StorageError::Format)?;
        Ok(Some((Id::from_bytes(&id)?, value)))
    }

    async fn range(
        &self,
        metadata: Metadata,
        bounds: IdRange,
        reverse: bool,
        count: Option<u64>,
        work: &mut WorkBudget,
    ) -> Result<Reply, StorageError> {
        if metadata.count == 0 || count == Some(0) || bounds.is_empty() {
            return Ok(Reply::Array(Vec::new()));
        }
        let mut rows = self
            .txn
            .stream_entries(self.key, metadata.generation, bounds, reverse)
            .await?;
        let mut entries = Vec::new();
        let mut bytes = 16;
        for _ in 0..metadata.count.min(count.unwrap_or(u64::MAX)) {
            let Some((id, _, fields)) = rows.next().await? else {
                break;
            };
            if work.rows == 0 {
                return Ok(work_limit());
            }
            work.rows -= 1;
            // The reply retains slices of this row. Own just the row bytes
            // so a small reply cannot retain the whole storage block.
            let entry = entry_reply(Id::from_bytes(&id)?, Bytes::copy_from_slice(&fields))?;
            bytes += entry.encoded_upper_bound();
            if bytes > work.reply_bytes.min(work.temporary_bytes) {
                return Ok(reply_limit());
            }
            entries.push(entry);
        }
        Ok(Reply::Array(entries))
    }

    async fn len(
        &self,
        metadata: Metadata,
        with_id: Option<(Id, bool)>,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        let Some((pivot, before)) = with_id else {
            return Ok(Reply::Integer(metadata.count as i64));
        };
        if metadata.count == 0 {
            return Ok(Reply::Integer(0));
        }
        let bounds = if before {
            IdRange(Unbounded, Excluded(pivot))
        } else {
            IdRange(Excluded(pivot), Unbounded)
        };
        let mut rows = self
            .txn
            .stream_entries(self.key, metadata.generation, bounds, false)
            .await?;
        let mut bytes = work.temporary_bytes;
        for count in 0..metadata.count {
            let Some((_, suffix, fields)) = rows.next().await? else {
                return Ok(Reply::Integer(count as i64));
            };
            let cost = self.key.len() + suffix.len() + fields.len();
            if count == work.rows as u64 || cost > bytes {
                return Ok(work_limit());
            }
            bytes -= cost;
        }
        Ok(Reply::Integer(metadata.count as i64))
    }
}

pub(crate) async fn blocking_read(
    txn: &Txn,
    keys: &[Bytes],
    after: &mut [Option<Id>],
    count: Option<u64>,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Reply, StorageError> {
    // Resolve each '$' from the first ordered snapshot, including missing streams.
    for (key, threshold) in keys.iter().zip(after.iter_mut()) {
        if threshold.is_none() {
            let last = match txn.load_live(key, now).await?.map(|root| root.value) {
                Some(Value::Stream(stream)) => stream.last_generated,
                None => Id::MIN,
                _ => return Ok(wrong_type()),
            };
            *threshold = Some(last);
        }
    }
    read(
        txn,
        keys.iter().zip(after).map(|(key, id)| (key.as_ref(), *id)),
        count,
        now,
        work,
    )
    .await
}

async fn read<'a>(
    txn: &Txn,
    sources: impl Iterator<Item = (&'a [u8], Option<Id>)>,
    count: Option<u64>,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Reply, StorageError> {
    let mut streams = Vec::new();
    work.reply_bytes = work.reply_bytes.saturating_sub(16);
    work.temporary_bytes = work.temporary_bytes.saturating_sub(16);
    for (key, after) in sources {
        let Some(after) = after else {
            continue;
        };
        let Some(root) = txn.load_live(key, now).await? else {
            continue;
        };
        let Value::Stream(metadata) = root.value else {
            return Ok(wrong_type());
        };
        let stream = Stream {
            txn,
            key,
            previous: None,
            deadline: None,
        };
        let reply = stream
            .range(
                metadata,
                IdRange(Excluded(after), Unbounded),
                false,
                count,
                work,
            )
            .await?;
        match &reply {
            Reply::Array(items) if items.is_empty() => continue,
            Reply::Error(_) => return Ok(reply),
            _ => (),
        }
        let entry = Reply::Array(vec![Reply::bulk(Bytes::copy_from_slice(key)), reply]);
        let bytes = entry.encoded_upper_bound();
        if bytes > work.reply_bytes.min(work.temporary_bytes) {
            return Ok(reply_limit());
        }
        work.reply_bytes -= bytes;
        work.temporary_bytes -= bytes;
        streams.push(entry);
    }
    if streams.is_empty() {
        return Ok(Reply::NullArray);
    }
    Ok(Reply::Array(streams))
}

fn next_id(spec: AddId, previous: Id, now: i64) -> Result<Id, Reply> {
    let order_error = || {
        Reply::error(
            "ERR The ID specified in XADD is equal or smaller than the target stream top item",
        )
    };
    let id = match spec {
        AddId::Explicit(Id::MIN) => {
            return Err(Reply::error(
                "ERR The ID specified in XADD must be greater than 0-0",
            ));
        }
        AddId::Explicit(id) => id,
        AddId::Sequence(ms) if ms == previous.ms() => {
            Id::new(ms, previous.seq().checked_add(1).ok_or_else(order_error)?)
        }
        AddId::Sequence(ms) => Id::new(ms, 0),
        AddId::Auto if (now.max(0) as u64) > previous.ms() => Id::new(now as u64, 0),
        AddId::Auto => Id(previous.0.checked_add(1).ok_or_else(|| {
            Reply::error(
                "ERR The stream has exhausted the last possible ID, unable to add more items",
            )
        })?),
    };
    if id <= previous {
        return Err(order_error());
    }
    Ok(id)
}

fn encode_fields(fields: Vec<Bytes>) -> Bytes {
    let mut row = Vec::with_capacity(2 + fields.iter().map(|field| 4 + field.len()).sum::<usize>());
    row.put_u16(fields.len() as u16);
    for field in fields {
        row.put_u32(field.len() as u32);
        row.extend_from_slice(&field);
    }
    row.into()
}

fn entry_reply(id: Id, mut fields: Bytes) -> Result<Reply, StorageError> {
    let values = decode_fields(&mut fields)?
        .into_iter()
        .map(Reply::bulk)
        .collect();
    Ok(Reply::Array(vec![id.reply(), Reply::Array(values)]))
}

fn decode_fields(fields: &mut Bytes) -> Result<Vec<Bytes>, StorageError> {
    if !(2..=MAX_FRAME).contains(&fields.len()) {
        return Err(StorageError::Format);
    }
    let count = usize::from(fields.get_u16());
    if !(2..=MAX_ARGS).contains(&count) || !count.is_multiple_of(2) {
        return Err(StorageError::Format);
    }
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        if fields.len() < 4 {
            return Err(StorageError::Format);
        }
        let len = fields.get_u32() as usize;
        if len > fields.len() {
            return Err(StorageError::Format);
        }
        values.push(fields.split_to(len));
    }
    if !fields.is_empty() {
        return Err(StorageError::Format);
    }
    Ok(values)
}

fn work_limit() -> Reply {
    Reply::error("ERR Kvslate stream operation exceeds its work limit")
}

/// Redis RDB stream listpacks, limited to streams without consumer groups.
pub(crate) mod portable {
    use super::{Bytes, Id, MAX_ARGS, MAX_FRAME, Metadata, Reply, StorageError, encode_fields};
    use crate::keyspace::portable::{Input, bad_data, listpack, write_length, write_string};
    use crate::keyspace::value_work_limit;

    pub(crate) const TAG: u8 = 21;
    type Rows = Vec<(Bytes, Bytes)>;

    pub(crate) fn encode(
        out: &mut Vec<u8>,
        metadata: Metadata,
        rows: Rows,
    ) -> Result<(), StorageError> {
        out.push(TAG);
        write_length(out, rows.len());
        let mut first = Id::MIN;
        for (key, mut fields) in rows {
            let id = Id::from_bytes(
                key.strip_prefix(&[super::ENTRY_ROW])
                    .ok_or(StorageError::Format)?,
            )?;
            if first == Id::MIN {
                first = id;
            }
            let fields = super::decode_fields(&mut fields)?;
            // Each node has its own master ID and field list. This avoids
            // maintaining Redis's listpack split policy in the store.
            let count = fields.len() / 2;
            let mut pack = vec![0; 6];
            for n in [1, 0, count] {
                append_integer(&mut pack, n);
            }
            for pair in fields.chunks_exact(2) {
                append_string(&mut pack, &pair[0]);
            }
            for n in [0, 2, 0, 0] {
                append_integer(&mut pack, n);
            }
            for pair in fields.chunks_exact(2) {
                append_string(&mut pack, &pair[1]);
            }
            append_integer(&mut pack, 3 + count);
            pack.push(255);
            let size = pack.len() as u32;
            pack[..4].copy_from_slice(&size.to_le_bytes());
            pack[4..6].copy_from_slice(&((8 + fields.len()) as u16).to_le_bytes());
            write_string(out, &id.bytes());
            write_string(out, &pack);
        }
        write_number(out, metadata.count);
        for id in [metadata.last_generated, first, metadata.max_deleted] {
            write_number(out, id.ms());
            write_number(out, id.seq());
        }
        write_number(out, metadata.entries_added);
        write_length(out, 0);
        Ok(())
    }

    fn write_number(out: &mut Vec<u8>, value: u64) {
        if let Ok(value) = u32::try_from(value) {
            write_length(out, value as usize);
        } else {
            out.push(129);
            out.extend_from_slice(&value.to_be_bytes());
        }
    }

    fn append_integer(out: &mut Vec<u8>, value: usize) {
        if value < 128 {
            out.extend_from_slice(&[value as u8, 1]);
        } else {
            out.push(243);
            out.extend_from_slice(&(value as i32).to_le_bytes());
            out.push(5);
        }
    }

    fn append_string(out: &mut Vec<u8>, value: &[u8]) {
        let start = out.len();
        if value.len() < 64 {
            out.push(128 | value.len() as u8);
        } else {
            out.push(240);
            out.extend_from_slice(&(value.len() as u32).to_le_bytes());
        }
        out.extend_from_slice(value);
        let size = out.len() - start;
        let width = if size <= 127 {
            1
        } else if size <= 16382 {
            2
        } else {
            3
        };
        for index in (0..width).rev() {
            let high_bit = u8::from(index + 1 != width) << 7;
            out.push(((size >> (index * 7)) as u8 & 127) | high_bit);
        }
    }

    pub(crate) fn decode(
        tag: u8,
        input: &mut Input,
        max_rows: usize,
        temporary_bytes: usize,
        key: &[u8],
    ) -> Result<(Metadata, Rows), Reply> {
        let node_count = input.count(max_rows)?;
        let mut decoded = Vec::new();
        let mut previous = Id::MIN;
        let mut examined = 0;
        let mut remaining_items = temporary_bytes / std::mem::size_of::<Bytes>();
        let mut remaining_bytes = temporary_bytes;
        for _ in 0..node_count {
            let base = Id::from_bytes(&input.string()?).map_err(|_| bad_data())?;
            let mut list = Vec::new();
            listpack(input.string()?, &mut list, remaining_items)?;
            remaining_items -= list.len();
            let mut items = list.into_iter();
            let live = read_count(&mut items, max_rows)?;
            let deleted = read_count(&mut items, max_rows)?;
            examined += live + deleted;
            if examined > max_rows {
                return Err(value_work_limit());
            }
            let master_count = read_count(&mut items, MAX_ARGS / 2)?;
            let master: Vec<_> = items.by_ref().take(master_count).collect();
            if master.len() != master_count || read_integer(&mut items)? != 0 {
                return Err(bad_data());
            }
            let start = decoded.len();
            for index in 0..live + deleted {
                let flags = read_integer(&mut items)?;
                if !(0..=3).contains(&flags) {
                    return Err(bad_data());
                }
                let ms = base.ms().wrapping_add(read_integer(&mut items)? as u64);
                let seq = base.seq().wrapping_add(read_integer(&mut items)? as u64);
                let id = Id::new(ms, seq);
                if id <= previous || (index == 0 && id != base) {
                    return Err(bad_data());
                }
                previous = id;

                let same_fields = flags & 2 != 0;
                let field_count = if same_fields {
                    master_count
                } else {
                    read_count(&mut items, MAX_ARGS / 2)?
                };
                if field_count == 0 {
                    return Err(bad_data());
                }
                let mut fields = Vec::with_capacity(field_count * 2);
                let mut master_fields = master.iter();
                for _ in 0..field_count {
                    let field = if same_fields {
                        master_fields.next().unwrap().clone()
                    } else {
                        items.next().ok_or_else(bad_data)?
                    };
                    fields.push(field);
                    fields.push(items.next().ok_or_else(bad_data)?);
                }
                let count = if same_fields {
                    3 + field_count
                } else {
                    4 + 2 * field_count
                };
                if read_integer(&mut items)? != count as i64 {
                    return Err(bad_data());
                }
                if flags & 1 == 0 {
                    let field_bytes = 2 + fields.iter().map(|field| 4 + field.len()).sum::<usize>();
                    remaining_bytes = remaining_bytes
                        .checked_sub(96 + 2 * key.len() + 3 * 17 + field_bytes)
                        .filter(|_| field_bytes <= MAX_FRAME)
                        .ok_or_else(value_work_limit)?;
                    decoded.push((id, encode_fields(fields)));
                }
            }
            if decoded.len() - start != live || items.next().is_some() {
                return Err(bad_data());
            }
        }

        let count = input.count(max_rows)? as u64;
        let last_generated = read_id(input)?;
        let first = decoded.first().map_or(Id::MIN, |row| row.0);
        let (max_deleted, entries_added) = if tag == 15 {
            (Id::MIN, count)
        } else {
            let recorded_first = read_id(input)?;
            if recorded_first != first && !(first == Id::MIN && recorded_first == Id::MAX) {
                return Err(bad_data());
            }
            (read_id(input)?, input.number()?)
        };
        if input.number()? != 0 {
            return Err(Reply::error(
                "ERR Kvslate RESTORE stream consumer groups are unsupported",
            ));
        }
        input.finish()?;
        if decoded.len() as u64 != count
            || count > entries_added
            || entries_added > i64::MAX as u64
            || last_generated < max_deleted
            || decoded.last().is_some_and(|row| row.0 > last_generated)
        {
            return Err(bad_data());
        }
        let metadata = Metadata {
            generation: 0,
            count,
            last_generated,
            max_deleted,
            entries_added,
        };
        let rows = decoded
            .into_iter()
            .map(|(id, value)| (id.component().to_vec().into(), value))
            .collect();
        Ok((metadata, rows))
    }

    fn read_id(input: &mut Input) -> Result<Id, Reply> {
        Ok(Id::new(input.number()?, input.number()?))
    }

    fn read_integer(items: &mut std::vec::IntoIter<Bytes>) -> Result<i64, Reply> {
        let value = items.next().ok_or_else(bad_data)?;
        crate::command::integer(&value).map_err(|_| bad_data())
    }

    fn read_count(items: &mut std::vec::IntoIter<Bytes>, limit: usize) -> Result<usize, Reply> {
        let value = usize::try_from(read_integer(items)?).map_err(|_| bad_data())?;
        if value > limit {
            return Err(value_work_limit());
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Arc, time::Duration};

    use slatedb::Db;
    use slatedb::object_store::memory::InMemory;

    async fn append(txn: &Txn, key: &[u8], ms: u64) {
        let reply = evaluate(
            txn,
            Scope::DEFAULT,
            key,
            StreamCommand::Add {
                nomkstream: false,
                id: AddId::Explicit(Id::new(ms, 0)),
                trim: None,
                fields: vec![Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            },
            0,
            &mut WorkBudget::default(),
        )
        .await
        .unwrap()
        .into_reply();
        assert_eq!(reply, Id::new(ms, 0).reply());
    }

    #[tokio::test]
    async fn stream_format_and_paged_retirement() {
        let db = Db::builder("streams", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        let marker = crate::storage::FORMAT;
        crate::storage::initialize(&db, Duration::from_secs(5))
            .await
            .unwrap();
        let key = b"stream\0\xff";
        let first = Txn::begin(&db).unwrap();
        for id in 1..=5 {
            append(&first, key, id).await;
        }
        assert_eq!(db.get(marker).await.unwrap().unwrap().as_ref(), [1]);
        first.commit().await.unwrap();
        assert_eq!(db.get(marker).await.unwrap().unwrap().as_ref(), [6]);

        let second = Txn::begin(&db).unwrap();
        let old = second.get_root(key).await.unwrap().unwrap();
        let retired = old.generation().unwrap();
        second.replace_root(key, Some(&old), None).unwrap();
        append(&second, key, 1).await;
        let list = Value::List {
            generation: second.allocate_generation().await.unwrap(),
            left: 0,
            right: 0,
        };
        second
            .replace_root(
                b"list",
                None,
                Some(&Root {
                    deadline: None,
                    value: list,
                }),
            )
            .unwrap();
        second.commit().await.unwrap();
        assert_eq!(db.get(marker).await.unwrap().unwrap().as_ref(), [6]);

        let scoped = Txn::begin(&db).unwrap();
        let epoch = scoped.allocate_epoch().await.unwrap();
        scoped.set_epoch(epoch);
        append(&scoped, key, 99).await;
        scoped
            .replace_root(
                b"json",
                None,
                Some(&Root {
                    deadline: None,
                    value: Value::Json(Bytes::from_static(b"{}")),
                }),
            )
            .unwrap();
        scoped.commit().await.unwrap();
        assert_eq!(db.get(marker).await.unwrap().unwrap().as_ref(), [3, 6, 10]);

        for (rows, complete) in [(2, None), (2, None), (1, Some(retired))] {
            let txn = Txn::begin(&db).unwrap();
            let page = txn.reclaim_page(2).await.unwrap();
            assert_eq!((page.rows, page.completed_generation), (rows, complete));
            txn.commit().await.unwrap();
        }
        let txn = Txn::begin(&db).unwrap();
        assert!(!txn.reclaim_page(2).await.unwrap().worked());
        let mut old_entries = txn
            .stream_entries(key, retired, IdRange::ALL, false)
            .await
            .unwrap();
        assert!(old_entries.next().await.unwrap().is_none());
        let live = txn
            .get_root(key)
            .await
            .unwrap()
            .unwrap()
            .generation()
            .unwrap();
        let mut live_entries = txn
            .stream_entries(key, live, IdRange::ALL, true)
            .await
            .unwrap();
        let (id, _, _) = live_entries.next().await.unwrap().unwrap();
        assert_eq!(Id::from_bytes(&id).unwrap(), Id::new(1, 0));
        assert!(live_entries.next().await.unwrap().is_none());
        drop((old_entries, live_entries, txn));

        let scoped = Txn::begin(&db).unwrap();
        scoped.read_format().await.unwrap();
        assert!(scoped.epoch_format());
        scoped.set_epoch(epoch);
        let generation = scoped
            .get_root(key)
            .await
            .unwrap()
            .unwrap()
            .generation()
            .unwrap();
        let mut rows = scoped
            .stream_entries(key, generation, IdRange::ALL, true)
            .await
            .unwrap();
        let (id, _, _) = rows.next().await.unwrap().unwrap();
        assert_eq!(Id::from_bytes(&id).unwrap(), Id::new(99, 0));
        assert!(rows.next().await.unwrap().is_none());
        drop((rows, scoped));
        db.close().await.unwrap();
    }
}
