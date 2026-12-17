use bytes::Bytes;
use std::collections::{BTreeMap, VecDeque};
use std::ops::RangeBounds;
use uuid::Uuid;

use crate::command::hashes::{
    FieldCondition, FieldTime, HashCommand, Increment, LexRange, Projection, hash_float,
    hash_integer,
};
use crate::command::keys::{Expiration, TimeUnit};
use crate::keyspace::{Effects, Scope, WorkBudget, invalid_expiry, reply_limit, wrong_type};
use crate::resp::Reply;
use crate::storage::codec::{MAX_HASH_DEADLINES, MAX_TIMED_HASH_FIELDS};
use crate::storage::{
    HashDeadlines, Root, StorageError, Txn, Value, live_hash_count, update_hash_deadline,
};

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    key: &[u8],
    command: HashCommand,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    if matches!(
        &command,
        HashCommand::RangeByLex(LexRange { count: Some(0), .. })
    ) {
        return Ok(Reply::Array(vec![]).into());
    }
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let (generation, physical_count, deadlines) = match live.map(|root| &root.value) {
        Some(Value::Hash {
            generation,
            count,
            deadlines,
        }) => (Some(*generation), *count, deadlines.clone()),
        Some(_) => return Ok(wrong_type().into()),
        None => (None, 0, HashDeadlines::new()),
    };
    let mut hash = Hash {
        txn,
        key,
        previous: previous.as_ref(),
        generation,
        count: live_hash_count(physical_count, &deadlines, now),
        physical_count,
        deadlines,
        now,
    };
    let deadline = live.and_then(|root| root.deadline);
    Ok(match command {
        HashCommand::Set(fields) => Reply::Integer(hash.set(fields, deadline, false).await?),
        HashCommand::SetNx(fields) => Reply::Integer(hash.set(fields, deadline, true).await?),
        HashCommand::Mset(fields) => {
            hash.set(fields, deadline, false).await?;
            Reply::Simple("OK")
        }
        HashCommand::SetExpire(seconds, fields) => {
            let deadline = i64::try_from(seconds).ok().and_then(|value| {
                Expiration {
                    value,
                    unit: TimeUnit::Seconds,
                }
                .deadline(now)
            });
            let Some(deadline) = deadline else {
                return Ok(invalid_expiry("hsetexpire").into());
            };
            hash.set(fields, Some(deadline), false).await?;
            Reply::Simple("OK")
        }
        HashCommand::Increment(field, increment) => {
            let (old, field_deadline) = hash.field(&field).await?;
            let live_value = old
                .as_deref()
                .filter(|_| field_deadline.is_none_or(|d| d > now));
            let (value, reply) = match increment_field(live_value, increment) {
                Ok(result) => result,
                Err(error) => return Ok(error.into()),
            };
            let keep = field_deadline.filter(|d| *d > now);
            hash.write_fields(
                [(field, value, field_deadline, keep)],
                u64::from(old.is_none()),
                deadline,
            )
            .await?;
            reply
        }
        HashCommand::Del(fields) => Reply::Integer(hash.delete(fields, deadline).await?),
        HashCommand::Len => Reply::Integer(hash.count as i64),
        HashCommand::Get(field) => Reply::Bulk(hash.get(&field).await?),
        HashCommand::Exists(field) => Reply::Integer(i64::from(hash.get(&field).await?.is_some())),
        HashCommand::Mget(fields) => {
            let mut size = 16;
            let mut items = Vec::with_capacity(fields.len());
            for field in fields {
                let value = hash.get(&field).await?;
                size += 16 + value.as_ref().map_or(0, Bytes::len);
                if size > work.reply_bytes {
                    return Ok(reply_limit().into());
                }
                items.push(Reply::Bulk(value));
            }
            Reply::Array(items)
        }
        HashCommand::Enumerate(projection) => hash.enumerate(projection, work).await?,
        HashCommand::ValueLen(field) => Reply::Integer(
            hash.get(&field)
                .await?
                .map_or(0, |value| value.len() as i64),
        ),
        HashCommand::RandomField(count, with_values) => {
            hash.random_fields(count, with_values, work).await?
        }
        HashCommand::RangeByLex(range) => hash.range_by_lex(range, work).await?,
        HashCommand::FieldTtl(mode, fields) => hash.field_ttl(mode, &fields).await?,
        HashCommand::FieldExpire(expiration, condition, fields, name) => {
            const MAX_ABSOLUTE_MS: i64 = (1 << 46) - 1;
            let Some(expires_at) = expiration
                .deadline(now)
                .filter(|time| *time <= MAX_ABSOLUTE_MS)
            else {
                return Ok(invalid_expiry(name).into());
            };
            hash.edit_deadlines(
                fields,
                FieldEdit::Expire(expires_at, condition),
                deadline,
                work,
            )
            .await?
        }
        HashCommand::FieldPersist(fields) => {
            hash.edit_deadlines(fields, FieldEdit::Persist, deadline, work)
                .await?
        }
    }
    .into())
}

struct Hash<'a> {
    txn: &'a Txn,
    key: &'a [u8],
    previous: Option<&'a Root>,
    generation: Option<u64>,
    count: u64,
    physical_count: u64,
    deadlines: HashDeadlines,
    now: i64,
}

#[derive(Clone, Copy)]
enum FieldEdit {
    Expire(i64, FieldCondition),
    Persist,
}

#[derive(Clone, Copy)]
enum DeadlineChange {
    KeepField(Option<i64>),
    DeleteField,
}

impl DeadlineChange {
    fn deadline(self) -> Option<i64> {
        match self {
            Self::KeepField(deadline) => deadline,
            Self::DeleteField => None,
        }
    }
}

impl Hash<'_> {
    async fn get(&self, field: &[u8]) -> Result<Option<Bytes>, StorageError> {
        let Some(generation) = self.generation else {
            return Ok(None);
        };
        if self.has_expired() {
            self.txn
                .get_live_hash_field(self.key, generation, field, self.now)
                .await
        } else {
            self.txn.get_field(self.key, generation, field).await
        }
    }

    async fn field(&self, field: &[u8]) -> Result<(Option<Bytes>, Option<i64>), StorageError> {
        let Some(generation) = self.generation else {
            return Ok((None, None));
        };
        let value = self.txn.get_field(self.key, generation, field).await?;
        let deadline = if value.is_some() && !self.deadlines.is_empty() {
            self.txn
                .hash_field_deadline(self.key, generation, field)
                .await?
        } else {
            None
        };
        Ok((value, deadline))
    }

    fn has_expired(&self) -> bool {
        self.count != self.physical_count
    }

    async fn field_is_live(&self, generation: u64, field: &[u8]) -> Result<bool, StorageError> {
        Ok(!self.has_expired()
            || self
                .txn
                .hash_field_deadline(self.key, generation, field)
                .await?
                .is_none_or(|deadline| deadline > self.now))
    }

    async fn field_ttl(&self, mode: FieldTime, fields: &[Bytes]) -> Result<Reply, StorageError> {
        let mut items = Vec::with_capacity(fields.len());
        for field in fields {
            let (value, deadline) = self.field(field).await?;
            let ttl = match deadline {
                _ if value.is_none() => -2,
                None => -1,
                Some(deadline) if deadline <= self.now => -2,
                Some(deadline) => match mode {
                    FieldTime::RemainingSeconds => (deadline - self.now + 999) / 1000,
                    FieldTime::RemainingMillis => deadline - self.now,
                    FieldTime::UnixSeconds => (deadline + 999) / 1000,
                    FieldTime::UnixMillis => deadline,
                },
            };
            items.push(Reply::Integer(ttl));
        }
        Ok(Reply::Array(items))
    }

    async fn edit_deadlines(
        &mut self,
        fields: Vec<Bytes>,
        edit: FieldEdit,
        key_deadline: Option<i64>,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        let Some(generation) = self.generation else {
            return Ok(Reply::Array(
                fields.iter().map(|_| Reply::Integer(-2)).collect(),
            ));
        };
        let mut replies = Vec::with_capacity(fields.len());
        // Plan before staging writes, and let repeated fields see the preceding result.
        let mut planned: BTreeMap<Bytes, (Option<i64>, DeadlineChange)> = BTreeMap::new();
        let mut index_bytes = 0;
        for field in fields {
            let old = match planned.get(&field) {
                Some((_, DeadlineChange::DeleteField)) => None,
                Some((_, change)) => Some(change.deadline()),
                None => {
                    let (value, deadline) = self.field(&field).await?;
                    (value.is_some() && deadline.is_none_or(|d| d > self.now)).then_some(deadline)
                }
            };
            let (reply, change) = field_edit(edit, self.now, old);
            replies.push(Reply::Integer(reply));
            if let Some(change) = change {
                // Worst case includes the escaped components and three index mutations.
                index_bytes += 3 * (32 + 2 * (self.key.len() + field.len()));
                if index_bytes > work.temporary_bytes {
                    return Ok(field_expiry_limit());
                }
                let before = old.expect("only live fields can be changed");
                update_hash_deadline(&mut self.deadlines, before, change.deadline())?;
                planned
                    .entry(field)
                    .and_modify(|(_, next)| *next = change)
                    .or_insert((before, change));
            }
        }
        if self.deadlines.len() > MAX_HASH_DEADLINES
            || self.deadlines.values().sum::<u64>() > MAX_TIMED_HASH_FIELDS
        {
            return Ok(field_expiry_limit());
        }
        if !planned.is_empty() {
            for (field, (before, change)) in planned {
                self.txn.change_hash_field_deadline(
                    self.key,
                    generation,
                    &field,
                    before,
                    change.deadline(),
                )?;
                if matches!(change, DeadlineChange::DeleteField) {
                    self.txn.delete_field(self.key, generation, &field)?;
                    self.physical_count -= 1;
                }
            }
            self.store_root(generation, key_deadline)?;
        }
        Ok(Reply::Array(replies))
    }

    async fn enumerate(
        &self,
        projection: Projection,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        if self.count > work.rows as u64 {
            return Ok(reply_limit());
        }
        let capacity = self.count as usize;
        let mut reply = match projection {
            Projection::Pairs => Reply::Map(Vec::with_capacity(capacity)),
            Projection::Keys | Projection::Values => Reply::Array(Vec::with_capacity(capacity)),
        };
        if let Some(generation) = self.generation {
            let mut scan = self.txn.scan_fields(self.key, generation).await?;
            let mut seen = 0;
            let mut size = 16;
            for _ in 0..self.physical_count {
                let (field, value) = scan.next().await?.ok_or(StorageError::Format)?;
                if !self.field_is_live(generation, &field).await? {
                    continue;
                }
                seen += 1;
                size += match projection {
                    Projection::Pairs => 32 + field.len() + value.len(),
                    Projection::Keys => 16 + field.len(),
                    Projection::Values => 16 + value.len(),
                };
                if size > work.reply_bytes {
                    return Ok(reply_limit());
                }
                match (&mut reply, projection) {
                    (Reply::Map(items), Projection::Pairs) => items.push((
                        Reply::bulk(field),
                        Reply::bulk(Bytes::copy_from_slice(&value)),
                    )),
                    (Reply::Array(items), Projection::Keys) => items.push(Reply::bulk(field)),
                    (Reply::Array(items), Projection::Values) => {
                        items.push(Reply::bulk(Bytes::copy_from_slice(&value)))
                    }
                    _ => unreachable!(),
                }
            }
            if seen != capacity || scan.next().await?.is_some() {
                return Err(StorageError::Format);
            }
        }
        Ok(reply)
    }

    async fn random_fields(
        &self,
        count: Option<i64>,
        with_values: bool,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        let Some(generation) = self.generation else {
            return Ok(if count.is_none() {
                Reply::Bulk(None)
            } else {
                Reply::Array(vec![])
            });
        };
        let requested = count.unwrap_or(1);
        if requested == 0 {
            return Ok(Reply::Array(vec![]));
        }
        let wanted = if requested < 0 {
            requested.unsigned_abs()
        } else {
            (requested as u64).min(self.count)
        };
        if self.count > work.rows as u64 || wanted > work.rows as u64 {
            return Ok(reply_limit());
        }
        let wanted = wanted as usize;
        let population = self.count as usize;
        // Draw ranks first, then visit them in row order while preserving sample order.
        let mut ranks: Vec<_> = if requested < 0 {
            (0..wanted).map(|_| random_index(population)).collect()
        } else {
            let mut ranks: Vec<_> = (0..population).collect();
            for i in 0..wanted {
                ranks.swap(i, i + random_index(population - i));
            }
            ranks.truncate(wanted);
            ranks
        }
        .into_iter()
        .enumerate()
        .map(|(slot, rank)| (rank, slot))
        .collect();
        ranks.sort_unstable();
        let mut ranks = ranks.into_iter().peekable();
        let mut scan = self.txn.scan_fields(self.key, generation).await?;
        let mut samples = vec![None; wanted];
        let mut size = 16;
        let mut row = 0;
        for _ in 0..self.physical_count {
            let (field, value) = scan.next().await?.ok_or(StorageError::Format)?;
            if !self.field_is_live(generation, &field).await? {
                continue;
            }
            let mut owned_value = None;
            while let Some((_, slot)) = ranks.next_if(|(rank, _)| *rank == row) {
                size += 16 + field.len();
                if with_values {
                    size += 16 + value.len();
                }
                if size > work.reply_bytes {
                    return Ok(reply_limit());
                }
                let value = with_values.then(|| {
                    owned_value
                        .get_or_insert_with(|| Bytes::copy_from_slice(&value))
                        .clone()
                });
                samples[slot] = Some((field.clone(), value));
            }
            row += 1;
            if ranks.peek().is_none() {
                break;
            }
        }
        if count.is_none() {
            let (field, _) = samples.pop().flatten().ok_or(StorageError::Format)?;
            return Ok(Reply::bulk(field));
        }
        let mut items = Vec::with_capacity(wanted * if with_values { 2 } else { 1 });
        for sample in samples {
            let (field, value) = sample.ok_or(StorageError::Format)?;
            items.push(Reply::bulk(field));
            if let Some(value) = value {
                items.push(Reply::bulk(value));
            }
        }
        Ok(Reply::Array(items))
    }

    async fn range_by_lex(
        &self,
        range: LexRange,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        let Some(generation) = self.generation.filter(|_| range.offset < self.count) else {
            return Ok(Reply::Array(vec![]));
        };
        if self.count > work.rows as u64 {
            return Ok(reply_limit());
        }
        let bounds = (range.min, range.max);
        let limit = range.count.unwrap_or(self.count).min(self.count) as usize;
        let mut offset = range.offset as usize;
        let mut rows = VecDeque::new();
        let mut size = 16;
        let byte_limit = if range.reverse {
            work.temporary_bytes
        } else {
            work.reply_bytes
        };
        let mut scan = self.txn.scan_fields(self.key, generation).await?;
        for _ in 0..self.physical_count {
            let (field, value) = scan.next().await?.ok_or(StorageError::Format)?;
            if !bounds.contains(&field) || !self.field_is_live(generation, &field).await? {
                continue;
            }
            if range.reverse {
                if rows.len() == offset + limit {
                    let (discarded_field, discarded_value): (Bytes, Bytes) =
                        rows.pop_front().expect("nonempty reverse range window");
                    size -= 32 + discarded_field.len() + discarded_value.len();
                }
            } else if offset > 0 {
                offset -= 1;
                continue;
            }
            size += 32 + field.len() + value.len();
            if size > byte_limit {
                return Ok(reply_limit());
            }
            rows.push_back((field, value));
            if !range.reverse && rows.len() == limit {
                break;
            }
        }
        let into_bulk_pair = |(field, value)| [Reply::bulk(field), Reply::bulk(value)];
        let items = if range.reverse {
            rows.into_iter()
                .rev()
                .skip(offset)
                .flat_map(into_bulk_pair)
                .collect()
        } else {
            rows.into_iter().flat_map(into_bulk_pair).collect()
        };
        let reply = Reply::Array(items);
        if reply.encoded_upper_bound() > work.reply_bytes {
            return Ok(reply_limit());
        }
        Ok(reply)
    }

    async fn set(
        &mut self,
        fields: Vec<(Bytes, Bytes)>,
        deadline: Option<i64>,
        nx: bool,
    ) -> Result<i64, StorageError> {
        let mut added = 0;
        let mut physical_added = 0;
        let mut writes = Vec::new();
        for (field, value) in fields.into_iter().collect::<BTreeMap<_, _>>() {
            let (old, old_deadline) = self.field(&field).await?;
            let present = old.is_some() && old_deadline.is_none_or(|d| d > self.now);
            added += i64::from(!present);
            if !present || !nx {
                physical_added += u64::from(old.is_none());
                writes.push((field, value, old_deadline, None));
            }
        }
        if !writes.is_empty() {
            self.write_fields(writes, physical_added, deadline).await?;
        }
        Ok(added)
    }

    async fn write_fields(
        &mut self,
        fields: impl IntoIterator<Item = (Bytes, Bytes, Option<i64>, Option<i64>)>,
        added: u64,
        deadline: Option<i64>,
    ) -> Result<(), StorageError> {
        self.physical_count = self
            .physical_count
            .checked_add(added)
            .filter(|count| *count <= i64::MAX as u64)
            .ok_or(StorageError::Format)?;
        let generation = match self.generation {
            Some(generation) => generation,
            None => self.txn.allocate_generation().await?,
        };
        for (field, value, old, new) in fields {
            self.change_field_deadline(generation, &field, old, new)?;
            self.txn.put_field(self.key, generation, &field, value)?;
        }
        self.store_root(generation, deadline)
    }

    fn change_field_deadline(
        &mut self,
        generation: u64,
        field: &[u8],
        old: Option<i64>,
        new: Option<i64>,
    ) -> Result<(), StorageError> {
        update_hash_deadline(&mut self.deadlines, old, new)?;
        self.txn
            .change_hash_field_deadline(self.key, generation, field, old, new)
    }

    async fn delete(
        &mut self,
        fields: Vec<Bytes>,
        deadline: Option<i64>,
    ) -> Result<i64, StorageError> {
        let Some(generation) = self.generation else {
            return Ok(0);
        };
        let mut removed = 0;
        for field in fields {
            let (value, old) = self.field(&field).await?;
            if value.is_some() && old.is_none_or(|d| d > self.now) {
                self.change_field_deadline(generation, &field, old, None)?;
                self.txn.delete_field(self.key, generation, &field)?;
                removed += 1;
            }
        }
        if removed > 0 {
            self.physical_count = self
                .physical_count
                .checked_sub(removed)
                .ok_or(StorageError::Format)?;
            self.store_root(generation, deadline)?;
        }
        Ok(removed as i64)
    }

    fn store_root(&mut self, generation: u64, deadline: Option<i64>) -> Result<(), StorageError> {
        let next =
            (live_hash_count(self.physical_count, &self.deadlines, self.now) > 0).then(|| Root {
                deadline,
                value: Value::Hash {
                    generation,
                    count: self.physical_count,
                    deadlines: std::mem::take(&mut self.deadlines),
                },
            });
        self.txn
            .replace_root(self.key, self.previous, next.as_ref())
    }
}

fn field_edit(
    edit: FieldEdit,
    now: i64,
    old: Option<Option<i64>>,
) -> (i64, Option<DeadlineChange>) {
    let Some(old) = old else { return (-2, None) };
    match edit {
        FieldEdit::Persist if old.is_some() => (1, Some(DeadlineChange::KeepField(None))),
        FieldEdit::Persist => (-1, None),
        FieldEdit::Expire(deadline, condition) => {
            let allowed = match condition {
                FieldCondition::Always => true,
                FieldCondition::Nx => old.is_none(),
                FieldCondition::Xx => old.is_some(),
                FieldCondition::Gt => old.is_some_and(|old| deadline > old),
                FieldCondition::Lt => old.is_none_or(|old| deadline < old),
            };
            if !allowed {
                (0, None)
            } else if deadline <= now {
                (2, Some(DeadlineChange::DeleteField))
            } else {
                (1, Some(DeadlineChange::KeepField(Some(deadline))))
            }
        }
    }
}

fn field_expiry_limit() -> Reply {
    Reply::error("ERR Kvslate hash field expiry exceeds its work limit")
}

fn increment_field(old: Option<&[u8]>, increment: Increment) -> Result<(Bytes, Reply), Reply> {
    match increment {
        Increment::Integer(delta) => {
            let old = old
                .map_or(Ok(0), hash_integer)
                .map_err(|_| Reply::error("ERR hash value is not an integer"))?;
            let value = old
                .checked_add(delta)
                .ok_or_else(|| Reply::error("ERR increment or decrement would overflow"))?;
            Ok((value.to_string().into(), Reply::Integer(value)))
        }
        Increment::Float(delta) => {
            let old = old
                .map_or(Some(0.0), hash_float)
                .ok_or_else(|| Reply::error("ERR hash value is not a float"))?;
            let value = old + delta;
            if !value.is_finite() {
                return Err(Reply::error("ERR increment would produce NaN or Infinity"));
            }
            let text: Bytes = crate::resp::general_float(value).into();
            Ok((text.clone(), Reply::bulk(text)))
        }
    }
}

// The low 62 bits of a v4 UUID are random. Reject the short tail before reducing
// modulo the population, so every rank has the same chance of being drawn.
fn random_index(upper: usize) -> usize {
    const RANGE: u64 = 1 << 62;
    let upper = upper as u64;
    loop {
        let sample = (Uuid::new_v4().as_u128() as u64) & (RANGE - 1);
        if sample < RANGE - RANGE % upper {
            return (sample % upper) as usize;
        }
    }
}
