use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::{Buf, BufMut, Bytes};

use crate::command::streams::groups::{
    AutoClaim, Claim, ClaimTime, GroupCommand, GroupOp, GroupRead, MAX_NAME, PendingQuery,
};

use super::{
    Id, IdRange, Metadata, Reply, StorageError, Stream, Txn, Value, WorkBudget, entry_reply,
    reply_limit, work_limit, wrong_type,
};

const MAX_GROUPS: usize = 32;
const MAX_CONSUMERS: usize = 64;
const MAX_PENDING: usize = 1024;
const GROUP: u8 = b'g';
const CONSUMER: u8 = b'c';
const PENDING: u8 = b'p';
const VERSION: u8 = 1;

pub(crate) fn is_group_field(field: &[u8]) -> bool {
    matches!(field.first(), Some(&GROUP | &CONSUMER | &PENDING))
}

#[derive(Debug)]
enum Error {
    Command(Reply),
    Storage(StorageError),
}

impl From<StorageError> for Error {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<Reply> for Error {
    fn from(reply: Reply) -> Self {
        Self::Command(reply)
    }
}

type Checked<T> = Result<T, Error>;

fn reply(result: Checked<Reply>) -> Result<Reply, StorageError> {
    match result {
        Ok(reply) | Err(Error::Command(reply)) => Ok(reply),
        Err(Error::Storage(error)) => Err(error),
    }
}

#[derive(Clone, Copy, PartialEq)]
struct Position {
    last: Id,
    entries_read: Option<i64>,
}

impl Position {
    fn decode(mut value: &[u8]) -> Result<Self, StorageError> {
        if value.len() != 25 || value.get_u8() != VERSION {
            return Err(StorageError::Format);
        }
        let last = Id(value.get_u128());
        let entries_read = value.get_i64();
        if entries_read < -1 {
            return Err(StorageError::Format);
        }
        Ok(Self {
            last,
            entries_read: (entries_read >= 0).then_some(entries_read),
        })
    }

    fn encode(self) -> Bytes {
        let mut value = Vec::with_capacity(25);
        value.put_u8(VERSION);
        value.put_u128(self.last.0);
        value.put_i64(self.entries_read.unwrap_or(-1));
        value.into()
    }

    fn set(metadata: Metadata, last: Option<Id>, entries_read: Option<i64>) -> Self {
        Self {
            last: last.unwrap_or(metadata.last_generated),
            entries_read,
        }
    }

    fn advance(&mut self, metadata: Metadata, last: Id, count: i64) {
        let known = self.entries_read.or_else(|| {
            (self.last == Id::MIN
                && metadata.max_deleted == Id::MIN
                && metadata.count == metadata.entries_added)
                .then_some(0)
        });
        self.entries_read = if let Some(read) = known.filter(|_| self.last >= metadata.max_deleted)
        {
            read.checked_add(count)
        } else if last == metadata.last_generated {
            Some(metadata.entries_added as i64)
        } else {
            None
        };
        self.last = last;
    }
}

#[derive(Clone, Copy, PartialEq)]
struct Consumer {
    seen: i64,
    active: i64,
}

impl Consumer {
    fn new(now: i64) -> Self {
        Self {
            seen: now,
            active: -1,
        }
    }

    fn decode(mut value: &[u8]) -> Result<Self, StorageError> {
        if value.len() != 17 || value.get_u8() != VERSION {
            return Err(StorageError::Format);
        }
        let consumer = Self {
            seen: value.get_i64(),
            active: value.get_i64(),
        };
        if consumer.seen < 0 || consumer.active < -1 {
            return Err(StorageError::Format);
        }
        Ok(consumer)
    }

    fn encode(self) -> Bytes {
        let mut value = Vec::with_capacity(17);
        value.put_u8(VERSION);
        value.put_i64(self.seen);
        value.put_i64(self.active);
        value.into()
    }
}

#[derive(Clone, PartialEq)]
struct Pending {
    consumer: Bytes,
    time: i64,
    deliveries: i64,
}

impl Pending {
    fn new(consumer: Bytes, now: i64, deliveries: i64) -> Self {
        Self {
            consumer,
            time: now,
            deliveries,
        }
    }

    fn decode(mut value: Bytes) -> Result<Self, StorageError> {
        if !(17..=17 + MAX_NAME).contains(&value.len()) || value.get_u8() != VERSION {
            return Err(StorageError::Format);
        }
        let time = value.get_i64();
        let deliveries = value.get_i64();
        if time < 0 || deliveries < 0 {
            return Err(StorageError::Format);
        }
        Ok(Self::new(value, time, deliveries))
    }

    fn encode(&self) -> Bytes {
        let mut value = Vec::with_capacity(17 + self.consumer.len());
        value.put_u8(VERSION);
        value.put_i64(self.time);
        value.put_i64(self.deliveries);
        value.extend_from_slice(&self.consumer);
        value.into()
    }
}

#[derive(Clone)]
struct Group {
    position: Position,
    consumers: BTreeMap<Bytes, Consumer>,
    pending: BTreeMap<Id, Pending>,
}

impl Group {
    fn add_consumer(&mut self, name: &Bytes, now: i64) -> Checked<&mut Consumer> {
        if self.consumers.len() == MAX_CONSUMERS && !self.consumers.contains_key(name) {
            return Err(work_limit().into());
        }
        Ok(self
            .consumers
            .entry(name.clone())
            .or_insert_with(|| Consumer::new(now)))
    }

    fn set_pending(&mut self, id: Id, pending: Pending) -> Checked<()> {
        if self.pending.len() == MAX_PENDING && !self.pending.contains_key(&id) {
            return Err(Reply::error("ERR Kvslate consumer group pending limit").into());
        }
        self.pending.insert(id, pending);
        Ok(())
    }
}

fn field(mut prefix: Vec<u8>, suffix: &[u8]) -> Vec<u8> {
    prefix.extend_from_slice(suffix);
    prefix
}

fn group_field(group: &[u8]) -> Vec<u8> {
    field(vec![GROUP], group)
}

fn prefix(kind: u8, group: &[u8]) -> Vec<u8> {
    field(vec![kind, group.len() as u8], group)
}

fn consume_row(work: &mut WorkBudget, bytes: usize) -> Checked<()> {
    if work.rows == 0 || work.temporary_bytes < bytes {
        return Err(work_limit().into());
    }
    work.rows -= 1;
    work.temporary_bytes -= bytes;
    Ok(())
}

async fn scan(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    prefix: &[u8],
    suffix: usize,
    limit: usize,
    work: &mut WorkBudget,
) -> Checked<Vec<(Bytes, Bytes)>> {
    let mut end = prefix.to_vec();
    end.resize(prefix.len() + suffix, u8::MAX);
    let mut iterator = txn
        .scan_field_range(key, generation, prefix, &end, false)
        .await?;
    let mut rows = Vec::new();
    while let Some((field, value)) = iterator.next().await? {
        if !field.starts_with(prefix) || rows.len() == limit {
            return Err(StorageError::Format.into());
        }
        consume_row(work, 128 + 2 * (field.len() + value.len()))?;
        rows.push((field.slice(prefix.len()..), value));
    }
    Ok(rows)
}

async fn positions(
    stream: &Stream<'_>,
    metadata: Metadata,
    work: &mut WorkBudget,
) -> Checked<Vec<(Bytes, Position)>> {
    scan(
        stream.txn,
        stream.key,
        metadata.generation,
        &[GROUP],
        MAX_NAME,
        MAX_GROUPS,
        work,
    )
    .await?
    .into_iter()
    .map(|(name, value)| Ok((name, Position::decode(&value)?)))
    .collect()
}

struct Target<'a> {
    txn: &'a Txn,
    key: &'a [u8],
    generation: u64,
    name: &'a [u8],
}

impl Target<'_> {
    async fn load(&self, work: &mut WorkBudget) -> Checked<Option<Group>> {
        let Some(value) = self
            .txn
            .get_field(self.key, self.generation, &group_field(self.name))
            .await?
        else {
            return Ok(None);
        };
        consume_row(work, 128 + value.len())?;
        let position = Position::decode(&value)?;
        let consumers = scan(
            self.txn,
            self.key,
            self.generation,
            &prefix(CONSUMER, self.name),
            MAX_NAME,
            MAX_CONSUMERS,
            work,
        )
        .await?
        .into_iter()
        .map(|(name, value)| Ok((name, Consumer::decode(&value)?)))
        .collect::<Result<BTreeMap<_, _>, StorageError>>()?;
        let mut pending = BTreeMap::new();
        for (id, value) in scan(
            self.txn,
            self.key,
            self.generation,
            &prefix(PENDING, self.name),
            16,
            MAX_PENDING,
            work,
        )
        .await?
        {
            let value = Pending::decode(value)?;
            if !consumers.contains_key(&value.consumer) {
                return Err(StorageError::Format.into());
            }
            pending.insert(Id::from_bytes(&id)?, value);
        }
        Ok(Some(Group {
            position,
            consumers,
            pending,
        }))
    }

    async fn entry(&self, id: Id) -> Result<Option<Bytes>, StorageError> {
        self.txn
            .get_field(self.key, self.generation, &id.component())
            .await
    }

    fn changes(
        &self,
        before: &Group,
        after: Option<&Group>,
        work: &mut WorkBudget,
    ) -> Checked<Writes> {
        let mut writes = Writes::default();
        if after.is_none_or(|group| before.position != group.position) {
            writes.push(
                self.key,
                group_field(self.name),
                after.map(|group| group.position.encode()),
                work,
            )?;
        }
        let consumers = prefix(CONSUMER, self.name);
        let pending = prefix(PENDING, self.name);
        for name in before.consumers.keys() {
            if after.is_none_or(|group| !group.consumers.contains_key(name)) {
                writes.push(self.key, field(consumers.clone(), name), None, work)?;
            }
        }
        for id in before.pending.keys() {
            if after.is_none_or(|group| !group.pending.contains_key(id)) {
                writes.push(self.key, field(pending.clone(), &id.bytes()), None, work)?;
            }
        }
        if let Some(after) = after {
            for (name, consumer) in &after.consumers {
                if before.consumers.get(name) != Some(consumer) {
                    writes.push(
                        self.key,
                        field(consumers.clone(), name),
                        Some(consumer.encode()),
                        work,
                    )?;
                }
            }
            for (id, item) in &after.pending {
                if before.pending.get(id) != Some(item) {
                    writes.push(
                        self.key,
                        field(pending.clone(), &id.bytes()),
                        Some(item.encode()),
                        work,
                    )?;
                }
            }
        }
        Ok(writes)
    }

    fn apply(&self, writes: Writes) -> Result<(), StorageError> {
        if writes.0.is_empty() {
            return Ok(());
        }
        for (field, value) in writes.0 {
            match value {
                Some(value) => self
                    .txn
                    .put_field(self.key, self.generation, &field, value)?,
                None => self.txn.delete_field(self.key, self.generation, &field)?,
            }
        }
        self.txn.mark_changed(self.key);
        Ok(())
    }
}

#[derive(Default)]
struct Writes(Vec<(Vec<u8>, Option<Bytes>)>);

impl Writes {
    fn push(
        &mut self,
        key: &[u8],
        field: Vec<u8>,
        value: Option<Bytes>,
        work: &mut WorkBudget,
    ) -> Checked<()> {
        let bytes = 64 + 2 * (key.len() + field.len()) + value.as_ref().map_or(0, Bytes::len);
        if work.mutations == 0 || work.temporary_bytes < bytes {
            return Err(work_limit().into());
        }
        work.mutations -= 1;
        work.temporary_bytes -= bytes;
        self.0.push((field, value));
        Ok(())
    }
}

fn missing_group(key: &[u8], group: &[u8], read: bool) -> Reply {
    let safe = |bytes: &[u8]| {
        String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_NAME)]).replace(['\r', '\n'], "?")
    };
    let suffix = if read {
        " in XREADGROUP with GROUP option"
    } else {
        ""
    };
    Reply::error(format!(
        "NOGROUP No such key '{}' or consumer group '{}'{suffix}",
        safe(key),
        safe(group)
    ))
}

fn missing_stream() -> Reply {
    Reply::error(
        "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.",
    )
}

async fn stream<'a>(
    txn: &'a Txn,
    key: &'a [u8],
    now: i64,
) -> Checked<(Stream<'a>, Option<Metadata>)> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let metadata = match live.map(|root| &root.value) {
        Some(Value::Stream(metadata)) => Some(*metadata),
        None => None,
        _ => return Err(wrong_type().into()),
    };
    Ok((
        Stream {
            txn,
            key,
            deadline: live.and_then(|root| root.deadline),
            previous,
        },
        metadata,
    ))
}

pub(super) async fn evaluate(
    txn: &Txn,
    key: &[u8],
    command: GroupCommand,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Reply, StorageError> {
    reply(execute(txn, key, command, now, work).await)
}

async fn execute(
    txn: &Txn,
    key: &[u8],
    command: GroupCommand,
    now: i64,
    work: &mut WorkBudget,
) -> Checked<Reply> {
    let (name, op) = match command {
        GroupCommand::Help(info) => return Ok(help(info)),
        GroupCommand::Groups => {
            let (stream, metadata) = stream(txn, key, now).await?;
            let metadata = metadata.ok_or_else(|| Reply::error("ERR no such key"))?;
            return list_groups(&stream, metadata, None, work).await;
        }
        GroupCommand::Named(name, op) => (name, op),
    };
    let (stream, metadata) = stream(txn, key, now).await?;
    if let GroupOp::Create {
        last,
        entries_read,
        mkstream,
    } = op
    {
        return create(&stream, metadata, &name, last, entries_read, mkstream, work).await;
    }
    let Some(metadata) = metadata else {
        return Ok(match op {
            GroupOp::Ack(_) => Reply::Integer(0),
            GroupOp::SetId { .. }
            | GroupOp::Destroy
            | GroupOp::CreateConsumer(_)
            | GroupOp::DeleteConsumer(_) => missing_stream(),
            GroupOp::Consumers => Reply::error("ERR no such key"),
            _ => missing_group(key, &name, false),
        });
    };
    let target = Target {
        txn,
        key,
        generation: metadata.generation,
        name: &name,
    };
    let Some(before) = target.load(work).await? else {
        return Ok(match op {
            GroupOp::Ack(_) | GroupOp::Destroy => Reply::Integer(0),
            GroupOp::Consumers => Reply::error("ERR No such consumer group"),
            _ => missing_group(key, &name, false),
        });
    };
    match op {
        GroupOp::Pending(query) => return pending_reply(&before, query, now, work),
        GroupOp::Consumers => return consumers_reply(&before, now, work),
        GroupOp::Destroy => {
            let writes = target.changes(&before, None, work)?;
            target.apply(writes)?;
            return Ok(Reply::Integer(1));
        }
        _ => {}
    }
    let mut after = before.clone();
    let result = match op {
        GroupOp::SetId { last, entries_read } => {
            after.position = Position::set(metadata, last, entries_read);
            Reply::Simple("OK")
        }
        GroupOp::CreateConsumer(consumer) => {
            let created = !after.consumers.contains_key(&consumer);
            after.add_consumer(&consumer, now)?;
            Reply::Integer(i64::from(created))
        }
        GroupOp::DeleteConsumer(consumer) => {
            after.consumers.remove(&consumer);
            let old = after.pending.len();
            after.pending.retain(|_, item| item.consumer != consumer);
            Reply::Integer((old - after.pending.len()) as i64)
        }
        GroupOp::Ack(ids) => {
            let removed = ids
                .into_iter()
                .filter(|id| after.pending.remove(id).is_some())
                .count();
            Reply::Integer(removed as i64)
        }
        GroupOp::Claim(claim) => claim_entries(&target, &mut after, claim, now, work).await?,
        GroupOp::AutoClaim(claim) => auto_claim(&target, &mut after, claim, now, work).await?,
        _ => unreachable!(),
    };
    let writes = target.changes(&before, Some(&after), work)?;
    ensure_reply(&result, work)?;
    target.apply(writes)?;
    Ok(result)
}

async fn create(
    stream: &Stream<'_>,
    metadata: Option<Metadata>,
    name: &[u8],
    last: Option<Id>,
    entries_read: Option<i64>,
    mkstream: bool,
    work: &mut WorkBudget,
) -> Checked<Reply> {
    if metadata.is_none() && !mkstream {
        return Err(missing_stream().into());
    }
    if let Some(metadata) = metadata {
        let groups = positions(stream, metadata, work).await?;
        if groups.iter().any(|(existing, _)| existing == name) {
            return Err(Reply::error("BUSYGROUP Consumer Group name already exists").into());
        }
        if groups.len() == MAX_GROUPS {
            return Err(work_limit().into());
        }
    }
    let mut state = metadata.unwrap_or_default();
    let mut writes = Writes::default();
    writes.push(
        stream.key,
        group_field(name),
        Some(Position::set(state, last, entries_read).encode()),
        work,
    )?;
    if metadata.is_none() {
        state.generation = stream.txn.allocate_generation().await?;
        stream.save(state)?;
    }
    stream
        .txn
        .require_format(crate::storage::STREAM_GROUPS_FORMAT);
    let target = Target {
        txn: stream.txn,
        key: stream.key,
        generation: state.generation,
        name,
    };
    target.apply(writes)?;
    Ok(Reply::Simple("OK"))
}

pub(crate) async fn read_group(
    txn: &Txn,
    keys: &[Bytes],
    read: &GroupRead,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Reply, StorageError> {
    reply(deliver(txn, keys, read, now, work).await)
}

struct Delivery<'a> {
    target: Target<'a>,
    metadata: Metadata,
    before: Group,
    after: Group,
}

async fn deliver(
    txn: &Txn,
    keys: &[Bytes],
    read: &GroupRead,
    now: i64,
    work: &mut WorkBudget,
) -> Checked<Reply> {
    let mut plan = BTreeMap::new();
    let mut responses = Vec::new();
    let mut bytes = 16;
    for (key, after) in keys.iter().zip(&read.after) {
        let delivery = match plan.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let (_, metadata) = stream(txn, key, now).await?;
                let metadata = metadata.ok_or_else(|| missing_group(key, &read.group, true))?;
                let target = Target {
                    txn,
                    key,
                    generation: metadata.generation,
                    name: &read.group,
                };
                let before = target
                    .load(work)
                    .await?
                    .ok_or_else(|| missing_group(key, &read.group, true))?;
                let after = before.clone();
                entry.insert(Delivery {
                    target,
                    metadata,
                    before,
                    after,
                })
            }
        };
        let rows = if let Some(after) = after {
            replay(
                &delivery.target,
                &mut delivery.after,
                read,
                now,
                *after,
                &mut bytes,
                work,
            )
            .await?
        } else {
            new_entries(
                &delivery.target,
                delivery.metadata,
                &mut delivery.after,
                read,
                now,
                &mut bytes,
                work,
            )
            .await?
        };
        if !rows.is_empty() || after.is_some() {
            let key = Reply::bulk(key.clone());
            add_bytes(&mut bytes, key.encoded_upper_bound() + 32, work)?;
            responses.push(Reply::Array(vec![key, Reply::Array(rows)]));
        }
    }
    let writes = plan
        .into_values()
        .map(|delivery| {
            let writes = delivery
                .target
                .changes(&delivery.before, Some(&delivery.after), work)?;
            Ok((delivery.target, writes))
        })
        .collect::<Checked<Vec<_>>>()?;
    let response = if responses.is_empty() {
        Reply::NullArray
    } else {
        Reply::Array(responses)
    };
    ensure_reply(&response, work)?;
    for (target, writes) in writes {
        target.apply(writes)?;
    }
    Ok(response)
}

async fn replay(
    target: &Target<'_>,
    group: &mut Group,
    read: &GroupRead,
    now: i64,
    after: Id,
    bytes: &mut usize,
    work: &WorkBudget,
) -> Checked<Vec<Reply>> {
    group.add_consumer(&read.consumer, now)?.seen = now;
    let mut responses = Vec::new();
    let rows = group
        .pending
        .range_mut((Bound::Excluded(after), Bound::Unbounded))
        .filter(|(_, item)| item.consumer == read.consumer)
        .take(read.count.unwrap_or(MAX_PENDING));
    for (&id, pending) in rows {
        let payload = match target.entry(id).await? {
            Some(fields) => {
                pending.time = now;
                pending.deliveries = pending.deliveries.saturating_add(1);
                entry_reply(id, fields)?
            }
            None => Reply::Array(vec![id.reply(), Reply::NullArray]),
        };
        push_reply(&mut responses, payload, bytes, work)?;
    }
    Ok(responses)
}

async fn new_entries(
    target: &Target<'_>,
    metadata: Metadata,
    group: &mut Group,
    read: &GroupRead,
    now: i64,
    bytes: &mut usize,
    work: &mut WorkBudget,
) -> Checked<Vec<Reply>> {
    let mut responses = Vec::new();
    let mut last = group.position.last;
    if last < metadata.last_generated && metadata.count > 0 {
        let bounds = IdRange(Bound::Excluded(last), Bound::Unbounded);
        let mut rows = target
            .txn
            .stream_entries(target.key, target.generation, bounds, false)
            .await?;
        for _ in 0..read.count.unwrap_or(usize::MAX) {
            let Some((raw_id, _, fields)) = rows.next().await? else {
                break;
            };
            consume_row(work, 32)?;
            last = Id::from_bytes(&raw_id)?;
            if !read.noack {
                group.set_pending(last, Pending::new(read.consumer.clone(), now, 1))?;
            }
            push_reply(&mut responses, entry_reply(last, fields)?, bytes, work)?;
        }
    }
    let consumer = group.add_consumer(&read.consumer, now)?;
    consumer.seen = now;
    if !responses.is_empty() {
        if !read.noack {
            consumer.active = now;
        }
        group
            .position
            .advance(metadata, last, responses.len() as i64);
    }
    Ok(responses)
}

async fn claim_entries(
    target: &Target<'_>,
    group: &mut Group,
    claim: Claim,
    now: i64,
    work: &mut WorkBudget,
) -> Checked<Reply> {
    if let Some(last) = claim.last
        && last > group.position.last
    {
        group.position = Position {
            last,
            entries_read: None,
        };
    }
    let time = match claim.time {
        Some(ClaimTime::Idle(idle)) if idle >= 0 && idle <= now => now - idle,
        Some(ClaimTime::Absolute(time)) if (0..=now).contains(&time) => time,
        _ => now,
    };
    let mut responses = Vec::new();
    let mut bytes = 16;
    for id in claim.ids {
        let existing = group.pending.get(&id);
        if existing.is_none() && !claim.force {
            continue;
        }
        consume_row(work, 32)?;
        let Some(fields) = target.entry(id).await? else {
            group.pending.remove(&id);
            continue;
        };
        if existing.is_some_and(|pending| now.saturating_sub(pending.time) < claim.min_idle) {
            continue;
        }
        let deliveries = claim.retry_count.unwrap_or_else(|| {
            existing
                .map_or(0, |item| item.deliveries)
                .saturating_add(i64::from(!claim.just_id))
        });
        let consumer = group.add_consumer(&claim.consumer, now)?;
        consumer.seen = now;
        consumer.active = now;
        group.set_pending(id, Pending::new(claim.consumer.clone(), time, deliveries))?;
        let payload = if claim.just_id {
            id.reply()
        } else {
            entry_reply(id, fields)?
        };
        push_reply(&mut responses, payload, &mut bytes, work)?;
    }
    Ok(Reply::Array(responses))
}

async fn auto_claim(
    target: &Target<'_>,
    group: &mut Group,
    claim: AutoClaim,
    now: i64,
    work: &mut WorkBudget,
) -> Checked<Reply> {
    let start = if claim.exclusive {
        Bound::Excluded(claim.start)
    } else {
        Bound::Included(claim.start)
    };
    let ids: Vec<_> = group
        .pending
        .range((start, Bound::Unbounded))
        .map(|(&id, _)| id)
        .collect();
    let max_examined = claim.count.saturating_mul(10);
    let mut responses = Vec::new();
    let mut deleted = Vec::new();
    let mut bytes = 64;
    let mut cursor = Id::MIN;
    for (index, id) in ids.into_iter().enumerate() {
        if index == max_examined || responses.len() + deleted.len() == claim.count {
            cursor = id;
            break;
        }
        consume_row(work, 32)?;
        let Some(fields) = target.entry(id).await? else {
            group.pending.remove(&id);
            push_reply(&mut deleted, id.reply(), &mut bytes, work)?;
            continue;
        };
        let pending = group.pending.get_mut(&id).ok_or(StorageError::Format)?;
        if now.saturating_sub(pending.time) < claim.min_idle {
            continue;
        }
        *pending = Pending::new(
            claim.consumer.clone(),
            now,
            pending.deliveries.saturating_add(i64::from(!claim.just_id)),
        );
        let payload = if claim.just_id {
            id.reply()
        } else {
            entry_reply(id, fields)?
        };
        push_reply(&mut responses, payload, &mut bytes, work)?;
    }
    if !responses.is_empty() {
        let consumer = group.add_consumer(&claim.consumer, now)?;
        consumer.seen = now;
        consumer.active = now;
    }
    Ok(Reply::Array(vec![
        cursor.reply(),
        Reply::Array(responses),
        Reply::Array(deleted),
    ]))
}

fn pending_reply(
    group: &Group,
    query: Option<PendingQuery>,
    now: i64,
    work: &WorkBudget,
) -> Checked<Reply> {
    let reply = if let Some(query) = query {
        let mut found = Vec::new();
        if !query.range.is_empty() {
            let mut bytes = 16;
            let matching =
                group
                    .pending
                    .range((query.range.0, query.range.1))
                    .filter(|(_, pending)| {
                        query
                            .consumer
                            .as_ref()
                            .is_none_or(|consumer| pending.consumer == *consumer)
                            && query
                                .idle
                                .is_none_or(|idle| now.saturating_sub(pending.time) >= idle)
                    });
            for (&id, item) in matching.take(query.count) {
                push_reply(
                    &mut found,
                    Reply::Array(vec![
                        id.reply(),
                        Reply::bulk(item.consumer.clone()),
                        Reply::Integer(now.saturating_sub(item.time).max(0)),
                        Reply::Integer(item.deliveries),
                    ]),
                    &mut bytes,
                    work,
                )?;
            }
        }
        Reply::Array(found)
    } else {
        let low = group
            .pending
            .first_key_value()
            .map_or(Reply::Bulk(None), |(id, _)| id.reply());
        let high = group
            .pending
            .last_key_value()
            .map_or(Reply::Bulk(None), |(id, _)| id.reply());
        let owners = if group.pending.is_empty() {
            Reply::NullArray
        } else {
            Reply::Array(
                by_consumer(group)
                    .into_iter()
                    .map(|(owner, count)| {
                        Reply::Array(vec![
                            Reply::bulk(owner.clone()),
                            Reply::bulk(count.to_string()),
                        ])
                    })
                    .collect(),
            )
        };
        Reply::Array(vec![
            Reply::Integer(group.pending.len() as i64),
            low,
            high,
            owners,
        ])
    };
    ensure_reply(&reply, work)?;
    Ok(reply)
}

fn by_consumer(group: &Group) -> BTreeMap<&Bytes, i64> {
    let mut counts = BTreeMap::new();
    for item in group.pending.values() {
        *counts.entry(&item.consumer).or_default() += 1;
    }
    counts
}

fn consumers_reply(group: &Group, now: i64, work: &WorkBudget) -> Checked<Reply> {
    let pending = by_consumer(group);
    let consumers = group
        .consumers
        .iter()
        .map(|(name, consumer)| {
            let idle = now.saturating_sub(consumer.seen).max(0);
            let inactive = if consumer.active == -1 {
                -1
            } else {
                now.saturating_sub(consumer.active).max(0)
            };
            map([
                ("name", Reply::bulk(name.clone())),
                ("pending", Reply::Integer(*pending.get(name).unwrap_or(&0))),
                ("idle", Reply::Integer(idle)),
                ("inactive", Reply::Integer(inactive)),
            ])
        })
        .collect();
    let reply = Reply::Array(consumers);
    ensure_reply(&reply, work)?;
    Ok(reply)
}

fn map<const N: usize>(pairs: [(&'static str, Reply); N]) -> Reply {
    Reply::Map(
        pairs
            .into_iter()
            .map(|(name, value)| (Reply::bulk(name), value))
            .collect(),
    )
}

async fn lag(
    target: &Target<'_>,
    position: Position,
    metadata: Metadata,
    work: &mut WorkBudget,
) -> Checked<Reply> {
    if position.last >= metadata.max_deleted
        && let Some(read) = position.entries_read
    {
        return Ok(Reply::Integer(metadata.entries_added as i64 - read));
    }
    if position.last >= metadata.last_generated || metadata.count == 0 {
        return Ok(Reply::Integer(0));
    }
    if position.last == Id::MIN {
        return Ok(Reply::Integer(metadata.count as i64));
    }
    if position.last < metadata.max_deleted {
        return Ok(Reply::Bulk(None));
    }
    let bounds = IdRange(Bound::Excluded(position.last), Bound::Unbounded);
    let mut iter = target
        .txn
        .stream_entries(target.key, target.generation, bounds, false)
        .await?;
    let mut unread = 0;
    while iter.next().await?.is_some() {
        consume_row(work, 0)?;
        unread += 1;
    }
    Ok(Reply::Integer(unread))
}

pub(super) async fn info(
    stream: &Stream<'_>,
    metadata: Metadata,
    count: Option<u64>,
    work: &mut WorkBudget,
) -> Result<Reply, StorageError> {
    if let Some(count) = count {
        reply(list_groups(stream, metadata, Some(count), work).await)
    } else {
        reply(
            positions(stream, metadata, work)
                .await
                .map(|groups| Reply::Integer(groups.len() as i64)),
        )
    }
}

async fn list_groups(
    stream: &Stream<'_>,
    metadata: Metadata,
    full: Option<u64>,
    work: &mut WorkBudget,
) -> Checked<Reply> {
    let mut result = Vec::new();
    let mut bytes = 16;
    for (name, _) in positions(stream, metadata, work).await? {
        let target = Target {
            txn: stream.txn,
            key: stream.key,
            generation: metadata.generation,
            name: &name,
        };
        let group = target.load(work).await?.ok_or(StorageError::Format)?;
        let position = group.position;
        let read = position
            .entries_read
            .map_or(Reply::Bulk(None), Reply::Integer);
        let lag = lag(&target, position, metadata, work).await?;
        let response = if let Some(count) = full {
            full_group(name, &group, count, read, lag)
        } else {
            map([
                ("name", Reply::bulk(name)),
                ("consumers", Reply::Integer(group.consumers.len() as i64)),
                ("pending", Reply::Integer(group.pending.len() as i64)),
                ("last-delivered-id", position.last.reply()),
                ("entries-read", read),
                ("lag", lag),
            ])
        };
        push_reply(&mut result, response, &mut bytes, work)?;
    }
    Ok(Reply::Array(result))
}

fn full_group(name: Bytes, group: &Group, count: u64, read: Reply, lag: Reply) -> Reply {
    let count = if count == 0 {
        MAX_PENDING
    } else {
        count.min(MAX_PENDING as u64) as usize
    };
    let mut per_consumer: BTreeMap<&Bytes, Vec<Reply>> = BTreeMap::new();
    let mut pending = Vec::new();
    for (&id, item) in &group.pending {
        if pending.len() < count {
            pending.push(Reply::Array(vec![
                id.reply(),
                Reply::bulk(item.consumer.clone()),
                Reply::Integer(item.time),
                Reply::Integer(item.deliveries),
            ]));
        }
        let owned = per_consumer.entry(&item.consumer).or_default();
        if owned.len() < count {
            owned.push(Reply::Array(vec![
                id.reply(),
                Reply::Integer(item.time),
                Reply::Integer(item.deliveries),
            ]));
        }
    }
    let totals = by_consumer(group);
    let consumers = group
        .consumers
        .iter()
        .map(|(name, consumer)| {
            map([
                ("name", Reply::bulk(name.clone())),
                ("seen-time", Reply::Integer(consumer.seen)),
                ("active-time", Reply::Integer(consumer.active)),
                ("pel-count", Reply::Integer(*totals.get(name).unwrap_or(&0))),
                (
                    "pending",
                    Reply::Array(per_consumer.remove(name).unwrap_or_default()),
                ),
            ])
        })
        .collect();
    map([
        ("name", Reply::bulk(name)),
        ("last-delivered-id", group.position.last.reply()),
        ("entries-read", read),
        ("lag", lag),
        ("pel-count", Reply::Integer(group.pending.len() as i64)),
        ("pending", Reply::Array(pending)),
        ("consumers", Reply::Array(consumers)),
    ])
}

fn ensure_reply(reply: &Reply, work: &WorkBudget) -> Checked<()> {
    add_bytes(&mut 0, reply.encoded_upper_bound(), work)
}

fn add_bytes(total: &mut usize, amount: usize, work: &WorkBudget) -> Checked<()> {
    *total += amount;
    if *total > work.reply_bytes.min(work.temporary_bytes) {
        return Err(reply_limit().into());
    }
    Ok(())
}

fn push_reply(
    items: &mut Vec<Reply>,
    reply: Reply,
    bytes: &mut usize,
    work: &WorkBudget,
) -> Checked<()> {
    add_bytes(bytes, reply.encoded_upper_bound(), work)?;
    items.push(reply);
    Ok(())
}

fn help(info: bool) -> Reply {
    let lines: &[&str] = if info {
        &[
            "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "CONSUMERS <key> <groupname>",
            "    Show consumers of <groupname>.",
            "GROUPS <key>",
            "    Show the stream consumer groups.",
            "STREAM <key> [FULL [COUNT <count>]",
            "    Show information about the stream.",
            "HELP",
            "    Print this help.",
        ]
    } else {
        &[
            "XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "CREATE <key> <groupname> <id|$> [option]",
            "    Create a new consumer group. Options are:",
            "    * MKSTREAM",
            "      Create the empty stream if it does not exist.",
            "    * ENTRIESREAD entries_read",
            "      Set the group's entries_read counter (internal use).",
            "CREATECONSUMER <key> <groupname> <consumer>",
            "    Create a new consumer in the specified group.",
            "DELCONSUMER <key> <groupname> <consumer>",
            "    Remove the specified consumer.",
            "DESTROY <key> <groupname>",
            "    Remove the specified group.",
            "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
            "    Set the current group ID and entries_read counter.",
            "HELP",
            "    Print this help.",
        ]
    };
    Reply::Array(lines.iter().map(|line| Reply::Simple(line)).collect())
}
