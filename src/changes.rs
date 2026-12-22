//! The ordered stream of resolved Kvslate storage effects.
//!
//! A record describes the final puts and deletes of one committed transaction
//! in the Kvslate row schema. It contains no command invocation or WAL bytes.
//! The function catalog is itself stored data, including its library bodies.

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use slatedb::config::{PutOptions, ReadOptions, Ttl};
use slatedb::{Db, DbIterator, DbSnapshot, DbTransaction};
use uuid::Uuid;

use crate::storage::StorageError;

pub(crate) const FORMAT_ID: u8 = 15;
const VERSION: u8 = 1;
const PREFIX: u8 = 0x50;
const STATE: [u8; 2] = [PREFIX, 0];
const HEADERS: [u8; 2] = [PREFIX, 1];
const PAGES: [u8; 2] = [PREFIX, 2];
const CONSUMERS: [u8; 2] = [PREFIX, 3];
const AGE_MS: i64 = 60 * 60 * 1000;
const RECORD_SLOTS: u64 = 4096;
// An EXEC can coalesce many writes to existing large values. Reserve enough
// slots for a whole atomic record even when mutations fan out across rules.
const PAGE_SLOTS: u64 = 1 << 20;
const PAGE_BYTES: usize = 64 * 1024;
const TRIM_ROWS: u64 = 64;
const CONSUMER_LIMIT: usize = 64;
pub const MAX_BATCH: usize = 64;

// Capture metadata can share an SST block with application rows. Startup and
// background retention should leave those blocks cold for the first client read.
static MAINTENANCE_READ: LazyLock<ReadOptions> =
    LazyLock::new(|| ReadOptions::default().with_cache_blocks(false));

pub(crate) type Effects = BTreeMap<Bytes, Option<Bytes>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    pub stream: Uuid,
    /// The next offset to read or the first offset not yet applied.
    pub next: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("change capture is disabled")]
    Disabled,
    #[error("full resync required")]
    Resync,
    #[error("invalid change cursor, consumer name, or batch limit")]
    Invalid,
    #[error("change consumer is already registered")]
    Exists,
    #[error("change consumer is not registered")]
    UnknownConsumer,
    #[error("change consumer limit reached")]
    ConsumerLimit,
    #[error("invalid change stream format")]
    Format,
    #[error(transparent)]
    Store(#[from] slatedb::Error),
    #[error(transparent)]
    Durability(#[from] crate::DurabilityError),
}

struct State {
    enabled: bool,
    stream: Uuid,
    first: u64,
    next: u64,
    stream_start: u64,
    page_first: u64,
    page_next: u64,
    last_ms: i64,
}

impl State {
    fn new() -> Self {
        Self {
            enabled: false,
            stream: Uuid::nil(),
            first: 1,
            next: 1,
            stream_start: 1,
            page_first: 0,
            page_next: 0,
            last_ms: 0,
        }
    }

    fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(66);
        out.put_u8(VERSION);
        out.put_u8(self.enabled.into());
        out.extend_from_slice(self.stream.as_bytes());
        out.put_u64(self.first);
        out.put_u64(self.next);
        out.put_u64(self.stream_start);
        out.put_u64(self.page_first);
        out.put_u64(self.page_next);
        out.put_i64(self.last_ms);
        out.freeze()
    }

    fn decode(mut bytes: Bytes) -> Result<Self, Error> {
        if bytes.len() != 66 || bytes.get_u8() != VERSION {
            return Err(Error::Format);
        }
        let enabled = match bytes.get_u8() {
            0 => false,
            1 => true,
            _ => return Err(Error::Format),
        };
        let state = Self {
            enabled,
            stream: Uuid::from_u128(bytes.get_u128()),
            first: bytes.get_u64(),
            next: bytes.get_u64(),
            stream_start: bytes.get_u64(),
            page_first: bytes.get_u64(),
            page_next: bytes.get_u64(),
            last_ms: bytes.get_i64(),
        };
        if state.first == 0
            || state.first > state.next
            || state.stream_start == 0
            || state.stream_start > state.next
            || state.page_first > state.page_next
        {
            return Err(Error::Format);
        }
        Ok(state)
    }

    fn head(&self) -> Position {
        Position {
            stream: self.stream,
            next: self.next,
        }
    }

    fn count_floor(&self) -> u64 {
        self.next.saturating_sub(RECORD_SLOTS)
    }

    fn page_floor(&self) -> u64 {
        self.page_next.saturating_sub(PAGE_SLOTS)
    }

    fn check(&self, position: Position) -> Result<(), Error> {
        if !self.enabled {
            return Err(Error::Disabled);
        }
        if position.stream != self.stream
            || position.next < self.first.max(self.stream_start).max(self.count_floor())
        {
            return Err(Error::Resync);
        }
        if position.next > self.next {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn expired(&self, record: Record, now: i64) -> bool {
        record.start < self.page_floor()
            || record.time_ms <= now.max(self.last_ms).saturating_sub(AGE_MS)
    }
}

fn slot(prefix: [u8; 2], id: u64, slots: u64) -> [u8; 10] {
    let mut key = [0; 10];
    key[..2].copy_from_slice(&prefix);
    key[2..].copy_from_slice(&(id % slots).to_be_bytes());
    key
}

fn put(txn: &DbTransaction, key: impl AsRef<[u8]>, value: Bytes) -> Result<(), slatedb::Error> {
    txn.put_bytes_with_options(
        Bytes::copy_from_slice(key.as_ref()),
        value,
        &PutOptions { ttl: Ttl::NoExpiry },
    )
}

fn wall_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

#[derive(Clone, Copy, Debug)]
pub struct Record {
    offset: u64,
    time_ms: i64,
    pages: u64,
    start: u64,
    stream: Uuid,
}

impl Record {
    pub fn offset(&self) -> u64 {
        self.offset
    }
    pub fn time_ms(&self) -> i64 {
        self.time_ms
    }
    pub fn pages(&self) -> u64 {
        self.pages
    }

    fn encode(self) -> Bytes {
        let mut out = BytesMut::with_capacity(32);
        out.put_u64(self.offset);
        out.put_i64(self.time_ms);
        out.put_u64(self.start);
        out.put_u64(self.pages);
        out.freeze()
    }

    fn decode(mut bytes: Bytes, expected: u64, state: &State) -> Result<Self, Error> {
        if bytes.len() != 32 || bytes.get_u64() != expected {
            return Err(Error::Format);
        }
        let record = Self {
            offset: expected,
            stream: state.stream,
            time_ms: bytes.get_i64(),
            start: bytes.get_u64(),
            pages: bytes.get_u64(),
        };
        if record.pages == 0
            || record.pages > PAGE_SLOTS
            || record
                .start
                .checked_add(record.pages)
                .is_none_or(|end| end > state.page_next)
        {
            return Err(Error::Format);
        }
        Ok(record)
    }
}

impl From<Error> for StorageError {
    fn from(error: Error) -> Self {
        match error {
            Error::Store(error) => Self::Slate(error),
            Error::Durability(error) => Self::Durability(error),
            _ => Self::Format,
        }
    }
}

pub(crate) async fn configure(txn: &DbTransaction, enabled: bool) -> Result<bool, StorageError> {
    let state = txn
        .get_with_options(STATE, &MAINTENANCE_READ)
        .await?
        .map(State::decode)
        .transpose()?;
    if !enabled && state.is_none() {
        return Ok(false);
    }
    let mut state = state.unwrap_or_else(State::new);
    if enabled != state.enabled {
        state.enabled = enabled;
        if enabled {
            state.stream = Uuid::new_v4();
            state.stream_start = state.next;
        }
        put(txn, STATE, state.encode())?;
    }
    Ok(true)
}

// Small records occupy one page. Long records can be read and applied a page
// at a time. The v1 stream starts with its version, followed by effects until
// EOF. Each effect has big-endian u32 common-key-prefix length, key suffix
// length, and value length (u32::MAX means delete), then suffix and value.
struct Encoder<'a> {
    txn: &'a DbTransaction,
    start: u64,
    pages: u64,
    page: BytesMut,
}

impl Encoder<'_> {
    fn push(&mut self, mut bytes: &[u8]) -> Result<(), StorageError> {
        while !bytes.is_empty() {
            let take = (PAGE_BYTES - self.page.len()).min(bytes.len());
            self.page.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.page.len() == PAGE_BYTES {
                self.flush()?;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), StorageError> {
        if self.page.is_empty() {
            return Ok(());
        }
        if self.pages == PAGE_SLOTS {
            return Err(StorageError::Format);
        }
        let id = self
            .start
            .checked_add(self.pages)
            .ok_or(StorageError::Format)?;
        put(
            self.txn,
            slot(PAGES, id, PAGE_SLOTS),
            self.page.split().freeze(),
        )?;
        self.pages += 1;
        Ok(())
    }
}

pub(crate) async fn append(
    txn: &DbTransaction,
    effects: Effects,
    now: i64,
) -> Result<Option<Position>, StorageError> {
    if effects.is_empty() {
        return Ok(None);
    }
    let mut state = State::decode(txn.get(STATE).await?.ok_or(StorageError::Format)?)?;
    if !state.enabled {
        return Err(StorageError::Format);
    }
    let mut encoder = Encoder {
        txn,
        start: state.page_next,
        pages: 0,
        page: BytesMut::new(),
    };
    encoder.push(&[VERSION])?;
    let mut previous = Bytes::new();
    for (key, value) in effects {
        let shared = previous
            .iter()
            .zip(&key)
            .take_while(|(left, right)| left == right)
            .count();
        let suffix = &key[shared..];
        let length = value.as_ref().map_or(u32::MAX, |value| value.len() as u32);
        encoder.push(&(shared as u32).to_be_bytes())?;
        encoder.push(&(suffix.len() as u32).to_be_bytes())?;
        encoder.push(&length.to_be_bytes())?;
        encoder.push(suffix)?;
        if let Some(value) = value {
            encoder.push(&value)?;
        }
        previous = key;
    }
    encoder.flush()?;
    let record = Record {
        offset: state.next,
        stream: state.stream,
        time_ms: now.max(state.last_ms),
        start: state.page_next,
        pages: encoder.pages,
    };
    put(
        txn,
        slot(HEADERS, record.offset, RECORD_SLOTS),
        record.encode(),
    )?;
    state.next = state.next.checked_add(1).ok_or(StorageError::Format)?;
    state.page_next = record
        .start
        .checked_add(record.pages)
        .ok_or(StorageError::Format)?;
    state.last_ms = record.time_ms;
    put(txn, STATE, state.encode())?;
    Ok(Some(state.head()))
}

async fn min_consumer(txn: &DbTransaction, state: &State) -> Result<Option<u64>, Error> {
    let mut floor = None::<u64>;
    let mut rows = txn.scan_prefix(CONSUMERS, ..).await?;
    // A stale consumer remains registered until it is replaced or removed.
    for _ in 0..CONSUMER_LIMIT {
        let Some(row) = rows.next().await? else { break };
        let position = decode_position(row.value)?;
        if position.stream == state.stream {
            floor = Some(floor.map_or(position.next, |old| old.min(position.next)));
        }
    }
    Ok(floor)
}

/// Advance a bounded reclamation cursor in the serving maintenance task.
/// Slot reuse enforces the size ceiling even between maintenance ticks.
pub(crate) async fn trim(
    txn: &DbTransaction,
    now: i64,
    keep_window: bool,
) -> Result<(), StorageError> {
    let old = txn
        .get_with_options(STATE, &MAINTENANCE_READ)
        .await?
        .ok_or(StorageError::Format)?;
    let mut state = State::decode(old.clone())?;
    let acknowledged = if state.enabled && !keep_window {
        min_consumer(txn, &state).await?
    } else {
        None
    };
    state.first = state.first.max(state.count_floor());
    let mut keep_page = state.page_next;
    let mut head = None;
    for _ in 0..TRIM_ROWS {
        if state.first == state.next {
            break;
        }
        let key = slot(HEADERS, state.first, RECORD_SLOTS);
        let header = txn
            .get_with_options(key, &MAINTENANCE_READ)
            .await?
            .ok_or(StorageError::Format)?;
        let record = Record::decode(header, state.first, &state)?;
        if state.enabled
            && state.first >= state.stream_start
            && !state.expired(record, now)
            && acknowledged.is_none_or(|next| state.first >= next)
        {
            head = Some(record);
            break;
        }
        txn.delete(key)?;
        state.first += 1;
    }
    if state.first < state.next {
        let record = match head {
            Some(record) => record,
            None => {
                let header = txn
                    .get_with_options(slot(HEADERS, state.first, RECORD_SLOTS), &MAINTENANCE_READ)
                    .await?
                    .ok_or(StorageError::Format)?;
                Record::decode(header, state.first, &state)?
            }
        };
        keep_page = record.start;
    }
    state.page_first = state.page_first.max(state.page_floor());
    let stop = keep_page.min(state.page_first.saturating_add(TRIM_ROWS));
    while state.page_first < stop {
        txn.delete(slot(PAGES, state.page_first, PAGE_SLOTS))?;
        state.page_first += 1;
    }
    let next = state.encode();
    if next != old {
        put(txn, STATE, next)?;
    }
    Ok(())
}

fn decode_position(mut value: Bytes) -> Result<Position, Error> {
    if value.len() != 24 {
        return Err(Error::Format);
    }
    Ok(Position {
        stream: Uuid::from_u128(value.get_u128()),
        next: value.get_u64(),
    })
}

/// A durable, consistent view of the source. The checkpoint data and its
/// continuation offset come from the same SlateDB snapshot.
pub struct Snapshot {
    snapshot: Arc<DbSnapshot>,
    state: State,
}

impl Snapshot {
    pub async fn open(db: &Db, budget: Duration) -> Result<Self, Error> {
        let snapshot = db.snapshot()?;
        crate::wait_durable(db.subscribe(), snapshot.seq(), budget).await?;
        let state = snapshot
            .get(STATE)
            .await?
            .ok_or(Error::Disabled)
            .and_then(State::decode)?;
        if !state.enabled {
            return Err(Error::Disabled);
        }
        Ok(Self { snapshot, state })
    }

    pub(crate) fn view(&self) -> &DbSnapshot {
        &self.snapshot
    }

    pub fn next(&self) -> Position {
        self.state.head()
    }

    pub async fn read(&self, position: Position, limit: usize) -> Result<Vec<Record>, Error> {
        records(
            View::Snapshot(&self.snapshot),
            &self.state,
            position,
            limit,
            wall_ms(),
        )
        .await
    }

    pub async fn page(&self, record: Record, index: u64) -> Result<Bytes, Error> {
        self.state.check(Position {
            stream: record.stream,
            next: record.offset,
        })?;
        if self.state.expired(record, wall_ms()) {
            return Err(Error::Resync);
        }
        page_at(View::Snapshot(&self.snapshot), record, index).await
    }

    pub async fn effects(&self, record: Record) -> Result<EffectReader<'_>, Error> {
        let mut reader = EffectReader {
            snapshot: self,
            record,
            index: 0,
            page: Bytes::new(),
            previous: Bytes::new(),
        };
        if reader.take(1).await?[0] != VERSION {
            return Err(Error::Format);
        }
        Ok(reader)
    }

    pub async fn rows(&self) -> Result<DbIterator, Error> {
        // The application row keyspace and the capture row keyspace are disjoint.
        Ok(self.snapshot.scan(..[PREFIX]).await?)
    }
}

pub(crate) enum Request {
    Head,
    Read(Position, usize),
    Page(Position, u64),
    Register(Bytes, Position),
    Ack(Bytes, Position),
    Consumer(Bytes),
    Drop(Bytes),
}

impl Request {
    pub(crate) fn parse(args: &[Bytes]) -> Result<Self, crate::resp::Reply> {
        use crate::command::syntax;
        fn position(stream: &[u8], next: &[u8]) -> Result<Position, crate::resp::Reply> {
            let stream = Uuid::try_parse_ascii(stream).map_err(|_| syntax())?;
            Ok(Position {
                stream,
                next: number(next)?,
            })
        }
        fn number(raw: &[u8]) -> Result<u64, crate::resp::Reply> {
            std::str::from_utf8(raw)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or_else(syntax)
        }
        fn consumer(name: &Bytes) -> Result<Bytes, crate::resp::Reply> {
            if name.is_empty() || name.len() > 64 {
                return Err(syntax());
            }
            Ok(name.clone())
        }
        match args {
            [op] if op.eq_ignore_ascii_case(b"head") => Ok(Self::Head),
            [op, stream, next, limit] if op.eq_ignore_ascii_case(b"read") => {
                let limit = usize::try_from(number(limit)?).map_err(|_| syntax())?;
                Ok(Self::Read(position(stream, next)?, limit))
            }
            [op, stream, offset, index] if op.eq_ignore_ascii_case(b"page") => {
                Ok(Self::Page(position(stream, offset)?, number(index)?))
            }
            [op, name, stream, next] if op.eq_ignore_ascii_case(b"register") => {
                Ok(Self::Register(consumer(name)?, position(stream, next)?))
            }
            [op, name, stream, next] if op.eq_ignore_ascii_case(b"ack") => {
                Ok(Self::Ack(consumer(name)?, position(stream, next)?))
            }
            [op, name] if op.eq_ignore_ascii_case(b"consumer") => {
                Ok(Self::Consumer(consumer(name)?))
            }
            [op, name] if op.eq_ignore_ascii_case(b"drop") => Ok(Self::Drop(consumer(name)?)),
            _ => Err(syntax()),
        }
    }
}

fn position_reply(position: Position) -> crate::resp::Reply {
    use crate::resp::Reply;
    Reply::Array(vec![
        Reply::bulk(position.stream.to_string()),
        Reply::bulk(position.next.to_string()),
    ])
}

fn consumer_key(name: Bytes) -> Bytes {
    let mut key = BytesMut::with_capacity(CONSUMERS.len() + name.len());
    key.extend_from_slice(&CONSUMERS);
    key.extend_from_slice(&name);
    key.freeze()
}

async fn read_consumer(txn: &DbTransaction, key: &[u8]) -> Result<Position, Error> {
    decode_position(txn.get(key).await?.ok_or(Error::UnknownConsumer)?)
}

fn write_consumer(txn: &DbTransaction, key: &[u8], pos: Position) -> Result<(), Error> {
    let mut value = BytesMut::with_capacity(24);
    value.put_u128(pos.stream.as_u128());
    value.put_u64(pos.next);
    put(txn, key, value.freeze())?;
    Ok(())
}

#[derive(Clone, Copy)]
enum View<'a> {
    Transaction(&'a DbTransaction),
    Snapshot(&'a DbSnapshot),
}

impl View<'_> {
    async fn get(self, key: [u8; 10]) -> Result<Option<Bytes>, slatedb::Error> {
        match self {
            Self::Transaction(txn) => txn.get(key).await,
            Self::Snapshot(snapshot) => snapshot.get(key).await,
        }
    }
}

async fn records(
    view: View<'_>,
    state: &State,
    position: Position,
    limit: usize,
    now: i64,
) -> Result<Vec<Record>, Error> {
    if !(1..=MAX_BATCH).contains(&limit) {
        return Err(Error::Invalid);
    }
    state.check(position)?;
    let end = state.next.min(position.next.saturating_add(limit as u64));
    let mut records = Vec::with_capacity((end - position.next) as usize);
    for offset in position.next..end {
        records.push(header_at(view, state, offset, now).await?);
    }
    Ok(records)
}

async fn header_at(view: View<'_>, state: &State, offset: u64, now: i64) -> Result<Record, Error> {
    let header = view
        .get(slot(HEADERS, offset, RECORD_SLOTS))
        .await?
        .ok_or(Error::Format)?;
    let record = Record::decode(header, offset, state)?;
    if state.expired(record, now) {
        return Err(Error::Resync);
    }
    Ok(record)
}

async fn page_at(view: View<'_>, record: Record, index: u64) -> Result<Bytes, Error> {
    if index >= record.pages {
        return Err(Error::Invalid);
    }
    let page = view
        .get(slot(PAGES, record.start + index, PAGE_SLOTS))
        .await?
        .ok_or(Error::Format)?;
    if page.is_empty()
        || page.len() > PAGE_BYTES
        || index + 1 < record.pages && page.len() != PAGE_BYTES
    {
        return Err(Error::Format);
    }
    Ok(page)
}

async fn check_cursor(
    txn: &DbTransaction,
    state: &State,
    position: Position,
    now: i64,
) -> Result<(), Error> {
    state.check(position)?;
    if position.next < state.next {
        header_at(View::Transaction(txn), state, position.next, now).await?;
    }
    Ok(())
}

async fn evaluate_diagnostic(
    txn: &DbTransaction,
    request: Request,
    now: i64,
) -> Result<crate::resp::Reply, Error> {
    use crate::resp::Reply;
    let state = State::decode(txn.get(STATE).await?.ok_or(Error::Disabled)?)?;
    if !state.enabled {
        return Err(Error::Disabled);
    }
    match request {
        Request::Head => Ok(position_reply(state.head())),
        Request::Read(position, limit) => {
            let records = records(View::Transaction(txn), &state, position, limit, now).await?;
            Ok(Reply::Array(
                records
                    .into_iter()
                    .map(|record| {
                        Reply::Array(vec![
                            Reply::bulk(record.offset.to_string()),
                            Reply::Integer(record.time_ms),
                            Reply::Integer(record.pages as i64),
                        ])
                    })
                    .collect(),
            ))
        }
        Request::Page(position, index) => {
            state.check(position)?;
            if position.next == state.next {
                return Err(Error::Invalid);
            }
            let view = View::Transaction(txn);
            let header = header_at(view, &state, position.next, now).await?;
            Ok(Reply::bulk(page_at(view, header, index).await?))
        }
        Request::Register(name, position) => {
            check_cursor(txn, &state, position, now).await?;
            let key = consumer_key(name);
            if txn.get(&key).await?.is_some() {
                return Err(Error::Exists);
            }
            let mut consumers = txn.scan_prefix(CONSUMERS, ..).await?;
            for _ in 0..CONSUMER_LIMIT {
                if consumers.next().await?.is_none() {
                    write_consumer(txn, &key, position)?;
                    return Ok(Reply::Simple("OK"));
                }
            }
            Err(Error::ConsumerLimit)
        }
        Request::Ack(name, position) => {
            let key = consumer_key(name);
            let old = read_consumer(txn, &key).await?;
            check_cursor(txn, &state, old, now).await?;
            check_cursor(txn, &state, position, now).await?;
            if position.next < old.next {
                return Err(Error::Invalid);
            }
            if position != old {
                write_consumer(txn, &key, position)?;
            }
            Ok(Reply::Simple("OK"))
        }
        Request::Consumer(name) => {
            let position = read_consumer(txn, &consumer_key(name)).await?;
            check_cursor(txn, &state, position, now).await?;
            Ok(position_reply(position))
        }
        Request::Drop(name) => {
            let key = consumer_key(name);
            if txn.get(&key).await?.is_none() {
                return Err(Error::UnknownConsumer);
            }
            txn.delete(key)?;
            Ok(Reply::Simple("OK"))
        }
    }
}

pub(crate) async fn diagnostic(
    txn: &DbTransaction,
    request: Request,
    now: i64,
) -> Result<crate::resp::Reply, StorageError> {
    use crate::resp::Reply;
    match evaluate_diagnostic(txn, request, now).await {
        Ok(reply) => Ok(reply),
        Err(error @ (Error::Format | Error::Store(_) | Error::Durability(_))) => Err(error.into()),
        Err(Error::Resync) => Ok(Reply::error("RESYNC full snapshot required")),
        Err(error) => Ok(Reply::error(format!("ERR {error}"))),
    }
}

/// A put or delete in the version 1 Kvslate row schema.
pub struct Effect {
    pub key: Bytes,
    pub value: Option<Bytes>,
}

impl Effect {
    /// Root rows identify the exact epoch and application key.
    pub fn root_key(&self) -> Result<Option<(u64, Bytes)>, Error> {
        crate::storage::codec::change_root_key(&self.key).map_err(|_| Error::Format)
    }
}

pub struct EffectReader<'a> {
    snapshot: &'a Snapshot,
    record: Record,
    index: u64,
    page: Bytes,
    previous: Bytes,
}

impl EffectReader<'_> {
    async fn take(&mut self, length: usize) -> Result<Bytes, Error> {
        if self.page.len() >= length {
            return Ok(self.page.split_to(length));
        }
        let possible =
            self.page.len() as u64 + (self.record.pages - self.index) * PAGE_BYTES as u64;
        if length as u64 > possible {
            return Err(Error::Format);
        }
        let mut result = BytesMut::with_capacity(length);
        while result.len() < length {
            if self.page.is_empty() {
                if self.index == self.record.pages {
                    return Err(Error::Format);
                }
                self.page = self.snapshot.page(self.record, self.index).await?;
                self.index += 1;
            }
            let count = self.page.len().min(length - result.len());
            result.extend_from_slice(&self.page.split_to(count));
        }
        Ok(result.freeze())
    }

    pub async fn next(&mut self) -> Result<Option<Effect>, Error> {
        if self.page.is_empty() && self.index == self.record.pages {
            return Ok(None);
        }
        let mut header = self.take(12).await?;
        let shared = header.get_u32() as usize;
        let suffix_len = header.get_u32() as usize;
        let value_len = header.get_u32();
        if shared > self.previous.len() || suffix_len == 0 {
            return Err(Error::Format);
        }
        let suffix = self.take(suffix_len).await?;
        let key = if shared == 0 {
            suffix
        } else {
            let mut key = BytesMut::with_capacity(shared + suffix_len);
            key.extend_from_slice(&self.previous[..shared]);
            key.extend_from_slice(&suffix);
            key.freeze()
        };
        if key.as_ref() <= self.previous.as_ref() || !is_data_row(&key) {
            return Err(Error::Format);
        }
        self.previous = key.clone();
        let value = if value_len == u32::MAX {
            None
        } else {
            Some(self.take(value_len as usize).await?)
        };
        Ok(Some(Effect { key, value }))
    }
}

pub(crate) fn is_data_row(key: &[u8]) -> bool {
    matches!(key.first(), Some(tag) if *tag < PREFIX)
}

pub(crate) fn data_format(marker: Bytes) -> Bytes {
    const LOCAL: [u8; 3] = [
        FORMAT_ID,
        crate::replication::FORMAT_ID,
        crate::cluster::failover::FORMAT_ID,
    ];
    if !marker.iter().any(|id| LOCAL.contains(id)) {
        return marker;
    }
    let mut ids: Vec<_> = marker
        .iter()
        .copied()
        .filter(|id| !LOCAL.contains(id))
        .collect();
    match ids.as_mut_slice() {
        [] => ids.push(1),
        [3, 10] => ids.reverse(),
        _ => {}
    }
    ids.into()
}

pub(crate) async fn transaction_position(txn: &DbTransaction) -> Result<Position, Error> {
    let state = State::decode(txn.get(STATE).await?.ok_or(Error::Disabled)?)?;
    state.check(state.head())?;
    Ok(state.head())
}

pub(crate) async fn checkpoint_position(reader: &slatedb::DbReader) -> Result<Position, Error> {
    let state = State::decode(reader.get(STATE).await?.ok_or(Error::Disabled)?)?;
    state.check(state.head())?;
    Ok(state.head())
}

#[cfg(test)]
mod tests;
