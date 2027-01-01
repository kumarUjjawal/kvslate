mod cli;

use std::collections::BTreeMap;
use std::error::Error;
use std::ffi::OsString;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::ExitCode;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use redis::{Cmd, ConnectionLike, Parser, RedisResult, Value};
#[path = "kvslate_migrate/functions.rs"]
mod functions;
#[path = "kvslate_migrate/json.rs"]
mod json;
#[path = "kvslate_migrate/namespaces.rs"]
mod namespaces;
#[path = "kvslate_migrate/sortedint.rs"]
mod sortedint;
#[path = "kvslate_migrate/stream.rs"]
mod stream;
#[path = "kvslate_migrate/timeseries.rs"]
mod timeseries;
#[path = "kvslate_migrate/value_hooks.rs"]
mod value_hooks;

use json::JsonValue;
use sortedint::SortedIntValue;
use stream::StreamValue;
use timeseries::TimeSeriesValue;
use value_hooks::{
    HashValue, ListValue, MigrationValue, SetValue, SortedSetValue, StringValue, fingerprint,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const MAX_FRAME: usize = 1024 * 1024;
const MAX_ARGS: usize = 1024;
const KEY_BUDGET: usize = 128 * 1024 * 1024;
const HASH_BUDGET: usize = 64 * 1024 * 1024;
const COLLECTION_ITEMS: usize = 4096;
const COLLECTION_REPLY_BUDGET: usize = 2 * 1024 * 1024;
const REPLY_READ_BUDGET: u64 = 32 * 1024 * 1024;
const MAX_CURSOR_BYTES: usize = 20;
const HASH_SCAN_COUNT: u8 = 16;
const MAX_PAGES: usize = 1_000_000;
const PIPELINE_BYTES: usize = 2 * MAX_FRAME;
const PIPELINE_COMMANDS: usize = 32;
const MAX_COPY_WORKERS: usize = 8;
const TIMEOUT: Duration = Duration::from_secs(30);

fn connect(address: SocketAddr, password_env: &str) -> Result<Connection> {
    let password = match std::env::var(password_env) {
        Ok(password) => Some(password),
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => return Err("endpoint password has invalid encoding".into()),
    };
    Connection::open(
        address,
        password.as_deref().map(|value| (None, value.as_bytes())),
    )
}

// Use redis-rs framing and reply conversion with a read budget around its
// parser. An incomplete reply invalidates the connection and the attempt.
struct Connection {
    stream: TcpStream,
    parser: Parser,
    open: bool,
    hash_field_expiry: Option<bool>,
}

impl Connection {
    fn open(address: SocketAddr, credentials: Option<(Option<&str>, &[u8])>) -> Result<Self> {
        let stream = TcpStream::connect_timeout(&address, TIMEOUT)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        stream.set_nodelay(true)?;
        let mut connection = Connection {
            stream,
            parser: Parser::new(),
            open: true,
            hash_field_expiry: None,
        };
        if let Some((user, password)) = credentials {
            let mut auth = redis::cmd("AUTH");
            if let Some(user) = user {
                auth.arg(user);
            }
            auth.arg(password)
                .exec(&mut connection)
                .map_err(|_| "endpoint authentication failed")?;
        }
        redis::cmd("SELECT")
            .arg(0)
            .exec(&mut connection)
            .map_err(|_| "endpoint refused SELECT 0")?;
        Ok(connection)
    }

    fn reply(&mut self) -> RedisResult<Value> {
        let result = self
            .parser
            .parse_value((&mut self.stream).take(REPLY_READ_BUDGET));
        if result.is_err() {
            self.open = false;
        }
        result
    }

    fn send(&mut self, bytes: &[u8]) -> RedisResult<()> {
        if let Err(error) = self.stream.write_all(bytes) {
            self.open = false;
            return Err(error.into());
        }
        Ok(())
    }
}

impl ConnectionLike for Connection {
    fn req_packed_command(&mut self, bytes: &[u8]) -> RedisResult<Value> {
        self.send(bytes)?;
        self.reply()?.extract_error()
    }

    fn req_packed_commands(
        &mut self,
        bytes: &[u8],
        offset: usize,
        count: usize,
    ) -> RedisResult<Vec<Value>> {
        self.send(bytes)?;
        for _ in 0..offset {
            self.reply()?.extract_error()?;
        }
        (0..count).map(|_| self.reply()).collect()
    }

    fn get_db(&self) -> i64 {
        0
    }

    fn check_connection(&mut self) -> bool {
        redis::cmd("PING").exec(self).is_ok()
    }

    fn is_open(&self) -> bool {
        self.open
    }
}

fn now_ms() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

fn passed(deadline: i64) -> Result<bool> {
    Ok(deadline >= 0 && now_ms()? > deadline)
}

fn scan(
    conn: &mut Connection,
    keyed: Option<(&str, &[u8])>,
    cursor: &[u8],
) -> Result<(Vec<u8>, Vec<Vec<u8>>)> {
    let mut command = redis::cmd(keyed.map_or("SCAN", |(name, _)| name));
    if let Some((_, key)) = keyed {
        command.arg(key);
    }
    let (cursor, values) = command
        .arg(cursor)
        .arg("COUNT")
        .arg(if keyed.is_some() {
            HASH_SCAN_COUNT
        } else {
            128
        })
        .query::<(Vec<u8>, Vec<Vec<u8>>)>(conn)?;
    if cursor.is_empty()
        || cursor.len() > MAX_CURSOR_BYTES
        || !cursor.iter().all(u8::is_ascii_digit)
    {
        return Err("invalid scan cursor reply".into());
    }
    Ok((cursor, values))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    String,
    Hash,
    Set,
    List,
    Zset,
    Stream,
    Json,
    SortedInt,
    TimeSeries,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Fingerprint {
    kind: Kind,
    deadline: i64,
    digest: [u8; 32],
}

enum Data {
    String(Vec<u8>),
    Hash(BTreeMap<Vec<u8>, HashField>),
    Set(Vec<Vec<u8>>),
    List(Vec<Vec<u8>>),
    Zset(BTreeMap<Vec<u8>, u64>),
    Stream(StreamValue),
    Json(Vec<u8>),
    SortedInt(Vec<u64>),
    TimeSeries(TimeSeriesValue),
}

impl Data {
    fn fingerprint(&self, deadline: i64) -> Fingerprint {
        match self {
            Data::String(value) => fingerprint::<StringValue>(value, deadline),
            Data::Hash(fields) => fingerprint::<HashValue>(fields, deadline),
            Data::Set(members) => fingerprint::<SetValue>(members, deadline),
            Data::List(items) => fingerprint::<ListValue>(items, deadline),
            Data::Zset(items) => fingerprint::<SortedSetValue>(items, deadline),
            Data::Stream(stream) => fingerprint::<StreamValue>(stream, deadline),
            Data::Json(value) => fingerprint::<JsonValue>(value, deadline),
            Data::SortedInt(values) => fingerprint::<SortedIntValue>(values, deadline),
            Data::TimeSeries(series) => fingerprint::<TimeSeriesValue>(series, deadline),
        }
    }
}

fn metadata(conn: &mut Connection, key: &[u8]) -> Result<(String, i64)> {
    let (kind, deadline) = redis::pipe()
        .cmd("TYPE")
        .arg(key)
        .cmd("PEXPIRETIME")
        .arg(key)
        .query(conn)?;
    if deadline < -2 {
        return Err("invalid PEXPIRETIME reply".into());
    }
    Ok((kind, deadline))
}

fn deadline(conn: &mut Connection, key: &[u8]) -> Result<i64> {
    Ok(redis::cmd("PEXPIRETIME").arg(key).query(conn)?)
}

enum Extraction {
    Present(Data),
    Missing,
    Oversize,
    Unsupported(&'static str),
}

struct HashField {
    value: Vec<u8>,
    deadline: i64,
}

fn read_hash(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
    let mut cursor = b"0".to_vec();
    let mut fields: BTreeMap<Vec<u8>, HashField> = BTreeMap::new();
    let mut bytes = 0usize;
    for _ in 0..MAX_PAGES {
        let (next, pairs) = scan(conn, Some(("HSCAN", key)), &cursor)?;
        if pairs.len() % 2 != 0 {
            return Err("HSCAN returned an odd field/value list".into());
        }
        let mut pairs = pairs.into_iter();
        while let Some(field) = pairs.next() {
            let value = pairs.next().unwrap();
            if let Some(previous) = fields.get(&field) {
                if previous.value != value {
                    return Err("HSCAN returned conflicting values for a field".into());
                }
                continue;
            }
            bytes += 96 + field.len() + value.len();
            if bytes > HASH_BUDGET {
                return Ok(Extraction::Oversize);
            }
            fields.insert(
                field,
                HashField {
                    value,
                    deadline: -1,
                },
            );
        }
        if next == b"0" {
            return Ok(Extraction::Present(Data::Hash(fields)));
        }
        cursor = next;
    }
    Err("HSCAN exceeded the page budget".into())
}

fn read_collection(conn: &mut Connection, key: &[u8], is_set: bool) -> Result<Extraction> {
    let (cardinality, read) = if is_set {
        ("SCARD", "SMEMBERS")
    } else {
        ("LLEN", "LRANGE")
    };
    let count: usize = redis::cmd(cardinality).arg(key).query(conn)?;
    if count > COLLECTION_ITEMS {
        return Ok(Extraction::Oversize);
    }
    let mut command = redis::cmd(read);
    command.arg(key);
    if !is_set {
        command.arg(0).arg(-1);
    }
    let mut items: Vec<Vec<u8>> = command.query(conn)?;
    if is_set {
        items.sort_unstable();
        if items.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err("SMEMBERS returned duplicate members".into());
        }
    }
    if items.len() != count || items.is_empty() {
        return Err("collection cardinality changed during extraction".into());
    }
    if 16 + items.iter().map(|item| 16 + item.len()).sum::<usize>() > COLLECTION_REPLY_BUDGET {
        return Ok(Extraction::Oversize);
    }
    Ok(Extraction::Present(if is_set {
        Data::Set(items)
    } else {
        Data::List(items)
    }))
}

enum Record {
    Live(Data, i64),
    Expired,
    Unsupported,
    Oversize(String),
}

fn read_record(conn: &mut Connection, key: &[u8], stats: &mut Stats) -> Result<Record> {
    let (kind, before) = metadata(conn, key)?;
    if before == -2 {
        // SCAN may have found the key before it expired and thus before any deadline was visible.
        return Ok(Record::Expired);
    }
    let data = match kind.as_str() {
        "string" => StringValue::migration_read(conn, key),
        "hash" => HashValue::migration_read(conn, key),
        "set" => SetValue::migration_read(conn, key),
        "list" => ListValue::migration_read(conn, key),
        "zset" => SortedSetValue::migration_read(conn, key),
        "stream" => StreamValue::migration_read(conn, key),
        "json" | "ReJSON-RL" => JsonValue::migration_read(conn, key),
        "sortedint" => SortedIntValue::migration_read(conn, key),
        "timeseries" => TimeSeriesValue::migration_read(conn, key),
        _ => {
            let reason = match kind.as_str() {
                "MBbloom--" => "Bloom commands do not export the filter bitsets",
                "TDIS-TYPE" => "t-digest commands do not export the sketch centroids",
                "hyperloglog" => "native HyperLogLog commands do not export the registers",
                "bitmap" => {
                    "native bitmap type and bitfield semantics cannot be preserved by string restore"
                }
                _ => "no exact migration hook for this type",
            };
            return Ok(stats.reject(key, kind, reason));
        }
    };
    if !conn.is_open() {
        return Err(data
            .err()
            .unwrap_or_else(|| "connection closed during extraction".into()));
    }
    let (after_kind, after) = metadata(conn, key)?;
    if after == -2 && passed(before)? {
        return Ok(Record::Expired);
    }
    if after_kind != kind || after != before {
        return Err(
            "key metadata changed during extraction. Check source quiescence and clocks".into(),
        );
    }
    let data = match data? {
        Extraction::Present(data) => data,
        Extraction::Missing => return Err("value read returned nil for a live key".into()),
        Extraction::Oversize => return Ok(Record::Oversize(kind)),
        Extraction::Unsupported(reason) => return Ok(stats.reject(key, kind, reason)),
    };
    if let Data::Hash(fields) = &data {
        let length: usize = redis::cmd("HLEN").arg(key).query(conn)?;
        if length == 0 && passed(before)? && deadline(conn, key)? == -2 {
            return Ok(Record::Expired);
        }
        if fields.len() != length || fields.is_empty() {
            return Err("HSCAN field count differs from live HLEN".into());
        }
    }
    Ok(Record::Live(data, before))
}

#[derive(Default, Debug)]
struct Stats {
    strings: usize,
    hashes: usize,
    sets: usize,
    lists: usize,
    zsets: usize,
    streams: usize,
    json: usize,
    sortedints: usize,
    timeseries: usize,
    persistent: usize,
    expiring: usize,
    expired_during_scan: usize,
    duplicate_keys: usize,
    scan_pages: usize,
    max_key_bytes: usize,
    max_string_bytes: usize,
    max_hash_fields: usize,
    max_field_bytes: usize,
    max_field_value_bytes: usize,
    max_hash_payload_bytes: usize,
    max_collection_items: usize,
    max_collection_item_bytes: usize,
    max_command_bytes: usize,
    max_command_args: usize,
    oversize_strings: usize,
    oversize_hashes: usize,
    oversize_collections: usize,
    unsupported_types: BTreeMap<String, usize>,
    deadline_resolution_ms: i64,
}

impl Stats {
    fn reject(&mut self, key: &[u8], kind: String, reason: &str) -> Record {
        eprintln!(
            "unsupported key {} ({}): {reason}",
            key_name(key),
            kind.escape_default()
        );
        *self.unsupported_types.entry(kind).or_default() += 1;
        Record::Unsupported
    }

    fn record(&mut self, key: &[u8], data: &Data, deadline: i64) {
        self.max_key_bytes = self.max_key_bytes.max(key.len());
        match data {
            Data::String(value) => {
                self.strings += 1;
                self.max_string_bytes = self.max_string_bytes.max(value.len());
            }
            Data::Hash(fields) => {
                self.hashes += 1;
                self.max_hash_fields = self.max_hash_fields.max(fields.len());
                let mut total = 0;
                for (field, value) in fields {
                    self.max_field_bytes = self.max_field_bytes.max(field.len());
                    self.max_field_value_bytes = self.max_field_value_bytes.max(value.value.len());
                    total += field.len() + value.value.len();
                }
                self.max_hash_payload_bytes = self.max_hash_payload_bytes.max(total);
            }
            Data::Json(_) => self.json += 1,
            Data::TimeSeries(series) => {
                self.timeseries += 1;
                self.max_collection_items = self.max_collection_items.max(series.len());
            }
            Data::SortedInt(values) => {
                self.sortedints += 1;
                self.max_collection_items = self.max_collection_items.max(values.len());
            }
            Data::Stream(stream) => {
                self.streams += 1;
                self.max_collection_items = self.max_collection_items.max(stream.len());
            }
            Data::Zset(items) => {
                self.zsets += 1;
                self.max_collection_items = self.max_collection_items.max(items.len());
                for member in items.keys() {
                    self.max_collection_item_bytes =
                        self.max_collection_item_bytes.max(member.len());
                }
            }
            Data::Set(items) | Data::List(items) => {
                if matches!(data, Data::Set(_)) {
                    self.sets += 1;
                } else {
                    self.lists += 1;
                }
                self.max_collection_items = self.max_collection_items.max(items.len());
                for item in items {
                    self.max_collection_item_bytes = self.max_collection_item_bytes.max(item.len());
                }
            }
        }
        if deadline == -1 {
            self.persistent += 1;
        } else {
            self.expiring += 1;
            let mut a = if self.deadline_resolution_ms == 0 {
                1000
            } else {
                self.deadline_resolution_ms
            };
            let mut b = deadline % 1000;
            while b != 0 {
                (a, b) = (b, a % b);
            }
            self.deadline_resolution_ms = a;
        }
    }

    fn require_copyable(&self) -> Result<()> {
        if self.oversize_strings + self.oversize_hashes + self.oversize_collections != 0
            || !self.unsupported_types.is_empty()
        {
            return Err("inventory contains records outside the migration contract".into());
        }
        Ok(())
    }
}

fn key_name(key: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    if key.len() <= 256 {
        format!("b\"{}\"", key.escape_ascii())
    } else {
        format!(
            "b\"{}\"… ({} bytes, SHA-256 {:x})",
            key[..256].escape_ascii(),
            key.len(),
            Sha256::digest(key)
        )
    }
}

fn bulk_size(bytes: usize) -> usize {
    bytes + decimal_width(bytes) + 5
}

fn decimal_width(n: usize) -> usize {
    n.checked_ilog10().unwrap_or(0) as usize + 1
}

fn read_requests_fit(key: &[u8], data: &Data) -> bool {
    let key_size = bulk_size(key.len());
    let expiry_read = decimal_width(2) + 3 + bulk_size("PEXPIRETIME".len()) + key_size;
    if matches!(data, Data::Hash(_) | Data::Zset(_)) {
        let collection_scan = decimal_width(5)
            + 3
            + bulk_size("HSCAN".len())
            + key_size
            + bulk_size(MAX_CURSOR_BYTES)
            + bulk_size("COUNT".len())
            + bulk_size(decimal_width(usize::from(HASH_SCAN_COUNT)));
        return collection_scan <= MAX_FRAME && expiry_read <= MAX_FRAME;
    }
    let body = match data {
        Data::List(_) => bulk_size("LRANGE".len()) + bulk_size(1) + bulk_size(2),
        Data::Stream(_) => {
            bulk_size("XRANGE".len())
                + bulk_size(42)
                + bulk_size(1)
                + bulk_size("COUNT".len())
                + bulk_size(2)
        }
        Data::SortedInt(_) => {
            bulk_size("SIRANGEBYVALUE".len())
                + bulk_size(21)
                + bulk_size(20)
                + bulk_size("LIMIT".len())
                + bulk_size(1)
                + bulk_size(2)
        }
        Data::TimeSeries(_) => {
            bulk_size("TS.RANGE".len())
                + bulk_size(19)
                + bulk_size(1)
                + bulk_size("COUNT".len())
                + bulk_size(3)
        }
        _ => 0,
    };
    body + 4 + key_size <= MAX_FRAME && expiry_read <= MAX_FRAME
}

// Validate packed command size before building or queuing writes. Stream the
// resulting commands so a large hash needs only its fields and one pending batch.
fn writes(
    key: &[u8],
    data: &Data,
    expiry: i64,
    mut accept: impl FnMut(Cmd, Ack, usize, usize) -> Result<()>,
) -> Result<bool> {
    let mut emit = |command: Cmd, ack: Ack, args: usize, body: usize| {
        let size = body + decimal_width(args) + 3;
        if size > MAX_FRAME || args > MAX_ARGS {
            return Ok(false);
        }
        accept(command, ack, size, args)?;
        Ok::<_, Box<dyn Error>>(true)
    };
    let key_bulk = bulk_size(key.len());
    let deadline = expiry.to_string();
    match data {
        Data::String(value) => {
            let body = bulk_size(3) + key_bulk + bulk_size(value.len());
            let mut command = redis::cmd("SET");
            command.arg(key).arg(value);
            return if expiry == -1 {
                emit(command, Ack::Ok, 3, body)
            } else {
                command.arg("PXAT").arg(&deadline);
                emit(
                    command,
                    Ack::Ok,
                    5,
                    body + bulk_size(4) + bulk_size(deadline.len()),
                )
            };
        }
        Data::Hash(fields) => {
            if !write_pairs(
                "HSET",
                key,
                fields
                    .iter()
                    .map(|(f, v)| (f.as_slice(), v.value.as_slice())),
                &mut emit,
            )? {
                return Ok(false);
            }
            for (field, value) in fields.iter().filter(|(_, value)| value.deadline >= 0) {
                let timestamp = value.deadline.to_string();
                let mut command = redis::cmd("HPEXPIREAT");
                command
                    .arg(key)
                    .arg(&timestamp)
                    .arg("FIELDS")
                    .arg(1)
                    .arg(field);
                let body = bulk_size("HPEXPIREAT".len())
                    + key_bulk
                    + bulk_size(timestamp.len())
                    + bulk_size("FIELDS".len())
                    + bulk_size(1)
                    + bulk_size(field.len());
                if !emit(command, Ack::FieldDeadline, 6, body)? {
                    return Ok(false);
                }
            }
        }
        Data::SortedInt(values) => {
            if !SortedIntValue::writes(key, values, &mut emit)? {
                return Ok(false);
            }
        }
        Data::Json(value) => {
            let (cmd, ack, args, body) = JsonValue::write(key, value);
            if !emit(cmd, ack, args, body)? {
                return Ok(false);
            }
        }
        Data::TimeSeries(series) => {
            if !series.writes(key, &mut emit)? {
                return Ok(false);
            }
        }
        Data::Stream(stream) => {
            if !stream.writes(key, &mut emit)? {
                return Ok(false);
            }
        }
        Data::Zset(items) => {
            if !write_pairs(
                "ZADD",
                key,
                items
                    .iter()
                    .map(|(m, s)| (format!("{:e}", f64::from_bits(*s)), m.as_slice())),
                &mut emit,
            )? {
                return Ok(false);
            }
        }
        Data::Set(items) | Data::List(items) => {
            let is_set = matches!(data, Data::Set(_));
            let name = if is_set { "SADD" } else { "RPUSH" };
            let base = bulk_size(name.len()) + key_bulk;
            let mut first = 0;
            while first < items.len() {
                let mut command = redis::cmd(name);
                command.arg(key);
                let mut body = base;
                let mut end = first;
                while let Some(item) = items.get(end) {
                    let args = end - first + 3;
                    let next = body + bulk_size(item.len());
                    if args > MAX_ARGS || next + decimal_width(args) + 3 > MAX_FRAME {
                        break;
                    }
                    command.arg(item);
                    body = next;
                    end += 1;
                }
                let count = end - first;
                let ack = Ack::Count(if is_set { count } else { end });
                if count == 0 || !emit(command, ack, count + 2, body)? {
                    return Ok(false);
                }
                first = end;
            }
        }
    }
    if expiry == -1 {
        Ok(true)
    } else {
        let mut command = redis::cmd("PEXPIREAT");
        command.arg(key).arg(&deadline);
        emit(
            command,
            Ack::Count(1),
            3,
            bulk_size(9) + key_bulk + bulk_size(deadline.len()),
        )
    }
}

fn write_pairs(
    name: &str,
    key: &[u8],
    pairs: impl Iterator<Item = (impl AsRef<[u8]>, impl AsRef<[u8]>)>,
    mut emit: impl FnMut(Cmd, Ack, usize, usize) -> Result<bool>,
) -> Result<bool> {
    let base = bulk_size(name.len()) + bulk_size(key.len());
    let mut command = redis::cmd(name);
    command.arg(key);
    let (mut args, mut body) = (2, base);
    for (first, second) in pairs {
        let (first, second) = (first.as_ref(), second.as_ref());
        let pair = bulk_size(first.len()) + bulk_size(second.len());
        if args + 2 > MAX_ARGS || body + pair + decimal_width(args + 2) + 3 > MAX_FRAME {
            if args == 2 || !emit(command, Ack::Count((args - 2) / 2), args, body)? {
                return Ok(false);
            }
            command = redis::cmd(name);
            command.arg(key);
            (args, body) = (2, base);
        }
        if body + pair + decimal_width(args + 2) + 3 > MAX_FRAME {
            return Ok(false);
        }
        command.arg(first).arg(second);
        args += 2;
        body += pair;
    }
    emit(command, Ack::Count((args - 2) / 2), args, body)
}

#[derive(Debug)]
enum Ack {
    Ok,
    Count(usize),
    FieldDeadline,
    Bulk(Vec<u8>),
    Integer(i64),
}

struct Writer<'a> {
    conn: &'a mut Connection,
    pipeline: redis::Pipeline,
    expected: Vec<Ack>,
}

impl<'a> Writer<'a> {
    fn new(conn: &'a mut Connection) -> Self {
        Self {
            conn,
            pipeline: redis::pipe(),
            expected: Vec::new(),
        }
    }

    fn enqueue(&mut self, command: Cmd, ack: Ack) {
        self.pipeline.add_command(command);
        self.expected.push(ack);
    }

    fn flush(&mut self) -> Result<()> {
        let replies: Vec<Value> = self.pipeline.query(self.conn)?;
        self.acknowledge(replies)
    }

    fn acknowledge(&mut self, replies: Vec<Value>) -> Result<()> {
        if self.expected.len() != replies.len() {
            return Err("incomplete write acknowledgement".into());
        }
        for (ack, reply) in self.expected.drain(..).zip(replies) {
            let valid = match (ack, reply.extract_error()?) {
                (Ack::Ok, Value::Okay) => true,
                (Ack::Integer(expected), Value::Int(actual)) => expected == actual,
                (Ack::Bulk(expected), Value::BulkString(actual)) => expected == actual,
                (Ack::Count(count), Value::Int(n)) => usize::try_from(n) == Ok(count),
                (Ack::FieldDeadline, Value::Array(values)) => {
                    matches!(&values[..], [Value::Int(1)])
                }
                _ => false,
            };
            if !valid {
                return Err("unexpected destination write acknowledgement".into());
            }
        }
        self.pipeline.clear();
        Ok(())
    }
}

struct CopyPool<'a> {
    writers: Vec<Writer<'a>>,
    next: usize,
    commands: usize,
    bytes: usize,
    ack_time: Duration,
    acknowledged: usize,
}

impl<'a> CopyPool<'a> {
    fn new(targets: &'a mut [Connection]) -> Self {
        Self {
            writers: targets.iter_mut().map(Writer::new).collect(),
            next: 0,
            commands: 0,
            bytes: 0,
            ack_time: Duration::ZERO,
            acknowledged: 0,
        }
    }

    fn enqueue(&mut self, key: &[u8], data: &Data, deadline: i64) -> Result<()> {
        let worker = self.next;
        self.next = (worker + 1) % self.writers.len();
        // A record stays on its worker even when a large hash spans flushes.
        // The command limit also caps the number of records in a batch.
        if !writes(key, data, deadline, |cmd, ack, bytes, _| {
            if self.commands == PIPELINE_COMMANDS || self.bytes + bytes > PIPELINE_BYTES {
                self.flush()?;
            }
            self.writers[worker].enqueue(cmd, ack);
            self.commands += 1;
            self.bytes += bytes;
            Ok(())
        })? {
            return Err("entry exceeded destination request limits".into());
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.commands == 0 {
            return Ok(());
        }
        let started = Instant::now();
        if let [writer] = self.writers.as_mut_slice() {
            writer.flush()?;
        } else {
            // Admit work on each connection before waiting for any connection's WAL replies.
            for writer in self.writers.iter_mut().filter(|w| !w.expected.is_empty()) {
                writer.conn.send(&writer.pipeline.get_packed_pipeline())?;
            }
            for writer in self.writers.iter_mut() {
                let replies = (0..writer.expected.len())
                    .map(|_| writer.conn.reply())
                    .collect::<RedisResult<Vec<_>>>()?;
                writer.acknowledge(replies)?;
            }
        }
        self.ack_time += started.elapsed();
        self.acknowledged += self.commands;
        self.commands = 0;
        self.bytes = 0;
        Ok(())
    }
}

type Inventory = BTreeMap<Vec<u8>, Option<Fingerprint>>;

fn inventory(
    conn: &mut Connection,
    key_budget: usize,
    mut visit: impl FnMut(&[u8], &Fingerprint, &Data) -> Result<()>,
) -> Result<(Inventory, Stats)> {
    let mut seen = BTreeMap::new();
    let mut stats = Stats::default();
    let mut bytes = 0usize;
    let mut cursor = b"0".to_vec();
    for _ in 0..MAX_PAGES {
        let (next, keys) = scan(conn, None, &cursor)?;
        stats.scan_pages += 1;
        for key in keys {
            if seen.contains_key(&key) {
                stats.duplicate_keys += 1;
                continue;
            }
            bytes += 128 + key.len();
            if bytes > key_budget {
                return Err("inventory exceeds the key tracking budget".into());
            }
            let record = read_record(conn, &key, &mut stats)
                .map_err(|error| format!("key {}: {error}", key_name(&key)))?;
            let fingerprint = match record {
                Record::Live(data, deadline) => {
                    stats.record(&key, &data, deadline);
                    let fits = read_requests_fit(&key, &data)
                        && writes(&key, &data, deadline, |_, _, bytes, args| {
                            stats.max_command_bytes = stats.max_command_bytes.max(bytes);
                            stats.max_command_args = stats.max_command_args.max(args);
                            Ok(())
                        })?;
                    if fits {
                        let fingerprint = data.fingerprint(deadline);
                        visit(&key, &fingerprint, &data)?;
                        Some(fingerprint)
                    } else {
                        eprintln!("oversize key {} exceeds the request budget", key_name(&key));
                        match data {
                            Data::String(_) => stats.oversize_strings += 1,
                            Data::Hash(_) => stats.oversize_hashes += 1,
                            Data::Set(_)
                            | Data::List(_)
                            | Data::Zset(_)
                            | Data::Stream(_)
                            | Data::Json(_)
                            | Data::SortedInt(_)
                            | Data::TimeSeries(_) => stats.oversize_collections += 1,
                        }
                        None
                    }
                }
                Record::Expired => {
                    stats.expired_during_scan += 1;
                    None
                }
                Record::Unsupported => None,
                Record::Oversize(kind) => {
                    eprintln!(
                        "oversize key {} ({}) exceeds the extraction budget",
                        key_name(&key),
                        kind.escape_default()
                    );
                    if kind == "hash" {
                        stats.oversize_hashes += 1;
                    } else {
                        stats.oversize_collections += 1;
                    }
                    None
                }
            };
            seen.insert(key, fingerprint);
        }
        if next == b"0" {
            return Ok((seen, stats));
        }
        cursor = next;
    }
    Err("SCAN exceeded the page budget".into())
}

fn ensure_empty(conn: &mut Connection) -> Result<()> {
    functions::require_empty(conn)?;
    let mut cursor = b"0".to_vec();
    for _ in 0..MAX_PAGES {
        let (next, keys) = scan(conn, None, &cursor)?;
        if !keys.is_empty() {
            return Err("destination DB 0 is not empty".into());
        }
        if next == b"0" {
            return Ok(());
        }
        cursor = next;
    }
    Err("destination emptiness check exceeded the page budget".into())
}

#[derive(Default, Debug)]
struct Comparison {
    matched: usize,
    expired: usize,
    missing: usize,
    unexpected: usize,
    mismatched: usize,
}

fn compare(
    source: &Inventory,
    target: &Inventory,
    source_conn: &mut Connection,
    target_conn: &mut Connection,
) -> Result<Comparison> {
    let mut result = Comparison::default();
    for (key, source_fp) in source.iter().filter_map(|(k, fp)| Some((k, fp.as_ref()?))) {
        match target.get(key).and_then(Option::as_ref) {
            Some(target_fp) if target_fp == source_fp => {
                if passed(source_fp.deadline)? {
                    if deadline(source_conn, key)? == -2 && deadline(target_conn, key)? == -2 {
                        result.expired += 1;
                    } else {
                        result.mismatched += 1;
                    }
                } else {
                    result.matched += 1;
                }
            }
            Some(_) => result.mismatched += 1,
            None if passed(source_fp.deadline)?
                && deadline(source_conn, key)? == -2
                && deadline(target_conn, key)? == -2 =>
            {
                result.expired += 1;
            }
            None => result.missing += 1,
        }
    }
    for key in target
        .iter()
        .filter_map(|(key, fp)| fp.as_ref().map(|_| key))
    {
        if source.get(key).and_then(Option::as_ref).is_none() {
            // A target-only key has no source deadline to establish its provenance.
            // The source inventory is always captured first.
            result.unexpected += 1;
        }
    }
    Ok(result)
}

fn copy(
    source: &mut Connection,
    targets: &mut [Connection],
    baseline: &Inventory,
    preflight: Duration,
) -> Result<()> {
    let started = Instant::now();
    ensure_empty(&mut targets[0])?;
    let empty_check = started.elapsed();
    functions::require_empty(source)?;
    let mut writer = CopyPool::new(targets);
    let started = Instant::now();
    let (copied, stats) = inventory(source, KEY_BUDGET, |key, fp, data| {
        if baseline.get(key).and_then(Option::as_ref) != Some(fp) {
            return Err("source changed after preflight".into());
        }
        writer.enqueue(key, data, fp.deadline)
    })?;
    stats.require_copyable()?;
    functions::require_empty(source)?;
    writer.flush()?;
    let source_walk = started.elapsed().saturating_sub(writer.ack_time);
    let ack_time = writer.ack_time;
    let acknowledged = writer.acknowledged;
    let started = Instant::now();
    for (key, fp) in baseline
        .iter()
        .filter_map(|(k, fp)| Some((k, fp.as_ref()?)))
    {
        if copied.get(key).and_then(Option::as_ref).is_none()
            && !(passed(fp.deadline)? && deadline(source, key)? == -2)
        {
            return Err("source key disappeared after preflight".into());
        }
        if passed(fp.deadline)? && deadline(&mut targets[0], key)? != -2 {
            return Err("destination retained a key past its source deadline".into());
        }
    }
    println!(
        "copy timing preflight_ms={} empty_check_ms={} second_source_walk_ms={} write_ack_ms={} acknowledged_commands={} validation_ms={}",
        preflight.as_millis(),
        empty_check.as_millis(),
        source_walk.as_millis(),
        ack_time.as_millis(),
        acknowledged,
        started.elapsed().as_millis(),
    );
    println!("copy acknowledged {stats:?}");
    Ok(())
}

fn verify(source: &mut Connection, target: &mut Connection) -> Result<()> {
    functions::require_empty(source)?;
    functions::require_empty(target)?;
    let started = Instant::now();
    let (expected, source_stats) = inventory(source, KEY_BUDGET, |_, _, _| Ok(()))?;
    let source_walk = started.elapsed();
    let started = Instant::now();
    let (actual, target_stats) = inventory(target, KEY_BUDGET, |_, _, _| Ok(()))?;
    let target_walk = started.elapsed();
    println!("source {source_stats:?}");
    println!("target {target_stats:?}");
    source_stats.require_copyable()?;
    target_stats.require_copyable()?;
    let started = Instant::now();
    let result = compare(&expected, &actual, source, target)?;
    println!(
        "verify timing source_walk_ms={} target_walk_ms={} compare_ms={}",
        source_walk.as_millis(),
        target_walk.as_millis(),
        started.elapsed().as_millis(),
    );
    println!("verify {result:?}");
    if result.missing + result.unexpected + result.mismatched != 0 {
        return Err("source and destination inventories differ".into());
    }
    Ok(())
}

const HELP: &str = "Usage: kvslate-migrate COMMAND [ARGUMENTS] [--help | --version]

Commands:
  inspect SOURCE                    List the source data types and count keys.
  copy SOURCE TARGET [--workers N]  Copy data to an empty target.
  verify SOURCE TARGET              Compare data and expiry times.

Use IP:PORT for each endpoint. Copy accepts 1 to 8 workers. The default is 1.
Run kvslated with no arguments to start a Kvslate server.

Options:
  -h, --help      Show this help.
  -V, --version   Show the program version.

Environment:
  KVSLATE_MIGRATE_SOURCE_PASSWORD, KVSLATE_MIGRATE_TARGET_PASSWORD
      Set the default user passwords for the two endpoints. Both are unset by default.
  KVSLATE_MIGRATE_SOURCE_OPERATOR_PASSWORD, KVSLATE_MIGRATE_TARGET_OPERATOR_PASSWORD
      Set the operator passwords for migration of named namespaces. Both are unset by default.
";

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Inspect(SocketAddr),
    Copy(SocketAddr, SocketAddr, usize),
    Verify(SocketAddr, SocketAddr),
}

fn parse_command(args: &[OsString]) -> std::result::Result<Command, &'static str> {
    let args = args
        .iter()
        .map(|arg| cli::text(arg))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let endpoint = |addr: &str| addr.parse().map_err(|_| "endpoint must be IP:PORT");
    match args.as_slice() {
        ["inspect", addr] => Ok(Command::Inspect(endpoint(addr)?)),
        ["copy", from, to] => Ok(Command::Copy(endpoint(from)?, endpoint(to)?, 1)),
        ["verify", from, to] => Ok(Command::Verify(endpoint(from)?, endpoint(to)?)),
        ["copy", from, to, "--workers", workers] => {
            let workers = workers.parse().map_err(|_| "invalid copy worker count")?;
            if !(1..=MAX_COPY_WORKERS).contains(&workers) {
                return Err("copy worker count is out of range");
            }
            Ok(Command::Copy(endpoint(from)?, endpoint(to)?, workers))
        }
        _ => Err("invalid command or arguments"),
    }
}

fn validate_endpoints(from: SocketAddr, to: SocketAddr) -> Result<()> {
    if from == to
        || (from.port() == to.port() && from.ip().to_canonical() == to.ip().to_canonical())
    {
        return Err("source and destination must be distinct".into());
    }
    Ok(())
}

fn run(command: Command) -> Result<()> {
    match command {
        Command::Inspect(addr) => namespaces::inspect(addr),
        Command::Copy(from, to, workers) => {
            validate_endpoints(from, to)?;
            namespaces::copy_all(from, to, workers).map_err(|error| {
                format!("{error}. Keep the staging prefix isolated and use a fresh prefix for a clean retry").into()
            })
        }
        Command::Verify(from, to) => {
            validate_endpoints(from, to)?;
            namespaces::verify_all(from, to)
        }
    }
}

fn main() -> ExitCode {
    let command = match cli::command(HELP, None, parse_command) {
        Ok(command) => command,
        Err(status) => return status,
    };
    if let Err(error) = run(command) {
        eprintln!("kvslate-migrate: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod cli_tests {
    use super::*;
    use cli::args;

    #[test]
    fn parses_endpoints_and_worker_counts() {
        let (from, to) = ("127.0.0.1:6379", "[::1]:6380");
        let (source, target) = (from.parse().unwrap(), to.parse().unwrap());
        assert_eq!(
            parse_command(&args(&["inspect", from])),
            Ok(Command::Inspect(source))
        );
        assert_eq!(
            parse_command(&args(&["verify", from, to])),
            Ok(Command::Verify(source, target))
        );
        assert_eq!(
            parse_command(&args(&["copy", from, to])),
            Ok(Command::Copy(source, target, 1))
        );
        assert_eq!(
            parse_command(&args(&["copy", from, to, "--workers", "8"])),
            Ok(Command::Copy(source, target, 8)),
        );
        assert!(parse_command(&args(&["inspect", "localhost:6379"])).is_err());
        assert!(parse_command(&args(&["copy", from, to, "--workers", "9"])).is_err());
        assert!(parse_command(&args(&["verify", from, to, "--workers", "2"])).is_err());
    }
}
