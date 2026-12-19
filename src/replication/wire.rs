use std::{
    io,
    net::IpAddr,
    sync::atomic::Ordering::Relaxed,
    time::{Duration, Instant},
};

use bytes::{Bytes, BytesMut};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufStream},
    net::TcpStream,
};
use tokio_rustls::{client::TlsStream, rustls::pki_types::ServerName};
use uuid::Uuid;

use super::{Endpoint, Follow, Job, MAX_PEERS, Mode, Peer, Replication, state};
use crate::{
    changes::{self, Effect, Position, Snapshot},
    command::replication::VERSION,
    engine::{Engine, WORK_BUDGET},
    resp::Reply,
};

pub(crate) const CAPABILITY: &str = "KVSLATE-REPLICATION-V1";
const ACCEPT: &[u8] = b"+KVSLATE-PSYNC-V1\r\n";
const IO_BUDGET: Duration = Duration::from_secs(10);
const FULL_BUDGET: Duration = Duration::from_secs(300);
const POLL: Duration = Duration::from_millis(50);
const MAX_PART: usize = 4 * 1024 * 1024;
const MAX_RECORD: usize = 32 * 1024 * 1024;
const MAX_EFFECTS: usize = 65_536;
const SNAPSHOT_BATCH: usize = 512 * 1024;
const SNAPSHOT_ROWS: usize = 128;
const FULL: u8 = 1;
const ROW: u8 = 2;
const DONE: u8 = 3;
const CONTINUE: u8 = 4;
const RECORD: u8 = 5;
const IDLE: u8 = 6;
const SEAL: u8 = 7;
const ACK: u8 = 8;
const RESYNC: u8 = 9;

type Stream = BufStream<TlsStream<TcpStream>>;

pub(crate) struct Upgrade {
    id: Uuid,
    port: u16,
    cursor: Option<Position>,
    binding: Option<crate::cluster::ShardBinding>,
}

impl Upgrade {
    pub(crate) fn is_request(args: &[Bytes]) -> bool {
        args[0].eq_ignore_ascii_case(b"PSYNC")
            && args.get(1).is_some_and(|arg| arg.as_ref() == VERSION)
    }

    pub(crate) fn parse(args: &[Bytes]) -> Option<Self> {
        let [_, _, id, port, cursor, shard @ ..] = args else {
            return None;
        };
        let binding = match shard {
            [] => None,
            [primary, replica] => Some(crate::cluster::ShardBinding::parse(primary, replica)?),
            _ => return None,
        };
        let id = Uuid::try_parse_ascii(id).ok()?;
        let port = u16::try_from(crate::command::integer(port).ok()?).ok()?;
        if port == 0 || id.is_nil() {
            return None;
        }
        let cursor = if cursor.as_ref() == b"-" {
            None
        } else {
            let (stream, next) = std::str::from_utf8(cursor).ok()?.split_once(':')?;
            let stream = Uuid::try_parse_ascii(stream.as_bytes()).ok()?;
            let next = next.parse().ok()?;
            if next == 0 || stream.is_nil() {
                return None;
            }
            Some(Position { stream, next })
        };
        Some(Self {
            id,
            port,
            cursor,
            binding,
        })
    }

    pub(crate) fn accepts(&self, cluster: Option<&crate::cluster::Cluster>) -> bool {
        match (cluster, &self.binding) {
            (None, None) => true,
            (Some(cluster), Some(binding)) => cluster.accepts_replica(binding),
            _ => false,
        }
    }

    pub(crate) async fn serve(
        self,
        repl: &Replication,
        ip: IpAddr,
        stream: impl AsyncRead + AsyncWrite + Unpin,
    ) -> io::Result<()> {
        let mut io = BufStream::new(stream);
        let Some(peer) = PeerGuard::new(repl, &self, ip) else {
            io.write_all(b"-ERR replication source unavailable, duplicate peer or peer limit\r\n")
                .await?;
            return io.flush().await;
        };
        io.write_all(ACCEPT).await?;
        io.flush().await?;
        let initial = Snapshot::open(&repl.db, WORK_BUDGET)
            .await
            .map_err(invalid)?;
        let mut cursor = match self.cursor {
            Some(cursor) if initial.read(cursor, 1).await.is_ok() => {
                reply_position(&mut io, CONTINUE, cursor).await?;
                cursor
            }
            _ => {
                let cursor = initial.next();
                tokio::time::timeout(FULL_BUDGET, send_snapshot(&mut io, &initial)).await??;
                cursor
            }
        };
        drop(initial);
        tokio::time::timeout(IO_BUDGET, peer.ack(&mut io, cursor)).await??;
        let mut seal_sent = false;
        loop {
            if !repl.source() {
                return Ok(());
            }
            let snapshot = Snapshot::open(&repl.db, WORK_BUDGET)
                .await
                .map_err(invalid)?;
            let records = match snapshot.read(cursor, 16).await {
                Ok(records) => records,
                Err(changes::Error::Resync | changes::Error::Invalid) => {
                    return tokio::time::timeout(IO_BUDGET, resync(&mut io)).await?;
                }
                Err(error) => return Err(invalid(error)),
            };
            if records.is_empty() {
                let seal = match &repl.state.borrow().mode {
                    Mode::Fenced(seal) if seal.candidate == self.id && seal.end == cursor => {
                        Some(seal.end)
                    }
                    _ => None,
                };
                if let Some(end) = seal.filter(|_| !seal_sent) {
                    tokio::time::timeout(IO_BUDGET, reply_position(&mut io, SEAL, end)).await??;
                    seal_sent = true;
                } else {
                    tokio::time::sleep(POLL).await;
                    tokio::time::timeout(IO_BUDGET, reply_position(&mut io, IDLE, cursor))
                        .await??;
                }
                tokio::time::timeout(IO_BUDGET, peer.ack(&mut io, cursor)).await??;
            } else {
                for record in records {
                    if !tokio::time::timeout(IO_BUDGET, send_record(&mut io, &snapshot, record))
                        .await??
                    {
                        return tokio::time::timeout(IO_BUDGET, resync(&mut io)).await?;
                    }
                    cursor.next = record
                        .offset()
                        .checked_add(1)
                        .ok_or_else(|| invalid("offset"))?;
                    tokio::time::timeout(IO_BUDGET, peer.ack(&mut io, cursor)).await??;
                }
            }
        }
    }
}

struct PeerGuard<'a> {
    repl: &'a Replication,
    id: Uuid,
}

impl<'a> PeerGuard<'a> {
    fn new(repl: &'a Replication, setup: &Upgrade, ip: IpAddr) -> Option<Self> {
        let mut peers = repl.peers.lock().unwrap();
        if !repl.source()
            || setup.id == repl.id()
            || peers.len() >= MAX_PEERS
            || peers.contains_key(&setup.id)
        {
            return None;
        }
        peers.insert(
            setup.id,
            Peer {
                ip,
                port: setup.port,
                applied: None,
            },
        );
        Some(Self { repl, id: setup.id })
    }

    async fn ack(&self, io: &mut (impl AsyncRead + Unpin), expected: Position) -> io::Result<()> {
        if io.read_u8().await? != ACK || read_position(io).await? != expected {
            return Err(invalid("replica acknowledgement"));
        }
        let mut peers = self.repl.peers.lock().unwrap();
        let peer = peers.get_mut(&self.id).unwrap();
        let advanced = peer.applied.is_none_or(|(old, _)| old != expected);
        peer.applied = Some((expected, Instant::now()));
        if advanced {
            self.repl.changes.send_replace(());
        }
        Ok(())
    }
}

impl Drop for PeerGuard<'_> {
    fn drop(&mut self) {
        self.repl.peers.lock().unwrap().remove(&self.id);
        self.repl.changes.send_replace(());
    }
}

pub(super) async fn connect(
    repl: &Replication,
    endpoint: &Endpoint,
    binding: Option<&crate::cluster::ShardBinding>,
) -> Result<(Stream, Uuid), &'static str> {
    tokio::time::timeout(IO_BUDGET, async {
        let mut io = authenticated(repl, endpoint).await?;
        let mut args: Vec<&[u8]> = vec![b"REPLCONF", b"KVSLATE-ID"];
        if let Some(binding) = binding {
            args.extend([binding.primary.as_ref(), binding.replica.as_ref()]);
        }
        request(&mut io, &args)
            .await
            .map_err(|_| "upstream identity unavailable")?;
        let identity = line(&mut io)
            .await
            .map_err(|_| "upstream identity unavailable")?;
        let id = identity
            .strip_prefix(b"+")
            .and_then(|identity| Uuid::try_parse_ascii(identity).ok())
            .ok_or("upstream is not a replication source")?;
        Ok((io, id))
    })
    .await
    .map_err(|_| "upstream handshake timed out")?
}

async fn authenticated(repl: &Replication, endpoint: &Endpoint) -> Result<Stream, &'static str> {
    let stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .map_err(|_| "upstream connection failed")?;
    stream
        .set_nodelay(true)
        .map_err(|_| "upstream connection failed")?;
    let name =
        ServerName::try_from(endpoint.host.clone()).map_err(|_| "invalid upstream TLS name")?;
    let tls = repl
        .connector
        .connect(name, stream)
        .await
        .map_err(|_| "upstream TLS verification failed")?;
    let mut io = BufStream::new(tls);
    request(&mut io, &[b"REPLCONF", b"CAPA", VERSION])
        .await
        .map_err(|_| "upstream protocol negotiation failed")?;
    let capability = line(&mut io)
        .await
        .map_err(|_| "upstream protocol negotiation failed")?;
    if capability.strip_prefix(b"+") != Some(CAPABILITY.as_bytes()) {
        return Err("upstream does not speak Kvslate replication v1");
    }
    request(&mut io, &[b"AUTH", b"operator", &repl.operator_password])
        .await
        .map_err(|_| "upstream authentication failed")?;
    if line(&mut io).await.as_deref().ok() != Some(b"+OK") {
        return Err("upstream authentication failed");
    }
    Ok(io)
}

pub(super) async fn slot_request(
    repl: &Replication,
    endpoint: &Endpoint,
    expected: &str,
    args: &[&[u8]],
    bulk_limit: Option<usize>,
) -> Result<Bytes, &'static str> {
    tokio::time::timeout(IO_BUDGET, async {
        let mut io = authenticated(repl, endpoint).await?;
        request(&mut io, &[b"CLUSTER", b"MYID"])
            .await
            .map_err(|_| "slot transfer identity unavailable")?;
        let identity = slot_bulk(&mut io, 40)
            .await
            .map_err(|_| "slot transfer identity unavailable")?;
        if identity.as_ref() != expected.as_bytes() {
            return Err("slot transfer peer identity changed");
        }
        request(&mut io, args)
            .await
            .map_err(|_| "slot transfer request interrupted")?;
        if let Some(limit) = bulk_limit {
            return slot_bulk(&mut io, limit)
                .await
                .map_err(|_| "slot transfer source did not provide an image");
        }
        if line(&mut io).await.as_deref().ok() != Some(b"+OK") {
            return Err("slot transfer peer rejected the request");
        }
        Ok(Bytes::new())
    })
    .await
    .map_err(|_| "slot transfer peer timed out")?
}

async fn slot_bulk(io: &mut Stream, maximum: usize) -> io::Result<Bytes> {
    let header = line(io).await?;
    let len = header
        .strip_prefix(b"$")
        .and_then(|raw| std::str::from_utf8(raw).ok())
        .and_then(|raw| raw.parse::<usize>().ok())
        .filter(|len| *len <= maximum)
        .ok_or_else(|| invalid("invalid slot transfer bulk reply"))?;
    let mut bytes = vec![0; len];
    io.read_exact(&mut bytes).await?;
    let mut tail = [0; 2];
    io.read_exact(&mut tail).await?;
    if &tail != b"\r\n" {
        return Err(invalid("invalid slot transfer bulk reply terminator"));
    }
    Ok(bytes.into())
}

pub(super) async fn follow(
    repl: &Replication,
    engine: &Engine,
    follow: &Follow,
    port: u16,
) -> Result<(), &'static str> {
    let binding = engine
        .cluster
        .as_ref()
        .map(|cluster| {
            cluster
                .follow_binding(&follow.endpoint)
                .ok_or("upstream is outside the local shard")
        })
        .transpose()?;
    let (mut io, source) = connect(repl, &follow.endpoint, binding.as_ref()).await?;
    if source != follow.source {
        return Err("upstream node identity changed");
    }
    let result = receive(repl, engine, follow, port, binding.as_ref(), &mut io).await;
    match result {
        Ok(()) => Ok(()),
        Err(_) => Err("replication stream interrupted or invalid"),
    }
}

async fn receive(
    repl: &Replication,
    engine: &Engine,
    follow: &Follow,
    port: u16,
    binding: Option<&crate::cluster::ShardBinding>,
    io: &mut Stream,
) -> io::Result<()> {
    use std::io::ErrorKind;
    let cursor = follow
        .cursor
        .map_or_else(|| "-".to_owned(), |p| format!("{}:{}", p.stream, p.next));
    tokio::time::timeout(IO_BUDGET, async {
        let node = repl.id().to_string();
        let port = port.to_string();
        let mut args: Vec<&[u8]> = vec![
            b"PSYNC",
            VERSION,
            node.as_bytes(),
            port.as_bytes(),
            cursor.as_bytes(),
        ];
        if let Some(binding) = binding {
            args.extend([binding.primary.as_ref(), binding.replica.as_ref()]);
        }
        request(io, &args).await?;
        if line(io).await? != ACCEPT[..ACCEPT.len() - 2] {
            return Err(invalid("PSYNC reply"));
        }
        Ok::<_, io::Error>(())
    })
    .await??;
    let (kind, start) = tokio::time::timeout(IO_BUDGET, read_header(io)).await??;
    let mut cursor = match kind {
        FULL => {
            repl.set_link("sync", "", true);
            tokio::time::timeout(
                FULL_BUDGET,
                receive_snapshot(io, engine, follow.generation, start),
            )
            .await??;
            start
        }
        CONTINUE if follow.cursor == Some(start) => {
            repl.partial_syncs.fetch_add(1, Relaxed);
            start
        }
        _ => return Err(invalid("sync start")),
    };
    tokio::time::timeout(IO_BUDGET, reply_position(io, ACK, cursor)).await??;
    repl.set_link("connected", "", true);
    loop {
        let frame = tokio::time::timeout(IO_BUDGET, async {
            let kind = io.read_u8().await?;
            if kind == RESYNC {
                return Ok::<_, io::Error>(None);
            }
            let pos = read_position(io).await?;
            let rows = if kind == RECORD {
                read_record(io).await?
            } else {
                Vec::new()
            };
            Ok(Some((kind, pos, rows)))
        })
        .await??;
        let Some((kind, pos, rows)) = frame else {
            // A new PSYNC may otherwise keep requesting a record that exceeds
            // the replay buffer. Install a fresh checkpoint in either case.
            execute(engine, Job::Begin(follow.generation)).await?;
            return Ok(());
        };
        match kind {
            RECORD if pos == cursor => {
                execute(engine, Job::Apply(follow.generation, pos, rows)).await?;
                cursor.next = cursor
                    .next
                    .checked_add(1)
                    .ok_or_else(|| invalid("offset"))?;
            }
            RECORD if pos.stream == cursor.stream && pos.next < cursor.next => {
                execute(engine, Job::Apply(follow.generation, pos, rows)).await?;
            }
            RECORD => {
                execute(engine, Job::Begin(follow.generation)).await?;
                return Err(invalid("change stream gap"));
            }
            IDLE if pos == cursor => {}
            SEAL if pos == cursor => execute(engine, Job::Proof(follow.generation, pos)).await?,
            _ => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid replication frame",
                ));
            }
        }
        tokio::time::timeout(IO_BUDGET, reply_position(io, ACK, cursor)).await??;
        repl.set_link("connected", "", true);
    }
}

async fn execute(engine: &Engine, job: Job) -> io::Result<()> {
    match engine
        .execute(crate::engine::Job::Replication(job), 1)
        .await
    {
        Some(Reply::Simple("OK")) => Ok(()),
        _ => Err(invalid("replication engine rejected work")),
    }
}

async fn send_snapshot(io: &mut (impl AsyncWrite + Unpin), snapshot: &Snapshot) -> io::Result<()> {
    reply_position(io, FULL, snapshot.next()).await?;
    let mut rows = snapshot.rows().await.map_err(invalid)?;
    while let Some(row) = rows.next().await.map_err(invalid)? {
        write_effect(io, &row.key, Some(&row.value)).await?;
    }
    io.write_u8(DONE).await?;
    io.flush().await
}

async fn receive_snapshot(
    io: &mut Stream,
    engine: &Engine,
    generation: Uuid,
    position: Position,
) -> io::Result<()> {
    execute(engine, Job::Begin(generation)).await?;
    loop {
        match engine
            .execute(crate::engine::Job::Replication(Job::Wipe(generation)), 1)
            .await
        {
            Some(Reply::Simple("MORE")) => {}
            Some(Reply::Simple("OK")) => break,
            _ => return Err(invalid("replication snapshot wipe")),
        }
    }
    let mut batch = Vec::new();
    let mut size = 0;
    let mut previous = Bytes::new();
    let mut has_format = false;
    while let Some(effect) = read_effect(io, &mut previous).await? {
        if effect.value.is_none() {
            return Err(invalid("snapshot delete"));
        }
        has_format |= effect.key.as_ref() == crate::storage::FORMAT;
        size += effect_size(&effect);
        batch.push(effect);
        if size >= SNAPSHOT_BATCH || batch.len() >= SNAPSHOT_ROWS {
            execute(engine, Job::Rows(generation, std::mem::take(&mut batch))).await?;
            size = 0;
        }
    }
    if !has_format {
        return Err(invalid("snapshot missing format"));
    }
    if !batch.is_empty() {
        execute(engine, Job::Rows(generation, batch)).await?;
    }
    execute(engine, Job::Finish(generation, position)).await
}

async fn send_record(
    io: &mut (impl AsyncWrite + Unpin),
    snapshot: &Snapshot,
    record: changes::Record,
) -> io::Result<bool> {
    if record.pages() > (MAX_RECORD / (64 * 1024)) as u64 {
        return Ok(false);
    }
    let mut rows = Vec::new();
    let mut size = 0;
    let mut reader = snapshot.effects(record).await.map_err(invalid)?;
    while let Some(effect) = reader.next().await.map_err(invalid)? {
        size += effect_size(&effect);
        if size > MAX_RECORD || rows.len() == MAX_EFFECTS || !valid_effect(&effect) {
            return Ok(false);
        }
        rows.push(effect);
    }
    write_position(
        io,
        RECORD,
        Position {
            next: record.offset(),
            ..snapshot.next()
        },
    )
    .await?;
    for effect in rows {
        write_effect(io, &effect.key, effect.value.as_deref()).await?;
    }
    io.write_u8(DONE).await?;
    io.flush().await?;
    Ok(true)
}

async fn read_record(io: &mut Stream) -> io::Result<Vec<Effect>> {
    let mut effects = Vec::new();
    let mut previous = Bytes::new();
    let mut size = 0;
    while let Some(effect) = read_effect(io, &mut previous).await? {
        size += effect_size(&effect);
        if size > MAX_RECORD || effects.len() == MAX_EFFECTS {
            return Err(invalid("replication record limit"));
        }
        effects.push(effect);
    }
    Ok(effects)
}

fn effect_size(effect: &Effect) -> usize {
    effect.key.len() + effect.value.as_ref().map_or(0, Bytes::len) + 9
}

fn valid_effect(effect: &Effect) -> bool {
    changes::is_data_row(&effect.key)
        && effect.key.len() <= MAX_PART
        && effect.key.as_ref() != crate::storage::RESTORE_IN_PROGRESS
        && effect
            .value
            .as_ref()
            .is_none_or(|value| value.len() <= MAX_PART)
}

async fn read_effect(io: &mut Stream, previous: &mut Bytes) -> io::Result<Option<Effect>> {
    match io.read_u8().await? {
        DONE => return Ok(None),
        ROW => {}
        _ => return Err(invalid("replication row type")),
    }
    let key_len = io.read_u32().await?;
    let value_len = io.read_u32().await?;
    let key = part(io, key_len).await?;
    if key <= *previous {
        return Err(invalid("replication row order"));
    }
    let value = if value_len == u32::MAX {
        None
    } else {
        Some(part(io, value_len).await?)
    };
    let effect = Effect {
        key: key.clone(),
        value,
    };
    if !valid_effect(&effect) {
        return Err(invalid("replication row range"));
    }
    *previous = key;
    Ok(Some(effect))
}

async fn part(io: &mut Stream, len: u32) -> io::Result<Bytes> {
    if len as usize > MAX_PART {
        return Err(invalid("replication row limit"));
    }
    let mut bytes = BytesMut::zeroed(len as usize);
    io.read_exact(&mut bytes).await?;
    Ok(bytes.freeze())
}

async fn write_effect(
    io: &mut (impl AsyncWrite + Unpin),
    key: &[u8],
    value: Option<&[u8]>,
) -> io::Result<()> {
    if key.len() > MAX_PART || value.is_some_and(|value| value.len() > MAX_PART) {
        return Err(invalid("replication row limit"));
    }
    io.write_u8(ROW).await?;
    io.write_u32(key.len() as u32).await?;
    io.write_u32(value.map_or(u32::MAX, |v| v.len() as u32))
        .await?;
    io.write_all(key).await?;
    if let Some(value) = value {
        io.write_all(value).await?;
    }
    Ok(())
}

async fn read_header(io: &mut (impl AsyncRead + Unpin)) -> io::Result<(u8, Position)> {
    let kind = io.read_u8().await?;
    Ok((kind, read_position(io).await?))
}

async fn read_position(io: &mut (impl AsyncRead + Unpin)) -> io::Result<Position> {
    let mut bytes = [0; 24];
    io.read_exact(&mut bytes).await?;
    state::take_position(&mut &bytes[..]).ok_or_else(|| invalid("replication position"))
}

async fn write_position(
    io: &mut (impl AsyncWrite + Unpin),
    kind: u8,
    position: Position,
) -> io::Result<()> {
    let mut bytes = BytesMut::with_capacity(24);
    state::put_position(&mut bytes, position);
    io.write_u8(kind).await?;
    io.write_all(&bytes).await
}

async fn reply_position(
    io: &mut (impl AsyncWrite + Unpin),
    kind: u8,
    position: Position,
) -> io::Result<()> {
    write_position(io, kind, position).await?;
    io.flush().await
}

async fn resync(io: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
    io.write_u8(RESYNC).await?;
    io.flush().await
}

async fn request(io: &mut Stream, args: &[&[u8]]) -> io::Result<()> {
    io.write_all(format!("*{}\r\n", args.len()).as_bytes())
        .await?;
    for arg in args {
        io.write_all(format!("${}\r\n", arg.len()).as_bytes())
            .await?;
        io.write_all(arg).await?;
        io.write_all(b"\r\n").await?;
    }
    io.flush().await
}

async fn line(io: &mut Stream) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(80);
    for _ in 0..128 {
        let byte = io.read_u8().await?;
        if byte == b'\n' && bytes.last() == Some(&b'\r') {
            bytes.pop();
            return Ok(bytes);
        }
        bytes.push(byte);
    }
    Err(invalid("replication handshake line limit"))
}

fn invalid(_error: impl std::fmt::Display) -> io::Error {
    // The replication channel can contain credentials and namespace records.
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid replication message or state",
    )
}
