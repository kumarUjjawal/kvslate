//! Operator-supervised replication over the durable change stream.

mod state;
mod store;
mod wire;

use std::{
    collections::HashMap,
    fmt::Write,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use bytes::Bytes;
use slatedb::Db;
use tokio::sync::watch;
use tokio_rustls::TlsConnector;
use uuid::Uuid;

use crate::{
    changes::{Effect, Position, Snapshot},
    engine::{Engine, WORK_BUDGET},
    resp::Reply,
    storage::{StorageError, Txn},
};

pub(crate) use state::Endpoint;
use state::{Follow, Mode, Seal, State};
pub(crate) use store::validate_restore;
pub(crate) use wire::CAPABILITY;
pub(crate) use wire::Upgrade;

/// Bind the supervisor's replica listener to the corresponding durable prefix.
pub(crate) async fn replica_identity(
    reader: &slatedb::DbReader,
) -> Result<Option<Uuid>, StorageError> {
    let Some(raw) = reader.get(state::KEY).await? else {
        return Ok(None);
    };
    let state = State::decode(raw)?;
    Ok(matches!(state.mode, Mode::Replica(_)).then_some(state.id))
}

pub(crate) const FORMAT_ID: u8 = 16;
const MAX_PEERS: usize = 8;

pub struct Replication {
    db: Arc<Db>,
    state: watch::Sender<State>,
    peers: Mutex<HashMap<Uuid, Peer>>,
    changes: watch::Sender<()>,
    link: Mutex<Link>,
    full_syncs: std::sync::atomic::AtomicU64,
    partial_syncs: std::sync::atomic::AtomicU64,
    connector: TlsConnector,
    operator_password: Bytes,
}

#[derive(Clone, Copy)]
struct Peer {
    ip: IpAddr,
    port: u16,
    applied: Option<(Position, Instant)>,
}

#[derive(Clone, Copy)]
struct Link {
    phase: &'static str,
    error: &'static str,
    last_io: Option<Instant>,
}

impl Default for Link {
    fn default() -> Self {
        Self {
            phase: "connect",
            error: "",
            last_io: None,
        }
    }
}

pub(crate) enum Job {
    Follow(Endpoint, Uuid),
    Retarget {
        endpoint: Endpoint,
        generation: Uuid,
    },
    Promote,
    Fence(Uuid),
    Begin(Uuid),
    Wipe(Uuid),
    Rows(Uuid, Vec<Effect>),
    Finish(Uuid, Position),
    Apply(Uuid, Position, Vec<Effect>),
    Proof(Uuid, Position),
}

impl Replication {
    pub(crate) async fn open(
        db: Arc<Db>,
        enabled: bool,
        connector: Option<TlsConnector>,
        operator_password: Option<Bytes>,
    ) -> Result<Option<Arc<Self>>, crate::operations::Error> {
        let stored = store::load(&db).await?;
        if !enabled {
            if stored.is_some() {
                return Err("this prefix requires KVSLATE_REPLICATION=1".into());
            }
            return Ok(None);
        }
        let connector = connector.ok_or("replication requires TLS and KVSLATE_REPLICATION_CA")?;
        let operator_password =
            operator_password.ok_or("replication requires an operator password")?;
        let state = match stored {
            Some(state) => state,
            None => {
                let state = State::new();
                let txn = Txn::begin(&db)?;
                store::stage(&txn, &state)?;
                store::commit(txn, &db).await?;
                state
            }
        };
        Ok(Some(Arc::new(Self {
            db,
            state: watch::channel(state).0,
            peers: Mutex::default(),
            changes: watch::channel(()).0,
            link: Mutex::default(),
            full_syncs: std::sync::atomic::AtomicU64::new(0),
            partial_syncs: std::sync::atomic::AtomicU64::new(0),
            connector,
            operator_password,
        })))
    }

    pub(crate) fn id(&self) -> Uuid {
        self.state.borrow().id
    }

    pub fn source(&self) -> bool {
        !matches!(self.state.borrow().mode, Mode::Replica(_))
    }

    pub(crate) fn writable(&self) -> bool {
        matches!(self.state.borrow().mode, Mode::Primary)
    }

    pub(crate) fn unavailable(&self) -> bool {
        matches!(&self.state.borrow().mode, Mode::Replica(follow) if follow.cursor.is_none())
    }

    pub(crate) fn readonly(&self) -> Reply {
        if self.source() {
            Reply::error("READONLY Kvslate primary is fenced for handoff")
        } else {
            Reply::error("READONLY You can't write against a read only replica.")
        }
    }

    pub(crate) fn following_addr(&self, address: std::net::SocketAddr) -> bool {
        matches!(&self.state.borrow().mode, Mode::Replica(follow) if follow.endpoint.matches(address))
    }

    pub(crate) fn cluster_status(&self) -> (i64, bool) {
        match &self.state.borrow().mode {
            Mode::Replica(follow) => (follow.cursor.map_or(-1, offset), follow.cursor.is_none()),
            _ => (-1, true),
        }
    }

    pub(crate) fn following(&self, endpoint: &Endpoint) -> bool {
        matches!(&self.state.borrow().mode, Mode::Replica(follow) if &follow.endpoint == endpoint)
    }

    pub(crate) async fn probe(
        &self,
        endpoint: &Endpoint,
        binding: Option<&crate::cluster::ShardBinding>,
    ) -> Result<Uuid, &'static str> {
        let (_, source) = wire::connect(self, endpoint, binding).await?;
        if source == self.id() {
            return Err("cannot replicate from this node");
        }
        Ok(source)
    }

    pub(crate) async fn slot_request(
        &self,
        address: std::net::SocketAddr,
        expected: &str,
        args: &[&[u8]],
        bulk: bool,
    ) -> Result<Bytes, &'static str> {
        self.slot_request_with_limit(
            address,
            expected,
            args,
            bulk.then_some(crate::resp::MAX_REPLY),
        )
        .await
    }

    pub(crate) async fn slot_request_with_limit(
        &self,
        address: std::net::SocketAddr,
        expected: &str,
        args: &[&[u8]],
        bulk_limit: Option<usize>,
    ) -> Result<Bytes, &'static str> {
        let endpoint = Endpoint {
            host: address.ip().to_string(),
            port: address.port(),
        };
        wire::slot_request(self, &endpoint, expected, args, bulk_limit).await
    }

    pub(crate) async fn run(self: Arc<Self>, engine: Engine, port: u16) {
        let mut config = self.state.subscribe();
        loop {
            let mode = config.borrow_and_update().mode.clone();
            if let Mode::Replica(follow) = mode {
                let cluster = engine.cluster.as_deref();
                if let Some(endpoint) = cluster
                    .and_then(|cluster| cluster.managed_primary())
                    .filter(|endpoint| *endpoint != follow.endpoint)
                {
                    if let Err(error) = self.retarget(&engine, &follow, endpoint).await {
                        self.set_link("connect", error, false);
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    continue;
                }
                let generation = follow.generation;
                let moved = async {
                    match cluster {
                        Some(cluster) => cluster.wait_primary_move(&follow.endpoint).await,
                        None => std::future::pending().await,
                    }
                };
                let outcome = tokio::select! {
                    biased;
                    _ = config.wait_for(|s| !matches!(&s.mode, Mode::Replica(f) if f.generation == generation)) => continue,
                    () = moved => {
                        self.set_link("connect", "", false);
                        continue;
                    },
                    result = wire::follow(&self, &engine, &follow, port) => result,
                };
                self.set_link("connect", outcome.err().unwrap_or(""), false);
                tokio::time::sleep(Duration::from_millis(200)).await;
            } else if config.changed().await.is_err() {
                return;
            }
        }
    }

    async fn retarget(
        &self,
        engine: &Engine,
        follow: &Follow,
        endpoint: Endpoint,
    ) -> Result<(), &'static str> {
        let binding = engine
            .cluster
            .as_ref()
            .and_then(|cluster| cluster.follow_binding(&endpoint))
            .ok_or("published replication endpoint changed")?;
        if self.probe(&endpoint, Some(&binding)).await? != follow.source {
            return Err("published upstream node identity changed");
        }
        let job = Job::Retarget {
            endpoint,
            generation: follow.generation,
        };
        if engine
            .execute(crate::engine::Job::Replication(job), 0)
            .await
            != Some(Reply::Simple("OK"))
        {
            return Err("published replication endpoint was superseded");
        }
        Ok(())
    }

    pub(crate) async fn execute(&self, db: &Db, job: Job) -> Result<(Reply, bool), StorageError> {
        let mut state = self.state.borrow().clone();
        let txn = Txn::begin(db)?;
        let mut reload = false;
        let mut success = Reply::Simple("OK");
        match job {
            Job::Follow(endpoint, source) => {
                if matches!(state.mode, Mode::Fenced(_)) {
                    return Ok((self.readonly(), false));
                }
                if matches!(&state.mode, Mode::Replica(f) if f.endpoint == endpoint && f.source == source)
                {
                    return Ok((success, false));
                }
                if source == state.id || !self.peers.lock().unwrap().is_empty() {
                    return Ok((
                        Reply::error("ERR disconnect downstream replicas before following"),
                        false,
                    ));
                }
                txn.configure_capture(false).await?;
                state.mode = Mode::Replica(Follow {
                    endpoint,
                    source,
                    generation: Uuid::new_v4(),
                    cursor: None,
                    proof: false,
                });
                self.set_link("connect", "", false);
                reload = true;
            }
            Job::Retarget {
                endpoint,
                generation,
            } => {
                let Mode::Replica(follow) = &mut state.mode else {
                    return Ok((superseded(), false));
                };
                if follow.generation != generation || follow.proof {
                    return Ok((superseded(), false));
                }
                follow.endpoint = endpoint;
                follow.generation = Uuid::new_v4();
                self.set_link("connect", "", false);
            }
            Job::Promote => match &state.mode {
                Mode::Primary => return Ok((success, false)),
                Mode::Fenced(_) => return Ok((self.readonly(), false)),
                Mode::Replica(follow) if !follow.proof => {
                    return Ok((
                        Reply::error(
                            "ERR promotion refused: no durable upstream fence at the applied offset",
                        ),
                        false,
                    ));
                }
                Mode::Replica(_) => {
                    txn.configure_capture(true).await?;
                    state.mode = Mode::Primary;
                    reload = true;
                }
            },
            Job::Fence(candidate) => match &state.mode {
                Mode::Fenced(seal) if seal.candidate == candidate => return Ok((success, false)),
                Mode::Primary
                    if self
                        .peers
                        .lock()
                        .unwrap()
                        .get(&candidate)
                        .is_some_and(|peer| peer.applied.is_some()) =>
                {
                    state.mode = Mode::Fenced(Seal {
                        candidate,
                        end: store::capture_position(&txn).await?,
                    });
                    reload = true;
                }
                _ => {
                    return Ok((
                        Reply::error("ERR fence refused: candidate is not following this primary"),
                        false,
                    ));
                }
            },
            job => {
                let generation = match &job {
                    Job::Begin(id)
                    | Job::Wipe(id)
                    | Job::Rows(id, _)
                    | Job::Finish(id, _)
                    | Job::Apply(id, ..)
                    | Job::Proof(id, _) => *id,
                    _ => unreachable!(),
                };
                let Mode::Replica(follow) = &mut state.mode else {
                    return Ok((superseded(), false));
                };
                if generation != follow.generation {
                    return Ok((superseded(), false));
                }
                match job {
                    Job::Begin(_) => {
                        if follow.proof {
                            // A sealed dataset already contains everything this source can supply.
                            return Ok((superseded(), false));
                        }
                        follow.cursor = None;
                        reload = true;
                    }
                    Job::Wipe(_) if follow.cursor.is_none() => {
                        if !store::wipe(&txn).await? {
                            success = Reply::Simple("MORE");
                        }
                    }
                    Job::Rows(_, rows) if follow.cursor.is_none() => {
                        store::apply(&txn, rows).await?
                    }
                    Job::Finish(_, cursor) if follow.cursor.is_none() => {
                        follow.cursor = Some(cursor);
                        self.full_syncs
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        reload = true;
                    }
                    Job::Apply(_, start, rows) => {
                        let Some(cursor) = follow.cursor else {
                            return Ok((resync(), false));
                        };
                        if start.stream != cursor.stream || start.next > cursor.next {
                            return Ok((resync(), false));
                        }
                        if start.next < cursor.next {
                            return Ok((success, false));
                        }
                        if follow.proof {
                            return Ok((superseded(), false));
                        }
                        store::apply(&txn, rows).await?;
                        let next = start.next.checked_add(1).ok_or(StorageError::Format)?;
                        follow.cursor = Some(Position { next, ..start });
                        reload = true;
                    }
                    Job::Proof(_, end) if follow.cursor == Some(end) => follow.proof = true,
                    _ => return Ok((resync(), false)),
                }
            }
        }
        store::stage(&txn, &state)?;
        store::commit(txn, db).await?;
        self.state.send_replace(state);
        self.changes.send_replace(());
        Ok((success, reload))
    }

    async fn head(&self) -> Option<Position> {
        Snapshot::open(&self.db, WORK_BUDGET)
            .await
            .ok()
            .map(|snapshot| snapshot.next())
    }

    pub(crate) async fn wait(
        &self,
        target: Option<Position>,
        replicas: usize,
        timeout_ms: u64,
    ) -> Reply {
        if !self.source() {
            return Reply::error("ERR WAIT cannot be used with replica instances.");
        }
        let deadline = if timeout_ms == 0 {
            None
        } else if let Some(deadline) =
            tokio::time::Instant::now().checked_add(Duration::from_millis(timeout_ms))
        {
            Some(deadline)
        } else {
            return Reply::error("ERR timeout is out of range");
        };
        let mut changes = self.changes.subscribe();
        loop {
            if !self.source() {
                return Reply::error("ERR WAIT cannot be used with replica instances.");
            }
            let count = self.acknowledged(target);
            if count >= replicas {
                return Reply::Integer(count as i64);
            }
            match deadline {
                Some(deadline) => {
                    if tokio::time::timeout_at(deadline, changes.changed())
                        .await
                        .is_err()
                    {
                        return Reply::Integer(self.acknowledged(target) as i64);
                    }
                }
                None => {
                    let _ = changes.changed().await;
                }
            }
        }
    }

    fn acknowledged(&self, target: Option<Position>) -> usize {
        self.peers
            .lock()
            .unwrap()
            .values()
            .filter(|peer| {
                peer.applied.is_some_and(|(pos, _)| {
                    target
                        .is_none_or(|target| pos.stream == target.stream && pos.next >= target.next)
                })
            })
            .count()
    }

    pub(crate) async fn role(&self) -> Reply {
        let mode = self.state.borrow().mode.clone();
        match mode {
            Mode::Replica(follow) => Reply::Array(vec![
                Reply::bulk("slave"),
                Reply::bulk(follow.endpoint.host),
                Reply::Integer(i64::from(follow.endpoint.port)),
                Reply::bulk(self.link.lock().unwrap().phase),
                Reply::Integer(follow.cursor.map_or(-1, offset)),
            ]),
            _ => {
                let head = self.head().await;
                let peers = self.active_peers(head);
                Reply::Array(vec![
                    Reply::bulk("master"),
                    Reply::Integer(head.map_or(0, offset)),
                    Reply::Array(
                        peers
                            .into_iter()
                            .map(|(ip, port, pos, _)| {
                                Reply::Array(vec![
                                    Reply::bulk(ip.to_string()),
                                    Reply::bulk(port.to_string()),
                                    Reply::bulk(offset(pos).to_string()),
                                ])
                            })
                            .collect(),
                    ),
                ])
            }
        }
    }

    pub(crate) async fn info(&self) -> String {
        use std::sync::atomic::Ordering::Relaxed;
        let state = self.state.borrow().clone();
        let mut text = format!("# Replication\r\nkvslate_node_id:{}\r\n", state.id);
        match state.mode {
            Mode::Replica(follow) => {
                let link = *self.link.lock().unwrap();
                let _ = write!(
                    text,
                    "role:slave\r\nmaster_host:{}\r\nmaster_port:{}\r\nmaster_link_status:{}\r\n\
                     master_last_io_seconds_ago:{}\r\nmaster_sync_in_progress:{}\r\nslave_read_only:1\r\n\
                     slave_repl_offset:{}\r\nmaster_replid:{}\r\nconnected_slaves:0\r\n\
                     kvslate_upstream_id:{}\r\nkvslate_promotion_ready:{}\r\nkvslate_link_error:{}\r\n\
                     kvslate_full_syncs:{}\r\nkvslate_partial_syncs:{}\r\n",
                    follow.endpoint.host,
                    follow.endpoint.port,
                    if link.phase == "connected" {
                        "up"
                    } else {
                        "down"
                    },
                    link.last_io
                        .map_or(-1, |time| time.elapsed().as_secs() as i64),
                    u8::from(link.phase == "sync"),
                    follow.cursor.map_or(-1, offset),
                    replid(follow.cursor),
                    follow.source,
                    u8::from(follow.proof),
                    link.error,
                    self.full_syncs.load(Relaxed),
                    self.partial_syncs.load(Relaxed),
                );
            }
            mode => {
                let head = self.head().await;
                let peers = self.active_peers(head);
                let _ = write!(
                    text,
                    "role:master\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\nconnected_slaves:{}\r\nkvslate_fenced:{}\r\n",
                    replid(head),
                    head.map_or(0, offset),
                    peers.len(),
                    u8::from(matches!(mode, Mode::Fenced(_))),
                );
                if let Mode::Fenced(seal) = mode {
                    let _ = write!(
                        text,
                        "kvslate_fence_candidate:{}\r\nkvslate_fence_offset:{}\r\n",
                        seal.candidate,
                        offset(seal.end)
                    );
                }
                for (index, (ip, port, pos, lag)) in peers.into_iter().enumerate() {
                    let _ = write!(
                        text,
                        "slave{index}:ip={ip},port={port},state=online,offset={},lag={lag}\r\n",
                        offset(pos)
                    );
                }
            }
        }
        text.push_str("\r\n");
        text
    }

    fn active_peers(&self, head: Option<Position>) -> Vec<(IpAddr, u16, Position, u64)> {
        let mut peers: Vec<_> = self
            .peers
            .lock()
            .unwrap()
            .values()
            .filter_map(|peer| {
                let (pos, time) = peer.applied?;
                (Some(pos.stream) == head.map(|head| head.stream)).then_some((
                    peer.ip,
                    peer.port,
                    pos,
                    time.elapsed().as_secs(),
                ))
            })
            .collect();
        peers.sort_by_key(|peer| (peer.0, peer.1));
        peers
    }

    fn set_link(&self, phase: &'static str, error: &'static str, io: bool) {
        let mut link = self.link.lock().unwrap();
        link.phase = phase;
        link.error = error;
        if io {
            link.last_io = Some(Instant::now());
        }
    }
}

fn offset(pos: Position) -> i64 {
    i64::try_from(pos.next - 1).unwrap_or(i64::MAX)
}

fn replid(pos: Option<Position>) -> String {
    format!(
        "{}00000000",
        pos.map_or(Uuid::nil(), |pos| pos.stream).simple()
    )
}

fn resync() -> Reply {
    Reply::error("RESYNC full snapshot required")
}

fn superseded() -> Reply {
    Reply::error("ERR replication job superseded")
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::{config::Settings, object_store::memory::InMemory};
    use tokio_rustls::rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs};

    #[tokio::test]
    async fn duplicate_and_gap_leave_the_checkpoint_and_cursor_unchanged() {
        let db = Arc::new(
            Db::builder("replication-test", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: Some(Duration::from_millis(1)),
                    ..Default::default()
                })
                .build()
                .await
                .unwrap(),
        );
        crate::server::initialize(&db).await.unwrap();
        let tls = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth();
        let replica = Replication::open(
            db.clone(),
            true,
            Some(TlsConnector::from(Arc::new(tls))),
            Some(Bytes::from_static(b"test")),
        )
        .await
        .unwrap()
        .unwrap();
        let endpoint = Endpoint::new(b"localhost", 1).unwrap();
        let source = Uuid::new_v4();
        let (reply, _) = replica
            .execute(&db, Job::Follow(endpoint, source))
            .await
            .unwrap();
        assert_eq!(reply, Reply::Simple("OK"));
        let Mode::Replica(follow) = replica.state.borrow().mode.clone() else {
            panic!("expected replica");
        };
        let id = follow.generation;
        let start = Position {
            stream: Uuid::new_v4(),
            next: 10,
        };
        let key = Bytes::from_static(b"\x20test-key");
        let row = |value| Effect {
            key: key.clone(),
            value: Some(Bytes::from_static(value)),
        };
        let gap = Position { next: 12, ..start };
        for (job, expected) in [
            (Job::Finish(id, start), Reply::Simple("OK")),
            (
                Job::Apply(id, start, vec![row(b"accepted")]),
                Reply::Simple("OK"),
            ),
            (
                Job::Apply(id, start, vec![row(b"duplicate")]),
                Reply::Simple("OK"),
            ),
            (Job::Apply(id, gap, vec![row(b"gap")]), resync()),
            (
                Job::Apply(
                    id,
                    Position {
                        stream: Uuid::new_v4(),
                        ..start
                    },
                    vec![row(b"wrong-stream")],
                ),
                resync(),
            ),
            (Job::Proof(id, gap), resync()),
        ] {
            assert_eq!(replica.execute(&db, job).await.unwrap().0, expected);
        }
        let persisted = store::load(&db).await.unwrap().unwrap();
        let Mode::Replica(follow) = persisted.mode else {
            panic!("expected persisted replica configuration");
        };
        assert_eq!(follow.cursor, Some(Position { next: 11, ..start }));
        assert_eq!(
            db.get(&key).await.unwrap(),
            Some(Bytes::from_static(b"accepted"))
        );
        assert!(!follow.proof);
        db.close().await.unwrap();
    }
}
