pub(crate) mod failover;
pub(crate) mod live;
mod topology;
pub(crate) use live::FORMAT_ID as LIVE_TRANSFER_FORMAT_ID;
pub(crate) use transfer::LIVE_CHUNKS_FORMAT_ID;
pub(crate) mod transfer;
pub(crate) use transfer::FORMAT_ID as TRANSFER_FORMAT_ID;

use std::sync::{Arc, OnceLock, RwLock, Weak};
use tokio::sync::watch;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use slatedb::{Db, DbReader};

use crate::command::cluster::Request;
use crate::engine::WORK_BUDGET;
use crate::replication::{Endpoint, Replication};
use crate::resp::Reply;
use crate::storage::{FORMAT, StorageError, Txn};

use topology::Topology;
pub(crate) use topology::valid_id;

pub(crate) const FORMAT_ID: u8 = 18;
const STATE_KEY: [u8; 2] = [0x52, 0];
const SLOT_COUNT: usize = 16384;
const STATE_LIMIT: usize = 128 * 1024;
pub(crate) const SLOT_INDEX: u8 = 0x42;

#[derive(Clone, Default, Deserialize, Serialize)]
struct State {
    id: Option<String>,
    topology: Option<Topology>,
    #[serde(skip)]
    published: Option<Arc<Topology>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    moves: std::collections::BTreeMap<u16, transfer::Transfer>,
}

impl State {
    fn shown_topology(&self) -> Option<&Topology> {
        self.published.as_deref().or(self.topology.as_ref())
    }

    fn reconcile_ownership(&mut self) {
        if let Some(view) = &self.published
            && self
                .topology
                .as_ref()
                .is_some_and(|local| local.version < view.ownership_epoch)
        {
            let mut topology = (**view).clone();
            topology.version = view.ownership_epoch;
            self.topology = Some(topology);
        }
    }
}

pub struct Cluster {
    db: Weak<Db>,
    state: RwLock<State>,
    importing: tokio::sync::Mutex<()>,
    live_export: Arc<tokio::sync::Mutex<Option<transfer::CheckpointWork>>>,
    checkpoint_store: Option<transfer::CheckpointStore>,
    chunk_replies: Arc<tokio::sync::Semaphore>,
    admission: OnceLock<watch::Receiver<Option<failover::Grant>>>,
    publication: watch::Sender<()>,
    slot_control: OnceLock<failover::SlotControl>,
}

pub(crate) struct ShardBinding {
    pub(crate) primary: Bytes,
    pub(crate) replica: Bytes,
}

impl ShardBinding {
    pub(crate) fn parse(primary: &Bytes, replica: &Bytes) -> Option<Self> {
        (valid_id(std::str::from_utf8(primary).ok()?)
            && valid_id(std::str::from_utf8(replica).ok()?))
        .then(|| Self {
            primary: primary.clone(),
            replica: replica.clone(),
        })
    }
}

pub(crate) fn slot(key: &[u8]) -> u16 {
    let key = match key.iter().position(|byte| *byte == b'{') {
        Some(open) => {
            let tag = &key[open + 1..];
            match tag.iter().position(|byte| *byte == b'}') {
                Some(end) if end != 0 => &tag[..end],
                _ => key,
            }
        }
        None => key,
    };
    let mut crc = 0u16;
    for &byte in key {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 == 0 {
                crc << 1
            } else {
                (crc << 1) ^ 0x1021
            };
        }
    }
    crc & (SLOT_COUNT as u16 - 1)
}

pub(crate) fn cross_slot() -> Reply {
    Reply::error("CROSSSLOT Keys in request don't hash to the same slot")
}

pub(crate) fn unsupported() -> Reply {
    Reply::error("ERR command is unsupported in Kvslate cluster mode")
}

pub(crate) fn fixed_topology_error() -> Reply {
    Reply::error("ERR shard failover uses a fixed topology and does not support slot transfers")
}

fn unserved() -> Reply {
    Reply::error("CLUSTERDOWN Hash slot not served")
}

impl Cluster {
    pub(crate) async fn open(
        db: &Arc<Db>,
        enabled: bool,
        checkpoint_store: Option<transfer::CheckpointStore>,
        fingerprint: Option<&str>,
    ) -> Result<Option<Arc<Self>>, crate::operations::Error> {
        let txn = Txn::begin(db)?;
        let format = txn.raw().get(FORMAT).await?.ok_or(StorageError::Format)?;
        let marked = format.contains(&FORMAT_ID);
        if !enabled {
            if marked {
                return Err("cluster prefixes require KVSLATE_CLUSTER=1".into());
            }
            return Ok(None);
        }
        let state = if marked {
            let row = txn
                .raw()
                .get(STATE_KEY)
                .await?
                .filter(|row| row.len() <= STATE_LIMIT)
                .ok_or(StorageError::Format)?;
            let state: State = serde_json::from_slice(&row).map_err(|_| StorageError::Format)?;
            if state.binding.is_some() != format.contains(&failover::FORMAT_ID) {
                return Err(StorageError::Format.into());
            }
            if state.binding.is_some() && state.binding.as_deref() != fingerprint {
                return Err(
                    "cluster prefix requires its original shard failover configuration".into(),
                );
            }
            if !state.transfer_state_valid()
                || state.moves.values().any(|transfer| {
                    transfer.phase == transfer::Phase::Prepared && transfer.chunks.is_none()
                }) != txn.raw().get(transfer::PREPARED_IMAGE).await?.is_some()
                || !state.moves.is_empty() && !format.contains(&TRANSFER_FORMAT_ID)
                || !live::validate(&state, &txn, &format).await?
                || !state.validate_chunks(&txn, &format).await?
                || state.id.as_ref().is_some_and(|id| !topology::valid_id(id))
                || state.topology.as_ref().is_some_and(|topology| {
                    !topology.valid()
                        || state
                            .id
                            .as_ref()
                            .is_none_or(|id| topology.node(id).is_none())
                })
            {
                return Err(StorageError::Format.into());
            }
            state
        } else {
            // A previously used store needs an index build and a slot-aware import.
            // Inspect at most one row other than the initial format marker.
            let mut rows = txn.raw().scan(..).await?;
            if format.as_ref() != [1]
                || rows
                    .next()
                    .await?
                    .is_none_or(|row| row.key.as_ref() != FORMAT)
                || rows.next().await?.is_some()
            {
                return Err(
                    "cluster activation requires an empty, unmodified storage prefix".into(),
                );
            }
            let state = State::default();
            persist(db, txn, &state).await?;
            state
        };
        Ok(Some(Arc::new(Self {
            db: Arc::downgrade(db),
            state: RwLock::new(state),
            importing: tokio::sync::Mutex::new(()),
            live_export: Arc::new(tokio::sync::Mutex::new(None)),
            checkpoint_store,
            chunk_replies: Arc::new(tokio::sync::Semaphore::new(2)),
            admission: OnceLock::new(),
            publication: watch::Sender::new(()),
            slot_control: OnceLock::new(),
        })))
    }

    pub(crate) fn admitted(&self) -> bool {
        self.admission.get().is_none_or(|grant| {
            grant.has_changed().is_ok() && grant.borrow().is_some_and(failover::Grant::valid)
        })
    }

    pub(crate) fn managed_checkpoint_allowed(&self) -> bool {
        self.admission.get().is_some() && self.admitted() && self.writable()
    }

    pub(crate) async fn admission_expired(&self) {
        let Some(mut grant) = self.admission.get().cloned() else {
            return std::future::pending().await;
        };
        loop {
            let Some(current) = grant.borrow_and_update().filter(|current| current.valid()) else {
                return;
            };
            tokio::select! {
                biased;
                changed = grant.changed() => if changed.is_err() { return },
                () = tokio::time::sleep_until(current.until) => return,
            }
        }
    }

    pub(crate) async fn retired(&self) {
        let Some(mut grant) = self.admission.get().cloned() else {
            return std::future::pending().await;
        };
        while grant.changed().await.is_ok() {}
    }

    pub(crate) fn fixed_topology(&self) -> bool {
        self.state.read().unwrap().binding.is_some()
    }

    pub(crate) fn allows_supervised_transfers(&self) -> bool {
        self.slot_control.get().is_some()
    }

    fn replace_state(&self, mut state: State) {
        let mut current = self.state.write().unwrap();
        state.published = current.published.clone();
        *current = state;
    }

    async fn begin_slot_transfer(
        &self,
        source: &str,
        target: &str,
        slot: u16,
        version: i64,
        live: bool,
    ) -> Result<String, Reply> {
        let id = uuid::Uuid::new_v4();
        if let Some(control) = self.slot_control.get() {
            let plan = crate::failover::SlotPlan {
                source: source.to_owned(),
                target: target.to_owned(),
                slot,
                version,
                live,
                id,
                aborting: false,
            };
            match control.journal.reserve_slot(control.ticket, plan).await {
                Ok(persisted) => return Ok(persisted.id.to_string()),
                Err(error) => return Err(Reply::error(format!("TRYAGAIN {error}"))),
            }
        }
        Ok(id.to_string())
    }

    async fn begin_slot_abort(&self, slot: u16, token: &str) -> Result<(), Reply> {
        let Some(control) = self.slot_control.get() else {
            return Ok(());
        };
        let token = uuid::Uuid::parse_str(token).map_err(|_| transfer::denied())?;
        control
            .journal
            .start_slot_abort(control.ticket, slot, token)
            .await
            .map_err(|_| {
                Reply::error("TRYAGAIN slot abort needs the current source and reservation")
            })
    }

    async fn allow_slot_release(&self, slot: u16, token: &str) -> Result<(), Reply> {
        let Some(control) = self.slot_control.get() else {
            return Ok(());
        };
        let token = uuid::Uuid::parse_str(token).map_err(|_| transfer::denied())?;
        match control.journal.slot_plan().await {
            Ok(Some(plan)) if plan.slot == slot && plan.id == token && !plan.aborting => Ok(()),
            _ => Err(Reply::error(
                "TRYAGAIN slot release needs an active transfer reservation",
            )),
        }
    }

    pub(crate) async fn abort_supervised_import(
        &self,
        engine: &crate::engine::Engine,
        slot: u16,
        source: &str,
        live: bool,
    ) -> Option<Reply> {
        let control = self.slot_control.get()?;
        let Ok(_permit) = self.importing.try_lock() else {
            return Some(transfer::retry());
        };
        let (local, endpoint, existing) = match self.import_plan(slot, source) {
            Ok(plan) => plan,
            Err(reply) => return Some(reply),
        };
        if existing
            .as_ref()
            .is_some_and(|transfer| transfer.phase == transfer::Phase::Active)
        {
            return Some(transfer::denied());
        }
        let plan = match control.journal.slot_plan().await {
            Ok(None) => return Some(Reply::Simple("OK")),
            Ok(Some(plan))
                if plan.slot == slot
                    && plan.source == source
                    && plan.target == local
                    && plan.live == live =>
            {
                plan
            }
            _ => return Some(transfer::denied()),
        };
        let id = plan.id.to_string();
        let slot_text = slot.to_string();
        let Some(replication) = engine.replication.as_ref() else {
            return Some(transfer::denied());
        };
        if let Err(error) = replication
            .slot_request(
                endpoint,
                source,
                &[b"CLUSTERX", b"ABORT", slot_text.as_bytes(), id.as_bytes()],
                false,
            )
            .await
        {
            return Some(Reply::error(format!("ERR {error}")));
        }
        if let Some(transfer) = existing.filter(|transfer| transfer.proof.id == id) {
            let reply = engine
                .execute(
                    crate::engine::Job::Cluster(Request::Transfer(
                        transfer::Request::DiscardChunks(transfer.proof),
                    )),
                    0,
                )
                .await?;
            if reply != Reply::Simple("OK") {
                return Some(reply);
            }
        }
        self.finish_slot_abort(slot, &id, Reply::Simple("OK")).await
    }

    async fn finish_slot_abort(&self, slot: u16, token: &str, reply: Reply) -> Option<Reply> {
        if let Some(control) = self
            .slot_control
            .get()
            .filter(|_| reply == Reply::Simple("OK"))
        {
            let id = uuid::Uuid::parse_str(token).ok()?;
            if control
                .journal
                .finish_slot_abort(control.ticket, slot, id)
                .await
                .is_err()
            {
                return Some(Reply::error(
                    "TRYAGAIN slot abort is durable; retry import abort to clear the reservation",
                ));
            }
        }
        Some(reply)
    }

    pub(crate) async fn publish_import(&self, slot: u16, reply: Option<Reply>) -> Option<Reply> {
        let Some(control) = self
            .slot_control
            .get()
            .filter(|_| reply == Some(Reply::Simple("OK")))
        else {
            return reply;
        };
        let id = self
            .state
            .read()
            .unwrap()
            .moves
            .get(&slot)
            .filter(|transfer| transfer.phase == transfer::Phase::Active)
            .and_then(|transfer| uuid::Uuid::parse_str(&transfer.proof.id).ok());
        if let Some(id) = id
            && control
                .journal
                .publish_slot(control.ticket, slot, id)
                .await
                .is_err()
        {
            return Some(Reply::error(
                "TRYAGAIN slot activation is durable; retry import to publish ownership",
            ));
        }
        reply
    }

    pub(crate) fn belongs_to(&self, db: &Arc<Db>) -> bool {
        self.db.as_ptr() == Arc::as_ptr(db)
    }

    pub(crate) fn writable(&self) -> bool {
        let state = self.state.read().unwrap();
        let Some(id) = &state.id else {
            return false;
        };
        state
            .topology
            .as_ref()
            .and_then(|topology| topology.node(id))
            .is_some_and(|node| node.parent.is_none())
    }

    pub(crate) fn managed_primary(&self) -> Option<Endpoint> {
        let state = self.state.read().unwrap();
        state.binding.as_ref()?;
        let topology = state.shown_topology()?;
        let replica = topology.node(state.id.as_deref()?)?;
        let primary = topology.node(replica.parent.as_deref()?)?;
        Some(Endpoint {
            host: primary.endpoint.ip().to_string(),
            port: primary.endpoint.port(),
        })
    }

    pub(crate) async fn wait_primary_move(&self, current: &Endpoint) {
        let mut publication = self.publication.subscribe();
        loop {
            publication.borrow_and_update();
            if self
                .managed_primary()
                .is_some_and(|endpoint| endpoint != *current)
                || publication.changed().await.is_err()
            {
                return;
            }
        }
    }

    pub(crate) fn follow_binding(&self, endpoint: &Endpoint) -> Option<ShardBinding> {
        let state = self.state.read().unwrap();
        let topology = state.shown_topology()?;
        let replica = state.id.as_ref().and_then(|id| topology.node(id))?;
        let primary = replica.parent.as_ref().and_then(|id| topology.node(id))?;
        if !endpoint.matches(primary.endpoint) {
            return None;
        }
        Some(ShardBinding {
            primary: Bytes::copy_from_slice(primary.id.as_bytes()),
            replica: Bytes::copy_from_slice(replica.id.as_bytes()),
        })
    }

    pub(crate) fn accepts_replica(&self, binding: &ShardBinding) -> bool {
        let state = self.state.read().unwrap();
        state
            .id
            .as_ref()
            .is_some_and(|id| id.as_bytes() == binding.primary)
            && state
                .topology
                .as_ref()
                .and_then(|topology| topology.node(std::str::from_utf8(&binding.replica).unwrap()))
                .and_then(|node| node.parent.as_ref())
                .is_some_and(|id| id.as_bytes() == binding.primary)
    }

    pub(crate) fn sealed(&self, slot: u16) -> bool {
        self.state
            .read()
            .unwrap()
            .moves
            .get(&slot)
            .is_some_and(|transfer| transfer.phase == transfer::Phase::Sealed)
    }

    pub(crate) fn expiry_paused(&self) -> bool {
        self.state
            .read()
            .unwrap()
            .moves
            .values()
            .any(|transfer| transfer.phase == transfer::Phase::Sealed)
    }

    pub(crate) fn route(
        &self,
        slot: Option<u16>,
        writes: bool,
        readonly: bool,
        replication: Option<&Replication>,
    ) -> Result<(), Reply> {
        let state = self.state.read().unwrap();
        let Some(slot) = slot else {
            if writes
                && state
                    .topology
                    .as_ref()
                    .and_then(|topology| topology.node(state.id.as_deref()?))
                    .is_none_or(|node| node.parent.is_some())
            {
                return Err(Reply::error(
                    "READONLY Kvslate cluster node has no writable shard",
                ));
            }
            return Ok(());
        };
        if let Some(transfer) = state.moves.get(&slot).filter(|transfer| {
            matches!(
                transfer.phase,
                transfer::Phase::Prepared | transfer::Phase::Receiving
            ) || writes && transfer.phase == transfer::Phase::Sealed
        }) {
            return Err(transfer.retry());
        }
        let topology = state.shown_topology().ok_or_else(unserved)?;
        let owner = if let Some(transfer) = state.moves.get(&slot).filter(|transfer| {
            transfer.proof.version > topology.ownership_epoch
                && matches!(
                    transfer.phase,
                    transfer::Phase::Released | transfer::Phase::Active
                )
        }) {
            topology.node(&transfer.proof.target).ok_or_else(unserved)?
        } else {
            topology.owner(slot)
        };
        let local = state.id.as_deref().and_then(|id| topology.node(id));
        if local == Some(owner)
            || readonly
                && !writes
                && local.and_then(|node| node.parent.as_deref()) == Some(owner.id.as_str())
                && replication.is_some_and(|replication| replication.following_addr(owner.endpoint))
        {
            Ok(())
        } else {
            Err(Reply::error(format!("MOVED {slot} {}", owner.endpoint)))
        }
    }

    pub(crate) async fn execute(
        &self,
        db: &Db,
        request: Request,
        now: i64,
        replication: Option<&Replication>,
    ) -> Result<Reply, StorageError> {
        use Request::*;
        if self.fixed_topology()
            && (matches!(request, SetNodeId(_) | SetNodes { .. } | SetSlot { .. })
                || !self.allows_supervised_transfers() && matches!(request, Transfer(_) | Live(_)))
        {
            return Ok(fixed_topology_error());
        }
        match request {
            Transfer(request) => self.transfer(db, request, now, replication).await,
            Live(live::Request::Abort { slot, ref token })
                if !self
                    .state
                    .read()
                    .unwrap()
                    .moves
                    .get(&slot)
                    .is_some_and(|transfer| transfer.proof.live && transfer.proof.id == *token) =>
            {
                self.transfer(
                    db,
                    transfer::Request::CancelSource {
                        slot,
                        id: token.clone(),
                    },
                    now,
                    replication,
                )
                .await
            }
            Live(request) => self.live(db, request, now, replication).await,
            SetNodeId(id) => {
                let mut state = self.state.read().unwrap().clone();
                if let Some(known) = &state.id {
                    return Ok(if *known == id {
                        Reply::Simple("OK")
                    } else {
                        Reply::error("ERR cluster node ID is already bound to this prefix")
                    });
                }
                state.id = Some(id);
                self.save(db, state).await?;
                Ok(Reply::Simple("OK"))
            }
            SetNodes {
                description,
                version,
            } => {
                let state = self.state.read().unwrap().clone();
                let Some(id) = &state.id else {
                    return Ok(Reply::error(
                        "ERR set the local node ID before installing topology",
                    ));
                };
                let mut topology = match Topology::parse(&description, version) {
                    Ok(topology) => topology,
                    Err(reply) => return Ok(reply),
                };
                let Some(local) = topology.node(id) else {
                    return Ok(Reply::error(
                        "ERR topology does not contain the local node ID",
                    ));
                };
                if local.parent.is_some() && replication.is_none() {
                    return Ok(Reply::error("ERR shard replicas require TLS replication"));
                }
                if let Some(current) = &state.topology {
                    topology.ownership_epoch = current.ownership_epoch;
                    if version < current.version
                        || version == current.version && topology != *current
                    {
                        return Ok(Reply::error("ERR Invalid cluster version"));
                    }
                    if topology != *current
                        && let Some(transfer) = state.pending_move()
                    {
                        return Ok(transfer.retry());
                    }
                    if !current.compatible_update(&topology, id)
                        || state
                            .moves
                            .keys()
                            .any(|slot| current.owner(*slot) != topology.owner(*slot))
                    {
                        return Ok(Reply::error(
                            "ERR slot ownership changes require a verified migration",
                        ));
                    }
                    if !current.same_assignment(&topology) {
                        topology.ownership_epoch = version;
                    }
                    if topology == *current {
                        return Ok(Reply::Simple("OK"));
                    }
                }
                self.save(
                    db,
                    State {
                        topology: Some(topology),
                        ..state
                    },
                )
                .await?;
                Ok(Reply::Simple("OK"))
            }
            SetSlot {
                first,
                last,
                id,
                version,
            } => {
                let mut state = self.state.read().unwrap().clone();
                if let Some(transfer) = state.pending_move() {
                    return Ok(transfer.retry());
                }
                let Some(topology) = &mut state.topology else {
                    return Ok(unserved());
                };
                if topology.version.checked_add(1) != Some(version) {
                    return Ok(Reply::error("ERR Invalid cluster version"));
                }
                if (first..=last).any(|slot| topology.owner(slot).id.as_bytes() != id.as_ref()) {
                    return Ok(Reply::error(
                        "ERR slot ownership changes require a verified migration",
                    ));
                }
                topology.version = version;
                self.save(db, state).await?;
                Ok(Reply::Simple("OK"))
            }
            request => {
                let state = self.state.read().unwrap();
                let topology = state.shown_topology();
                let id = state.id.as_deref();
                Ok(match request {
                    Version => Reply::bulk(topology.map_or(-1, |value| value.version).to_string()),
                    MyId => Reply::bulk(id.unwrap_or("").to_owned()),
                    KeySlot(key) => Reply::Integer(i64::from(slot(&key))),
                    Slots => topology.map_or_else(|| Reply::Array(vec![]), Topology::slots),
                    Shards => topology.map_or_else(
                        || Reply::Array(vec![]),
                        |map| {
                            let replica = map
                                .node(id.unwrap_or(""))
                                .filter(|node| node.parent.is_some())
                                .map(|_| {
                                    replication.map_or((-1, true), Replication::cluster_status)
                                });
                            map.shards(id, replica)
                        },
                    ),
                    Nodes => {
                        topology.map_or_else(|| Reply::Text(Bytes::new()), |value| value.nodes(id))
                    }
                    Info => topology::info(topology),
                    _ => unreachable!(),
                })
            }
        }
    }

    async fn save(&self, db: &Db, state: State) -> Result<(), StorageError> {
        persist(db, Txn::begin(db)?, &state).await?;
        self.replace_state(state);
        Ok(())
    }
}

async fn persist(db: &Db, txn: Txn, state: &State) -> Result<(), StorageError> {
    stage(&txn, state)?;
    let sequence = txn.commit().await?;
    crate::wait_durable(db.subscribe(), sequence, WORK_BUDGET).await?;
    Ok(())
}

fn stage(txn: &Txn, state: &State) -> Result<(), StorageError> {
    let data = serde_json::to_vec(state).map_err(|_| StorageError::Format)?;
    if data.len() > STATE_LIMIT {
        return Err(StorageError::Format);
    }
    txn.require_format(FORMAT_ID);
    if state.binding.is_some() {
        txn.require_format(failover::FORMAT_ID);
    }
    txn.put_cluster_record(&STATE_KEY, Bytes::from(data))?;
    Ok(())
}

pub(crate) async fn validate_restore(reader: &DbReader) -> Result<(), crate::operations::Error> {
    if reader.get(STATE_KEY).await?.is_some() {
        return Err("restoring a cluster prefix as a writer is unsupported".into());
    }
    Ok(())
}
