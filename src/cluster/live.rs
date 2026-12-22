mod chunked;
use chunked::LiveImport;

use std::time::Duration;

use bytes::Bytes;
use slatedb::Db;

use crate::changes::{Position, Snapshot, transaction_position};
use crate::engine::{Engine, Job};
use crate::replication::Replication;
use crate::resp::Reply;
use crate::storage::{
    Delta, LiveImageError, MORE, SlotImageError, StorageError, Txn, delta_progress, export_delta,
    live_image, patch_image,
};

use super::transfer::{self, ImportMode, Phase, Proof, Transfer, denied};
use super::{Cluster, State};

pub(crate) const FORMAT_ID: u8 = 20;
pub(super) const SEALED_DELTA: [u8; 2] = [0x52, 2];
const CATCH_IMAGE: [u8; 2] = [0x52, 3];
const MAX_FINAL_LAG: usize = 8;
const MAX_COPY_ROUNDS: usize = 4;
const COPY_BUDGET: Duration = Duration::from_secs(5);
const FINAL_BUDGET: Duration = Duration::from_millis(250);
const RESTART: &[u8] = b"restart";
const STALE: &[u8] = b"stale";
const DELTA_LIMIT: &[u8] = b"delta-limit";

pub(crate) enum Request {
    Begin {
        slot: u16,
        target: String,
    },
    Fence {
        slot: u16,
        token: String,
        next: u64,
    },
    Store {
        proof: Proof,
        image: Bytes,
        previous: Option<u64>,
        final_image: bool,
    },
    InstallDelta {
        proof: Proof,
        previous: (u64, u32),
        image: Bytes,
    },
    Abort {
        slot: u16,
        token: String,
    },
    Discard {
        slot: u16,
        token: String,
    },
}

pub(crate) enum Read {
    Copy {
        slot: u16,
        target: String,
    },
    Catch {
        slot: u16,
        token: String,
        next: u64,
        skip: u32,
    },
}

impl Proof {
    pub(super) fn position(&self, next: u64) -> Result<Position, StorageError> {
        Ok(Position {
            stream: self.stream.parse().map_err(|_| StorageError::Format)?,
            next,
        })
    }

    pub(super) fn same_move(&self, other: &Self) -> bool {
        self.slot == other.slot
            && self.id == other.id
            && self.source == other.source
            && self.target == other.target
            && self.version == other.version
            && self.stream == other.stream
            && self.live
            && other.live
    }
}

pub(super) async fn validate(
    state: &State,
    txn: &Txn,
    format: &[u8],
) -> Result<bool, StorageError> {
    let mut staged = false;
    let mut fenced = false;
    for transfer in state.moves.values() {
        if transfer.proof.live && !format.contains(&FORMAT_ID)
            || !transfer.proof.live && matches!(transfer.phase, Phase::Copying | Phase::CatchingUp)
            || transfer.from.is_some() != (transfer.proof.live && transfer.phase == Phase::Sealed)
            || transfer
                .from
                .is_some_and(|from| from == 0 || from > transfer.proof.next)
        {
            return Ok(false);
        }
        staged |= transfer.phase == Phase::CatchingUp && transfer.chunks.is_none();
        fenced |= transfer.proof.live && transfer.phase == Phase::Sealed;
    }
    Ok(staged == txn.raw().get(CATCH_IMAGE).await?.is_some()
        && fenced == txn.raw().get(SEALED_DELTA).await?.is_some())
}

pub(super) fn retry() -> Reply {
    Reply::error("TRYAGAIN Cluster slot is undergoing a live transfer")
}

pub(crate) fn fenced(reply: &Reply) -> bool {
    matches!(reply, Reply::Bulk(Some(bytes)) if !matches!(bytes.as_ref(), RESTART | STALE | DELTA_LIMIT))
}

fn tls_required() -> Reply {
    Reply::error(
        "ERR live slot transfer requires change capture and TLS replication. Use the offline move when available",
    )
}

fn position_or_offline(error: crate::changes::Error) -> Result<Reply, StorageError> {
    if matches!(error, crate::changes::Error::Disabled) {
        Ok(Reply::error(
            "ERR live slot transfer requires change capture. Use the offline move",
        ))
    } else {
        Err(error.into())
    }
}

fn result(proof: &Proof, image: Result<Bytes, LiveImageError>) -> Result<Reply, StorageError> {
    match image {
        Ok(image) => Ok(Reply::bulk(transfer::encode(proof, image)?)),
        Err(LiveImageError::Restart) => Ok(Reply::bulk(Bytes::from_static(RESTART))),
        Err(LiveImageError::Image(SlotImageError::Limit)) => {
            Ok(Reply::bulk(transfer::encode(proof, Bytes::new())?))
        }
        Err(LiveImageError::Image(SlotImageError::Storage(error))) => Err(error),
    }
}

fn delta_reply(mut proof: Proof, delta: Delta) -> Result<Reply, StorageError> {
    Ok(match delta {
        Delta::Part { next, image } => {
            proof.next = next;
            Reply::bulk(transfer::encode(&proof, image)?)
        }
        Delta::Busy => Reply::bulk(Bytes::from_static(RESTART)),
        Delta::Stale => Reply::bulk(Bytes::from_static(STALE)),
        Delta::Limit => Reply::bulk(Bytes::from_static(DELTA_LIMIT)),
    })
}

impl Cluster {
    pub(crate) async fn live_read(&self, request: Read) -> Reply {
        let Some(db) = self.db.upgrade() else {
            return denied();
        };
        let Some(_permit) = self.live_export.try_lock().ok() else {
            return retry();
        };
        let response = tokio::time::timeout(COPY_BUDGET, self.export(&db, request)).await;
        match response {
            Ok(Ok(reply)) if reply.encoded_upper_bound() > crate::resp::MAX_REPLY => {
                match self.chunk_replies.clone().try_acquire_owned() {
                    Ok(permit) => transfer::encode_chunk_reply(reply, permit),
                    Err(_) => retry(),
                }
            }
            Ok(Ok(reply)) => reply,
            _ => Reply::error("ERR could not read a durable live slot image"),
        }
    }

    async fn export(&self, db: &Db, request: Read) -> Result<Reply, StorageError> {
        let (mut proof, from, chunked) = {
            let state = self.state.read().unwrap();
            let transfer = match &request {
                Read::Copy { slot, target } => state
                    .moves
                    .get(slot)
                    .filter(|transfer| transfer.proof.target == *target),
                Read::Catch { slot, token, .. } => state
                    .moves
                    .get(slot)
                    .filter(|transfer| transfer.proof.id == *token),
            };
            let Some(transfer) = transfer.filter(|transfer| transfer.phase == Phase::Copying)
            else {
                return Ok(denied());
            };
            let proof = transfer.proof.clone();
            let from = match request {
                Read::Copy { .. } => None,
                Read::Catch { next, skip, .. } if next >= proof.next => {
                    Some((proof.position(next)?, skip))
                }
                _ => return Ok(denied()),
            };
            (proof, from, transfer.chunks.is_some())
        };
        let snapshot = match Snapshot::open(db, COPY_BUDGET).await {
            Ok(snapshot) => snapshot,
            Err(error) => return position_or_offline(error),
        };
        if chunked {
            let Some((from, skip)) = from else {
                return Ok(Reply::error("ERR live slot transfer requires SLOTFETCH2"));
            };
            let delta = export_delta(
                &snapshot,
                proof.slot,
                from,
                skip,
                crate::changes::MAX_BATCH,
                false,
            )
            .await?;
            return delta_reply(proof, delta);
        }
        if proof.position(proof.next)?.stream != snapshot.next().stream {
            return Ok(denied());
        }
        proof.next = snapshot.next().next;
        result(
            &proof,
            live_image(
                &snapshot,
                proof.slot,
                from.map(|(position, _)| (position, crate::changes::MAX_BATCH)),
            )
            .await,
        )
    }

    pub(super) async fn live(
        &self,
        db: &Db,
        request: Request,
        now: i64,
        replication: Option<&Replication>,
    ) -> Result<Reply, StorageError> {
        let Some(replication) = replication else {
            return Ok(tls_required());
        };
        if !replication.writable() {
            return Ok(replication.readonly());
        }
        let mut state = self.state.read().unwrap().clone();
        state.reconcile_ownership();
        let (Some(id), Some(topology)) = (&state.id, &state.topology) else {
            return Ok(denied());
        };
        if topology.node(id).is_none_or(|node| node.parent.is_some()) {
            return Ok(denied());
        }
        let mut txn = Txn::begin_capturing(db, true)?;
        let mut response = Reply::Simple("OK");
        let mut checkpoint = None;
        let abort = matches!(request, Request::Abort { .. });
        match request {
            Request::Begin { slot, target } => {
                if let Some(transfer) = state.moves.get(&slot) {
                    return Ok(
                        if transfer.proof.live
                            && transfer.proof.target == target
                            && matches!(
                                transfer.phase,
                                Phase::Copying | Phase::Sealed | Phase::Released
                            )
                        {
                            response
                        } else {
                            denied()
                        },
                    );
                }
                if state.moves.len() == transfer::MAX_TRANSFERS
                    || state.pending_transfer()
                    || topology.owner(slot).id != *id
                    || !topology.can_transfer(slot, &target)
                {
                    return Ok(denied());
                }
                let Some(version) = topology.version.checked_add(1) else {
                    return Ok(denied());
                };
                if topology.clone().transfer(slot, &target, version).is_err() {
                    return Ok(denied());
                }
                let token = match self
                    .begin_slot_transfer(id, &target, slot, version, true)
                    .await
                {
                    Ok(token) => token,
                    Err(reply) => return Ok(reply),
                };
                let position = match transaction_position(txn.raw()).await {
                    Ok(position) => position,
                    Err(error) => return position_or_offline(error),
                };
                let chunks = self.checkpoint_store.is_some().then_some(0);
                if chunks.is_some() {
                    txn.require_format(super::LIVE_CHUNKS_FORMAT_ID);
                    txn.require_format(crate::storage::CHUNK_FORMAT_ID);
                }
                state.moves.insert(
                    slot,
                    Transfer {
                        proof: Proof {
                            slot,
                            source: id.clone(),
                            target,
                            version,
                            id: token,
                            stream: position.stream.to_string(),
                            next: position.next,
                            live: true,
                        },
                        phase: Phase::Copying,
                        from: None,
                        chunks,
                        checkpoint: None,
                        delta_skip: 0,
                    },
                );
            }
            Request::Fence { slot, token, next } => {
                let Some(transfer) = state
                    .moves
                    .get_mut(&slot)
                    .filter(|transfer| transfer.proof.id == token && transfer.proof.live)
                else {
                    return Ok(denied());
                };
                if transfer.phase == Phase::Sealed && transfer.from == Some(next) {
                    let delta = txn
                        .raw()
                        .get(SEALED_DELTA)
                        .await?
                        .ok_or(StorageError::Format)?;
                    return Ok(Reply::bulk(transfer::encode(&transfer.proof, delta)?));
                }
                if transfer.phase != Phase::Copying || next < transfer.proof.next {
                    return Ok(denied());
                }
                if transfer.chunks.is_some() {
                    let tail = tokio::time::timeout(FINAL_BUDGET, async {
                        let snapshot = Snapshot::open(db, FINAL_BUDGET)
                            .await
                            .map_err(StorageError::from)?;
                        let from = transfer.proof.position(next)?;
                        export_delta(&snapshot, slot, from, 0, MAX_FINAL_LAG, true).await
                    })
                    .await;
                    let tail = match tail {
                        Ok(result) => result?,
                        Err(_) => Delta::Busy,
                    };
                    let Delta::Part { next: stop, image } = tail else {
                        return delta_reply(transfer.proof.clone(), tail);
                    };
                    transfer.proof.next = stop;
                    transfer.phase = Phase::Sealed;
                    transfer.from = Some(next);
                    response = Reply::bulk(transfer::encode(&transfer.proof, image.clone())?);
                    txn.put_cluster_record(&SEALED_DELTA, image)?;
                } else {
                    // Only this small tail runs in the ordered engine. The fence
                    // and its retryable tail commit together before admitting writes.
                    let tail = tokio::time::timeout(FINAL_BUDGET, async {
                        let snapshot = Snapshot::open(db, FINAL_BUDGET).await?;
                        let from = transfer.proof.position(next)?;
                        let image = live_image(&snapshot, slot, Some((from, MAX_FINAL_LAG))).await;
                        Ok::<_, LiveImageError>((snapshot.next(), image))
                    })
                    .await;
                    let (position, delta) = match tail {
                        Ok(Ok((position, Ok(delta)))) => (position, delta),
                        Ok(Err(LiveImageError::Image(SlotImageError::Storage(error))))
                        | Ok(Ok((_, Err(LiveImageError::Image(SlotImageError::Storage(error)))))) =>
                        {
                            return Err(error);
                        }
                        _ => return Ok(Reply::bulk(Bytes::from_static(RESTART))),
                    };
                    transfer.proof.next = position.next;
                    transfer.phase = Phase::Sealed;
                    transfer.from = Some(next);
                    response = Reply::bulk(transfer::encode(&transfer.proof, delta.clone())?);
                    txn.put_cluster_record(&SEALED_DELTA, delta)?;
                }
            }
            Request::Store {
                proof,
                image,
                previous,
                final_image,
            } => {
                if !proof.live
                    || !proof.valid(proof.slot)
                    || proof.target != *id
                    || topology.owner(proof.slot).id != proof.source
                    || topology.version.checked_add(1) != Some(proof.version)
                    || !topology.can_transfer(proof.slot, id)
                {
                    return Ok(denied());
                }
                if let Some(existing) = state.moves.get(&proof.slot) {
                    if existing.chunks.is_some()
                        || existing.phase != Phase::CatchingUp
                        || !existing.proof.same_move(&proof)
                        || Some(existing.proof.next) != previous
                        || proof.next < existing.proof.next
                    {
                        return Ok(denied());
                    }
                } else if previous.is_some()
                    || final_image
                    || state.pending_transfer()
                    || state.moves.len() == transfer::MAX_TRANSFERS
                    || !txn.slot_empty(proof.slot).await?
                {
                    return Ok(denied());
                }
                let phase = if final_image {
                    let mut validated = Txn::begin(db)?;
                    if let Err(error) = validated.install_slot(proof.slot, image.clone()).await {
                        if matches!(error, StorageError::Format) {
                            return Ok(denied());
                        }
                        return Err(error);
                    }
                    txn.delete_cluster_record(&CATCH_IMAGE)?;
                    txn.put_cluster_record(&transfer::PREPARED_IMAGE, image)?;
                    Phase::Prepared
                } else {
                    txn.put_cluster_record(&CATCH_IMAGE, image)?;
                    Phase::CatchingUp
                };
                state.moves.insert(
                    proof.slot,
                    Transfer {
                        proof,
                        phase,
                        from: None,
                        chunks: None,
                        checkpoint: None,
                        delta_skip: 0,
                    },
                );
            }
            Request::InstallDelta {
                proof,
                previous,
                image,
            } => {
                let Some(transfer) = state.moves.get_mut(&proof.slot).filter(|transfer| {
                    transfer.phase == Phase::CatchingUp
                        && transfer.chunks.is_some()
                        && transfer.proof.same_move(&proof)
                        && (transfer.proof.next, transfer.delta_skip) == previous
                        && proof.next >= previous.0
                }) else {
                    return Ok(denied());
                };
                let mut hidden = txn
                    .hidden_slot(proof.slot)
                    .await?
                    .filter(|hidden| !hidden.reclaim)
                    .ok_or(StorageError::Format)?;
                let Some((kind, skip)) = delta_progress(&image) else {
                    return Ok(denied());
                };
                if (proof.next, skip) < previous || kind == MORE && (proof.next, skip) == previous {
                    return Ok(denied());
                }
                let ready = txn
                    .apply_slot_delta(proof.slot, image, &mut hidden.counts)
                    .await?;
                txn.set_hidden_slot(hidden)?;
                transfer.proof = proof;
                transfer.delta_skip = skip;
                if ready {
                    transfer.phase = Phase::Prepared;
                }
            }
            Request::Abort { slot, token } | Request::Discard { slot, token } => {
                if abort && self.allows_supervised_transfers() {
                    if topology.owner(slot).id != *id {
                        return Ok(denied());
                    }
                    if let Err(reply) = self.begin_slot_abort(slot, &token).await {
                        return Ok(reply);
                    }
                }
                let Some(transfer) = state
                    .moves
                    .get(&slot)
                    .filter(|transfer| transfer.proof.id == token)
                else {
                    return Ok(response);
                };
                if !transfer.proof.live {
                    return Ok(denied());
                }
                if transfer.chunks.is_some() && abort {
                    Self::clear_chunk_export(&txn)?;
                    checkpoint = Some((transfer.proof.id.clone(), transfer.checkpoint));
                }
                match (abort, transfer.phase) {
                    (true, Phase::Copying) => {}
                    (true, Phase::Sealed) => txn.delete_cluster_record(&SEALED_DELTA)?,
                    (false, Phase::CatchingUp) => txn.delete_cluster_record(&CATCH_IMAGE)?,
                    (false, Phase::Prepared) => {
                        txn.delete_cluster_record(&transfer::PREPARED_IMAGE)?
                    }
                    _ => return Ok(denied()),
                }
                state.moves.remove(&slot);
            }
        }
        txn.require_format(super::TRANSFER_FORMAT_ID);
        txn.require_format(FORMAT_ID);
        super::stage(&txn, &state)?;
        let sequence = txn.commit_at(now).await?;
        crate::wait_durable(db.subscribe(), sequence, crate::engine::WORK_BUDGET).await?;
        self.replace_state(state);
        if let Some((transfer, id)) = checkpoint {
            self.remove_copy_checkpoint(transfer, id);
        }
        Ok(response)
    }
}

async fn ordered(engine: &Engine, request: Request, size: usize) -> Option<Reply> {
    engine
        .execute(
            Job::Cluster(crate::command::cluster::Request::Live(request)),
            size,
        )
        .await
}

enum Batch {
    Image(Proof, Bytes),
    Restart,
}

impl Batch {
    fn decode(bytes: Bytes) -> Result<Self, &'static str> {
        match bytes.as_ref() {
            RESTART => Ok(Self::Restart),
            _ => transfer::decode(bytes).map(|(proof, bytes)| Self::Image(proof, bytes)),
        }
    }
}

impl Cluster {
    pub(crate) async fn live_import(
        &self,
        engine: &Engine,
        slot: u16,
        source: String,
        mode: ImportMode,
    ) -> Option<Reply> {
        let Ok(_permit) = self.importing.try_lock() else {
            return Some(retry());
        };
        let (local, endpoint, existing) = match self.import_plan(slot, &source) {
            Ok(plan) => plan,
            Err(reply) => return Some(reply),
        };
        let Some(replication) = engine.replication.as_deref() else {
            return Some(tls_required());
        };
        if existing
            .as_ref()
            .is_none_or(|transfer| transfer.chunks.is_some())
        {
            match self
                .import_live_chunks(
                    engine,
                    slot,
                    (&local, endpoint, &source),
                    existing.clone(),
                    mode,
                )
                .await?
            {
                LiveImport::Reply(reply) => return Some(reply),
                LiveImport::Legacy => {}
            }
        }
        let prepare_only = mode == ImportMode::Prepare;
        let abort = mode == ImportMode::Abort;
        if mode == ImportMode::Step {
            return Some(Reply::error(
                "ERR step requires a chunked live slot transfer",
            ));
        }
        let slot_text = slot.to_string();
        let mut staged = match existing.as_ref() {
            Some(transfer) if !transfer.proof.live => return Some(denied()),
            Some(transfer) if abort => {
                return self.abort_import(engine, endpoint, &transfer.proof).await;
            }
            None if abort => return Some(Reply::Simple("OK")),
            Some(transfer) if transfer.phase == Phase::Active => return Some(Reply::Simple("OK")),
            Some(transfer) if transfer.phase == Phase::Prepared => {
                if prepare_only {
                    return Some(Reply::Simple("OK"));
                }
                return self
                    .activate_live(engine, endpoint, transfer.proof.clone())
                    .await;
            }
            Some(transfer) if transfer.phase == Phase::CatchingUp => {
                let db = self.db.upgrade()?;
                match Txn::begin(&db) {
                    Ok(txn) => match txn.raw().get(CATCH_IMAGE).await {
                        Ok(Some(image)) => Some((transfer.proof.clone(), image)),
                        _ => return Some(denied()),
                    },
                    Err(_) => return Some(denied()),
                }
            }
            Some(_) => return Some(denied()),
            None => None,
        };
        let mut recopy = staged.is_none();
        for _ in 0..MAX_COPY_ROUNDS {
            let old = staged.as_ref().map(|(proof, _)| proof);
            // First try the fence with the saved cursor. This also retrieves
            // the durable tail when the source fenced before its reply was lost.
            let mut final_image = false;
            let batch = if recopy {
                replication
                    .slot_request(
                        endpoint,
                        &source,
                        &[
                            b"CLUSTERX",
                            b"SLOTLIVECOPY",
                            slot_text.as_bytes(),
                            local.as_bytes(),
                        ],
                        true,
                    )
                    .await
                    .and_then(Batch::decode)
            } else {
                let proof = old?;
                let cursor = proof.next.to_string();
                if !prepare_only {
                    let args = [
                        b"CLUSTERX".as_slice(),
                        b"SLOTLIVEFENCE",
                        slot_text.as_bytes(),
                        proof.id.as_bytes(),
                        cursor.as_bytes(),
                    ];
                    match replication
                        .slot_request(endpoint, &source, &args, true)
                        .await
                        .and_then(Batch::decode)
                    {
                        Ok(batch @ Batch::Image(..)) => {
                            final_image = true;
                            Ok(batch)
                        }
                        Ok(Batch::Restart) => {
                            let args = [
                                b"CLUSTERX".as_slice(),
                                b"SLOTLIVECATCH",
                                slot_text.as_bytes(),
                                proof.id.as_bytes(),
                                cursor.as_bytes(),
                            ];
                            replication
                                .slot_request(endpoint, &source, &args, true)
                                .await
                                .and_then(Batch::decode)
                        }
                        Err(error) => Err(error),
                    }
                } else {
                    let args = [
                        b"CLUSTERX".as_slice(),
                        b"SLOTLIVECATCH",
                        slot_text.as_bytes(),
                        proof.id.as_bytes(),
                        cursor.as_bytes(),
                    ];
                    replication
                        .slot_request(endpoint, &source, &args, true)
                        .await
                        .and_then(Batch::decode)
                }
            };
            let (proof, bytes) = match batch {
                Ok(Batch::Image(proof, bytes))
                    if proof.valid(slot)
                        && proof.live
                        && proof.source == source
                        && proof.target == local
                        && old
                            .is_none_or(|old| old.same_move(&proof) && proof.next >= old.next) =>
                {
                    (proof, bytes)
                }
                Ok(Batch::Restart) => {
                    recopy = true;
                    continue;
                }
                Ok(Batch::Image(..)) => return Some(denied()),
                Err(error) => return Some(Reply::error(format!("ERR {error}"))),
            };
            if bytes.is_empty() {
                return self.abort_limited(engine, endpoint, &proof).await;
            }
            let image = if recopy {
                bytes
            } else {
                let (_, base) = staged.as_ref()?;
                match patch_image(base.clone(), bytes) {
                    Ok(image) => image,
                    Err(SlotImageError::Limit) => {
                        return self.abort_limited(engine, endpoint, &proof).await;
                    }
                    Err(SlotImageError::Storage(_)) => return Some(denied()),
                }
            };
            let previous = old.map(|proof| proof.next);
            let size = image.len() + transfer::MAX_PROOF;
            let reply = ordered(
                engine,
                Request::Store {
                    proof: proof.clone(),
                    image: image.clone(),
                    previous,
                    final_image,
                },
                size,
            )
            .await?;
            if reply != Reply::Simple("OK") {
                return Some(reply);
            }
            if final_image {
                return self.activate_live(engine, endpoint, proof).await;
            }
            if prepare_only {
                return Some(reply);
            }
            staged = Some((proof, image));
            recopy = false;
        }
        if let Some((proof, _)) = staged {
            return self.abort_limited(engine, endpoint, &proof).await;
        }
        Some(limit_reply())
    }

    async fn activate_live(
        &self,
        engine: &Engine,
        endpoint: std::net::SocketAddr,
        proof: Proof,
    ) -> Option<Reply> {
        let replication = engine.replication.as_deref()?;
        let slot = proof.slot.to_string();
        if let Err(error) = replication
            .slot_request(
                endpoint,
                &proof.source,
                &[
                    b"CLUSTERX",
                    b"SLOTRELEASE",
                    slot.as_bytes(),
                    proof.id.as_bytes(),
                ],
                false,
            )
            .await
        {
            return Some(Reply::error(format!("ERR {error}")));
        }
        engine
            .execute(
                Job::Cluster(crate::command::cluster::Request::Transfer(
                    transfer::Request::Activate(proof),
                )),
                transfer::MAX_PROOF,
            )
            .await
    }

    async fn abort_import(
        &self,
        engine: &Engine,
        endpoint: std::net::SocketAddr,
        proof: &Proof,
    ) -> Option<Reply> {
        let replication = engine.replication.as_deref()?;
        let slot = proof.slot;
        let slot_text = slot.to_string();
        if let Err(error) = replication
            .slot_request(
                endpoint,
                &proof.source,
                &[
                    b"CLUSTERX",
                    b"ABORT",
                    slot_text.as_bytes(),
                    proof.id.as_bytes(),
                ],
                false,
            )
            .await
        {
            return Some(Reply::error(format!("ERR {error}")));
        }
        ordered(
            engine,
            Request::Discard {
                slot,
                token: proof.id.clone(),
            },
            transfer::MAX_PROOF,
        )
        .await
    }

    async fn abort_limited(
        &self,
        engine: &Engine,
        endpoint: std::net::SocketAddr,
        proof: &Proof,
    ) -> Option<Reply> {
        let reply = self.abort_import(engine, endpoint, proof).await?;
        Some(if reply == Reply::Simple("OK") {
            limit_reply()
        } else {
            reply
        })
    }
}

fn limit_reply() -> Reply {
    Reply::error("ERR live slot transfer could not converge within its work limit")
}
