use std::net::SocketAddr;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::engine::{Engine, Job};
use crate::replication::Replication;
use crate::resp::Reply;
use crate::storage::{CHUNK_FORMAT_ID, SlotCounts, SlotImageError, StorageError, Txn};

mod chunks;
pub(crate) use chunks::Fetch;
pub(crate) use chunks::LIVE_CHUNKS_FORMAT_ID;
use chunks::Pull;
pub(super) use chunks::{CheckpointStore, CheckpointWork, Pull as ChunkPull, encode_chunk_reply};

use super::{Cluster, SLOT_COUNT, State, valid_id};

pub(crate) const FORMAT_ID: u8 = 19;
pub(crate) const MAX_TRANSFERS: usize = 64;
pub(super) const MAX_PROOF: usize = 1024;
pub(super) const PREPARED_IMAGE: [u8; 2] = [0x52, 1];

#[derive(Clone, Eq, PartialEq, Deserialize, Serialize)]
pub(crate) struct Proof {
    pub(super) slot: u16,
    pub(super) source: String,
    pub(super) target: String,
    pub(super) version: i64,
    pub(super) id: String,
    pub(super) stream: String,
    pub(super) next: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub(super) live: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl Proof {
    pub(super) fn valid(&self, slot: u16) -> bool {
        self.slot == slot
            && (self.slot as usize) < SLOT_COUNT
            && valid_id(&self.source)
            && valid_id(&self.target)
            && self.source != self.target
            && self.version >= 0
            && Uuid::parse_str(&self.id).is_ok()
            && Uuid::parse_str(&self.stream).is_ok()
            && self.next > 0
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Deserialize, Serialize)]
pub(super) enum Phase {
    Sealed,
    Prepared,
    Released,
    Active,
    Copying,
    CatchingUp,
    Receiving,
    Cancelled,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Sealed => "sealed",
            Self::Prepared => "prepared",
            Self::Released => "released",
            Self::Active => "active",
            Self::Copying => "copying",
            Self::CatchingUp => "catching-up",
            Self::Receiving => "receiving",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Transfer {
    pub(super) proof: Proof,
    pub(super) phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) from: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) chunks: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) checkpoint: Option<Uuid>,
    #[serde(default, skip_serializing_if = "skip_is_zero")]
    pub(super) delta_skip: u32,
}

impl Transfer {
    pub(super) fn retry(&self) -> Reply {
        if self.proof.live {
            super::live::retry()
        } else {
            retry()
        }
    }
}

fn skip_is_zero(skip: &u32) -> bool {
    *skip == 0
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum ImportMode {
    Copy,
    Prepare,
    Abort,
    Step,
}

pub(crate) enum Request {
    Seal {
        slot: u16,
        target: String,
    },
    Fetch {
        slot: u16,
        target: String,
    },
    Release {
        slot: u16,
        id: String,
        counts: Option<SlotCounts>,
    },
    Status {
        slot: u16,
        progress: bool,
    },
    Ready {
        slot: u16,
        id: String,
        chunked: bool,
    },
    Advance(chunks::Advance),
    CancelSource {
        slot: u16,
        id: String,
    },
    DiscardChunks(Proof),
    StageChunk(chunks::StageChunk),
    Stage {
        proof: Proof,
        image: Bytes,
    },
    Activate(Proof),
}

pub(crate) fn retry() -> Reply {
    Reply::error("TRYAGAIN Cluster slot is undergoing an offline transfer")
}

pub(super) fn denied() -> Reply {
    Reply::error("ERR cluster slot transfer conflicts with the topology or durable transfer")
}

fn limit() -> Reply {
    Reply::error("ERR offline cluster slot exceeds the transfer work limit")
}

impl State {
    pub(super) fn pending_transfer(&self) -> bool {
        self.pending_move().is_some()
    }

    pub(super) fn pending_move(&self) -> Option<&Transfer> {
        self.moves.values().find(|transfer| {
            matches!(
                transfer.phase,
                Phase::Sealed
                    | Phase::Prepared
                    | Phase::Copying
                    | Phase::CatchingUp
                    | Phase::Receiving
            )
        })
    }

    pub(super) fn transfer_state_valid(&self) -> bool {
        self.moves.len() <= MAX_TRANSFERS
            && self.moves.iter().all(|(&slot, transfer)| {
                transfer.proof.valid(slot)
                    && self.id.as_ref().is_some_and(|id| match transfer.phase {
                        Phase::Copying | Phase::Sealed | Phase::Released => {
                            *id == transfer.proof.source
                        }
                        Phase::CatchingUp | Phase::Prepared | Phase::Active | Phase::Receiving => {
                            *id == transfer.proof.target
                        }
                        Phase::Cancelled => {
                            *id == transfer.proof.source || *id == transfer.proof.target
                        }
                    })
            })
    }
}

impl Cluster {
    pub(super) async fn transfer(
        &self,
        db: &slatedb::Db,
        request: Request,
        now: i64,
        replication: Option<&Replication>,
    ) -> Result<Reply, StorageError> {
        let Some(repl) = replication else {
            return Ok(Reply::error(
                "ERR offline slot transfer requires TLS replication",
            ));
        };
        if !repl.writable() {
            return Ok(repl.readonly());
        }
        let mut state = self.state.read().unwrap().clone();
        state.reconcile_ownership();
        let pending = state.pending_transfer();
        let (Some(id), Some(topology)) = (&state.id, &mut state.topology) else {
            return Ok(denied());
        };
        let Some(local) = topology.node(id) else {
            return Err(StorageError::Format);
        };
        if local.parent.is_some() {
            return Ok(denied());
        }
        let mut txn = Txn::begin_capturing(db, true)?;
        let mut checkpoint = None;
        match request {
            Request::Seal { slot, target } => {
                if let Some(transfer) = state
                    .moves
                    .get(&slot)
                    .filter(|transfer| transfer.phase != Phase::Cancelled)
                {
                    return Ok(
                        if transfer.proof.target == target
                            && matches!(transfer.phase, Phase::Sealed | Phase::Released)
                        {
                            Reply::Simple("OK")
                        } else {
                            denied()
                        },
                    );
                }
                if state.moves.len() == MAX_TRANSFERS && !state.moves.contains_key(&slot)
                    || pending
                    || topology.owner(slot).id != *id
                    || !topology.can_transfer(slot, &target)
                {
                    return Ok(denied());
                }
                let Some(version) = topology.version.checked_add(1) else {
                    return Ok(denied());
                };
                let mut route = topology.clone();
                if route.transfer(slot, &target, version).is_err() {
                    return Ok(denied());
                }
                let token = match self
                    .begin_slot_transfer(id, &target, slot, version, false)
                    .await
                {
                    Ok(token) => token,
                    Err(reply) => return Ok(reply),
                };
                let position = crate::changes::transaction_position(txn.raw()).await?;
                txn.require_format(CHUNK_FORMAT_ID);
                state.moves.insert(
                    slot,
                    Transfer {
                        phase: Phase::Sealed,
                        from: None,
                        chunks: Some(0),
                        checkpoint: None,
                        delta_skip: 0,
                        proof: Proof {
                            slot,
                            source: id.clone(),
                            target,
                            version,
                            id: token,
                            stream: position.stream.to_string(),
                            next: position.next,
                            live: false,
                        },
                    },
                );
            }
            Request::Fetch { slot, target } => {
                let Some(transfer) = state.moves.get(&slot).filter(|transfer| {
                    transfer.phase == Phase::Sealed
                        && !transfer.proof.live
                        && transfer.proof.target == target
                }) else {
                    return Ok(denied());
                };
                if transfer.chunks.is_some() {
                    return Ok(Reply::error(
                        "ERR offline slot transfer requires SLOTFETCH2",
                    ));
                }
                let image = match txn.export_slot(slot).await {
                    Ok(image) => image,
                    Err(SlotImageError::Limit) => return Ok(limit()),
                    Err(SlotImageError::Storage(error)) => return Err(error),
                };
                return Ok(Reply::bulk(encode(&transfer.proof, image)?));
            }
            Request::Ready { slot, id, chunked } => {
                let Some(transfer) = state.moves.get(&slot).filter(|transfer| {
                    transfer.proof.id == id
                        && transfer.chunks.is_some() == chunked
                        && matches!(transfer.phase, Phase::Prepared | Phase::Active)
                }) else {
                    return Ok(denied());
                };
                if !chunked {
                    return Ok(Reply::Simple("OK"));
                }
                if transfer.phase != Phase::Prepared {
                    return Ok(denied());
                }
                let counts = txn
                    .hidden_slot(slot)
                    .await?
                    .filter(|hidden| !hidden.reclaim)
                    .ok_or(StorageError::Format)?
                    .counts;
                return Ok(Reply::bulk(counts.encode()));
            }
            Request::Advance(advance) => {
                if !Self::advance_chunk(&mut state, &txn, advance)? {
                    return Ok(denied());
                }
            }
            Request::StageChunk(chunk) => {
                let reply = Self::stage_chunk(&mut state, &mut txn, chunk).await?;
                if reply != Reply::Simple("OK") {
                    return Ok(reply);
                }
            }
            Request::Status { slot, progress } => {
                let transfer = state
                    .moves
                    .get(&slot)
                    .filter(|transfer| transfer.phase != Phase::Cancelled || !transfer.proof.live);
                if progress {
                    let Some(transfer) = transfer else {
                        return Ok(Reply::Bulk(None));
                    };
                    let staged = txn
                        .hidden_slot(slot)
                        .await?
                        .filter(|hidden| !hidden.reclaim);
                    return Ok(Reply::Array(vec![
                        Reply::bulk(transfer.phase.name()),
                        transfer
                            .chunks
                            .map_or(Reply::Bulk(None), |count| Reply::bulk(count.to_string())),
                        staged.map_or(Reply::Bulk(None), |hidden| {
                            Reply::Integer(hidden.counts.keys)
                        }),
                    ]));
                }
                return Ok(transfer.map_or(Reply::Bulk(None), |transfer| {
                    Reply::Array(vec![
                        Reply::bulk(transfer.phase.name()),
                        Reply::bulk(transfer.proof.id.clone()),
                        Reply::Integer(transfer.proof.version),
                        Reply::bulk(transfer.proof.stream.clone()),
                        Reply::bulk(transfer.proof.next.to_string()),
                    ])
                }));
            }
            Request::CancelSource { slot, id: token } => {
                if topology.owner(slot).id != *id {
                    return Ok(denied());
                }
                if let Err(reply) = self.begin_slot_abort(slot, &token).await {
                    return Ok(reply);
                }
                let Some(transfer) = state
                    .moves
                    .get_mut(&slot)
                    .filter(|transfer| transfer.proof.id == token)
                else {
                    return Ok(Reply::Simple("OK"));
                };
                if transfer.phase == Phase::Cancelled {
                    return Ok(Reply::Simple("OK"));
                }
                if transfer.proof.live || transfer.phase != Phase::Sealed {
                    return Ok(denied());
                }
                if transfer.chunks.is_some() {
                    Self::clear_chunk_export(&txn)?;
                }
                txn.require_format(CHUNK_FORMAT_ID);
                transfer.phase = Phase::Cancelled;
            }
            Request::DiscardChunks(proof) => {
                let Some(transfer) = state
                    .moves
                    .get_mut(&proof.slot)
                    .filter(|transfer| transfer.proof == proof)
                else {
                    return Ok(denied());
                };
                if transfer.phase == Phase::Cancelled {
                    return Ok(Reply::Simple("OK"));
                }
                if !matches!(
                    transfer.phase,
                    Phase::Receiving | Phase::CatchingUp | Phase::Prepared
                ) {
                    return Ok(denied());
                }
                if transfer.chunks.is_some() {
                    let mut hidden = txn
                        .hidden_slot(proof.slot)
                        .await?
                        .ok_or(StorageError::Format)?;
                    hidden.reclaim = true;
                    txn.set_hidden_slot(hidden)?;
                    txn.reclaim_hidden_slot().await?;
                } else {
                    txn.delete_cluster_record(&PREPARED_IMAGE)?;
                }
                txn.require_format(CHUNK_FORMAT_ID);
                transfer.phase = Phase::Cancelled;
            }
            Request::Stage { proof, image } => {
                if let Some(transfer) = state.moves.get(&proof.slot) {
                    return Ok(
                        if transfer.proof == proof
                            && matches!(transfer.phase, Phase::Prepared | Phase::Active)
                        {
                            Reply::Simple("OK")
                        } else {
                            denied()
                        },
                    );
                }
                if proof.live
                    || !proof.valid(proof.slot)
                    || state.moves.len() == MAX_TRANSFERS
                    || pending
                    || proof.target != *id
                    || topology.owner(proof.slot).id != proof.source
                    || topology.version.checked_add(1) != Some(proof.version)
                    || !topology.can_transfer(proof.slot, id)
                    || !txn.slot_empty(proof.slot).await?
                {
                    return Ok(denied());
                }
                // The source verifies topology before exporting. Also reject
                // malformed image bytes without committing the staging txn.
                let mut validated = Txn::begin(db)?;
                if let Err(error) = validated.install_slot(proof.slot, image.clone()).await {
                    if matches!(error, StorageError::Format) {
                        return Ok(Reply::error("ERR invalid offline slot image"));
                    }
                    return Err(error);
                }
                drop(validated);
                let mut route = topology.clone();
                if route.transfer(proof.slot, id, proof.version).is_err() {
                    return Ok(denied());
                }
                txn.put_cluster_record(&PREPARED_IMAGE, image)?;
                state.moves.insert(
                    proof.slot,
                    Transfer {
                        phase: Phase::Prepared,
                        from: None,
                        chunks: None,
                        checkpoint: None,
                        delta_skip: 0,
                        proof,
                    },
                );
            }
            Request::Release {
                slot,
                id: token,
                counts,
            } => {
                let Some(transfer) = state
                    .moves
                    .get_mut(&slot)
                    .filter(|transfer| transfer.proof.id == token)
                else {
                    return Ok(denied());
                };
                if transfer.phase == Phase::Released {
                    return Ok(Reply::Simple("OK"));
                }
                if transfer.phase != Phase::Sealed {
                    return Ok(denied());
                }
                if let Err(reply) = self.allow_slot_release(slot, &token).await {
                    return Ok(reply);
                }
                if let Some(counts) = counts {
                    if transfer.chunks.is_none()
                        || !Self::finish_chunk_export(&txn, slot, counts).await?
                    {
                        return Ok(denied());
                    }
                } else if transfer.chunks.is_none() {
                    txn.remove_slot(slot).await?;
                } else {
                    return Ok(denied());
                }
                if transfer.proof.live {
                    txn.delete_cluster_record(&super::live::SEALED_DELTA)?;
                    transfer.from = None;
                    checkpoint = Some((token.clone(), transfer.checkpoint.take()));
                }
                topology.transfer(slot, &transfer.proof.target, transfer.proof.version)?;
                transfer.phase = Phase::Released;
            }
            Request::Activate(proof) => {
                let Some(transfer) = state
                    .moves
                    .get_mut(&proof.slot)
                    .filter(|transfer| transfer.proof == proof)
                else {
                    return Ok(denied());
                };
                if transfer.phase == Phase::Active {
                    return Ok(Reply::Simple("OK"));
                }
                if transfer.phase != Phase::Prepared {
                    return Ok(denied());
                }
                if transfer.chunks.is_some() {
                    txn.reveal_slot(proof.slot)?;
                } else {
                    let image = txn
                        .raw()
                        .get(PREPARED_IMAGE)
                        .await?
                        .ok_or(StorageError::Format)?;
                    txn.install_slot(proof.slot, image).await?;
                    txn.delete_cluster_record(&PREPARED_IMAGE)?;
                }
                topology.transfer(proof.slot, id, proof.version)?;
                transfer.phase = Phase::Active;
            }
        }
        txn.require_format(FORMAT_ID);
        super::stage(&txn, &state)?;
        let sequence = txn.commit_at(now).await?;
        crate::wait_durable(db.subscribe(), sequence, crate::engine::WORK_BUDGET).await?;
        self.replace_state(state);
        if let Some((transfer, id)) = checkpoint {
            self.remove_copy_checkpoint(transfer, id);
        }
        Ok(Reply::Simple("OK"))
    }

    pub(super) fn import_plan(
        &self,
        slot: u16,
        source: &str,
    ) -> Result<(String, SocketAddr, Option<Transfer>), Reply> {
        let state = self.state.read().unwrap();
        let (Some(id), Some(topology)) = (&state.id, state.shown_topology()) else {
            return Err(denied());
        };
        let Some(peer) = topology.node(source).filter(|node| node.parent.is_none()) else {
            return Err(denied());
        };
        let transfer = state.moves.get(&slot).cloned();
        let expected = transfer
            .as_ref()
            .map_or(topology.owner(slot).id.as_str(), |transfer| {
                &transfer.proof.source
            });
        if source != expected || id == source {
            return Err(denied());
        }
        Ok((id.clone(), peer.endpoint, transfer))
    }

    pub(crate) async fn release(
        &self,
        engine: &Engine,
        slot: u16,
        token: String,
        size: usize,
    ) -> Option<Reply> {
        let (peer, chunked) = {
            let state = self.state.read().unwrap();
            let Some(transfer) = state
                .moves
                .get(&slot)
                .filter(|transfer| transfer.proof.id == token)
            else {
                return Some(denied());
            };
            if transfer.phase == Phase::Released {
                return Some(Reply::Simple("OK"));
            }
            (
                state
                    .shown_topology()
                    .and_then(|map| map.node(&transfer.proof.target))
                    .cloned(),
                transfer.chunks.is_some(),
            )
        };
        let (Some(peer), Some(replication)) = (peer, engine.replication.as_ref()) else {
            return Some(denied());
        };
        let slot_text = slot.to_string();
        let response = replication
            .slot_request(
                peer.endpoint,
                &peer.id,
                &[
                    b"CLUSTERX",
                    if chunked { b"SLOTREADY2" } else { b"SLOTREADY" },
                    slot_text.as_bytes(),
                    token.as_bytes(),
                ],
                chunked,
            )
            .await;
        let counts = match response {
            Ok(bytes) if chunked => match SlotCounts::decode(&bytes) {
                Ok(counts) => Some(counts),
                Err(_) => return Some(denied()),
            },
            Ok(_) => None,
            Err(error) => return Some(Reply::error(format!("ERR {error}"))),
        };
        self.ordered_transfer(
            engine,
            Request::Release {
                slot,
                id: token,
                counts,
            },
            size,
        )
        .await
    }

    pub(crate) async fn import(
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
        let Some(replication) = &engine.replication else {
            return Some(Reply::error(
                "ERR offline slot transfer requires TLS replication",
            ));
        };
        if mode == ImportMode::Abort {
            let Some(transfer) = existing else {
                return Some(Reply::Simple("OK"));
            };
            if transfer.proof.live
                || !matches!(
                    transfer.phase,
                    Phase::Receiving | Phase::Prepared | Phase::Cancelled
                )
            {
                return Some(denied());
            }
            let slot_text = slot.to_string();
            if let Err(error) = replication
                .slot_request(
                    endpoint,
                    &source,
                    &[
                        b"CLUSTERX",
                        b"ABORT",
                        slot_text.as_bytes(),
                        transfer.proof.id.as_bytes(),
                    ],
                    false,
                )
                .await
            {
                return Some(Reply::error(format!("ERR {error}")));
            }
            return self
                .ordered_transfer(engine, Request::DiscardChunks(transfer.proof), MAX_PROOF)
                .await;
        }
        let existing = existing.filter(|transfer| transfer.phase != Phase::Cancelled);
        let slot_text = slot.to_string();
        let proof = match existing.as_ref() {
            Some(transfer) if transfer.proof.live => return Some(denied()),
            Some(transfer) if transfer.phase == Phase::Active => return Some(Reply::Simple("OK")),
            Some(transfer) if transfer.phase == Phase::Prepared => transfer.proof.clone(),
            Some(transfer) if transfer.phase != Phase::Receiving => return Some(denied()),
            _ => match self
                .pull_chunks(
                    engine,
                    slot,
                    (&local, endpoint, &source),
                    existing,
                    (false, mode == ImportMode::Step),
                )
                .await?
            {
                Ok(Pull::Prepared(proof)) => proof,
                Ok(Pull::Pending) => return Some(Reply::Simple("CONTINUE")),
                Ok(Pull::Restart(_) | Pull::Waiting) => return Some(denied()),
                Ok(Pull::Legacy) => match self
                    .pull_legacy(engine, slot, &local, endpoint, &source)
                    .await?
                {
                    Ok(proof) => proof,
                    Err(reply) => return Some(reply),
                },
                Err(reply) => return Some(reply),
            },
        };
        if mode == ImportMode::Prepare {
            return Some(Reply::Simple("OK"));
        }
        if let Err(error) = replication
            .slot_request(
                endpoint,
                &source,
                &[
                    b"CLUSTERX",
                    b"SLOTRELEASE",
                    slot_text.as_bytes(),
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
                    Request::Activate(proof),
                )),
                MAX_PROOF,
            )
            .await
    }
    async fn pull_legacy(
        &self,
        engine: &Engine,
        slot: u16,
        local: &str,
        endpoint: SocketAddr,
        source: &str,
    ) -> Option<Result<Proof, Reply>> {
        let replication = engine.replication.as_ref()?;
        let slot_text = slot.to_string();
        let response = replication
            .slot_request(
                endpoint,
                source,
                &[
                    b"CLUSTERX",
                    b"SLOTFETCH",
                    slot_text.as_bytes(),
                    local.as_bytes(),
                ],
                true,
            )
            .await;
        let (proof, image) = match response.and_then(decode) {
            Ok(data) => data,
            Err(error) => return Some(Err(Reply::error(format!("ERR {error}")))),
        };
        if proof.slot != slot || proof.source != source || proof.target != local {
            return Some(Err(denied()));
        }
        let size = image.len().saturating_add(MAX_PROOF);
        let reply = engine
            .execute(
                Job::Cluster(crate::command::cluster::Request::Transfer(Request::Stage {
                    proof: proof.clone(),
                    image,
                })),
                size,
            )
            .await?;
        if reply != Reply::Simple("OK") {
            return Some(Err(reply));
        }
        Some(Ok(proof))
    }
}

pub(super) fn encode(proof: &Proof, image: Bytes) -> Result<Bytes, StorageError> {
    let proof = serde_json::to_vec(proof).map_err(|_| StorageError::Format)?;
    if proof.len() > MAX_PROOF {
        return Err(StorageError::Format);
    }
    let mut result = BytesMut::with_capacity(4 + proof.len() + image.len());
    result.put_u32(proof.len() as u32);
    result.extend_from_slice(&proof);
    result.extend_from_slice(&image);
    Ok(result.freeze())
}

pub(super) fn decode(mut data: Bytes) -> Result<(Proof, Bytes), &'static str> {
    if data.remaining() < 4 {
        return Err("invalid slot transfer image");
    }
    let len = data.get_u32() as usize;
    if len > MAX_PROOF || len > data.remaining() {
        return Err("invalid slot transfer image");
    }
    let proof =
        serde_json::from_slice(&data.split_to(len)).map_err(|_| "invalid slot transfer image")?;
    Ok((proof, data))
}
