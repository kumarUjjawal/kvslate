use std::net::SocketAddr;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::engine::{Engine, Job};
use crate::replication::Replication;
use crate::resp::Reply;
use crate::storage::{SlotImageError, StorageError, Txn};

use super::{Cluster, SLOT_COUNT, State, valid_id};

pub(crate) const FORMAT_ID: u8 = 19;
pub(super) const MAX_TRANSFERS: usize = 64;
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
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Transfer {
    pub(super) proof: Proof,
    pub(super) phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) from: Option<u64>,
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

pub(crate) enum Request {
    Seal { slot: u16, target: String },
    Fetch { slot: u16, target: String },
    Release { slot: u16, id: String },
    Status(u16),
    Ready { slot: u16, id: String },
    Stage { proof: Proof, image: Bytes },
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
                Phase::Sealed | Phase::Prepared | Phase::Copying | Phase::CatchingUp
            )
        })
    }

    pub(super) fn transfer_state_valid(&self) -> bool {
        self.moves.len() <= MAX_TRANSFERS
            && self.moves.iter().all(|(&slot, transfer)| {
                transfer.proof.valid(slot)
                    && self.id.as_ref()
                        == Some(match transfer.phase {
                            Phase::Copying | Phase::Sealed | Phase::Released => {
                                &transfer.proof.source
                            }
                            Phase::CatchingUp | Phase::Prepared | Phase::Active => {
                                &transfer.proof.target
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
        match request {
            Request::Seal { slot, target } => {
                if let Some(transfer) = state.moves.get(&slot) {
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
                if state.moves.len() == MAX_TRANSFERS
                    || state.moves.values().any(|transfer| {
                        matches!(
                            transfer.phase,
                            Phase::Sealed | Phase::Prepared | Phase::Copying | Phase::CatchingUp
                        )
                    })
                    || topology.owner(slot).id != *id
                    || !topology.can_transfer(slot, &target)
                {
                    return Ok(denied());
                }
                let Some(version) = topology.version.checked_add(1) else {
                    return Ok(denied());
                };
                match txn.export_slot(slot).await {
                    Ok(_) => {}
                    Err(SlotImageError::Limit) => return Ok(limit()),
                    Err(SlotImageError::Storage(error)) => return Err(error),
                }
                let mut route = topology.clone();
                if route.transfer(slot, &target, version).is_err() {
                    return Ok(denied());
                }
                let position = crate::changes::transaction_position(txn.raw()).await?;
                state.moves.insert(
                    slot,
                    Transfer {
                        phase: Phase::Sealed,
                        from: None,
                        proof: Proof {
                            slot,
                            source: id.clone(),
                            target,
                            version,
                            id: Uuid::new_v4().to_string(),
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
                let image = match txn.export_slot(slot).await {
                    Ok(image) => image,
                    Err(SlotImageError::Limit) => return Ok(limit()),
                    Err(SlotImageError::Storage(error)) => return Err(error),
                };
                return Ok(Reply::bulk(encode(&transfer.proof, image)?));
            }
            Request::Ready { slot, id } => {
                return Ok(
                    if state.moves.get(&slot).is_some_and(|transfer| {
                        transfer.proof.id == id
                            && matches!(transfer.phase, Phase::Prepared | Phase::Active)
                    }) {
                        Reply::Simple("OK")
                    } else {
                        denied()
                    },
                );
            }
            Request::Status(slot) => {
                return Ok(state
                    .moves
                    .get(&slot)
                    .map_or(Reply::Bulk(None), |transfer| {
                        Reply::Array(vec![
                            Reply::bulk(transfer.phase.name()),
                            Reply::bulk(transfer.proof.id.clone()),
                            Reply::Integer(transfer.proof.version),
                            Reply::bulk(transfer.proof.stream.clone()),
                            Reply::bulk(transfer.proof.next.to_string()),
                        ])
                    }));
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
                    || state.moves.values().any(|transfer| {
                        matches!(
                            transfer.phase,
                            Phase::Sealed | Phase::Prepared | Phase::Copying | Phase::CatchingUp
                        )
                    })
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
                        proof,
                    },
                );
            }
            Request::Release { slot, id: token } => {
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
                txn.remove_slot(slot).await?;
                if transfer.proof.live {
                    txn.delete_cluster_record(&super::live::SEALED_DELTA)?;
                    transfer.from = None;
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
                let image = txn
                    .raw()
                    .get(PREPARED_IMAGE)
                    .await?
                    .ok_or(StorageError::Format)?;
                txn.install_slot(proof.slot, image).await?;
                txn.delete_cluster_record(&PREPARED_IMAGE)?;
                topology.transfer(proof.slot, id, proof.version)?;
                transfer.phase = Phase::Active;
            }
        }
        txn.require_format(FORMAT_ID);
        super::stage(&txn, &state)?;
        let sequence = txn.commit_at(now).await?;
        crate::wait_durable(db.subscribe(), sequence, crate::engine::WORK_BUDGET).await?;
        *self.state.write().unwrap() = state;
        Ok(Reply::Simple("OK"))
    }

    pub(super) fn import_plan(
        &self,
        slot: u16,
        source: &str,
    ) -> Result<(String, SocketAddr, Option<Transfer>), Reply> {
        let state = self.state.read().unwrap();
        let (Some(id), Some(topology)) = (&state.id, &state.topology) else {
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
        let peer = {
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
            state
                .topology
                .as_ref()
                .and_then(|map| map.node(&transfer.proof.target))
                .cloned()
        };
        let (Some(peer), Some(replication)) = (peer, engine.replication.as_ref()) else {
            return Some(denied());
        };
        let slot_text = slot.to_string();
        if let Err(error) = replication
            .slot_request(
                peer.endpoint,
                &peer.id,
                &[
                    b"CLUSTERX",
                    b"SLOTREADY",
                    slot_text.as_bytes(),
                    token.as_bytes(),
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
                    Request::Release { slot, id: token },
                )),
                size,
            )
            .await
    }

    pub(crate) async fn import(
        &self,
        engine: &Engine,
        slot: u16,
        source: String,
        prepare_only: bool,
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
        let slot_text = slot.to_string();
        let proof = if let Some(transfer) = existing {
            if transfer.proof.live {
                return Some(denied());
            }
            match transfer.phase {
                Phase::Active => return Some(Reply::Simple("OK")),
                Phase::Prepared => transfer.proof,
                _ => return Some(denied()),
            }
        } else {
            let response = replication
                .slot_request(
                    endpoint,
                    &source,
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
                Err(error) => return Some(Reply::error(format!("ERR {error}"))),
            };
            if proof.slot != slot || proof.source != source || proof.target != local {
                return Some(denied());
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
                return Some(reply);
            }
            proof
        };
        if prepare_only {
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
