use super::*;

pub const SLOT_TRANSFER_BUSY: &str = "shard failover waits for an offline slot transfer or abort";

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct SlotPlan {
    pub(crate) slot: u16,
    pub(crate) id: Uuid,
    pub(crate) source: String,
    pub(crate) target: String,
    pub(crate) version: i64,
    pub(crate) live: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) aborting: bool,
}

impl SlotPlan {
    pub(crate) fn live_for(&self, id: &str) -> bool {
        self.live && (self.source == id || self.target == id)
    }

    fn same_request(&self, other: &Self) -> bool {
        self.slot == other.slot
            && self.source == other.source
            && self.target == other.target
            && self.version == other.version
            && self.live == other.live
    }
}

fn current_writer(cluster: &ClusterRecord, id: &str, ticket: Uuid) -> Result<()> {
    if cluster.retired {
        return Err("cluster failover profile is retired".into());
    }
    let shard = cluster
        .shards
        .get(id)
        .ok_or("unknown shard for slot transfer")?;
    if shard.pending.is_some()
        || !shard.route.acknowledged
        || shard.active.as_ref().is_none_or(|writer| {
            writer.ticket != Some(ticket) || shard.route.target != Some(writer.target)
        })
    {
        return Err("slot transfer needs the published writer invocation".into());
    }
    Ok(())
}

impl Journal {
    pub async fn probe_assignment(
        &self,
        config: &Config,
        prior: Option<(i64, Option<Uuid>)>,
    ) -> Result<Option<((i64, Option<Uuid>), String)>> {
        if !self.shared {
            return Ok(None);
        }
        let (_, Some(view)) = self
            .cluster_view()
            .await?
            .ok_or("missing shared failover journal")?
        else {
            return Err("missing shared topology publication".into());
        };
        let stamp = (view.version, view.reserved.as_ref().map(|plan| plan.id));
        if prior == Some(stamp) {
            return Ok(None);
        }
        let shard = config.shard.as_ref().ok_or("missing supervised shard")?;
        let probe = shard.projected_probe_key(
            &config.deployment,
            &view.moves,
            view.reserved.as_ref().map(|plan| plan.slot),
        )?;
        Ok(Some((stamp, probe)))
    }

    pub(crate) async fn reserve_slot(&self, ticket: Uuid, plan: SlotPlan) -> Result<SlotPlan> {
        let id = self
            .shard
            .as_deref()
            .ok_or("slot reservation needs a supervised shard")?;
        self.edit_cluster(|cluster| {
            current_writer(cluster, id, ticket)?;
            if id != plan.source || !cluster.shards.contains_key(&plan.target) {
                return Err("slot reservation conflicts with supervised primaries".into());
            }
            if let Some(current) = &cluster.slot_transfer {
                if !current.aborting && current.same_request(&plan) {
                    return Ok((current.clone(), false));
                }
                return Err("another cluster slot transfer is in progress".into());
            }
            if cluster
                .shards
                .values()
                .any(|shard| shard.active.is_none() || shard.pending.is_some() || shard.planned)
            {
                return Err("slot transfer waits for all primary handoffs to finish".into());
            }
            if cluster
                .slot_moves
                .iter()
                .any(|move_| move_.slot == plan.slot)
                || cluster
                    .slot_moves
                    .last()
                    .is_some_and(|move_| move_.version.checked_add(1) != Some(plan.version))
            {
                return Err(
                    "slot reservation conflicts with the published ownership version".into(),
                );
            }
            cluster
                .topology_version
                .checked_add(1)
                .ok_or("cluster topology version exhausted")?;
            cluster.slot_transfer = Some(plan.clone());
            Ok((plan.clone(), true))
        })
        .await
    }

    pub(crate) async fn publish_slot(&self, ticket: Uuid, slot: u16, token: Uuid) -> Result<()> {
        let id = self
            .shard
            .as_deref()
            .ok_or("slot publication needs a supervised shard")?;
        self.edit_cluster(|cluster| {
            current_writer(cluster, id, ticket)?;
            if cluster
                .slot_moves
                .iter()
                .any(|move_| move_.slot == slot && move_.id == token && move_.target == id)
            {
                return Ok(((), false));
            }
            let Some(move_) = cluster.slot_transfer.take().filter(|move_| {
                move_.slot == slot && move_.id == token && move_.target == id && !move_.aborting
            }) else {
                return Err("slot activation does not match the reserved transfer".into());
            };
            cluster.topology_version = cluster
                .topology_version
                .checked_add(1)
                .ok_or("cluster topology version exhausted")?;
            cluster.slot_moves.push(move_);
            Ok(((), true))
        })
        .await
    }

    pub(crate) async fn slot_plan(&self) -> Result<Option<SlotPlan>> {
        let (_, Some(view)) = self
            .cluster_view()
            .await?
            .ok_or("missing shared failover journal")?
        else {
            return Err("missing shared topology publication".into());
        };
        Ok(view.reserved)
    }

    pub(crate) async fn resumable_transfer(&self) -> Result<Option<Uuid>> {
        let Some(id) = self.shard.as_deref() else {
            return Ok(None);
        };
        Ok(self
            .slot_plan()
            .await?
            .filter(|plan| plan.live_for(id))
            .map(|plan| plan.id))
    }

    pub(crate) async fn start_slot_abort(
        &self,
        ticket: Uuid,
        slot: u16,
        token: Uuid,
    ) -> Result<()> {
        let id = self
            .shard
            .as_deref()
            .ok_or("slot abort needs the source writer")?;
        self.edit_cluster(|cluster| {
            current_writer(cluster, id, ticket)?;
            let plan = cluster
                .slot_transfer
                .as_mut()
                .filter(|plan| plan.slot == slot && plan.id == token && plan.source == id)
                .ok_or("slot abort does not match the reserved transfer")?;
            if plan.aborting {
                return Ok(((), false));
            }
            if cluster
                .shards
                .get(&plan.target)
                .is_none_or(|target| target.pending.is_some() || target.planned)
            {
                return Err("slot abort waits for the target primary handoff to finish".into());
            }
            plan.aborting = true;
            Ok(((), true))
        })
        .await
    }

    pub(crate) async fn finish_slot_abort(
        &self,
        ticket: Uuid,
        slot: u16,
        token: Uuid,
    ) -> Result<()> {
        let id = self
            .shard
            .as_deref()
            .ok_or("slot abort needs the target writer")?;
        self.edit_cluster(|cluster| {
            current_writer(cluster, id, ticket)?;
            match &cluster.slot_transfer {
                None => Ok(((), false)),
                Some(plan)
                    if plan.slot == slot
                        && plan.id == token
                        && plan.target == id
                        && plan.aborting =>
                {
                    cluster.slot_transfer = None;
                    Ok(((), true))
                }
                _ => Err("slot abort does not match the reserved transfer".into()),
            }
        })
        .await
    }

    pub async fn retire(&self) -> Result<()> {
        self.edit_cluster(|cluster| {
            if cluster.retired {
                return Ok(((), false));
            }
            if cluster.slot_transfer.is_some()
                || cluster.shards.values().any(|shard| {
                    shard.pending.is_some()
                        || shard.planned
                        || !shard.route.acknowledged
                        || shard
                            .active
                            .as_ref()
                            .is_none_or(|current| shard.route.target != Some(current.target))
                })
            {
                return Err("finish all handoffs and slot transfers before retirement".into());
            }
            cluster.retired = true;
            Ok(((), true))
        })
        .await
    }

    pub(crate) async fn retired_topology(&self) -> Result<PublishedTopology> {
        match self.cluster_view().await? {
            Some((_, Some(view))) if view.retired => Ok(view),
            _ => Err("retire the supervised cluster before detaching its prefixes".into()),
        }
    }

    async fn edit_cluster<T>(
        &self,
        mut edit: impl FnMut(&mut ClusterRecord) -> Result<(T, bool)>,
    ) -> Result<T> {
        for _ in 0..32 {
            let (mut data, version) = self
                .load()
                .await?
                .ok_or("failover deployment is uninitialized")?;
            let JournalData::Cluster(cluster) = &mut data else {
                return Err("slot transfers require the shared cluster journal".into());
            };
            let revision = cluster.revision;
            let (result, changed) = edit(cluster)?;
            if !changed {
                return Ok(result);
            }
            cluster.revision = next_revision(revision)?;
            if self.write(Some(revision), version, &data).await? {
                return Ok(result);
            }
            tokio::task::yield_now().await;
        }
        Err("cluster journal is contended".into())
    }
}
