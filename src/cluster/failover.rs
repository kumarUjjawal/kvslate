use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime},
};

use serde::Deserialize;
use sha2::{Digest, Sha256};
use slatedb::{
    Db, DbReader,
    object_store::{ObjectStore, path::Path},
};
use tokio::{sync::watch, time::Instant};
use uuid::Uuid;

use super::{Cluster, STATE_KEY, STATE_LIMIT, State, Topology, persist, slot};
use crate::failover::{
    ClusterShards, Config, Journal, PublishedTopology, Record, Result, SlotPlan, Step,
};

mod retire;
pub use retire::{prepare_detach, release_detached};

pub(crate) const FORMAT_ID: u8 = 25;
pub const SHARD_GRANT: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, Debug)]
pub(super) struct Grant {
    pub(super) until: Instant,
    wall_deadline: SystemTime,
}

impl Grant {
    fn new() -> Self {
        Self {
            until: Instant::now() + SHARD_GRANT,
            wall_deadline: SystemTime::now() + SHARD_GRANT,
        }
    }

    pub(super) fn valid(self) -> bool {
        // On a suspended host the monotonic clock can stop.
        Instant::now() < self.until && SystemTime::now() < self.wall_deadline
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardConfig {
    pub id: String,
    pub(crate) topology: String,
    pub(crate) version: i64,
}

impl ClusterShards {
    fn topology(&self) -> Result<Topology> {
        parse_topology(&self.topology, self.version)
    }

    pub(crate) fn validate_primary_set(&self) -> Result<()> {
        if !self
            .topology()?
            .primary_ids()
            .eq(self.writers.keys().map(String::as_str))
        {
            return Err("cluster_shards must configure every primary in the fixed topology".into());
        }
        Ok(())
    }
}

fn parse_topology(description: &str, version: i64) -> Result<Topology> {
    Topology::parse(description.as_bytes(), version)
        .map_err(|_| "invalid shard failover topology".into())
}

impl ShardConfig {
    fn topology(&self) -> Result<Topology> {
        parse_topology(&self.topology, self.version)
    }

    pub(crate) fn validate(&self, config: &Config) -> Result<()> {
        self.publication_version(1)?;
        let topology = self.topology()?;
        if topology.node(&self.id).is_none_or(|node| {
            node.parent.is_some() || node.endpoint != config.targets[config.primary].address
        }) {
            return Err("shard failover needs the primary's node ID and original address".into());
        }
        for target in &config.targets {
            if target.address.ip().is_unspecified()
                || topology.endpoint_in_use(target.address, &self.id)
            {
                return Err("shard failover target address conflicts with the topology".into());
            }
        }
        Ok(())
    }

    pub(crate) fn authority_path(&self) -> Result<Path> {
        let mut hash = Sha256::new();
        for id in self.topology()?.primary_ids() {
            hash.update(id.as_bytes());
        }
        Ok(Path::parse(format!(
            "_kvslate_failover/_clusters/{:x}",
            hash.finalize()
        ))?)
    }

    pub fn publication_version(&self, generation: u64) -> Result<i64> {
        self.version
            .checked_add(i64::try_from(generation)?)
            .ok_or_else(|| "shard topology version exhausted".into())
    }

    pub fn probe_key(&self, deployment: &str) -> Result<String> {
        self.projected_probe_key(deployment, &[], None)
    }

    pub(crate) fn projected_probe_key(
        &self,
        deployment: &str,
        moves: &[SlotPlan],
        reserved: Option<u16>,
    ) -> Result<String> {
        let mut topology = self.topology()?;
        apply_slot_moves(&mut topology, moves)?;
        (0..131072)
            .map(|tag| format!("__kvslate:failover:{deployment}:{{{tag}}}"))
            .find(|key| {
                let slot = slot(key.as_bytes());
                Some(slot) != reserved && topology.owner(slot).id == self.id
            })
            .ok_or_else(|| "cannot assign a durable probe key to the supervised shard".into())
    }

    pub(crate) async fn verify(
        &self,
        reader: &DbReader,
        enrolled: Option<&str>,
        resume_live: Option<Uuid>,
    ) -> Result<()> {
        let data = reader
            .get(STATE_KEY)
            .await?
            .filter(|row| row.len() <= STATE_LIMIT)
            .ok_or("missing cluster state")?;
        let state: State = serde_json::from_slice(&data)?;
        if enrolled.is_some() && state.binding.as_deref() == enrolled {
            return verify_enrolled(&state, &self.id, resume_live);
        }
        verify_state(&state, &self.topology()?, &self.id)
    }
}

fn apply_slot_moves(topology: &mut Topology, moves: &[SlotPlan]) -> Result<()> {
    for plan in moves {
        if usize::from(plan.slot) >= super::SLOT_COUNT
            || topology.owner(plan.slot).id != plan.source
        {
            return Err("published slot source differs from the current owner".into());
        }
        topology.transfer(plan.slot, &plan.target, plan.version)?;
    }
    Ok(())
}

fn verify_enrolled(state: &State, id: &str, resume_live: Option<Uuid>) -> Result<()> {
    if state.id.as_deref() != Some(id) {
        return Err("stored cluster identity differs from the failover configuration".into());
    }
    if let Some(transfer) = state.pending_move()
        && (!transfer.proof.live
            || resume_live
                .is_none_or(|token| Uuid::parse_str(&transfer.proof.id).ok() != Some(token)))
    {
        return Err("pending slot transfer has no matching live reservation for recovery".into());
    }
    Ok(())
}

fn verify_state(state: &State, topology: &Topology, id: &str) -> Result<()> {
    if !state.moves.is_empty() {
        return Err("shard failover refuses a prefix with slot transfer state".into());
    }
    if state.id.as_deref().is_some_and(|stored| stored != id)
        || state.topology.as_ref().is_some_and(|stored| {
            let mut expected = topology.clone();
            expected.ownership_epoch = stored.ownership_epoch;
            *stored != expected
        })
    {
        return Err(
            "stored cluster identity or slot map differs from the failover configuration".into(),
        );
    }
    Ok(())
}

pub(super) struct SlotControl {
    pub(super) journal: Journal,
    pub(super) ticket: Uuid,
}

pub struct ClusterControl {
    journal: Journal,
    single: Option<String>,
    local: String,
    topology: Topology,
    targets: BTreeMap<String, Vec<SocketAddr>>,
    ticket: Option<Uuid>,
}

impl ClusterControl {
    pub(crate) fn writer(config: &Config, journal: Journal, ticket: Uuid) -> Result<Option<Self>> {
        let Some(shard) = &config.shard else {
            return Ok(None);
        };
        Self::new(config, journal, shard.id.clone(), Some(ticket)).map(Some)
    }

    pub fn peer(file: &std::path::Path, node: String, address: SocketAddr) -> Result<Self> {
        let (config, digest) = Config::load(file)?;
        let journal = Journal::new(&config, digest)?;
        let control = Self::new(&config, journal, node, None)?;
        if control.targets.contains_key(&control.local)
            || control.topology.node(&control.local).unwrap().endpoint != address
        {
            return Err("cluster peer needs its configured node ID and listener address".into());
        }
        Ok(control)
    }

    fn new(config: &Config, journal: Journal, local: String, ticket: Option<Uuid>) -> Result<Self> {
        let (topology, single, targets) = if let Some(group) = &config.cluster_shards {
            let targets = group
                .writers
                .iter()
                .map(|(id, writer)| {
                    (
                        id.clone(),
                        writer.targets.iter().map(|target| target.address).collect(),
                    )
                })
                .collect();
            (group.topology()?, None, targets)
        } else {
            let shard = config
                .shard
                .as_ref()
                .ok_or("missing shard failover configuration")?;
            let targets = [(
                shard.id.clone(),
                config.targets.iter().map(|target| target.address).collect(),
            )]
            .into();
            (shard.topology()?, Some(shard.id.clone()), targets)
        };
        if topology.node(&local).is_none() {
            return Err("local node is absent from the shard failover topology".into());
        }
        Ok(Self {
            journal,
            local,
            topology,
            ticket,
            single,
            targets,
        })
    }

    pub async fn open(
        self,
        db: &Arc<Db>,
        path: Path,
        store: Arc<dyn ObjectStore>,
        replication: bool,
    ) -> Result<Arc<Cluster>> {
        let fingerprint = self.journal.fingerprint();
        let cluster = Cluster::open(db, true, Some((path, store)), Some(fingerprint))
            .await?
            .ok_or("missing cluster mode")?;
        if self.topology.node(&self.local).unwrap().parent.is_some() && !replication {
            return Err("shard replicas require TLS replication".into());
        }
        let mut state = cluster.state.read().unwrap().clone();
        let (record, published) = self
            .journal
            .cluster_view()
            .await?
            .ok_or("shard failover is uninitialized")?;
        if published.as_ref().is_some_and(|view| view.retired) {
            return Err("cluster failover profile is retired".into());
        }
        if self.single.is_none() && state.binding.is_some() {
            let resume_live = published
                .as_ref()
                .and_then(|view| view.reserved.as_ref())
                .filter(|plan| plan.live_for(&self.local))
                .map(|plan| plan.id);
            verify_enrolled(&state, &self.local, resume_live)?;
        } else {
            verify_state(&state, &self.topology, &self.local)?;
        }
        if state.binding.is_none() {
            state.binding = Some(fingerprint.to_owned());
            state.id = Some(self.local.clone());
            state.topology.get_or_insert_with(|| self.topology.clone());
            persist(db, crate::storage::Txn::begin(db)?, &state).await?;
        }
        *cluster.state.write().unwrap() = state;
        self.install(&cluster, record.as_ref(), published.as_ref())?;
        if self.single.is_none()
            && let Some(ticket) = self.ticket
        {
            cluster
                .slot_control
                .set(SlotControl {
                    journal: self.journal.clone(),
                    ticket,
                })
                .map_err(|_| "slot control is already configured")?;
        }

        let (grant, admission) = watch::channel(None);
        if self.ticket.is_some() {
            cluster
                .admission
                .set(admission)
                .expect("new cluster instance");
        }
        let weak = Arc::downgrade(&cluster);
        tokio::spawn(async move {
            loop {
                // Bound authority from the start of the read. A delayed
                // response cannot extend an old grant after withdrawal.
                let candidate = Grant::new();
                let read = tokio::time::timeout(SHARD_GRANT / 2, self.journal.cluster_view()).await;
                let Some(cluster) = weak.upgrade() else { break };
                if let Ok(Ok(Some((record, published)))) = read {
                    if self.ticket.is_some() && published.as_ref().is_some_and(|view| view.retired)
                    {
                        break;
                    }
                    if self
                        .install(&cluster, record.as_ref(), published.as_ref())
                        .is_err()
                    {
                        tracing::error!("invalid shard failover publication");
                        break;
                    }
                    if let Some((ticket, record)) = self.ticket.zip(record.as_ref()) {
                        if permits(record, ticket) {
                            grant.send_replace(Some(candidate));
                        } else if record
                            .pending
                            .as_ref()
                            .is_none_or(|op| op.to.ticket != Some(ticket) || op.paused.is_some())
                        {
                            break;
                        }
                    }
                }
                drop(cluster);
                let interval = if self.ticket.is_some() { 50 } else { 100 };
                tokio::time::sleep(Duration::from_millis(interval)).await;
            }
        });
        Ok(cluster)
    }

    fn install(
        &self,
        cluster: &Cluster,
        record: Option<&Record>,
        published: Option<&PublishedTopology>,
    ) -> Result<()> {
        if let Some(view) = published {
            return self.install_targets(
                cluster,
                view.version,
                &view.moves,
                view.targets
                    .iter()
                    .map(|(id, &target)| (id.as_str(), target)),
            );
        }
        if let Some((id, publication)) = self
            .single
            .as_deref()
            .zip(record.and_then(|record| record.cluster_publication.as_ref()))
        {
            self.install_targets(
                cluster,
                publication.version,
                &[],
                [(id, publication.target)],
            )?;
        }
        Ok(())
    }

    fn install_targets<'a>(
        &self,
        cluster: &Cluster,
        version: i64,
        moves: &[SlotPlan],
        targets: impl IntoIterator<Item = (&'a str, usize)>,
    ) -> Result<()> {
        if version < self.topology.version {
            return Err("invalid shard topology version".into());
        }
        if cluster
            .state
            .read()
            .unwrap()
            .shown_topology()
            .is_some_and(|topology| version <= topology.version)
        {
            return Ok(());
        }
        let topology = self.project(version, moves, targets)?;
        cluster.state.write().unwrap().published = Some(Arc::new(topology));
        cluster.publication.send_replace(());
        Ok(())
    }

    fn project<'a>(
        &self,
        version: i64,
        moves: &[SlotPlan],
        targets: impl IntoIterator<Item = (&'a str, usize)>,
    ) -> Result<Topology> {
        let mut topology = self.topology.clone();
        apply_slot_moves(&mut topology, moves)?;
        for (id, target) in targets {
            let address = self
                .targets
                .get(id)
                .and_then(|choices| choices.get(target))
                .copied()
                .ok_or("invalid shard failover target")?;
            topology.set_endpoint(id, address, version);
        }
        topology.version = version;
        if !topology.valid() {
            return Err("invalid published topology".into());
        }
        Ok(topology)
    }
}

fn permits(record: &Record, ticket: Uuid) -> bool {
    record.active.as_ref().is_some_and(|active| {
        active.ticket == Some(ticket) && record.route.target == Some(active.target)
    }) || record.pending.as_ref().is_some_and(|op| {
        op.to.ticket == Some(ticket)
            && op.paused.is_none()
            && matches!(
                op.step,
                Step::OpenListener | Step::Verify | Step::Publish | Step::Confirm
            )
    })
}
