//! The writer handoff control record and managed startup protocol.

mod journal;
mod managed;
mod stop;

pub use crate::cluster::failover::{
    ClusterControl, SHARD_GRANT, ShardConfig, prepare_detach, release_detached,
};
pub use journal::Journal;
pub use journal::SLOT_TRANSFER_BUSY;
pub(crate) use journal::{PublishedTopology, SlotPlan};
pub use managed::Managed;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use slatedb::object_store::{ObjectStore, local::LocalFileSystem, path::Path};
use std::{
    collections::{BTreeMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
pub use stop::{PlannedStop, StopContext, StopPhase};
use uuid::Uuid;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub deployment: String,
    pub store: Store,
    pub stable: Option<SocketAddr>,
    #[serde(default = "unset_primary")]
    pub primary: usize,
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub targets: Vec<Target>,
    pub warm: Option<Warm>,
    pub tls_ca: Option<PathBuf>,
    pub password_file: Option<PathBuf>,
    pub operator_password_file: Option<PathBuf>,
    pub probe_interval_ms: u64,
    pub probe_timeout_ms: u64,
    pub failures: u32,
    pub cooldown_ms: u64,
    pub lease_ms: u64,
    pub handoff_timeout_ms: u64,
    #[serde(default)]
    pub cluster: bool,
    pub shard: Option<ShardConfig>,
    pub(crate) cluster_shards: Option<ClusterShards>,
    #[serde(skip)]
    writer_store: Option<Store>,
}

fn unset_primary() -> usize {
    usize::MAX
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClusterShards {
    pub(crate) topology: String,
    pub(crate) version: i64,
    pub(crate) writers: BTreeMap<String, ShardWriter>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ShardWriter {
    prefix: String,
    primary: usize,
    pub(crate) targets: Vec<Target>,
    store: Option<Store>,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Store {
    Local { directory: PathBuf },
    S3 { bucket: String, region: String },
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub address: SocketAddr,
    pub probe_address: Option<SocketAddr>,
    pub tls_name: Option<String>,
    pub host: HostConfig,
}

impl Target {
    pub fn probe_address(&self) -> SocketAddr {
        self.probe_address.unwrap_or(self.address)
    }
}

#[derive(Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HostConfig {
    Local {
        binary: PathBuf,
        environment_file: PathBuf,
    },
    Systemd {
        machine: Option<String>,
    },
    // A warm replica is provisioned and reserved outside the supervisor.
    Warm,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Warm {
    pub target: usize,
    pub prefix: String,
    pub node: Uuid,
}

impl Config {
    pub fn load(path: &std::path::Path) -> Result<(Self, String)> {
        let bytes = std::fs::read(path).map_err(|_| "cannot read failover configuration")?;
        let config: Self =
            serde_json::from_slice(&bytes).map_err(|_| "invalid failover configuration")?;
        if let Some(group) = &config.cluster_shards {
            config.validate_group(group)?;
        } else {
            config.validate()?;
        }
        Ok((config, format!("{:x}", Sha256::digest(bytes))))
    }

    pub fn select(&self, id: Option<&str>) -> Result<Self> {
        let Some(group) = &self.cluster_shards else {
            if id.is_some() {
                return Err("a shard ID selector requires cluster_shards".into());
            }
            return Ok(self.clone());
        };
        let id = id.ok_or("select a primary ID from cluster_shards")?;
        let writer = group.writers.get(id).ok_or("unknown supervised shard ID")?;
        let mut config = self.clone();
        config.shard = Some(ShardConfig {
            id: id.to_owned(),
            topology: group.topology.clone(),
            version: group.version,
        });
        config.primary = writer.primary;
        config.prefix.clone_from(&writer.prefix);
        config.targets.clone_from(&writer.targets);
        config.writer_store.clone_from(&writer.store);
        Ok(config)
    }

    pub fn cluster_shards(&self) -> Option<impl Iterator<Item = &str>> {
        self.cluster_shards
            .as_ref()
            .map(|group| group.writers.keys().map(String::as_str))
    }

    pub fn cluster_version(&self) -> Option<i64> {
        self.cluster_shards.as_ref().map(|group| group.version)
    }

    pub fn selected_shard(&self) -> Option<&str> {
        self.cluster_shards
            .as_ref()
            .and(self.shard.as_ref())
            .map(|shard| shard.id.as_str())
    }

    fn validate_group(&self, group: &ClusterShards) -> Result<()> {
        if !self.cluster
            || self.shard.is_some()
            || self.primary != unset_primary()
            || !self.prefix.is_empty()
            || !self.targets.is_empty()
        {
            return Err("cluster_shards supplies all primary IDs, prefixes and targets".into());
        }
        group.validate_primary_set()?;
        let mut addresses = HashSet::new();
        let mut prefixes = Vec::new();
        for id in group.writers.keys() {
            let config = self.select(Some(id))?;
            config.validate()?;
            if config.targets.iter().any(|t| !addresses.insert(t.address)) {
                return Err("supervised shards must reserve distinct target addresses".into());
            }
            let path = prefix(&config.prefix)?;
            let namespace = config.writer_backend().namespace()?;
            if prefixes.iter().any(|(key, other): &(String, Path)| {
                *key == namespace && (path.prefix_matches(other) || other.prefix_matches(&path))
            }) {
                return Err("supervised shard prefixes must not overlap".into());
            }
            prefixes.push((namespace, path));
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        if self.cluster != self.shard.is_some()
            || !self.cluster
                && std::env::var("KVSLATE_CLUSTER")
                    .as_deref()
                    .is_ok_and(|v| v != "0")
        {
            return Err("shard failover requires an explicit fixed cluster topology".into());
        }
        if self.deployment.is_empty()
            || self.deployment.len() > 64
            || !self
                .deployment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || self.targets.len() < 2
            || self.targets.len() > 16
            || self.primary >= self.targets.len()
            || self.probe_timeout_ms == 0
            || self.probe_interval_ms == 0
            || self.failures < 2
            || self.cooldown_ms == 0
            || self.lease_ms == 0
            || self.lease_ms > 300_000
            || self.handoff_timeout_ms <= self.probe_timeout_ms
            || self.lease_ms <= self.probe_timeout_ms.saturating_mul(4)
            || self.stable.is_some() == self.cluster
            || self.stable.is_some_and(|addr| addr.port() == 0)
        {
            return Err("invalid failover deployment or timing settings".into());
        }
        if matches!(self.targets[self.primary].host, HostConfig::Warm)
            || self
                .targets
                .iter()
                .filter(|target| !matches!(target.host, HostConfig::Warm))
                .count()
                < 2
        {
            return Err("failover requires two startable writer hosts".into());
        }
        let mut addresses = std::collections::HashSet::new();
        for target in &self.targets {
            if target.address.port() == 0
                || Some(target.address) == self.stable
                || !addresses.insert(target.address)
                || target.tls_name.is_some() != self.tls_ca.is_some()
                || target.probe_address.is_some_and(|addr| {
                    addr.port() == 0
                        || Some(addr) == self.stable
                        || (self.tls_ca.is_none() && !addr.ip().is_loopback())
                })
                || (self.tls_ca.is_none()
                    && (!target.address.ip().is_loopback()
                        || self.stable.is_some_and(|addr| !addr.ip().is_loopback())))
            {
                return Err(
                    "failover requires distinct private listeners with consistent TLS settings"
                        .into(),
                );
            }
            if let HostConfig::Systemd {
                machine: Some(machine),
            } = &target.host
                && (machine.is_empty()
                    || machine.starts_with('-')
                    || !machine
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"@._-".contains(&b)))
            {
                return Err("invalid systemd host".into());
            }
        }
        if (self.tls_ca.is_some() || matches!(self.writer_backend(), Store::S3 { .. }))
            && self.password_file.is_none()
        {
            return Err("failover requires a password file for authenticated listeners".into());
        }
        prefix(&self.prefix)?;
        if let Some(shard) = &self.shard {
            if self.warm.is_some()
                || self
                    .targets
                    .iter()
                    .any(|t| matches!(t.host, HostConfig::Warm))
            {
                return Err("shard failover requires same-prefix writer targets".into());
            }
            shard.validate(self)?;
        }
        if let Some(warm) = &self.warm {
            let primary = prefix(&self.prefix)?;
            let replica = prefix(&warm.prefix)?;
            if self.tls_ca.is_none()
                || self.operator_password_file.is_none()
                || primary.prefix_matches(&replica)
                || replica.prefix_matches(&primary)
                || !self
                    .targets
                    .get(warm.target)
                    .is_some_and(|t| matches!(t.host, HostConfig::Warm))
            {
                return Err(
                    "warm replica requires TLS, a reserved listener and a distinct prefix".into(),
                );
            }
        }
        Ok(())
    }

    pub fn object_store(&self) -> Result<Arc<dyn ObjectStore>> {
        self.store.open()
    }

    pub fn writer_store(&self) -> Result<Arc<dyn ObjectStore>> {
        self.writer_backend().open()
    }

    pub fn writer_backend(&self) -> &Store {
        self.writer_store.as_ref().unwrap_or(&self.store)
    }
}

impl Store {
    fn open(&self) -> Result<Arc<dyn ObjectStore>> {
        match self {
            Store::Local { directory } => {
                Ok(Arc::new(LocalFileSystem::new_with_prefix(directory)?))
            }
            Store::S3 { bucket, region } => crate::operations::s3_store(bucket, region),
        }
    }

    fn namespace(&self) -> Result<String> {
        match self {
            Store::Local { directory } => {
                Ok(format!("local:{}", directory.canonicalize()?.display()))
            }
            Store::S3 { bucket, .. } => Ok(format!("s3:{bucket}")),
        }
    }
}

pub fn prefix(value: &str) -> Result<Path> {
    let prefix = Path::parse(value)?;
    if prefix.as_ref().is_empty() || prefix.as_ref().split('/').next() == Some("_kvslate_failover")
    {
        return Err("invalid writer prefix".into());
    }
    Ok(prefix)
}

/// This reader does not claim a SlateDB writer epoch or create a checkpoint.
pub async fn verify_writer(
    store: Arc<dyn ObjectStore>,
    path: Path,
    allow_empty: bool,
    shard: Option<&ShardConfig>,
    enrolled: Option<&str>,
    resume_live: Option<Uuid>,
) -> Result<()> {
    use futures::TryStreamExt;
    use slatedb::{DbReader, DbReaderMode};

    let binding = shard.map(|_| shard_binding(&path));
    if allow_empty
        && store
            .list(Some(&path))
            .try_all(|entry| std::future::ready(binding.as_ref() == Some(&entry.location)))
            .await?
    {
        return Ok(());
    }
    let reader = DbReader::builder(path, store)
        .with_reader_mode(DbReaderMode::FollowLatest)
        .build()
        .await?;
    let check = async {
        let marker = reader
            .get(crate::storage::FORMAT)
            .await?
            .ok_or("storage prefix has no Kvslate format marker")?;
        if !crate::storage::known_format(&marker) {
            return Err("unknown Kvslate storage format".into());
        }
        match shard {
            Some(shard) if marker.contains(&crate::cluster::FORMAT_ID) => {
                shard.verify(&reader, enrolled, resume_live).await
            }
            Some(_) => {
                Err("shard failover requires an empty prefix or an existing cluster shard".into())
            }
            None if marker.contains(&crate::cluster::FORMAT_ID) => {
                Err("standalone failover does not support cluster shards".into())
            }
            None => Ok(()),
        }
    }
    .await;
    reader.close().await?;
    check
}

pub(crate) fn shard_binding(path: &Path) -> Path {
    path.clone().join("_kvslate_shard.json")
}

pub async fn reject_unmanaged_shard(store: &dyn ObjectStore, path: &Path) -> Result<()> {
    if has_shard_binding(store, path).await? {
        return Err("supervised shard prefix needs an authorized managed launch".into());
    }
    Ok(())
}

pub(crate) async fn has_shard_binding(store: &dyn ObjectStore, path: &Path) -> Result<bool> {
    use slatedb::object_store::ObjectStoreExt;
    match store.head(&shard_binding(path)).await {
        Err(slatedb::object_store::Error::NotFound { .. }) => Ok(false),
        Ok(_) => Ok(true),
        Err(error) => Err(error.into()),
    }
}

pub async fn bind_shard(config: &Config, journal: &Journal) -> Result<()> {
    let shard = config.shard.as_ref().ok_or("missing shard configuration")?;
    let store = config.writer_store()?;
    let binding = shard_binding(&prefix(&config.prefix)?);
    verify_existing_binding(store.as_ref(), &binding, journal).await?;
    let control = config.object_store()?;
    bind_exclusive(
        &config.store,
        control.as_ref(),
        journal,
        &shard.authority_path()?,
    )
    .await?;
    bind_exclusive(config.writer_backend(), store.as_ref(), journal, &binding).await
}

async fn bind_exclusive(
    backend: &Store,
    store: &dyn ObjectStore,
    journal: &Journal,
    binding: &Path,
) -> Result<()> {
    use slatedb::object_store::{Error, PutMode};
    match store
        .put_opts(
            binding,
            journal.fingerprint().to_owned().into(),
            PutMode::Create.into(),
        )
        .await
    {
        Ok(_) => {}
        Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {
            verify_binding(store, binding, journal).await?;
        }
        Err(error) => return Err(error.into()),
    }
    if let Store::Local { directory } = backend {
        let file = directory.join(binding.as_ref());
        for path in file.ancestors() {
            std::fs::File::open(path)?.sync_all()?;
            if path == directory {
                break;
            }
        }
    }
    Ok(())
}

pub(crate) async fn check_shard_binding(
    store: &dyn ObjectStore,
    path: &Path,
    journal: &Journal,
) -> Result<()> {
    verify_binding(store, &shard_binding(path), journal).await
}

async fn verify_existing_binding(
    store: &dyn ObjectStore,
    path: &Path,
    journal: &Journal,
) -> Result<()> {
    use slatedb::object_store::{Error, ObjectStoreExt};
    match store.head(path).await {
        Ok(_) => verify_binding(store, path, journal).await,
        Err(Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn verify_binding(store: &dyn ObjectStore, path: &Path, journal: &Journal) -> Result<()> {
    use slatedb::object_store::ObjectStoreExt;
    let got = store.get(path).await?;
    if got.meta.size != journal.fingerprint().len() as u64
        || got.bytes().await?.as_ref() != journal.fingerprint().as_bytes()
    {
        return Err(
            "cluster or shard prefix is bound to a different failover configuration".into(),
        );
    }
    Ok(())
}

pub async fn verify_replica_prefix(
    store: Arc<dyn ObjectStore>,
    path: Path,
    expected: Uuid,
) -> Result<()> {
    use slatedb::{DbReader, DbReaderMode};
    let reader = DbReader::builder(path, store)
        .with_reader_mode(DbReaderMode::FollowLatest)
        .build()
        .await?;
    let identity = async {
        let marker = reader
            .get(crate::storage::FORMAT)
            .await?
            .ok_or("storage prefix has no Kvslate format marker")?;
        if marker.contains(&crate::cluster::FORMAT_ID) {
            return Err::<_, Error>("native failover does not support cluster shards".into());
        }
        Ok(crate::replication::replica_identity(&reader).await?)
    }
    .await;
    reader.close().await?;
    if identity? != Some(expected) {
        return Err("warm replica identity does not match its storage prefix".into());
    }
    Ok(())
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Active {
    pub target: usize,
    pub prefix: String,
    pub ticket: Option<Uuid>,
    pub node: Option<Uuid>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RouteState {
    pub generation: u64,
    pub operation: Uuid,
    pub target: Option<usize>,
    pub acknowledged: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Lease {
    pub holder: Uuid,
    pub until_ms: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    FenceStorage,
    Withdraw,
    OpenListener,
    SealSource,
    AwaitProof,
    Promote,
    Verify,
    Publish,
    Confirm,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Bootstrap,
    Restart,
    Promote,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    Bootstrap,
    DurableProbeFailed,
    Planned,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LaunchPhase {
    Opening,
    Fenced,
    Listening,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Launch {
    pub invocation: Uuid,
    pub pid: u32,
    pub phase: LaunchPhase,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Proof {
    pub source: Uuid,
    pub candidate: Uuid,
    pub stream: String,
    pub offset: i64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Handoff {
    pub id: Uuid,
    pub mode: Mode,
    pub cause: Cause,
    pub from: Option<Active>,
    pub to: Active,
    pub step: Step,
    pub intent_ms: u64,
    pub attempted: bool,
    pub launch: Option<Launch>,
    pub proof: Option<Proof>,
    pub paused: Option<String>,
    pub steps: Vec<Transition>,
    pub detected_ms: u64,
    pub withdrawal_ms: Option<u64>,
    pub first_write_ms: Option<u64>,
}

impl Handoff {
    pub fn complete_step(&mut self) {
        self.steps.push(Transition {
            step: self.step,
            intent_ms: self.intent_ms,
            done_ms: now_ms(),
        });
    }

    pub fn advance(&mut self, step: Step) {
        self.complete_step();
        self.step = step;
        self.attempted = false;
        self.intent_ms = now_ms();
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Transition {
    pub step: Step,
    pub intent_ms: u64,
    pub done_ms: u64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Completed {
    pub id: Uuid,
    pub mode: Mode,
    pub cause: Cause,
    pub detected_ms: u64,
    pub withdrawal_ms: Option<u64>,
    pub first_write_ms: u64,
    pub complete_ms: u64,
    pub steps: Vec<Transition>,
    pub duration_ms: u64,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterPublication {
    pub version: i64,
    pub target: usize,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Record {
    pub revision: u64,
    pub config: String,
    pub lease: Option<Lease>,
    pub route: RouteState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_publication: Option<ClusterPublication>,
    pub active: Option<Active>,
    pub planned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned_stop: Option<StopPhase>,
    pub pending: Option<Handoff>,
    pub last_failover: Option<Completed>,
}

impl Record {
    pub fn owns(&self, owner: Uuid) -> bool {
        self.lease
            .as_ref()
            .is_some_and(|lease| lease.holder == owner && now_ms() < lease.until_ms)
    }
}
