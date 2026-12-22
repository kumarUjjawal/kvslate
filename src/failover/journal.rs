use super::{Config, Error, Record, Result, Store};
use serde::{Deserialize, Serialize};
use slatedb::object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::Arc,
};
use uuid::Uuid;

#[path = "journal_slot.rs"]
mod slot;
pub use slot::SLOT_TRANSFER_BUSY;
pub(crate) use slot::SlotPlan;

#[derive(Clone)]
pub struct Journal {
    config: String,
    backend: Backend,
    shared: bool,
    shard: Option<String>,
}

#[derive(Clone)]
enum Backend {
    Local(PathBuf),
    Object {
        store: Arc<dyn ObjectStore>,
        path: Path,
    },
}

const SHARED_SCHEMA: u8 = 1;
const SINGLE_LIMIT: usize = 32 * 1024;
const SHARED_LIMIT: usize = 512 * 1024;

#[derive(Serialize)]
#[serde(untagged)]
enum JournalData {
    Writer(Box<Record>),
    Cluster(ClusterRecord),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ClusterRecord {
    schema: u8,
    revision: u64,
    config: String,
    topology_version: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retired: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    slot_transfer: Option<SlotPlan>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    slot_moves: Vec<SlotPlan>,
    shards: BTreeMap<String, Record>,
}

pub(crate) struct PublishedTopology {
    pub(crate) version: i64,
    pub(crate) retired: bool,
    pub(crate) targets: BTreeMap<String, usize>,
    pub(crate) moves: Vec<SlotPlan>,
    pub(crate) reserved: Option<SlotPlan>,
}

impl JournalData {
    fn revision(&self) -> u64 {
        match self {
            Self::Writer(record) => record.revision,
            Self::Cluster(cluster) => cluster.revision,
        }
    }

    fn record(&self, shard: Option<&str>) -> Result<&Record> {
        match self {
            Self::Writer(record) => Ok(record),
            Self::Cluster(cluster) => cluster
                .shards
                .get(shard.ok_or("shard selection required")?)
                .ok_or_else(|| "selected shard is absent from the journal".into()),
        }
    }

    fn edit(
        &mut self,
        shard: Option<&str>,
        edit: &mut impl FnMut(&mut Record, Option<i64>) -> Result<bool>,
    ) -> Result<(Record, bool)> {
        if matches!(self, Self::Cluster(cluster) if cluster.retired) {
            return Err("cluster failover profile is retired".into());
        }
        let transfer_busy = matches!(self, Self::Cluster(cluster) if cluster.slot_transfer.as_ref().is_some_and(|plan| !plan.live || plan.aborting));
        let (record, group) = match self {
            Self::Writer(record) => (record.as_mut(), None),
            Self::Cluster(cluster) => {
                let record = cluster
                    .shards
                    .get_mut(shard.ok_or("shard selection required")?)
                    .ok_or("selected shard is absent from the journal")?;
                (
                    record,
                    Some((&mut cluster.revision, &mut cluster.topology_version)),
                )
            }
        };
        let publication = record.cluster_publication.clone();
        let underway = record.pending.is_some() || record.planned;
        let version = group.as_ref().map(|(_, version)| **version);
        if !edit(record, version)? {
            return Ok((record.clone(), false));
        }
        if transfer_busy && !underway && (record.pending.is_some() || record.planned) {
            return Err(SLOT_TRANSFER_BUSY.into());
        }
        record.revision = next_revision(record.revision)?;
        if let Some((revision, version)) = group {
            *revision = next_revision(*revision)?;
            if record.cluster_publication != publication {
                let published = record
                    .cluster_publication
                    .as_ref()
                    .ok_or("missing cluster publication")?;
                if version.checked_add(1) != Some(published.version) {
                    return Err("cluster publication must advance the shared version".into());
                }
                *version = published.version;
            }
        }
        Ok((record.clone(), true))
    }
}

fn next_revision(revision: u64) -> Result<u64> {
    revision
        .checked_add(1)
        .ok_or_else(|| "failover journal revision exhausted".into())
}

impl Journal {
    pub fn new(config: &Config, digest: String) -> Result<Self> {
        let directory = match &config.store {
            Store::Local { directory } => Some(directory.as_path()),
            Store::S3 { .. } => None,
        };
        let mut journal = Self::open(
            directory,
            config.object_store()?,
            &config.deployment,
            digest,
        )?;
        journal.shared = config.cluster_shards.is_some();
        journal.shard = config.selected_shard().map(str::to_owned);
        Ok(journal)
    }

    pub(super) fn open(
        directory: Option<&std::path::Path>,
        store: Arc<dyn ObjectStore>,
        deployment: &str,
        config: String,
    ) -> Result<Self> {
        let root = format!("_kvslate_failover/{deployment}");
        let backend = match directory {
            Some(directory) => {
                let directory = fs::canonicalize(directory)?;
                let root = directory.join(root);
                fs::create_dir_all(&root)?;
                fs::File::open(root.parent().unwrap())?.sync_all()?;
                fs::File::open(directory)?.sync_all()?;
                Backend::Local(root)
            }
            None => Backend::Object {
                store,
                path: Path::parse(format!("{root}/state.json"))?,
            },
        };
        Ok(Self {
            config,
            backend,
            shared: false,
            shard: None,
        })
    }

    pub fn fingerprint(&self) -> &str {
        &self.config
    }

    pub async fn read(&self) -> Result<Option<Record>> {
        self.load()
            .await?
            .map(|(data, _)| data.record(self.shard.as_deref()).cloned())
            .transpose()
    }

    pub async fn status(&self) -> Result<serde_json::Value> {
        let (data, _) = self
            .load()
            .await?
            .ok_or("failover deployment is uninitialized")?;
        if self.shared && self.shard.is_none() {
            Ok(serde_json::to_value(data)?)
        } else {
            Ok(serde_json::to_value(data.record(self.shard.as_deref())?)?)
        }
    }

    pub(crate) async fn cluster_view(
        &self,
    ) -> Result<Option<(Option<Record>, Option<PublishedTopology>)>> {
        let Some((data, _)) = self.load().await? else {
            return Ok(None);
        };
        Ok(Some(match data {
            JournalData::Writer(record) => (Some(*record), None),
            JournalData::Cluster(mut cluster) => {
                let topology = PublishedTopology {
                    version: cluster.topology_version,
                    retired: cluster.retired,
                    moves: cluster.slot_moves,
                    reserved: cluster.slot_transfer,
                    targets: cluster
                        .shards
                        .iter()
                        .filter_map(|(id, shard)| {
                            shard
                                .cluster_publication
                                .as_ref()
                                .map(|p| (id.clone(), p.target))
                        })
                        .collect(),
                };
                let record = self
                    .shard
                    .as_ref()
                    .map(|id| {
                        cluster
                            .shards
                            .remove(id)
                            .ok_or("selected shard is absent from the journal")
                    })
                    .transpose()?;
                (record, Some(topology))
            }
        }))
    }

    fn size_limit(&self) -> usize {
        if self.shared {
            SHARED_LIMIT
        } else {
            SINGLE_LIMIT
        }
    }

    async fn load(&self) -> Result<Option<(JournalData, Option<UpdateVersion>)>> {
        let (bytes, version) = match &self.backend {
            Backend::Local(root) => match fs::read(root.join("state.json")) {
                Ok(bytes) => (bytes, None),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error.into()),
            },
            Backend::Object { store, path } => match store.get(path).await {
                Ok(result) => {
                    if result.meta.size > self.size_limit() as u64 {
                        return Err("failover journal exceeds its size limit".into());
                    }
                    let version = UpdateVersion {
                        e_tag: result.meta.e_tag.clone(),
                        version: result.meta.version.clone(),
                    };
                    if version.e_tag.is_none() {
                        return Err("failover store must return a conditional update ETag".into());
                    }
                    (result.bytes().await?.to_vec(), Some(version))
                }
                Err(slatedb::object_store::Error::NotFound { .. }) => return Ok(None),
                Err(_) => return Err("cannot read failover journal".into()),
            },
        };
        if bytes.len() > self.size_limit() {
            return Err("failover journal exceeds its size limit".into());
        }
        let data = if self.shared {
            let cluster: ClusterRecord =
                serde_json::from_slice(&bytes).map_err(|_| "invalid cluster failover journal")?;
            if cluster.schema != SHARED_SCHEMA || cluster.config != self.config {
                return Err(
                    "shared failover configuration or schema differs from the journal".into(),
                );
            }
            JournalData::Cluster(cluster)
        } else {
            let record: Record =
                serde_json::from_slice(&bytes).map_err(|_| "invalid failover journal")?;
            if record.config != self.config {
                return Err("failover configuration differs from the journal".into());
            }
            JournalData::Writer(Box::new(record))
        };
        Ok(Some((data, version)))
    }

    pub async fn create(&self, record: Record) -> Result<bool> {
        self.write(None, None, &JournalData::Writer(Box::new(record)))
            .await
    }

    pub async fn create_cluster(
        &self,
        topology_version: i64,
        shards: BTreeMap<String, Record>,
    ) -> Result<bool> {
        let record = ClusterRecord {
            schema: SHARED_SCHEMA,
            revision: 0,
            config: self.config.clone(),
            topology_version,
            retired: false,
            slot_transfer: None,
            slot_moves: Vec::new(),
            shards,
        };
        self.write(None, None, &JournalData::Cluster(record)).await
    }

    /// Return false on a lost CAS. Other failures can leave an unknown outcome.
    async fn write(
        &self,
        expected: Option<u64>,
        version: Option<UpdateVersion>,
        record: &JournalData,
    ) -> Result<bool> {
        let bytes = serde_json::to_vec(record)?;
        if bytes.len() > self.size_limit() {
            return Err("failover journal exceeds its size limit".into());
        }
        match &self.backend {
            Backend::Local(root) => {
                let root = root.clone();
                tokio::task::spawn_blocking(move || local_write(root, expected, bytes)).await?
            }
            Backend::Object { store, path } => {
                let mode = version.map_or(PutMode::Create, PutMode::Update);
                match store.put_opts(path, bytes.into(), mode.into()).await {
                    Ok(_) => Ok(true),
                    Err(
                        slatedb::object_store::Error::AlreadyExists { .. }
                        | slatedb::object_store::Error::Precondition { .. },
                    ) => Ok(false),
                    Err(_) => Err("failover journal conditional write outcome is unknown".into()),
                }
            }
        }
    }

    /// The closure has no external effects and may be called again after a CAS conflict.
    pub async fn change(
        &self,
        mut edit: impl FnMut(&mut Record) -> Result<bool>,
    ) -> Result<Record> {
        self.change_with_version(|record, _| edit(record)).await
    }

    pub async fn change_with_version(
        &self,
        mut edit: impl FnMut(&mut Record, Option<i64>) -> Result<bool>,
    ) -> Result<Record> {
        for _ in 0..32 {
            let (mut data, version) = self
                .load()
                .await?
                .ok_or("failover deployment is uninitialized")?;
            let revision = data.revision();
            let (record, changed) = data.edit(self.shard.as_deref(), &mut edit)?;
            if !changed || self.write(Some(revision), version, &data).await? {
                return Ok(record);
            }
            tokio::task::yield_now().await;
        }
        Err("failover journal is contended".into())
    }
}

#[derive(Deserialize)]
struct Revision {
    revision: u64,
}

fn local_write(root: PathBuf, expected: Option<u64>, bytes: Vec<u8>) -> Result<bool> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join("lock"))?;
    lock.lock()?;
    let path = root.join("state.json");
    let current = match fs::read(&path) {
        Ok(bytes) => Some(
            serde_json::from_slice::<Revision>(&bytes)
                .map_err(|_| "invalid failover journal")?
                .revision,
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    if current != expected {
        return Ok(false);
    }
    let staged = root.join(format!(".{}.tmp", Uuid::new_v4()));
    let result = (|| -> std::result::Result<(), Error> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&staged, &path)?;
        File::open(root)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&staged);
    }
    result.map(|()| true)
}
