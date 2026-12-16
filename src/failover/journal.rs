use super::{Config, Error, Record, Result, Store};
use slatedb::object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::Arc,
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Journal {
    config: String,
    backend: Backend,
}

#[derive(Clone)]
enum Backend {
    Local(PathBuf),
    Object {
        store: Arc<dyn ObjectStore>,
        path: Path,
    },
}

impl Journal {
    pub fn new(config: &Config, digest: String) -> Result<Self> {
        let directory = match &config.store {
            Store::Local { directory } => Some(directory.as_path()),
            Store::S3 { .. } => None,
        };
        Self::open(
            directory,
            config.object_store()?,
            &config.deployment,
            digest,
        )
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
        Ok(Self { config, backend })
    }

    pub fn fingerprint(&self) -> &str {
        &self.config
    }

    pub async fn read(&self) -> Result<Option<Record>> {
        Ok(self.load().await?.map(|(record, _)| record))
    }

    async fn load(&self) -> Result<Option<(Record, Option<UpdateVersion>)>> {
        let (bytes, version) = match &self.backend {
            Backend::Local(root) => match fs::read(root.join("state.json")) {
                Ok(bytes) => (bytes, None),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error.into()),
            },
            Backend::Object { store, path } => match store.get(path).await {
                Ok(result) => {
                    if result.meta.size > 32 * 1024 {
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
        let record: Record =
            serde_json::from_slice(&bytes).map_err(|_| "invalid failover journal")?;
        if record.config != self.config {
            return Err("failover configuration differs from the journal".into());
        }
        Ok(Some((record, version)))
    }

    pub async fn create(&self, record: Record) -> Result<bool> {
        self.write(None, None, &record).await
    }

    /// Return false on a lost CAS. Other failures can leave an unknown outcome.
    async fn write(
        &self,
        expected: Option<u64>,
        version: Option<UpdateVersion>,
        record: &Record,
    ) -> Result<bool> {
        let bytes = serde_json::to_vec(record)?;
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
        for _ in 0..32 {
            let (mut record, version) = self
                .load()
                .await?
                .ok_or("failover deployment is uninitialized")?;
            let revision = record.revision;
            if !edit(&mut record)? {
                return Ok(record);
            }
            record.revision = revision
                .checked_add(1)
                .ok_or("failover journal revision exhausted")?;
            if self.write(Some(revision), version, &record).await? {
                return Ok(record);
            }
            tokio::task::yield_now().await;
        }
        Err("failover journal is contended".into())
    }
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
            serde_json::from_slice::<Record>(&bytes)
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
