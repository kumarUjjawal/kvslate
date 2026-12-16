use std::{path::PathBuf, sync::Arc};

use serde::{Deserialize, Serialize};
use slatedb::object_store::{Error, ObjectStore, ObjectStoreExt, PutMode, path::Path};
use uuid::Uuid;

use super::{Active, Config, Journal, Result, RouteState, prefix};

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StopPhase {
    Draining,
    Stopped,
}

#[derive(Clone)]
pub struct StopContext(Writer);

#[derive(Clone)]
enum Writer {
    Managed(Journal, Uuid),
    Standalone {
        store: Arc<dyn ObjectStore>,
        directory: Option<PathBuf>,
        prefix: Path,
    },
}

pub struct PlannedStop {
    journal: Journal,
    id: Uuid,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
struct Binding {
    deployment: String,
    fingerprint: String,
    node: Uuid,
}

fn binding_path(prefix: &Path) -> Path {
    prefix.clone().join("_kvslate_failover_binding.json")
}

async fn read_binding(store: &dyn ObjectStore, path: &Path) -> Result<Option<Binding>> {
    let result = match store.get(path).await {
        Ok(result) if result.meta.size <= 512 => result,
        Ok(_) => return Err("failover writer binding exceeds its size limit".into()),
        Err(Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let binding: Binding = serde_json::from_slice(&result.bytes().await?)?;
    if binding.deployment.is_empty()
        || binding.deployment.len() > 64
        || !binding
            .deployment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("invalid failover writer binding".into());
    }
    Ok(Some(binding))
}

impl Journal {
    /// A warm writer is provisioned separately. Bind its prefix before the supervisor
    /// can promote it so a later SHUTDOWN can find the same control journal.
    pub async fn bind_warm(&self, config: &Config) -> Result<()> {
        let Some(warm) = &config.warm else {
            return Ok(());
        };
        let store = config.object_store()?;
        let path = binding_path(&prefix(&warm.prefix)?);
        let binding = Binding {
            deployment: config.deployment.clone(),
            fingerprint: self.fingerprint().into(),
            node: warm.node,
        };
        match store
            .put_opts(
                &path,
                serde_json::to_vec(&binding)?.into(),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(_) => {
                if let super::Store::Local { directory } = &config.store {
                    let file = directory.join(path.as_ref());
                    std::fs::File::open(&file)?.sync_all()?;
                    std::fs::File::open(file.parent().unwrap())?.sync_all()?;
                }
                Ok(())
            }
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. })
                if read_binding(store.as_ref(), &path).await?.as_ref() == Some(&binding) =>
            {
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }
}

impl StopContext {
    pub(super) fn managed(journal: Journal, ticket: Uuid) -> Self {
        Self(Writer::Managed(journal, ticket))
    }

    pub fn standalone(
        store: Arc<dyn ObjectStore>,
        directory: Option<PathBuf>,
        prefix: Path,
    ) -> Self {
        Self(Writer::Standalone {
            store,
            directory,
            prefix,
        })
    }

    pub(crate) async fn prepare(&self, node: Option<Uuid>) -> Result<Option<PlannedStop>> {
        match &self.0 {
            Writer::Managed(journal, ticket) => {
                plan_stop(journal.clone(), |writer| writer.ticket == Some(*ticket)).await
            }
            Writer::Standalone {
                store,
                directory,
                prefix,
            } => {
                let Some(node) = node else { return Ok(None) };
                let Some(binding) = read_binding(store.as_ref(), &binding_path(prefix)).await?
                else {
                    return Ok(None);
                };
                if binding.node != node {
                    return Err("failover writer identity differs from the prefix binding".into());
                }
                let journal = Journal::open(
                    directory.as_deref(),
                    store.clone(),
                    &binding.deployment,
                    binding.fingerprint,
                )?;
                plan_stop(journal, |writer| {
                    writer.ticket.is_none()
                        && writer.node == Some(node)
                        && writer.prefix == prefix.as_ref()
                })
                .await
            }
        }
    }
}

async fn plan_stop(
    journal: Journal,
    matches: impl Fn(&Active) -> bool,
) -> Result<Option<PlannedStop>> {
    let id = Uuid::new_v4();
    let record = journal
        .change(|record| {
            if record
                .pending
                .as_ref()
                .is_some_and(|op| matches(&op.to) || op.from.as_ref().is_some_and(&matches))
            {
                return Err("writer is taking part in a failover handoff".into());
            }
            let Some(active) = record.active.as_ref().filter(|active| matches(active)) else {
                return Ok(false);
            };
            if record.planned
                || record.pending.is_some()
                || record.planned_stop.is_some()
                || record.route.target != Some(active.target)
                || !record.route.acknowledged
            {
                return Err("a planned stop cannot claim the serving generation".into());
            }
            record.planned_stop = Some(StopPhase::Draining);
            record.route = RouteState {
                generation: record
                    .route
                    .generation
                    .checked_add(1)
                    .ok_or("route generation exhausted")?,
                operation: id,
                target: None,
                acknowledged: false,
            };
            Ok(true)
        })
        .await?;
    Ok((record.route.operation == id).then_some(PlannedStop { journal, id }))
}

impl PlannedStop {
    pub(crate) async fn finish(self) -> Result<()> {
        self.journal
            .change(|record| {
                if record.route.operation != self.id
                    || record.planned_stop != Some(StopPhase::Draining)
                {
                    return Err("planned stop was superseded".into());
                }
                record.planned_stop = Some(StopPhase::Stopped);
                Ok(true)
            })
            .await?;
        Ok(())
    }
}
