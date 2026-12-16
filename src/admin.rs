use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use slatedb::Db;
use tokio::sync::{oneshot, watch};

use crate::command::syntax;
use crate::failover::{PlannedStop, StopContext};
use crate::operations::{Error, begin_checkpoint};
use crate::resp::Reply;

pub(crate) enum Command {
    Shutdown { save: bool },
    Abort,
    BgSave,
    LastSave,
}

impl Command {
    pub(crate) fn shutdown(args: &[Bytes]) -> Result<Self, Reply> {
        let (mut save, mut nosave, mut immediate, mut abort) = (false, false, false, false);
        for arg in args {
            if arg.eq_ignore_ascii_case(b"SAVE") {
                save = true;
            } else if arg.eq_ignore_ascii_case(b"NOSAVE") {
                nosave = true;
            } else if arg.eq_ignore_ascii_case(b"NOW") || arg.eq_ignore_ascii_case(b"FORCE") {
                immediate = true;
            } else if arg.eq_ignore_ascii_case(b"ABORT") {
                abort = true;
            } else {
                return Err(syntax());
            }
        }
        if save && nosave || abort && (save || nosave || immediate) {
            return Err(syntax());
        }
        Ok(if abort {
            Self::Abort
        } else {
            Self::Shutdown { save }
        })
    }

    pub(crate) fn bgsave(args: &[Bytes]) -> Result<Self, Reply> {
        match args {
            [] => Ok(Self::BgSave),
            [arg] if arg.eq_ignore_ascii_case(b"SCHEDULE") => Ok(Self::BgSave),
            _ => Err(syntax()),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Persistence {
    pub(crate) last_save: i64,
    pub(crate) running: bool,
    pub(crate) ok: bool,
}

pub(crate) const SAVE_BUSY: &str = "ERR Background save already in progress";
pub(crate) const SAVE_UNSUPPORTED: &str =
    "ERR Kvslate checkpoints require a standalone writable primary";

#[derive(Clone, Copy)]
pub(crate) enum Stop {
    Signal,
    Command { save: bool },
}

pub(crate) struct Admin {
    db: Arc<Db>,
    persistence: Mutex<Persistence>,
    changed: watch::Sender<()>,
    pub(crate) drain: watch::Sender<Option<Stop>>,
    stop_context: Option<StopContext>,
    planned: Mutex<Option<PlannedStop>>,
}

impl Admin {
    pub(crate) fn new(db: Arc<Db>, stop_context: Option<StopContext>) -> Self {
        let last_save = db
            .manifest()
            .checkpoints()
            .iter()
            .filter(|checkpoint| checkpoint.expire_time.is_none())
            .map(|checkpoint| checkpoint.create_time.timestamp())
            .max()
            .unwrap_or(0);
        Self {
            db,
            persistence: Mutex::new(Persistence {
                last_save,
                running: false,
                ok: true,
            }),
            changed: watch::channel(()).0,
            drain: watch::channel(None).0,
            stop_context,
            planned: Mutex::new(None),
        }
    }

    pub(crate) fn persistence(&self) -> Persistence {
        *self.persistence.lock().unwrap()
    }

    pub(crate) fn prepare_batch(
        &self,
        batch: &mut crate::transaction::Batch,
        allowed: bool,
    ) -> bool {
        use crate::transaction::Queued;

        let mut scheduled = false;
        for command in &mut batch.commands {
            let reply = match command {
                Queued::LastSave => Reply::Integer(self.persistence().last_save),
                Queued::BgSave if !allowed => Reply::error(SAVE_UNSUPPORTED),
                Queued::BgSave if self.persistence().running => Reply::error(SAVE_BUSY),
                Queued::BgSave => {
                    scheduled = true;
                    Reply::Simple("Background saving scheduled")
                }
                _ => continue,
            };
            *command = Queued::Immediate(reply);
        }
        scheduled
    }

    pub(crate) async fn bgsave(self: &Arc<Self>, budget: Duration) -> Reply {
        {
            let mut state = self.persistence.lock().unwrap();
            if state.running {
                return Reply::error(SAVE_BUSY);
            }
            state.running = true;
        }
        let admin = self.clone();
        let (started, accepted) = oneshot::channel();
        tokio::spawn(async move {
            let checkpoint = begin_checkpoint(&admin.db).await;
            let _ = started.send(checkpoint.is_ok());
            let result = async {
                let id = checkpoint?.wait().await?.id;
                admin.checkpoint_time(id).await
            }
            .await;
            let mut state = admin.persistence.lock().unwrap();
            state.running = false;
            state.ok = result.is_ok();
            match result {
                Ok(saved) => state.last_save = state.last_save.max(saved),
                Err(error) => tracing::warn!(%error, "background checkpoint failed"),
            }
            admin.changed.send_replace(());
        });
        // Reserve the snapshot in engine order. The background task keeps owning
        // the slot if the start deadline expires, since SlateDB can still finish.
        match tokio::time::timeout(budget, accepted).await {
            Ok(Ok(true)) => Reply::Simple("Background saving started"),
            Ok(_) => Reply::error("ERR Could not start background save"),
            Err(_) => Reply::error("ERR Background save start timed out"),
        }
    }

    async fn checkpoint_time(&self, id: uuid::Uuid) -> Result<i64, Error> {
        // The checkpoint can be durable before the writer refreshes its local manifest.
        self.db.refresh_manifest().await?;
        let manifest = self.db.manifest();
        let checkpoint = manifest
            .checkpoints()
            .iter()
            .find(|entry| entry.id == id)
            .ok_or("successful checkpoint missing from the refreshed manifest")?;
        tracing::info!(%id, "background checkpoint completed");
        Ok(checkpoint.create_time.timestamp())
    }

    pub(crate) async fn prepare_stop(&self, node: Option<uuid::Uuid>) -> Result<(), Error> {
        if let Some(context) = &self.stop_context {
            let planned = context.prepare(node).await?;
            *self.planned.lock().unwrap() = planned;
        }
        Ok(())
    }

    pub(crate) async fn finish_stop(&self) -> Result<(), Error> {
        let planned = self.planned.lock().unwrap().take();
        if let Some(planned) = planned {
            planned.finish().await?;
        }
        Ok(())
    }

    pub(crate) async fn wait_for_save(&self) {
        let mut changes = self.changed.subscribe();
        while self.persistence().running {
            let _ = changes.changed().await;
        }
    }
}
