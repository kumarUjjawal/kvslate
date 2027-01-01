use super::{
    ClusterControl, Config, HostConfig, Journal, Launch, LaunchPhase, Mode, Result, Step, Store,
    check_shard_binding, prefix, verify_writer,
};
use slatedb::object_store::{ObjectStore, path::Path};
use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use uuid::Uuid;

pub struct Managed {
    pub store: Arc<dyn ObjectStore>,
    pub prefix: Path,
    pub address: SocketAddr,
    pub local_directory: Option<PathBuf>,
    pub cluster: Option<ClusterControl>,
    journal: Journal,
    ticket: Uuid,
    invocation: Uuid,
}

impl Managed {
    pub async fn claim(ticket: Uuid) -> Result<Self> {
        let path = std::env::var_os("KVSLATE_FAILOVER_CONFIG")
            .ok_or("managed writer needs KVSLATE_FAILOVER_CONFIG")?;
        let target: usize = std::env::var("KVSLATE_FAILOVER_TARGET")?.parse()?;
        let (config, digest) = Config::load(std::path::Path::new(&path))?;
        let shard = std::env::var("KVSLATE_FAILOVER_SHARD").ok();
        let config = config.select(shard.as_deref())?;
        let host = config
            .targets
            .get(target)
            .ok_or("unknown managed writer target")?;
        let invocation = match &host.host {
            HostConfig::Local { .. } => Uuid::new_v4(),
            HostConfig::Systemd { .. } => Uuid::parse_str(&std::env::var("INVOCATION_ID")?)?,
            HostConfig::Warm => return Err("warm replica cannot claim a writer launch".into()),
        };
        let journal = Journal::new(&config, digest)?;
        let pid = std::process::id();
        let record = journal
            .change(|record| {
                let op = record
                    .pending
                    .as_mut()
                    .ok_or("managed writer has no launch intent")?;
                if op.to.ticket != Some(ticket)
                    || op.to.target != target
                    || op.step != Step::FenceStorage
                    || !op.attempted
                    || op.launch.is_some()
                    || op.paused.is_some()
                    || record
                        .lease
                        .as_ref()
                        .is_none_or(|lease| lease.until_ms <= super::now_ms())
                {
                    return Err("managed writer launch is stale or already claimed".into());
                }
                op.launch = Some(Launch {
                    invocation,
                    pid,
                    phase: LaunchPhase::Opening,
                });
                Ok(true)
            })
            .await?;
        let op = record.pending.ok_or("missing launch record")?;
        let prefix = prefix(&op.to.prefix)?;
        let local_directory = match config.writer_backend() {
            Store::Local { directory } => Some(directory.canonicalize()?),
            Store::S3 { .. } => None,
        };
        let store = config.writer_store()?;
        let cluster = ClusterControl::writer(&config, journal.clone(), ticket)?;
        if cluster.is_some() {
            check_shard_binding(store.as_ref(), &prefix, &journal).await?;
        } else {
            super::reject_unmanaged_shard(store.as_ref(), &prefix).await?;
        }
        verify_writer(
            store.clone(),
            prefix.clone(),
            op.mode == Mode::Bootstrap,
            config.shard.as_ref(),
            config.selected_shard().map(|_| journal.fingerprint()),
            journal.resumable_transfer().await?,
        )
        .await?;
        Ok(Self {
            store,
            prefix,
            address: host.address,
            local_directory,
            cluster,
            journal,
            ticket,
            invocation,
        })
    }

    pub fn stop_context(&self) -> super::StopContext {
        super::StopContext::managed(self.journal.clone(), self.ticket)
    }

    pub async fn allow_listener(&self) -> Result<()> {
        self.mark(LaunchPhase::Opening, LaunchPhase::Fenced).await?;
        loop {
            let state = self
                .journal
                .read()
                .await?
                .ok_or("launch journal disappeared")?;
            let op = state.pending.ok_or("launch was superseded")?;
            if op.to.ticket != Some(self.ticket) || op.paused.is_some() {
                return Err("launch was superseded or paused".into());
            }
            if op.step == Step::OpenListener
                && state.route.target.is_none()
                && state.route.acknowledged
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn listening(&self) -> Result<()> {
        self.mark(LaunchPhase::Fenced, LaunchPhase::Listening).await
    }

    async fn mark(&self, before: LaunchPhase, after: LaunchPhase) -> Result<()> {
        self.journal
            .change(|state| {
                let op = state.pending.as_mut().ok_or("launch was superseded")?;
                let required = match after {
                    LaunchPhase::Fenced => Step::FenceStorage,
                    LaunchPhase::Listening => Step::OpenListener,
                    LaunchPhase::Opening => unreachable!(),
                };
                let launch = op.launch.as_mut().ok_or("missing launch receipt")?;
                if op.step != required
                    || op.paused.is_some()
                    || op.to.ticket != Some(self.ticket)
                    || launch.invocation != self.invocation
                    || launch.phase != before
                {
                    return Err("launch receipt does not match its intent".into());
                }
                launch.phase = after;
                Ok(true)
            })
            .await?;
        Ok(())
    }
}
