use kvslate::failover::{
    ClusterPublication, Config, Journal, Result, RouteState, SHARD_GRANT, ShardConfig, Step,
    StopPhase, now_ms,
};
use std::time::{Duration, Instant};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    task::JoinSet,
};
use uuid::Uuid;

/// Mutations compare the serving generation and supervisor token. Closure is
/// confirmed by the process that owns the listener, after all tasks have exited.
pub trait Route {
    async fn inspect(&self) -> Result<RouteState>;
    async fn withdraw(&self, owner: Uuid, operation: Uuid, expected: u64) -> Result<()>;
    async fn close_sessions(&mut self, owner: Uuid, operation: Uuid) -> Result<bool>;
    async fn publish(
        &self,
        owner: Uuid,
        operation: Uuid,
        expected: u64,
        target: usize,
    ) -> Result<()>;
}

pub struct JournalRoute<'a> {
    journal: &'a Journal,
    shard: Option<&'a ShardConfig>,
    withdrawal: Option<(Uuid, Instant)>,
}

impl<'a> JournalRoute<'a> {
    pub fn new(journal: &'a Journal, shard: Option<&'a ShardConfig>) -> Self {
        Self {
            journal,
            shard,
            withdrawal: None,
        }
    }
}

impl Route for JournalRoute<'_> {
    async fn inspect(&self) -> Result<RouteState> {
        Ok(self
            .journal
            .read()
            .await?
            .ok_or("failover route is uninitialized")?
            .route)
    }

    async fn withdraw(&self, owner: Uuid, operation: Uuid, expected: u64) -> Result<()> {
        self.apply(owner, operation, expected, None).await
    }

    async fn close_sessions(&mut self, owner: Uuid, operation: Uuid) -> Result<bool> {
        let route = self.inspect().await?;
        check_withdrawn(&route, operation)?;
        if route.acknowledged || self.shard.is_none() {
            return Ok(route.acknowledged);
        }
        // A successor can wait again. No grant based on a read started
        // before withdrawal can still be valid after this interval.
        if self.withdrawal.is_none_or(|(id, _)| id != operation) {
            self.withdrawal = Some((operation, Instant::now()));
        }
        if self
            .withdrawal
            .is_some_and(|(_, observed)| observed.elapsed() < SHARD_GRANT)
        {
            return Ok(false);
        }
        self.journal
            .change(|state| {
                if !state.owns(owner) {
                    return Err("supervisor lease lost".into());
                }
                check_withdrawn(&state.route, operation)?;
                let op = state.pending.as_ref().ok_or("no pending withdrawal")?;
                if op.id != operation
                    || op.step != Step::Withdraw
                    || op.paused.is_some()
                    || state.route.generation != route.generation
                {
                    return Err("withdrawal intent changed".into());
                }
                state.route.acknowledged = true;
                Ok(true)
            })
            .await?;
        Ok(true)
    }

    async fn publish(
        &self,
        owner: Uuid,
        operation: Uuid,
        expected: u64,
        target: usize,
    ) -> Result<()> {
        self.apply(owner, operation, expected, Some(target)).await
    }
}

impl JournalRoute<'_> {
    async fn apply(
        &self,
        owner: Uuid,
        id: Uuid,
        expected: u64,
        target: Option<usize>,
    ) -> Result<()> {
        self.journal
            .change_with_version(|state, shared_version| {
                if !state.owns(owner) {
                    return Err("supervisor lease lost".into());
                }
                let op = state
                    .pending
                    .as_mut()
                    .filter(|op| op.id == id && op.paused.is_none())
                    .ok_or("route operation has no matching intent")?;
                if state.route.operation == id && state.route.target == target {
                    return Ok(false);
                }
                if state.route.generation != expected || !state.route.acknowledged {
                    return Err("route generation is stale or unconfirmed".into());
                }
                match target {
                    None if op.step == Step::Withdraw
                        && (state.route.target == op.from.as_ref().map(|a| a.target)
                            || state.planned_stop == Some(StopPhase::Stopped)
                                && state.route.target.is_none()) =>
                    {
                        op.withdrawal_ms = Some(now_ms());
                    }
                    Some(target)
                        if op.step == Step::Publish
                            && state.route.target.is_none()
                            && target == op.to.target => {}
                    _ => return Err("invalid route transition".into()),
                }
                let generation = expected
                    .checked_add(1)
                    .ok_or("route generation exhausted")?;
                if let Some((shard, target)) = self.shard.zip(target) {
                    let version = match shared_version {
                        Some(version) => version
                            .checked_add(1)
                            .ok_or("cluster topology version exhausted")?,
                        None => shard.publication_version(generation)?,
                    };
                    state.cluster_publication = Some(ClusterPublication { version, target });
                }
                state.route = RouteState {
                    generation,
                    operation: id,
                    target,
                    acknowledged: self.shard.is_some() && target.is_some(),
                };
                Ok(true)
            })
            .await?;
        Ok(())
    }
}

fn check_withdrawn(route: &RouteState, operation: Uuid) -> Result<()> {
    if route.operation != operation || route.target.is_some() {
        return Err("withdrawal generation changed".into());
    }
    Ok(())
}

pub async fn run(config: &Config, journal: &Journal) -> Result<()> {
    let stable = config
        .stable
        .ok_or("shard failover uses cluster redirects instead of a proxy")?;
    let listener = TcpListener::bind(stable).await?;
    let mut installed = None;
    let mut sessions = JoinSet::new();
    let mut poll = tokio::time::interval(Duration::from_millis(50));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = poll.tick() => {
                let result = tokio::time::timeout(Duration::from_millis(config.probe_timeout_ms), journal.read()).await;
                let route = match result {
                    Ok(Ok(Some(record))) => record.route,
                    _ => {
                        installed = None;
                        sessions.shutdown().await;
                        continue;
                    }
                };
                if installed.as_ref() != Some(&route) {
                    sessions.shutdown().await;
                    installed = None;
                    if !route.acknowledged {
                        let result = journal.change(|state| {
                            if state.route != route {
                                return Ok(false);
                            }
                            state.route.acknowledged = true;
                            Ok(true)
                        }).await;
                        match result {
                            Ok(state) if state.route.generation == route.generation => {
                                installed = Some(state.route);
                            }
                            _ => continue,
                        }
                    } else {
                        installed = Some(route);
                    }
                }
            }
            _ = sessions.join_next(), if !sessions.is_empty() => {}
            result = listener.accept() => {
                let (mut client, _) = result?;
                let Some(target) = installed.as_ref().and_then(|route| route.target) else { continue };
                let address = config.targets.get(target).ok_or("unknown route target")?.address;
                if sessions.len() >= 1024 { continue; }
                sessions.spawn(async move {
                    if let Ok(Ok(mut upstream)) = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(address)).await {
                        let _ = copy_bidirectional(&mut client, &mut upstream).await;
                    }
                });
            }
        }
    }
}
