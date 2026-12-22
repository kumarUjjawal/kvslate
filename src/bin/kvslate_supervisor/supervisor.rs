use super::{
    host::{Host, Hosts, Service},
    probe::{Info, Probe},
    route::{JournalRoute, Route},
};
use kvslate::failover::{
    Active, Cause, Completed, Config, Handoff, Journal, LaunchPhase, Lease, Mode, Proof, Record,
    Result, RouteState, SLOT_TRANSFER_BUSY, Step, StopPhase, bind_shard, now_ms, prefix,
    verify_replica_prefix, verify_writer,
};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use uuid::Uuid;

pub async fn init(config: &Config, journal: &Journal) -> Result<()> {
    let created = if let Some(ids) = config.cluster_shards() {
        let writers = ids
            .map(|id| config.select(Some(id)))
            .collect::<Result<Vec<_>>>()?;
        for writer in &writers {
            verify_initial_prefix(writer).await?;
        }
        let mut shards = std::collections::BTreeMap::new();
        for writer in &writers {
            bind_shard(writer, journal).await?;
            let id = writer.selected_shard().ok_or("missing primary ID")?;
            shards.insert(id.to_owned(), initial_record(writer, journal));
        }
        journal
            .create_cluster(
                config.cluster_version().ok_or("missing topology version")?,
                shards,
            )
            .await?
    } else {
        verify_initial_prefix(config).await?;
        if config.cluster {
            bind_shard(config, journal).await?;
        }
        journal.create(initial_record(config, journal)).await?
    };
    if !created {
        return Err("failover deployment already initialized".into());
    }
    Ok(())
}

async fn verify_initial_prefix(config: &Config) -> Result<()> {
    let store = config.writer_store()?;
    let path = prefix(&config.prefix)?;
    if config.shard.is_none() {
        kvslate::failover::reject_unmanaged_shard(store.as_ref(), &path).await?;
    }
    verify_writer(store, path, true, config.shard.as_ref(), None, None).await
}

fn initial_record(config: &Config, journal: &Journal) -> Record {
    let to = Active {
        target: config.primary,
        prefix: config.prefix.clone(),
        ticket: Some(Uuid::new_v4()),
        node: None,
    };
    let pending = operation(Mode::Bootstrap, Cause::Bootstrap, None, to, now_ms());
    Record {
        revision: 0,
        config: journal.fingerprint().into(),
        lease: None,
        route: RouteState {
            generation: 0,
            operation: pending.id,
            target: None,
            acknowledged: config.cluster,
        },
        cluster_publication: None,
        active: None,
        planned: false,
        planned_stop: None,
        pending: Some(pending),
        last_failover: None,
    }
}

pub async fn request_switchover(journal: &Journal) -> Result<()> {
    journal
        .change(|state| {
            if state.active.is_none() || state.pending.is_some() {
                return Err(
                    "failover deployment has no available writer or already has a handoff".into(),
                );
            }
            if state.planned_stop == Some(StopPhase::Draining) {
                return Err("planned shutdown is still draining".into());
            }
            state.planned = true;
            Ok(true)
        })
        .await?;
    Ok(())
}

fn operation(
    mode: Mode,
    cause: Cause,
    from: Option<Active>,
    to: Active,
    detected_ms: u64,
) -> Handoff {
    Handoff {
        id: Uuid::new_v4(),
        mode,
        cause,
        from,
        to,
        step: if mode == Mode::Promote {
            Step::Withdraw
        } else {
            Step::FenceStorage
        },
        intent_ms: now_ms(),
        attempted: false,
        launch: None,
        proof: None,
        paused: None,
        steps: Vec::new(),
        detected_ms,
        withdrawal_ms: None,
        first_write_ms: None,
    }
}

pub struct Supervisor<'a> {
    config: &'a Config,
    journal: &'a Journal,
    route: JournalRoute<'a>,
    hosts: Hosts<'a>,
    owner: Uuid,
    probe: Probe,
    launched: Option<Uuid>,
}

impl<'a> Supervisor<'a> {
    pub fn new(config: &'a Config, journal: &'a Journal, file: &'a Path) -> Result<Self> {
        Ok(Self {
            config,
            journal,
            route: JournalRoute::new(journal, config.shard.as_ref()),
            hosts: Hosts {
                config: file,
                targets: &config.targets,
                shard: config.selected_shard(),
                children: Default::default(),
            },
            owner: Uuid::new_v4(),
            probe: Probe::new(config)?,
            launched: None,
        })
    }

    pub async fn run(mut self) -> Result<()> {
        self.journal.bind_warm(self.config).await?;
        let mut failures = 0u32;
        let mut next_probe = Instant::now();
        let mut their_lease = false;
        let mut transfer_blocked = false;
        loop {
            self.hosts
                .children
                .retain(|_, child| child.try_wait().is_ok_and(|state| state.is_none()));
            let state = self.lease().await?;
            if !state.owns(self.owner) {
                if !their_lease {
                    eprintln!("waiting for the active supervisor lease");
                }
                their_lease = true;
                failures = 0;
                self.wait().await;
                continue;
            }
            their_lease = false;
            if let Some(op) = state.pending {
                if op.paused.is_some() {
                    return Err("handoff paused for operator reconciliation; see status".into());
                }
                if now_ms().saturating_sub(op.intent_ms) >= self.config.handoff_timeout_ms {
                    self.pause(&op, "step deadline elapsed with an unconfirmed outcome")
                        .await?;
                } else if let Err(error) = self.advance(&op).await {
                    // External error text can contain untrusted replies or configuration.
                    if error.to_string() == "supervisor lease lost" {
                        continue;
                    }
                    self.pause(&op, "step failed or outcome could not be attributed")
                        .await?;
                }
                failures = 0;
                self.wait().await;
                continue;
            }
            if let Some(phase) = state.planned_stop {
                failures = 0;
                if phase == StopPhase::Stopped && state.planned && state.route.acknowledged {
                    let active = state.active.ok_or("planned stop has no writer")?;
                    self.begin(active, Cause::Planned, now_ms(), true).await?;
                }
                self.wait().await;
                continue;
            }
            if Instant::now() < next_probe {
                self.wait().await;
                continue;
            }
            let active = state.active.ok_or("deployment has no serving writer")?;
            let target = self
                .config
                .targets
                .get(active.target)
                .ok_or("unknown serving writer")?;
            self.probe.refresh(self.config, self.journal).await?;
            let (direct, routed) =
                tokio::join!(self.probe.durable(target.probe_address(), target), async {
                    match self.config.stable {
                        Some(stable) => self.probe.durable(stable, target).await,
                        None => false,
                    }
                },);
            next_probe = Instant::now() + Duration::from_millis(self.config.probe_interval_ms);
            failures = if direct || routed {
                0
            } else {
                failures.saturating_add(1)
            };
            let cooling_down = state.last_failover.as_ref().is_some_and(|last| {
                last.mode != Mode::Bootstrap
                    && now_ms().saturating_sub(last.complete_ms) < self.config.cooldown_ms
            });
            if !cooling_down && (state.planned || failures >= self.config.failures) {
                let detected = now_ms();
                let cause = if state.planned {
                    Cause::Planned
                } else {
                    Cause::DurableProbeFailed
                };
                match self.begin(active, cause, detected, false).await {
                    Ok(()) => transfer_blocked = false,
                    Err(error) if error.to_string() == SLOT_TRANSFER_BUSY => {
                        if !transfer_blocked {
                            eprintln!("{SLOT_TRANSFER_BUSY}");
                        }
                        transfer_blocked = true;
                        failures = 0;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
    }

    async fn wait(&self) {
        tokio::time::sleep(Duration::from_millis(
            (self.config.lease_ms / 8).clamp(10, 100),
        ))
        .await;
    }

    async fn lease(&self) -> Result<Record> {
        self.journal
            .change(|state| {
                let now = now_ms();
                if let Some(lease) = &state.lease
                    && lease.until_ms > now
                    && (lease.holder != self.owner
                        || lease.until_ms - now > self.config.lease_ms / 2)
                {
                    return Ok(false);
                }
                state.lease = Some(Lease {
                    holder: self.owner,
                    until_ms: now.saturating_add(self.config.lease_ms),
                });
                Ok(true)
            })
            .await
    }

    async fn begin(
        &self,
        active: Active,
        cause: Cause,
        detected: u64,
        stopped: bool,
    ) -> Result<()> {
        let warm = if stopped {
            None
        } else {
            self.warm_candidate(&active).await
        };
        let op = match warm {
            Some((to, proof)) => {
                let mut op = operation(Mode::Promote, cause, Some(active.clone()), to, detected);
                op.proof = Some(proof);
                op
            }
            None => {
                let to = self.cold_target(&active)?;
                operation(Mode::Restart, cause, Some(active.clone()), to, detected)
            }
        };
        self.journal
            .change(|state| {
                if !state.owns(self.owner) {
                    return Err("supervisor lease lost".into());
                }
                if !stopped && state.planned_stop.is_some() {
                    return Ok(false);
                }
                if state.pending.is_some()
                    || state.active.as_ref() != Some(&active)
                    || state.route.target != (!stopped).then_some(active.target)
                    || !state.route.acknowledged
                {
                    return Err("serving generation changed during failure detection".into());
                }
                state.planned = false;
                state.pending = Some(op.clone());
                Ok(true)
            })
            .await?;
        Ok(())
    }

    fn cold_target(&self, active: &Active) -> Result<Active> {
        let target = self
            .config
            .targets
            .iter()
            .enumerate()
            .find(|(index, target)| {
                *index != active.target
                    && !matches!(target.host, kvslate::failover::HostConfig::Warm)
            })
            .map(|(index, _)| index)
            .ok_or("no prepared same-prefix replacement")?;
        Ok(Active {
            target,
            prefix: active.prefix.clone(),
            ticket: Some(Uuid::new_v4()),
            node: active.node,
        })
    }

    async fn warm_candidate(&self, active: &Active) -> Option<(Active, Proof)> {
        let warm = self.config.warm.as_ref()?;
        if warm.target == active.target || warm.prefix == active.prefix {
            return None;
        }
        let store = self.config.object_store().ok()?;
        let path = prefix(&warm.prefix).ok()?;
        let candidate = &self.config.targets[warm.target];
        let primary = &self.config.targets[active.target];
        let (source, replica, binding) = tokio::join!(
            self.probe.info(primary),
            self.probe.info(candidate),
            tokio::time::timeout(
                self.probe.timeout,
                verify_replica_prefix(store, path, warm.node)
            ),
        );
        binding.ok()?.ok()?;
        let source = source.ok()?;
        let replica = replica.ok()?;
        let proof = Proof {
            source: source.uuid("kvslate_node_id")?,
            candidate: warm.node,
            stream: source.get("master_replid").to_owned(),
            offset: source.offset("master_repl_offset")?,
        };
        if source.get("role") != "master"
            || source.get("kvslate_fenced") != "0"
            || !valid_stream(&proof.stream)
            || active.node.is_some_and(|id| id != proof.source)
            || !matching_replica(&replica, &proof)
            || replica.get("master_link_status") != "up"
            || replica.get("master_sync_in_progress") != "0"
            || replica.offset("slave_repl_offset").is_none_or(|n| n < 0)
        {
            return None;
        }
        let to = Active {
            target: warm.target,
            prefix: warm.prefix.clone(),
            ticket: None,
            node: Some(warm.node),
        };
        Some((to, proof))
    }

    async fn edit(
        &self,
        op: &Handoff,
        mut change: impl FnMut(&mut Handoff) -> Result<()>,
    ) -> Result<()> {
        self.journal
            .change(|state| {
                if !state.owns(self.owner) {
                    return Err("supervisor lease lost".into());
                }
                let current = state
                    .pending
                    .as_mut()
                    .filter(|current| {
                        current.id == op.id && current.step == op.step && current.paused.is_none()
                    })
                    .ok_or("handoff intent changed")?;
                change(current)?;
                Ok(true)
            })
            .await?;
        Ok(())
    }

    async fn step(&self, op: &Handoff, next: Step) -> Result<()> {
        self.edit(op, |current| {
            current.advance(next);
            Ok(())
        })
        .await
    }

    async fn mark_attempted(&self, op: &Handoff) -> Result<()> {
        self.edit(op, |current| {
            if current.attempted {
                return Err("handoff mutation is already pending".into());
            }
            current.attempted = true;
            Ok(())
        })
        .await
    }

    async fn pause(&self, snapshot: &Handoff, reason: &str) -> Result<()> {
        self.journal
            .change(|state| {
                if !state.owns(self.owner) {
                    return Err("supervisor lease lost".into());
                }
                let op = state
                    .pending
                    .as_mut()
                    .filter(|op| op.id == snapshot.id)
                    .ok_or("handoff changed")?;
                op.paused = Some(reason.into());
                if state.route.operation == op.id && state.route.target.is_some() {
                    state.route.target = None;
                    state.route.acknowledged = false;
                    state.route.generation = state
                        .route
                        .generation
                        .checked_add(1)
                        .ok_or("route generation exhausted")?;
                }
                Ok(true)
            })
            .await?;
        eprintln!(
            "handoff {} paused at {:?}: {reason}",
            snapshot.id, snapshot.step
        );
        Ok(())
    }

    async fn advance(&mut self, op: &Handoff) -> Result<()> {
        match op.step {
            Step::FenceStorage => self.fence_storage(op).await,
            Step::Withdraw => {
                let route = self.route.inspect().await?;
                if route.operation != op.id || route.target.is_some() {
                    self.route
                        .withdraw(self.owner, op.id, route.generation)
                        .await?;
                }
                if self.route.close_sessions(self.owner, op.id).await? {
                    self.step(
                        op,
                        if op.mode == Mode::Promote {
                            Step::SealSource
                        } else {
                            Step::OpenListener
                        },
                    )
                    .await?;
                }
                Ok(())
            }
            Step::OpenListener => {
                if op
                    .launch
                    .as_ref()
                    .is_some_and(|launch| launch.phase == LaunchPhase::Listening)
                {
                    self.step(op, Step::Verify).await?;
                }
                Ok(())
            }
            Step::SealSource => self.seal_source(op).await,
            Step::AwaitProof => self.await_proof(op).await,
            Step::Promote => self.promote(op).await,
            Step::Verify => {
                if self.probe_replacement(op, false).await? {
                    self.edit(op, |op| {
                        op.first_write_ms = Some(now_ms());
                        op.advance(Step::Publish);
                        Ok(())
                    })
                    .await?;
                }
                Ok(())
            }
            Step::Publish => {
                // Host identity can change between a durable check and publication.
                if !self.probe_replacement(op, false).await? {
                    return Ok(());
                }
                let route = self.route.inspect().await?;
                self.route
                    .publish(self.owner, op.id, route.generation, op.to.target)
                    .await?;
                self.step(op, Step::Confirm).await
            }
            Step::Confirm => {
                let route = self.route.inspect().await?;
                if route.operation != op.id || route.target != Some(op.to.target) {
                    return Err("published generation does not match the handoff".into());
                }
                if route.acknowledged && self.probe_replacement(op, true).await? {
                    self.complete(op).await?;
                }
                Ok(())
            }
        }
    }

    async fn fence_storage(&mut self, op: &Handoff) -> Result<()> {
        if let Some(launch) = &op.launch {
            if launch.phase == LaunchPhase::Fenced {
                self.step(op, Step::Withdraw).await?;
            }
            return Ok(());
        }
        let ticket = op.to.ticket.ok_or("managed launch has no ticket")?;
        if self.launched != Some(ticket) {
            if !op.attempted {
                if matches!(
                    tokio::time::timeout(
                        self.probe.timeout,
                        tokio::net::TcpStream::connect(self.config.targets[op.to.target].address,)
                    )
                    .await,
                    Ok(Ok(_))
                ) {
                    return self
                        .pause(op, "prepared replacement listener is already occupied")
                        .await;
                }
                self.mark_attempted(op).await?;
            }
            // A duplicate start with this ticket cannot claim a second writer open.
            tokio::time::timeout(self.probe.timeout, self.hosts.start(op.to.target, ticket))
                .await??;
            self.launched = Some(ticket);
        }
        Ok(())
    }

    async fn seal_source(&self, op: &Handoff) -> Result<()> {
        let source = op.from.as_ref().ok_or("seal has no source")?;
        let target = &self.config.targets[source.target];
        let proof = op.proof.as_ref().ok_or("seal has no identity proof")?;
        let info = self.probe.info(target).await;
        if let Ok(info) = &info {
            if info.uuid("kvslate_node_id") != Some(proof.source) {
                return Err("source identity changed before seal".into());
            }
            if info.get("kvslate_fenced") == "1" {
                if !op.attempted
                    || info.uuid("kvslate_fence_candidate") != Some(proof.candidate)
                    || info.get("master_replid") != proof.stream
                {
                    return Err("source seal does not match the recorded intent".into());
                }
                let offset = info
                    .offset("kvslate_fence_offset")
                    .filter(|offset| *offset >= proof.offset)
                    .ok_or("invalid source seal offset")?;
                self.edit(op, |current| {
                    current
                        .proof
                        .as_mut()
                        .ok_or("missing handoff proof")?
                        .offset = offset;
                    current.advance(Step::AwaitProof);
                    Ok(())
                })
                .await?;
                return Ok(());
            }
            if info.get("role") != "master"
                || info.get("kvslate_fenced") != "0"
                || info.get("master_replid") != proof.stream
                || info
                    .offset("master_repl_offset")
                    .is_none_or(|offset| offset < proof.offset)
            {
                return Err("source role or durable history changed before seal".into());
            }
        }
        if op.attempted {
            // The command may still be queued. Only an attributable seal can advance.
            return Ok(());
        }
        if info.is_err() {
            return self.fallback(op).await;
        }
        self.mark_attempted(op).await?;
        let reply = self
            .probe
            .at(
                target.probe_address(),
                target,
                &["REPLCONF", "kvslate-fence", &proof.candidate.to_string()],
                true,
            )
            .await;
        if let Ok(Value::ServerError(error)) = reply
            && error.details() == Some("fence refused: candidate is not following this primary")
        {
            self.fallback(op).await?;
        }
        Ok(())
    }

    async fn fallback(&self, op: &Handoff) -> Result<()> {
        let to = self.cold_target(op.from.as_ref().ok_or("fallback has no source")?)?;
        self.edit(op, |current| {
            current.mode = Mode::Restart;
            current.to = to.clone();
            current.proof = None;
            current.advance(Step::FenceStorage);
            Ok(())
        })
        .await
    }

    async fn await_proof(&self, op: &Handoff) -> Result<()> {
        let proof = op.proof.as_ref().ok_or("promotion has no source proof")?;
        if let Ok(info) = self.probe.info(&self.config.targets[op.to.target]).await
            && proof_ready(&info, proof)
        {
            self.step(op, Step::Promote).await?;
        }
        Ok(())
    }

    async fn promote(&self, op: &Handoff) -> Result<()> {
        let proof = op.proof.as_ref().ok_or("promotion has no source proof")?;
        let target = &self.config.targets[op.to.target];
        let Ok(info) = self.probe.info(target).await else {
            return Ok(());
        };
        if promoted(&info, proof) {
            if !op.attempted {
                return Err("replica promotion predates its handoff intent".into());
            }
            self.step(op, Step::Verify).await?;
        } else if !op.attempted && proof_ready(&info, proof) {
            self.mark_attempted(op).await?;
            let _ = self
                .probe
                .at(
                    target.probe_address(),
                    target,
                    &["REPLICAOF", "NO", "ONE"],
                    true,
                )
                .await;
        }
        Ok(())
    }

    async fn probe_replacement(&mut self, op: &Handoff, stable: bool) -> Result<bool> {
        let target = &self.config.targets[op.to.target];
        if let Some(proof) = &op.proof {
            let Ok(info) = self.probe.info(target).await else {
                return Ok(false);
            };
            if !promoted(&info, proof) {
                return Err("unverified promoted writer identity".into());
            }
        } else if let (Some(ticket), Some(launch)) = (op.to.ticket, &op.launch) {
            let service = tokio::time::timeout(
                self.probe.timeout,
                self.hosts.inspect(op.to.target, ticket, launch),
            )
            .await??;
            match service {
                Service::Running => {}
                Service::Pending => return Ok(false),
                Service::Stopped | Service::Unknown => {
                    return Err("replacement service invocation cannot be verified".into());
                }
            }
        } else {
            return Err("replacement has no attributable service invocation".into());
        }
        self.probe.refresh(self.config, self.journal).await?;
        Ok(self
            .probe
            .durable(
                if stable {
                    self.config.stable.unwrap_or_else(|| target.probe_address())
                } else {
                    target.probe_address()
                },
                target,
            )
            .await)
    }

    async fn complete(&self, op: &Handoff) -> Result<()> {
        self.journal
            .change(|state| {
                if !state.owns(self.owner) {
                    return Err("supervisor lease lost".into());
                }
                let mut current = state
                    .pending
                    .take()
                    .filter(|current| {
                        current.id == op.id
                            && current.step == Step::Confirm
                            && current.paused.is_none()
                    })
                    .ok_or("confirmation superseded")?;
                current.complete_step();
                let complete = now_ms();
                state.active = Some(current.to);
                state.planned_stop = None;
                state.last_failover = Some(Completed {
                    id: current.id,
                    mode: current.mode,
                    cause: current.cause,
                    detected_ms: current.detected_ms,
                    withdrawal_ms: current.withdrawal_ms,
                    first_write_ms: current
                        .first_write_ms
                        .ok_or("missing durable replacement check")?,
                    complete_ms: complete,
                    duration_ms: complete.saturating_sub(current.detected_ms),
                    steps: current.steps,
                });
                Ok(true)
            })
            .await?;
        Ok(())
    }
}

use redis::Value;

fn valid_stream(stream: &str) -> bool {
    stream.len() == 40
        && stream.bytes().all(|b| b.is_ascii_hexdigit())
        && stream.bytes().any(|b| b != b'0')
}

fn matching_replica(info: &Info, proof: &Proof) -> bool {
    info.get("role") == "slave"
        && info.uuid("kvslate_node_id") == Some(proof.candidate)
        && info.uuid("kvslate_upstream_id") == Some(proof.source)
        && info.get("master_replid") == proof.stream
}

fn proof_ready(info: &Info, proof: &Proof) -> bool {
    matching_replica(info, proof)
        && info.get("kvslate_promotion_ready") == "1"
        && info.offset("slave_repl_offset") == Some(proof.offset)
}

fn promoted(info: &Info, proof: &Proof) -> bool {
    info.get("role") == "master"
        && info.get("kvslate_fenced") == "0"
        && info.uuid("kvslate_node_id") == Some(proof.candidate)
        && valid_stream(info.get("master_replid"))
        && info.get("master_replid") != proof.stream
}
