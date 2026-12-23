mod waiters;

use std::collections::{HashMap, VecDeque};
use std::future::{Future, poll_fn};
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use slatedb::{Db, DbStatus};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crate::admin::{Admin, Command as AdminCommand, SAVE_UNSUPPORTED, Stop};
use crate::command::{DataCommand, strings::StringCommand};
use crate::command::{blocking::Blocking, keys::KeyCommand, scans::Scan};
use crate::keyspace::{self, Access, Effects, NamespaceId, Scope, WorkBudget};
use crate::pubsub::{self, Registry};
use crate::replication::Replication;
use crate::resp::{MAX_COLLECTION_REPLY, MAX_REPLY, Protocol, Reply};
use crate::scan::Cursors;
use crate::server::EngineOptions;
use crate::storage::{PointView, StorageError, Txn};
use crate::telemetry::EngineMetrics;
use crate::transaction::{Batch, Queued, WatchedKey, Watches};
use bytes::Bytes;
use slatedb_common::metrics::MetricsRecorderHelper;
use waiters::{CHECK_INTERVAL, Waiters};

pub(crate) const WORK_BUDGET: Duration = Duration::from_secs(10);
const WORK_COUNT: usize = 64;
const PIPELINE_COMMANDS: usize = 128;
const ADMISSION_TIMEOUT: &str = "TRYAGAIN Kvslate admission deadline exceeded";
const MAX_TRACKED_RETIREMENTS: usize = 4096;
const WORK_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct Engine {
    queue: mpsc::Sender<Submission>,
    pipeline_commands: Arc<Semaphore>,
    count: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    metrics: Arc<EngineMetrics>,
    pub(crate) capture_enabled: bool,
    pub(crate) replication: Option<Arc<Replication>>,
    pub(crate) cluster: Option<Arc<crate::cluster::Cluster>>,
    pub(crate) pubsub: Arc<Registry>,
    pub(crate) scripting: Arc<crate::scripting::Scripting>,
    pub(crate) admin: Arc<Admin>,
}

pub(crate) enum Job {
    Admin(AdminCommand),
    Data(DataCommand),
    Scan(Scan),
    Keys(crate::scan::Glob),
    KeyspaceInfo,
    Watch(Vec<Bytes>, oneshot::Sender<Vec<WatchedKey>>),
    Exec(Batch),
    PubSub(crate::command::pubsub::Action),
    Script(crate::command::scripting::Request),
    Subscription(i64, crate::command::pubsub::Subscription),
    AuthenticateNamespace(Bytes, oneshot::Sender<Option<Access>>),
    ValidateAccess,
    Wait {
        client: i64,
        command: Blocking,
        ticket: Option<u64>,
        deadline: Option<Instant>,
    },
    Unblock(i64, bool),
    Changes(crate::changes::Request),
    Replication(crate::replication::Job),
    Cluster(crate::command::cluster::Request),
}

impl From<DataCommand> for Job {
    fn from(command: DataCommand) -> Self {
        Self::Data(command)
    }
}

pub(crate) type WritePosition = Arc<std::sync::Mutex<Option<crate::changes::Position>>>;

#[derive(Clone, Copy)]
pub(crate) struct ClusterRoute {
    pub(crate) slot: u16,
    pub(crate) writes: bool,
    pub(crate) readonly: bool,
}

#[derive(Default)]
pub(crate) struct ClientWrite {
    pub writes: bool,
    pub position: Option<WritePosition>,
    pub cluster_route: Option<ClusterRoute>,
    pub protocol: Protocol,
}

fn collection_probe(command: &DataCommand) -> Option<DataCommand> {
    use crate::collections::Collection::{List as Lists, Set as Sets, SortedSet as Zsets};
    use crate::command::{
        hashes::HashCommand,
        lists::List,
        sets::{Sample, Set},
        sortedint::SortedInt,
        streams::StreamCommand,
        zsets::SortedSet,
    };

    Some(match command {
        DataCommand::Hash(key, HashCommand::Enumerate(projection)) => {
            DataCommand::Hash(key.clone(), HashCommand::Enumerate(*projection))
        }
        DataCommand::Hash(key, HashCommand::RandomField(count, values)) => {
            DataCommand::Hash(key.clone(), HashCommand::RandomField(*count, *values))
        }
        DataCommand::Collection(key, collection) => {
            let probe = match collection {
                Sets(Set::Members) => Sets(Set::Members),
                Sets(Set::Sample(Sample::Random, count)) => {
                    Sets(Set::Sample(Sample::Random, *count))
                }
                Lists(List::Range { start, end }) => Lists(List::Range {
                    start: *start,
                    end: *end,
                }),
                Lists(List::Position {
                    value,
                    rank,
                    count,
                    max_len,
                }) => Lists(List::Position {
                    value: value.clone(),
                    rank: *rank,
                    count: *count,
                    max_len: *max_len,
                }),
                Zsets(SortedSet::Range(selection, scores)) => {
                    Zsets(SortedSet::Range(selection.clone(), *scores))
                }
                Zsets(SortedSet::Rank {
                    member,
                    reverse,
                    score,
                }) => Zsets(SortedSet::Rank {
                    member: member.clone(),
                    reverse: *reverse,
                    score: *score,
                }),
                Zsets(SortedSet::CountRange(range)) => Zsets(SortedSet::CountRange(range.clone())),
                _ => return None,
            };
            DataCommand::Collection(key.clone(), probe)
        }
        DataCommand::SortedInt(key, SortedInt::Range(range)) => {
            DataCommand::SortedInt(key.clone(), SortedInt::Range(range.clone()))
        }
        DataCommand::Stream(
            key,
            StreamCommand::Range {
                bounds,
                reverse,
                count,
            },
        ) => DataCommand::Stream(
            key.clone(),
            StreamCommand::Range {
                bounds: *bounds,
                reverse: *reverse,
                count: *count,
            },
        ),
        _ => return None,
    })
}

fn collection_needs_large_budget(reply: &Reply) -> bool {
    // Only these budget errors from the probe can change on the same snapshot.
    matches!(reply, Reply::Error(message) if matches!(
        message.as_str(),
        "ERR Kvslate response exceeds its size limit"
            | "ERR Kvslate list operation exceeds its work limit"
            | "ERR Kvslate set operation exceeds its work limit"
            | "ERR Kvslate sorted-integer command exceeds its work limit"
            | "ERR Kvslate stream operation exceeds its work limit"
    ))
}

fn direct_work(command: &DataCommand) -> WorkBudget {
    use crate::collections::Collection::{List as Lists, Set as Sets, SortedSet as Zsets};
    use crate::command::{
        keys::Relocation,
        lists::List,
        sets::{AlgebraOutput, Sample, Set},
        zsets::{Algebra, SortedSet},
    };

    let mut work = WorkBudget::default();
    if matches!(
        command,
        DataCommand::Key(KeyCommand::Relocate {
            mode: Relocation::Copy { .. } | Relocation::Rename | Relocation::RenameNx,
            ..
        }) | DataCommand::Collection(_, Lists(List::Remove { .. } | List::Trim { .. }))
            | DataCommand::Collection(
                _,
                Sets(
                    Set::Sample(Sample::Pop, Some(_))
                        | Set::Algebra {
                            output: AlgebraOutput::Store,
                            ..
                        }
                )
            )
            | DataCommand::Collection(
                _,
                Zsets(
                    SortedSet::RemoveRange(_)
                        | SortedSet::Pop { count: Some(_), .. }
                        | SortedSet::RangeStore { .. }
                        | SortedSet::Algebra(Algebra {
                            output: crate::command::zsets::AlgebraOutput::Store(_),
                            ..
                        })
                )
            )
    ) {
        work.rows = 8192;
        work.mutations = 8192;
    }
    work
}

struct CollectionBuffer {
    encoded: Vec<u8>,
    _slot: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for CollectionBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.encoded
    }
}

struct Request {
    admitted: Instant,
    client_write: ClientWrite,
    command: Job,
    access: Access,
    response: oneshot::Sender<Reply>,
    size: usize,
    permits: Option<Admission>,
}

struct PipelineAdmission {
    permits: OnceLock<(OwnedSemaphorePermit, OwnedSemaphorePermit)>,
    _commands: OwnedSemaphorePermit,
}

enum Admission {
    Single {
        _count: OwnedSemaphorePermit,
        _bytes: OwnedSemaphorePermit,
    },
    Pipeline {
        _admission: Arc<PipelineAdmission>,
    },
}

struct Submission {
    first: Request,
    following: VecDeque<Request>,
}

impl Submission {
    fn single(first: Request) -> Self {
        Self {
            first,
            following: VecDeque::new(),
        }
    }
}

pub(crate) struct Pipeline {
    admission: Option<Arc<PipelineAdmission>>,
    deadline: tokio::time::Instant,
    requests: VecDeque<Request>,
    rejected: u64,
    size: usize,
    pub(crate) pending: Option<oneshot::Receiver<Reply>>,
}

impl Pipeline {
    pub(crate) fn push(
        &mut self,
        command: DataCommand,
        size: usize,
        access: Access,
        client_write: ClientWrite,
    ) -> Reply {
        let Some(admission) = &self.admission else {
            self.rejected += 1;
            return Reply::error(ADMISSION_TIMEOUT);
        };
        let (response, pending) = oneshot::channel();
        self.requests.push_back(Request {
            admitted: Instant::now(),
            client_write,
            command: command.into(),
            access,
            response,
            size,
            permits: Some(Admission::Pipeline {
                _admission: admission.clone(),
            }),
        });
        self.pending = Some(pending);
        Reply::Silent
    }

    pub(crate) async fn submit(&mut self, engine: &Engine) -> Option<()> {
        if self.rejected != 0 {
            engine.metrics.rejected.increment(self.rejected);
        }
        if let Some(first) = self.requests.pop_front() {
            let count = 1 + self.requests.len();
            match engine.admit(self.size, Some(self.deadline)).await {
                Ok(Some(permits)) => self.admission.as_ref()?.permits.set(permits).ok()?,
                Ok(None) => return None,
                Err(_) => {
                    engine.metrics.rejected.increment(count as u64);
                    for request in std::iter::once(first).chain(self.requests.drain(..)) {
                        let _ = request.response.send(Reply::error(ADMISSION_TIMEOUT));
                    }
                    return Some(());
                }
            }
            engine
                .queue
                .try_send(Submission {
                    first,
                    following: std::mem::take(&mut self.requests),
                })
                .ok()?;
            engine.metrics.accepted.increment(count as u64);
        }
        Some(())
    }
}

impl Job {
    fn changes_topology(&self) -> bool {
        fn topology(command: &DataCommand) -> bool {
            matches!(
                command,
                DataCommand::Key(KeyCommand::Flush { .. } | KeyCommand::Namespace { .. })
            )
        }
        match self {
            Self::Data(command) => topology(command),
            Self::Exec(batch) => batch
                .commands
                .iter()
                .any(|command| matches!(command, Queued::Data(command) if topology(command))),
            _ => false,
        }
    }
}

type WatchRegistration = (oneshot::Sender<Vec<WatchedKey>>, Vec<WatchedKey>);

struct Applied {
    effects: Effects,
    sequence: u64,
    ttl_rewrite_bytes: u64,
    registration: Option<WatchRegistration>,
}

struct Publication {
    admitted: Instant,
    started: Instant,
    point_read: bool,
    response: oneshot::Sender<Reply>,
    permits: Option<Admission>,
}

/// Starts a WAL flush when a reply waits for one.
///
/// One flush runs at a time. Commits that arrive during a flush share the next one.
#[derive(Clone, Default)]
struct WalFlusher(Option<Arc<Notify>>);

impl WalFlusher {
    fn start(db: Arc<Db>, tasks: &mut JoinSet<()>) -> Self {
        let wake = Arc::new(Notify::new());
        let waiting = wake.clone();
        tasks.spawn(async move {
            loop {
                waiting.notified().await;
                // A failed flush closes the database. Its status reports the cause.
                if db.flush().await.is_err() {
                    return;
                }
            }
        });
        Self(Some(wake))
    }

    fn request(&self, status: &watch::Receiver<DbStatus>, sequence: u64) {
        if let Some(wake) = &self.0
            && status.borrow().durable_seq < sequence
        {
            wake.notify_one();
        }
    }
}

async fn read_point(
    view: PointView,
    epoch: u64,
    key: &[u8],
    now: i64,
) -> Result<(Effects, u64, u64), StorageError> {
    let root = view.load_live(epoch, key, now).await?;
    let reply = crate::strings::string_reply(root, true);
    Ok((reply.into(), view.sequence(), 0))
}

impl Publication {
    fn publish(
        self,
        mut result: Applied,
        flusher: &WalFlusher,
        status: watch::Receiver<DbStatus>,
        budget: Duration,
        metrics: Arc<EngineMetrics>,
        pubsub: Arc<Registry>,
    ) -> impl Future<Output = Result<(), EngineError>> + use<> {
        let applied = Instant::now();
        let sequence_gap = result.sequence.saturating_sub(status.borrow().durable_seq);
        let queue = self.started - self.admitted;
        let execution = applied - self.started;
        metrics.record_execution(self.point_read, queue, execution, sequence_gap);
        flusher.request(&status, result.sequence);
        async move {
            crate::wait_durable(status, result.sequence, budget).await?;
            let published = Instant::now();
            metrics.record_publication(
                self.point_read,
                published - applied,
                published - self.admitted,
            );
            metrics.published.increment(1);
            metrics
                .ttl_rewrite_bytes
                .increment(result.ttl_rewrite_bytes);
            tracing::trace!(
                queue_us = queue.as_micros() as u64,
                execution_us = execution.as_micros() as u64,
                durability_us = (published - applied).as_micros() as u64,
                sequence_gap,
                "command published",
            );
            if let Some((sender, watches)) = result.registration {
                let _ = sender.send(watches);
            }
            if !result.effects.pushes.is_empty() {
                pubsub.deliver(std::mem::take(&mut result.effects.pushes));
            }
            let _ = self.response.send(result.effects.into_reply());
            drop(self.permits);
            Ok(())
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum EngineError {
    #[error(transparent)]
    Store(#[from] StorageError),
    #[error(transparent)]
    Durability(#[from] crate::DurabilityError),
    #[error("command execution exceeded its service budget")]
    ExecutionTimeout,
    #[error("storage writer closed")]
    Closed,
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
}

impl Engine {
    pub(crate) fn start(
        db: Arc<Db>,
        maintenance: Duration,
        budget: Duration,
        recorder: &MetricsRecorderHelper,
        mut options: EngineOptions,
    ) -> (Self, tokio::task::JoinHandle<Result<(), EngineError>>) {
        let (queue, requests) = mpsc::channel(WORK_COUNT);
        let metrics = Arc::new(EngineMetrics::new(recorder));
        let pubsub = Arc::new(Registry::default());
        let scripting = Arc::new(crate::scripting::Scripting::default());
        let admin = Arc::new(Admin::new(db.clone(), options.stop_context.take()));
        let engine = Self {
            queue,
            pipeline_commands: Arc::new(Semaphore::new(PIPELINE_COMMANDS)),
            count: Arc::new(Semaphore::new(WORK_COUNT)),
            bytes: Arc::new(Semaphore::new(WORK_BYTES)),
            metrics: metrics.clone(),
            capture_enabled: options.capture.enabled || options.replication.is_some(),
            replication: options.replication.clone(),
            cluster: options.cluster.clone(),
            pubsub: pubsub.clone(),
            scripting: scripting.clone(),
            admin: admin.clone(),
        };
        (
            engine,
            tokio::spawn(run(
                db,
                requests,
                maintenance,
                budget,
                metrics,
                options,
                (pubsub, scripting, admin),
            )),
        )
    }

    pub(crate) async fn execute(&self, command: impl Into<Job>, size: usize) -> Option<Reply> {
        self.execute_in(command, size, Access::default()).await
    }

    pub(crate) async fn authenticate_namespace(&self, token: Bytes, size: usize) -> Option<Access> {
        let (send, receive) = oneshot::channel();
        if self
            .execute(Job::AuthenticateNamespace(token, send), size)
            .await?
            == Reply::Simple("OK")
        {
            receive.await.ok().flatten()
        } else {
            None
        }
    }

    pub(crate) async fn execute_in(
        &self,
        command: impl Into<Job>,
        size: usize,
        access: Access,
    ) -> Option<Reply> {
        self.execute_client(command, size, access, ClientWrite::default())
            .await
    }

    fn try_admit(&self, size: usize) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        let count = self.count.clone().try_acquire_owned().ok()?;
        let bytes = self
            .bytes
            .clone()
            .try_acquire_many_owned(size as u32)
            .ok()?;
        Some((count, bytes))
    }

    pub(crate) async fn pipeline(&self, commands: usize, size: usize) -> Option<Pipeline> {
        let deadline = tokio::time::Instant::now() + WORK_BUDGET;
        let permit = if let Ok(permit) = self
            .pipeline_commands
            .clone()
            .try_acquire_many_owned(commands as u32)
        {
            Some(permit)
        } else {
            let acquire = self
                .pipeline_commands
                .clone()
                .acquire_many_owned(commands as u32);
            tokio::select! {
                biased;
                _ = self.queue.closed() => return None,
                result = tokio::time::timeout_at(deadline, acquire) => match result {
                    Ok(Ok(permit)) => Some(permit),
                    Ok(Err(_)) => return None,
                    Err(_) => None,
                },
            }
        };
        let requests = VecDeque::with_capacity(if permit.is_some() { commands } else { 0 });
        Some(Pipeline {
            admission: permit.map(|permit| {
                Arc::new(PipelineAdmission {
                    permits: OnceLock::new(),
                    _commands: permit,
                })
            }),
            deadline,
            requests,
            rejected: 0,
            size,
            pending: None,
        })
    }

    async fn admit(
        &self,
        size: usize,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>, tokio::time::error::Elapsed>
    {
        if let Some(permits) = self.try_admit(size) {
            return Ok(Some(permits));
        }
        let deadline = deadline.unwrap_or_else(|| tokio::time::Instant::now() + WORK_BUDGET);
        let wait = async {
            let count = self.count.clone().acquire_owned().await.ok()?;
            let bytes = self
                .bytes
                .clone()
                .acquire_many_owned(size as u32)
                .await
                .ok()?;
            Some((count, bytes))
        };
        tokio::select! {
            biased;
            _ = self.queue.closed() => Ok(None),
            permits = tokio::time::timeout_at(deadline, wait) => permits,
        }
    }

    pub(crate) async fn execute_client(
        &self,
        command: impl Into<Job>,
        size: usize,
        access: Access,
        client_write: ClientWrite,
    ) -> Option<Reply> {
        let admitted = Instant::now();
        let (count, bytes) = match self.admit(size, None).await {
            Ok(permits) => permits?,
            Err(_) => {
                self.metrics.rejected.increment(1);
                return Some(Reply::error(ADMISSION_TIMEOUT));
            }
        };
        let (response, pending) = oneshot::channel();
        self.queue
            .try_send(Submission::single(Request {
                admitted,
                command: command.into(),
                client_write,
                access,
                response,
                size,
                permits: Some(Admission::Single {
                    _count: count,
                    _bytes: bytes,
                }),
            }))
            .ok()?;
        self.metrics.accepted.increment(1);
        pending.await.ok()
    }
}

async fn run(
    db: Arc<Db>,
    mut requests: mpsc::Receiver<Submission>,
    maintenance: Duration,
    budget: Duration,
    metrics: Arc<EngineMetrics>,
    options: EngineOptions,
    services: (Arc<Registry>, Arc<crate::scripting::Scripting>, Arc<Admin>),
) -> Result<(), EngineError> {
    let (pubsub, scripting, admin) = services;
    let status = db.subscribe();
    let mut closed = status.clone();
    let mut publishes = JoinSet::new();
    let mut flushes = JoinSet::new();
    let EngineOptions {
        eager_flush,
        point_read_slots,
        capture,
        replication,
        cluster,
        ..
    } = options;
    let flusher = if eager_flush {
        WalFlusher::start(db.clone(), &mut flushes)
    } else {
        WalFlusher::default()
    };
    let read_slots = Arc::new(Semaphore::new(point_read_slots));
    let collection_slots = Arc::new(Semaphore::new(2));
    let key_scan_slots = Arc::new(Semaphore::new(2));
    let mut now = 0;
    let mut image = 0u64;
    let mut cursors = Cursors::default();
    let samples = crate::storage::Samples::default();
    let key_counts = crate::storage::KeyCounts::default();
    let mut watches = Watches::default();
    let mut waiters = Waiters::default();
    let mut waiter_tick = tokio::time::interval(CHECK_INTERVAL);
    waiter_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let startup = Txn::begin(&db)?;
    let mut default_epoch = startup.resolve_epoch(0).await?;
    let search_installed = startup.read_format().await?;
    let mut epoch_format = startup.epoch_format();
    let writable = replication
        .as_ref()
        .is_none_or(|replication| replication.writable());
    let (mut search_writes, mut search_active) =
        crate::search::Maintenance::resume(&startup, search_installed && writable).await?;
    let mut search = crate::search::Maintenance::default();
    let mut key_count_scopes = if writable {
        startup.key_count_scopes(cluster.is_some()).await?
    } else {
        Default::default()
    };
    drop(startup);
    let mut maintenance_seq = 0;
    let mut retirements = HashMap::new();
    let mut pipeline = VecDeque::new();
    let mut pipeline_sequence = 0;
    let no_flush = WalFlusher::default();
    let next_sweep = tokio::time::sleep(maintenance);
    tokio::pin!(next_sweep);
    loop {
        let durable_seq = {
            let status = status.borrow();
            if status.close_reason.is_some() {
                return Err(EngineError::Closed);
            }
            status.durable_seq
        };
        waiters.clean_up(Instant::now(), durable_seq);
        if pipeline.is_empty() && pipeline_sequence != 0 {
            flusher.request(&status, std::mem::take(&mut pipeline_sequence));
        }
        let mut grouped = false;
        let request = if let Some((ticket, sequence)) = waiters.next_ready() {
            if status.borrow().durable_seq < sequence {
                flusher.request(&status, sequence);
                let durable = crate::wait_durable(status.clone(), sequence, budget);
                tokio::pin!(durable);
                loop {
                    tokio::select! {
                        biased;
                        result = &mut durable => { result?; break; }
                        Some(done) = publishes.join_next() => { done??; }
                        _ = waiter_tick.tick() => {
                            waiters.clean_up(Instant::now(), status.borrow().durable_seq);
                            if waiters.next_ready().is_none() {
                                break;
                            }
                        }
                    }
                }
            }
            waiters.clean_up(Instant::now(), status.borrow().durable_seq);
            if waiters.next_ready() != Some((ticket, sequence)) {
                continue;
            }
            let Some(request) = waiters.take(ticket) else {
                continue;
            };
            request
        } else if let Some(request) = pipeline.pop_front() {
            grouped = true;
            request
        } else {
            tokio::select! {
                biased;
                _ = async { let _ = closed.wait_for(|value| value.close_reason.is_some()).await; } => return Err(EngineError::Closed),
                Some(done) = publishes.join_next() => { done??; continue; }
                _ = waiter_tick.tick(), if !waiters.is_empty() => continue,
                _ = &mut next_sweep => {
                    if status.borrow().durable_seq >= maintenance_seq
                        && replication.as_ref().is_none_or(|replication| replication.writable()) {

                        let started = Instant::now();
                        now = monotonic_wall(now);
                        let work = async {
                            let mut txn = Txn::begin_capturing(&db, capture.enabled || replication.is_some())?;
                            txn.attach_key_counts(key_counts.clone());
                            if let Some(writes) = &search_writes {
                                txn.attach_search(writes.clone());
                            }
                            if cluster.is_some() {
                                txn.enable_slot_index();
                            }
                            let snapshot = txn.snapshot_seq();
                            if capture.initialized || replication.is_some() {
                                txn.trim_capture(now, replication.is_some()).await?;
                            }
                            let expiry = if cluster.as_ref().is_some_and(|cluster| cluster.expiry_paused())
                                || cluster.is_some() && !txn.hidden_slots().await?.is_empty()
                            {
                                Default::default()
                            } else {
                                txn.sweep_expired(now, 32).await?
                            };
                            if cluster.is_some() {
                                txn.reclaim_hidden_slot().await?;
                            }
                            let reclaim = txn.reclaim_page(64).await?;
                            if !txn.advance_key_count().await?
                                && let Some(scope) = key_count_scopes.pop_front()
                            {
                                txn.probe_large_keyspace(scope).await?;
                            }
                            if search_active {
                                search_active = search.tick(&db, &txn).await?;
                            }
                            let changes = txn.take_changes();
                            let retired = txn.take_retirements();
                            let sequence = txn.commit_at(now).await?;
                            if sequence > snapshot {
                                maintenance_seq = sequence;
                                flusher.request(&status, sequence);
                            }
                            watches.record(changes);
                            record_retirements(&mut retirements, retired, &metrics);
                            Ok::<_, StorageError>((expiry, reclaim, sequence))
                        };
                        let (expiry, reclaim, sequence) = tokio::time::timeout(budget, work)
                            .await.map_err(|_| EngineError::ExecutionTimeout)??;
                        metrics.maintenance_work.record(started.elapsed().as_secs_f64());
                        if expiry.entries > 0 || reclaim.worked() {
                            let started = reclaim.completed_generation
                                .and_then(|generation| retirements.remove(&generation));
                            let status = status.clone();
                            let metrics = metrics.clone();
                            publishes.spawn(async move {
                                crate::wait_durable(status, sequence, budget).await?;
                                metrics.expiry_candidates.increment(expiry.entries as u64);
                                if let Some(lag) = expiry.oldest_lag_ms {
                                    metrics.expiry_lag.record(lag as f64 / 1000.0);
                                }
                                if reclaim.completed_generation.is_some() {
                                    metrics.reclaimed_jobs.increment(1);
                                    if let Some(started) = started {
                                        metrics.reclaim_age.record(started.elapsed().as_secs_f64());
                                    } else {
                                        metrics.reclaim_unknown_age.increment(1);
                                    }
                                }
                                metrics.reclaimed_rows.increment(reclaim.rows);
                                metrics.reclaimed_bytes.increment(reclaim.bytes);
                                Ok(())
                            });
                        }
                    }
                    next_sweep.as_mut().reset(tokio::time::Instant::now() + maintenance);
                    continue;
                }
                request = requests.recv() => match request {
                    Some(Submission { first, following }) => {
                        pipeline = following;
                        grouped = !pipeline.is_empty();
                        first
                    }
                    None => break,
                },
            }
        };
        let Request {
            admitted,
            client_write,
            mut command,
            access,
            response,
            size,
            permits,
        } = request;
        let writable = || replication.as_ref().is_none_or(|repl| repl.writable());
        let bgsave_allowed = || {
            writable()
                && cluster
                    .as_ref()
                    .is_none_or(|cluster| cluster.managed_checkpoint_allowed())
        };
        if let Job::Admin(command) = command {
            let reply = match command {
                AdminCommand::LastSave => Reply::Integer(admin.persistence().last_save),
                AdminCommand::BgSave if bgsave_allowed() => admin.bgsave(budget).await,
                AdminCommand::BgSave => Reply::error(SAVE_UNSUPPORTED),
                AdminCommand::Shutdown { save: true } if cluster.is_some() || !writable() => {
                    Reply::error(SAVE_UNSUPPORTED)
                }
                AdminCommand::Abort => Reply::error("ERR No shutdown in progress."),
                AdminCommand::Shutdown { save } => {
                    let planned = tokio::time::timeout(
                        budget,
                        admin.prepare_stop(replication.as_ref().map(|repl| repl.id())),
                    )
                    .await;
                    if matches!(planned, Ok(Ok(()))) {
                        requests.close();
                        admin.drain.send_replace(Some(Stop::Command { save }));
                        let _ = response.send(Reply::Silent);
                        break;
                    }
                    tracing::warn!(?planned, "could not record planned shutdown");
                    Reply::error("ERR Could not record Kvslate planned shutdown")
                }
            };
            let _ = response.send(reply);
            continue;
        }
        use crate::command::cluster::Request as ClusterRequest;
        if !matches!(command, Job::Cluster(ClusterRequest::SlotKeys { .. }))
            && let Job::Cluster(request) = command
        {
            key_counts.clear();
            use crate::cluster::transfer::Request as Transfer;
            let wakes = matches!(
                request,
                crate::command::cluster::Request::Transfer(
                    Transfer::Seal { .. } | Transfer::Release { .. } | Transfer::Activate(_)
                ),
            );
            let live_fence = matches!(
                request,
                crate::command::cluster::Request::Live(crate::cluster::live::Request::Fence { .. }),
            );
            now = monotonic_wall(now);
            let cluster = cluster.as_ref().expect("cluster job on standalone engine");
            let reply = tokio::time::timeout(
                budget * 2,
                cluster.execute(&db, request, now, replication.as_deref()),
            )
            .await
            .map_err(|_| EngineError::ExecutionTimeout)??;
            if wakes && reply == Reply::Simple("OK")
                || live_fence && crate::cluster::live::fenced(&reply)
            {
                watches.invalidate();
                waiters.mark_ready(&Default::default(), true, status.borrow().durable_seq);
            }
            let _ = response.send(reply);
            continue;
        }
        if let Job::Replication(job) = command {
            key_counts.clear();
            if let Some(cluster) = &cluster {
                use crate::replication::Job as Repl;
                let allowed = match &job {
                    Repl::Follow(endpoint, _) => cluster.follow_binding(endpoint).is_some(),
                    Repl::Retarget { endpoint, .. } => {
                        cluster.managed_primary().as_ref() == Some(endpoint)
                    }
                    Repl::Promote | Repl::Fence(_) | Repl::Proof(..) => false,
                    _ => true,
                };
                if !allowed {
                    let _ = response.send(Reply::error(
                        "ERR replication operation conflicts with the cluster topology",
                    ));
                    continue;
                }
            }
            let replacing_image = matches!(
                job,
                crate::replication::Job::Follow(..) | crate::replication::Job::Begin(_)
            );
            let replication = replication
                .as_ref()
                .expect("replication job on standalone engine");
            let result = tokio::time::timeout(budget * 2, replication.execute(&db, job))
                .await
                .map_err(|_| EngineError::ExecutionTimeout)??;
            let (reply, reload) = result;
            if replacing_image && reload {
                image = image.checked_add(1).ok_or(StorageError::Format)?;
                cursors = Cursors::default();
            }
            if reload {
                let txn = Txn::begin(&db)?;
                default_epoch = txn.resolve_epoch(0).await?;
                let search_installed = txn.read_format().await?;
                epoch_format = txn.epoch_format();
                // A replica serves search from the applied rows. On promotion,
                // resume maintenance and attach the applied definitions to writes.
                search = crate::search::Maintenance::default();
                (search_writes, search_active) = crate::search::Maintenance::resume(
                    &txn,
                    search_installed && replication.writable(),
                )
                .await?;
                if replication.writable() {
                    key_count_scopes = txn.key_count_scopes(cluster.is_some()).await?;
                }
                watches.invalidate();
                waiters.mark_ready(&Default::default(), true, txn.snapshot_seq());
            }
            let _ = response.send(reply);
            continue;
        }
        let mut sealed = false;
        if let Some((cluster, route)) = cluster.as_ref().zip(client_write.cluster_route) {
            if let Err(reply) = cluster.route(
                Some(route.slot),
                route.writes,
                route.readonly,
                replication.as_deref(),
            ) {
                let _ = response.send(reply);
                continue;
            }
            if !cluster.writable()
                && Txn::begin_read_only(&db)?
                    .hidden_slot(route.slot)
                    .await?
                    .is_some()
            {
                let _ = response.send(crate::cluster::transfer::retry());
                continue;
            }
            sealed = cluster.sealed(route.slot);
        }
        if client_write.writes && cluster.as_ref().is_some_and(|cluster| !cluster.writable()) {
            let _ = response.send(Reply::error(
                "READONLY Kvslate cluster node has no writable shard",
            ));
            continue;
        }
        if let Some(replication) = &replication {
            if !replication.writable()
                && (client_write.writes || matches!(command, Job::Changes(_)))
            {
                let _ = response.send(replication.readonly());
                continue;
            }
            if replication.unavailable() {
                let _ = response.send(Reply::error(
                    "LOADING Kvslate replica is installing a checkpoint",
                ));
                continue;
            }
        }
        if let Job::Wait {
            command,
            ticket,
            deadline,
            ..
        } = &mut command
        {
            if response.is_closed() {
                continue;
            }
            if ticket.is_none() && !command.timeout.is_zero() {
                let Some(at) = Instant::now().checked_add(command.timeout) else {
                    let _ = response.send(Reply::error("ERR timeout is out of range"));
                    continue;
                };
                *deadline = Some(at);
            }
        }
        let started = Instant::now();
        now = monotonic_wall(now);
        let point_read = matches!(
            command,
            Job::Data(DataCommand::String(StringCommand::Get(_)))
        );
        let mut publication = Publication {
            admitted,
            started,
            point_read,
            response,
            permits,
        };
        if matches!(
            command,
            Job::Keys(_)
                | Job::Cluster(ClusterRequest::SlotKeys { .. })
                | Job::Data(DataCommand::String(StringCommand::Mget(_)))
        ) {
            let mut txn = Txn::begin_read_only(&db)?;
            if cluster.is_some() {
                txn.enable_slot_index();
            }
            let sequence = txn.snapshot_seq();
            // One in-flight command per connection bounds the snapshot queue.
            drop(publication.permits.take());
            let status = status.clone();
            let metrics = metrics.clone();
            let pubsub = pubsub.clone();
            let flusher = flusher.clone();
            let slots = key_scan_slots.clone();
            publishes.spawn(async move {
                let timeout = match &command {
                    Job::Keys(_) => "ERR Kvslate KEYS exceeds its time limit",
                    Job::Cluster(_) => "ERR Kvslate slot scan exceeds its time limit",
                    _ => "TRYAGAIN Kvslate multi-key read timed out",
                };
                let read = async {
                    match command {
                        Job::Cluster(ClusterRequest::SlotKeys { slot, count }) => {
                            txn.slot_keys(slot, count, now, &slots).await
                        }
                        command => {
                            if (access.revision.is_some() && access.image != image)
                                || !access.authorized(&txn).await?
                            {
                                return Ok(keyspace::revoked_token());
                            }
                            let epoch = txn.resolve_epoch(access.namespace).await?;
                            txn.set_epoch(epoch);
                            match command {
                                Job::Keys(pattern) => crate::scan::keys(&txn, &pattern, now, &slots).await,
                                Job::Data(command) => {
                                    let _permit = slots.acquire_owned().await.expect("read slots stay open");
                                    let scope = Scope {
                                        epoch,
                                        namespace: NamespaceId(access.namespace),
                                    };
                                    keyspace::evaluate(&txn, scope, command, now, &mut WorkBudget::default())
                                        .await
                                        .map(Effects::into_reply)
                                }
                                _ => unreachable!(),
                            }
                        }
                    }
                };
                let reply = tokio::select! {
                    biased;
                    _ = publication.response.closed() => return Ok(()),
                    result = tokio::time::timeout_at((started + budget).into(), read) => match result {
                        Ok(reply) => reply?,
                        Err(_) => Reply::error(timeout),
                    },
                };
                drop(txn);
                let result = Applied {
                    effects: reply.into(),
                    sequence,
                    ttl_rewrite_bytes: 0,
                    registration: None,
                };
                publication
                    .publish(result, &flusher, status, budget, metrics, pubsub)
                    .await
            });
            continue;
        }
        if !client_write.writes
            && let Job::Data(data) = &command
            && let Some(probe) = collection_probe(data)
        {
            let Job::Data(command) = command else {
                unreachable!()
            };
            // Capture the ordered sequence and wall time before admitting the
            // next write. The worker checks namespace data in this same view.
            let txn = Txn::begin_read_only(&db)?;
            let sequence = txn.snapshot_seq();
            let status = status.clone();
            let metrics = metrics.clone();
            let pubsub = pubsub.clone();
            let flusher = flusher.clone();
            let protocol = client_write.protocol;
            let slots = collection_slots.clone();
            let inline = requests.is_empty();
            let task = async move {
                let read = async {
                    if (access.revision.is_some() && access.image != image)
                        || !access.authorized(&txn).await?
                    {
                        return Ok(keyspace::revoked_token());
                    }
                    let epoch = if access.namespace == 0 {
                        default_epoch
                    } else {
                        txn.resolve_epoch(access.namespace).await?
                    };
                    txn.set_epoch(epoch);
                    let scope = Scope {
                        epoch,
                        namespace: NamespaceId(access.namespace),
                    };
                    let mut work = if inline {
                        WorkBudget {
                            rows: 64,
                            temporary_bytes: 64 * 1024,
                            reply_bytes: 64 * 1024,
                            mutations: 0,
                        }
                    } else {
                        WorkBudget::default()
                    };
                    let mut reply = keyspace::evaluate(&txn, scope, probe, now, &mut work)
                        .await?
                        .into_reply();
                    if inline && collection_needs_large_budget(&reply) {
                        // The engine can poll the cheap probe once. If it exhausts
                        // that budget, yield before starting the normal probe.
                        tokio::task::yield_now().await;
                        let probe = collection_probe(&command).expect("collection read");
                        reply =
                            keyspace::evaluate(&txn, scope, probe, now, &mut WorkBudget::default())
                                .await?
                                .into_reply();
                    }
                    if !collection_needs_large_budget(&reply) {
                        return Ok(reply);
                    }
                    // One pending collection read per connection bounds the wait
                    // queue. Release engine admission before waiting for a slot.
                    drop(publication.permits.take());
                    let slot = slots
                        .acquire_owned()
                        .await
                        .expect("collection slots stay open");
                    let mut work = WorkBudget {
                        rows: 131_072,
                        temporary_bytes: MAX_COLLECTION_REPLY,
                        reply_bytes: MAX_COLLECTION_REPLY,
                        mutations: 0,
                    };
                    let effects = keyspace::evaluate(&txn, scope, command, now, &mut work).await?;
                    let reply = effects.into_reply();
                    let bound = reply.encoded_upper_bound();
                    Ok::<_, StorageError>(if bound > MAX_COLLECTION_REPLY {
                        keyspace::reply_limit()
                    } else if bound > MAX_REPLY {
                        let mut encoded = Vec::with_capacity(bound);
                        reply.encode(&mut encoded, protocol);
                        debug_assert!(encoded.len() <= bound);
                        Reply::Encoded(Bytes::from_owner(CollectionBuffer {
                            encoded,
                            _slot: slot,
                        }))
                    } else {
                        reply
                    })
                };
                let reply = tokio::select! {
                    biased;
                    _ = publication.response.closed() => return Ok(()),
                    result = tokio::time::timeout_at((started + budget).into(), read) => {
                        match result {
                            Ok(result) => result?,
                            Err(_) => Reply::error("TRYAGAIN Kvslate collection read timed out"),
                        }
                    }
                };
                drop(txn);
                let result = Applied {
                    effects: reply.into(),
                    sequence,
                    ttl_rewrite_bytes: 0,
                    registration: None,
                };
                publication
                    .publish(result, &flusher, status, budget, metrics, pubsub)
                    .await
            };
            if inline {
                // A hot small read can finish without a worker handoff. Move
                // cold reads and further work off the engine on the first yield.
                let mut task = Box::pin(task);
                match poll_fn(|cx| Poll::Ready(task.as_mut().poll(cx))).await {
                    Poll::Ready(result) => result?,
                    Poll::Pending => {
                        publishes.spawn(task);
                    }
                }
            } else {
                publishes.spawn(task);
            }
            continue;
        }
        if let Job::Data(DataCommand::String(StringCommand::Get(key))) = &command
            && access == Access::default()
            && point_read_slots != 0
        {
            if let Ok(slot) = read_slots.clone().try_acquire_owned() {
                let view = PointView::capture(&db)?;
                let sequence = view.sequence();
                if grouped {
                    pipeline_sequence = pipeline_sequence.max(sequence);
                }
                let key = key.clone();
                let status = status.clone();
                let metrics = metrics.clone();
                let pubsub = pubsub.clone();
                let flusher = if grouped { &no_flush } else { &flusher }.clone();
                metrics.snapshot_reads.increment(1);
                publishes.spawn(async move {
                    let read = read_point(view, default_epoch, &key, now);
                    let (effects, sequence, ttl_rewrite_bytes) = tokio::select! {
                        biased;
                        _ = publication.response.closed() => return Ok(()),
                        result = tokio::time::timeout_at((started + budget).into(), read) =>
                            result.map_err(|_| EngineError::ExecutionTimeout)??,
                    };
                    drop(slot);
                    let result = Applied {
                        effects,
                        sequence,
                        ttl_rewrite_bytes,
                        registration: None,
                    };
                    publication
                        .publish(result, &flusher, status, budget, metrics, pubsub)
                        .await
                });
                continue;
            }
            metrics.snapshot_fallbacks.increment(1);
        }
        let topology = command.changes_topology();
        let search_ddl = matches!(
            command,
            Job::Data(DataCommand::Search(
                crate::command::search::Request::Create(..)
                    | crate::command::search::Request::Drop(..)
            ))
        );
        let mut registration = None;
        let mut parked = None;
        let mut checkpoint = false;
        let result = tokio::time::timeout(budget, async {
            if let Job::Data(DataCommand::String(StringCommand::Get(key))) = &command
                && access == Access::default()
            {
                return read_point(PointView::capture(&db)?, default_epoch, key, now).await;
            }
            let mut txn = if sealed
                || replication
                    .as_ref()
                    .is_some_and(|replication| !replication.writable())
            {
                Txn::begin_read_only(&db)?
            } else {
                let mut txn = Txn::begin_capturing(&db, capture.enabled || replication.is_some())?;
                txn.enable_key_counts();
                txn.attach_key_counts(key_counts.clone());
                txn
            };
            if matches!(
                &command,
                Job::Data(DataCommand::Key(KeyCommand::RandomKey)) | Job::Exec(_) | Job::Script(_)
            ) {
                txn.attach_samples(samples.clone());
            }
            if cluster.is_some() {
                txn.enable_slot_index();
            }
            if (access.revision.is_some() && access.image != image)
                || !access.authorized(&txn).await?
            {
                return Ok((keyspace::revoked_token().into(), txn.snapshot_seq(), 0));
            }
            let epoch = if access.namespace == 0 {
                default_epoch
            } else {
                txn.resolve_epoch(access.namespace).await?
            };
            txn.set_epoch(epoch);
            if let Some(writes) = &search_writes {
                txn.attach_search(writes.clone());
            }
            if epoch_format {
                txn.use_epoch_format();
            }
            let scope = Scope {
                epoch,
                namespace: NamespaceId(access.namespace),
            };
            let snapshot = txn.snapshot_seq();
            let effects = match command {
                Job::Wait {
                    client,
                    mut command,
                    ticket,
                    deadline,
                } => {
                    let effects = command
                        .evaluate(&txn, now, &mut WorkBudget::default(), true)
                        .await?;
                    if publication.response.is_closed() {
                        return Ok((effects, snapshot, 0));
                    }
                    if Blocking::is_empty(&effects.reply) {
                        // XREADGROUP can stage consumer metadata on its first check.
                        // Refused waiters must discard those writes with the transaction.
                        if !waiters.has_capacity(size) {
                            return Ok((
                                Reply::error("TRYAGAIN Kvslate waiter limit").into(),
                                snapshot,
                                0,
                            ));
                        }
                        parked = Some((
                            Job::Wait {
                                client,
                                command,
                                ticket,
                                deadline,
                            },
                            epoch,
                        ));
                    }
                    effects
                }
                Job::Admin(_) | Job::Replication(_) | Job::Cluster(_) => unreachable!(),
                Job::Changes(request) => txn.change_diagnostic(request, now).await?.into(),
                Job::Unblock(client, as_error) => {
                    let unblocked = waiters.unblock(client, as_error);
                    let count = i64::from(unblocked.is_some());
                    if let Some((response, reply, sequence)) = unblocked {
                        flusher.request(&status, sequence);
                        let status = status.clone();
                        publishes.spawn(async move {
                            crate::wait_durable(status, sequence, budget).await?;
                            let _ = response.send(reply);
                            Ok(())
                        });
                    }
                    Reply::Integer(count).into()
                }
                Job::AuthenticateNamespace(token, send) => {
                    let identity = keyspace::authenticate_namespace(&txn, &token)
                        .await?
                        .map(|access| Access { image, ..access });
                    let _ = send.send(identity);
                    Reply::Simple("OK").into()
                }
                Job::ValidateAccess => Reply::Simple("OK").into(),
                Job::Data(command) => {
                    let mut work = direct_work(&command);
                    keyspace::evaluate(&txn, scope, command, now, &mut work).await?
                }
                Job::Scan(scan) => cursors.page(&txn, scan, now).await?.into(),
                Job::Keys(_) => unreachable!(),
                Job::KeyspaceInfo => txn.keyspace_info(access.namespace).await?.into(),
                Job::Watch(keys, sender) => {
                    let registered = watches.register(&txn, keys, access.namespace, now).await?;
                    registration = Some((sender, registered));
                    Reply::Simple("OK").into()
                }
                Job::PubSub(action) => pubsub.evaluate(pubsub::scope(access), action),
                Job::Script(request) => {
                    scripting
                        .evaluate(
                            &txn,
                            scope,
                            pubsub::scope(access),
                            request,
                            now,
                            &mut crate::scripting::Budget::default(),
                        )
                        .await?
                }
                Job::Subscription(id, command) => {
                    pubsub.subscribe(id, pubsub::scope(access), command)
                }
                Job::Exec(mut batch) => {
                    let scheduled = admin.prepare_batch(&mut batch, bgsave_allowed());
                    let Some(effects) = crate::transaction::evaluate(
                        &txn,
                        scope,
                        batch,
                        now,
                        &mut cursors,
                        (&pubsub, pubsub::scope(access)),
                        &scripting,
                    )
                    .await?
                    else {
                        // Dropping the transaction discards all staged writes.
                        return Ok::<_, StorageError>((
                            Reply::error(
                                "EXECABORT Kvslate transaction response exceeds its size limit",
                            )
                            .into(),
                            txn.snapshot_seq(),
                            0,
                        ));
                    };
                    checkpoint = scheduled && matches!(effects.reply, Reply::Array(_));
                    effects
                }
            };
            if txn.cluster_script_rejected() {
                return Ok((
                    Reply::error(crate::command::scripting::UNDECLARED_KEY).into(),
                    snapshot,
                    0,
                ));
            }
            let changes = txn.take_changes();
            let retired = txn.take_retirements();
            let ttl_rewrite_bytes = txn.ttl_rewrite_bytes();
            let changed_default = txn.new_default_epoch();
            let used_epoch_format = txn.epoch_format();
            let search_changed =
                txn.search_activated() || (search_active && (search_ddl || topology));
            let updated_search = if search_changed {
                crate::search::Writes::load(&txn).await?
            } else {
                None
            };
            let (sequence, position) = txn.commit_with_position(now).await?;
            if search_changed {
                search_writes = updated_search;
                search_active = true;
            }
            if let Some(position) = position
                && let Some(client_position) = &client_write.position
            {
                *client_position.lock().unwrap() = Some(position);
            }
            if let Some(epoch) = changed_default {
                default_epoch = epoch;
            }
            epoch_format = used_epoch_format;
            if sequence > snapshot && parked.is_none() {
                // Empty group reads can change consumer activity without making any
                // delivery ready. Waking waiters for these writes could loop.
                waiters.mark_ready(&changes, topology, sequence);
            }
            watches.record(changes);
            record_retirements(&mut retirements, retired, &metrics);
            Ok((effects, sequence, ttl_rewrite_bytes))
        })
        .await
        .map_err(|_| EngineError::ExecutionTimeout)?;
        let (effects, sequence, ttl_rewrite_bytes) = match result {
            Err(StorageError::ReadOnly) if replication.is_some() => {
                let _ = publication
                    .response
                    .send(replication.as_ref().unwrap().readonly());
                continue;
            }
            result => result?,
        };
        if checkpoint {
            admin.bgsave(budget).await;
        }
        if let Some((command, epoch)) = parked {
            waiters.park(
                Request {
                    admitted,
                    client_write,
                    command,
                    access,
                    size,
                    response: publication.response,
                    permits: publication.permits,
                },
                epoch,
                sequence,
            );
            continue;
        }
        let result = Applied {
            effects,
            sequence,
            ttl_rewrite_bytes,
            registration,
        };
        let ordered = !result.effects.pushes.is_empty();
        let reply_flusher = if grouped && !ordered {
            pipeline_sequence = pipeline_sequence.max(sequence);
            &no_flush
        } else {
            &flusher
        };
        let publish = publication.publish(
            result,
            reply_flusher,
            status.clone(),
            budget,
            metrics.clone(),
            pubsub.clone(),
        );
        if ordered || sequence <= durable_seq {
            // Pushes use engine order. Replies that are already durable can
            // use the same path without creating a publication task.
            publish.await?;
        } else {
            publishes.spawn(publish);
        }
    }
    drop(requests);
    drop(waiters);
    while let Some(done) = publishes.join_next().await {
        done??;
    }
    Ok(())
}

fn record_retirements(
    retirements: &mut HashMap<u64, Instant>,
    retired: Vec<u64>,
    metrics: &EngineMetrics,
) {
    for generation in retired {
        if retirements.len() < MAX_TRACKED_RETIREMENTS {
            retirements.insert(generation, Instant::now());
        } else {
            metrics.untracked_retirements.increment(1);
        }
    }
}

fn monotonic_wall(previous: i64) -> i64 {
    let sample = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    previous.max(i64::try_from(sample).unwrap_or(i64::MAX))
}

#[cfg(test)]
async fn evaluate(db: &Db, command: DataCommand, now: i64) -> Result<(Reply, u64), StorageError> {
    let txn = Txn::begin(db)?;
    let reply = keyspace::evaluate(
        &txn,
        Scope::DEFAULT,
        command,
        now,
        &mut WorkBudget::default(),
    )
    .await?
    .into_reply();
    Ok((reply, txn.commit().await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use slatedb::{config::Settings, object_store::memory::InMemory};

    #[tokio::test]
    async fn overload_waits_for_admission() {
        let db = Arc::new(
            Db::builder("overload", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::noop(),
            EngineOptions::default(),
        );
        {
            let reserved = engine.pipeline(PIPELINE_COMMANDS, 1).await.unwrap();
            let next = engine.pipeline(2, 1);
            tokio::pin!(next);
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut next)
                    .await
                    .is_err()
            );
            drop(reserved);
            let admitted = tokio::time::timeout(Duration::from_secs(1), next)
                .await
                .unwrap()
                .unwrap();
            assert!(admitted.admission.is_some());
        }
        let mut calls = JoinSet::new();
        for _ in 0..8 {
            let engine = engine.clone();
            calls.spawn(async move {
                engine
                    .execute(
                        DataCommand::String(StringCommand::Set(
                            Bytes::from_static(b"accepted"),
                            Bytes::new(),
                            Default::default(),
                        )),
                        crate::resp::MAX_FRAME,
                    )
                    .await
            });
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while engine.bytes.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let waiting = engine.clone();
        let mut waiting =
            tokio::spawn(async move { waiting.execute(data(&["SET", "waited", "yes"]), 64).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut waiting)
                .await
                .is_err()
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while !waiting.is_finished() {
                db.flush().await.unwrap();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(waiting.await.unwrap(), Some(Reply::Simple("OK")));
        drop(engine);
        while !worker.is_finished() {
            db.flush().await.unwrap();
            tokio::task::yield_now().await;
        }
        worker.await.unwrap().unwrap();
        while let Some(result) = calls.join_next().await {
            assert_eq!(result.unwrap(), Some(Reply::Simple("OK")));
        }
        let txn = Txn::begin(&db).unwrap();
        assert!(txn.get_root(b"accepted").await.unwrap().is_some());
        assert!(txn.get_root(b"waited").await.unwrap().is_some());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn one_flush_can_release_sixty_four_writes() {
        let db = Arc::new(
            Db::builder("write-group", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let before = db.snapshot().unwrap().seq();
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::noop(),
            EngineOptions::default(),
        );
        let mut writes = JoinSet::new();
        for _ in 0..64 {
            let engine = engine.clone();
            writes.spawn(async move { engine.execute(data(&["INCR", "n"]), 64).await });
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while db.snapshot().unwrap().seq() < before + 64 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(writes.try_join_next().is_none());
        db.flush().await.unwrap();
        let mut replies = Vec::new();
        while let Some(reply) = writes.join_next().await {
            let Some(Reply::Integer(n)) = reply.unwrap() else {
                panic!("expected an integer");
            };
            replies.push(n);
        }
        replies.sort_unstable();
        assert!(replies.into_iter().eq(1..=64));
        drop(engine);
        worker.await.unwrap().unwrap();
        db.close().await.unwrap();
    }

    fn data(args: &[&'static str]) -> DataCommand {
        let parsed = crate::command::parse(
            args.iter()
                .map(|s| Bytes::from_static(s.as_bytes()))
                .collect(),
        )
        .unwrap();
        let crate::command::Command::Data(command) = parsed else {
            panic!("expected data command")
        };
        command
    }

    #[tokio::test]
    async fn eager_flush_releases_replies_without_a_flush_timer() {
        let db = Arc::new(
            Db::builder("eager", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::noop(),
            EngineOptions {
                eager_flush: true,
                ..Default::default()
            },
        );
        for round in 0..50 {
            let mut calls = JoinSet::new();
            for _ in 0..16 {
                let engine = engine.clone();
                calls.spawn(async move { engine.execute(data(&["INCR", "n"]), 1).await });
            }
            let mut replies = Vec::new();
            while let Some(reply) = calls.join_next().await {
                let Some(Reply::Integer(n)) = reply.unwrap() else {
                    panic!("expected an integer")
                };
                replies.push(n);
            }
            replies.sort();
            assert!(replies.into_iter().eq(round * 16 + 1..=round * 16 + 16));
            let status = db.status();
            assert!(status.close_reason.is_none());
        }
        drop(engine);
        tokio::time::timeout(Duration::from_secs(3), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn waiter_releases_admission_and_crosses_two_durable_barriers() {
        let db = Arc::new(
            Db::builder("waiter", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::noop(),
            EngineOptions::default(),
        );
        let DataCommand::Blocking(command) = data(&["BLPOP", "list", "0"]) else {
            unreachable!()
        };
        let mut calls = JoinSet::new();
        let parked = {
            let (response, receive) = oneshot::channel();
            engine
                .queue
                .send(Submission::single(Request {
                    admitted: Instant::now(),
                    client_write: ClientWrite::default(),
                    command: Job::Wait {
                        client: 1,
                        command,
                        ticket: None,
                        deadline: None,
                    },
                    access: Access::default(),
                    response,
                    size: 1,
                    permits: Some(Admission::Single {
                        _count: engine.count.clone().acquire_owned().await.unwrap(),
                        _bytes: engine.bytes.clone().acquire_owned().await.unwrap(),
                    }),
                }))
                .await
                .unwrap();
            receive
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while engine.count.available_permits() != WORK_COUNT {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(engine.bytes.available_permits(), WORK_BYTES);
        calls.spawn({
            let engine = engine.clone();
            async move { engine.execute(data(&["RPUSH", "list", "item"]), 1).await }
        });
        let wait_for_list = |present| {
            let db = db.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        let txn = Txn::begin(&db).unwrap();
                        if txn.get_root(b"list").await.unwrap().is_some() == present {
                            return txn.snapshot_seq();
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap()
            }
        };
        let pushed = wait_for_list(true).await;
        let mut parked = parked;
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut parked)
                .await
                .is_err()
        );
        assert_eq!(wait_for_list(true).await, pushed);
        assert!(db.status().durable_seq < pushed);
        db.flush().await.unwrap();
        let popped = wait_for_list(false).await;
        assert!(popped > pushed);
        assert!(db.status().durable_seq < popped);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut parked)
                .await
                .is_err()
        );
        db.flush().await.unwrap();
        assert_eq!(
            parked.await.unwrap(),
            Reply::Array(vec![Reply::bulk("list"), Reply::bulk("item")])
        );
        assert_eq!(
            calls.join_next().await.unwrap().unwrap(),
            Some(Reply::Integer(1))
        );
        drop(engine);
        worker.await.unwrap().unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn pubsub_waits_for_writes_and_exec_after_publisher_disconnect() {
        use crate::command::pubsub::{Action, Kind, Subscription};

        let db = Arc::new(
            Db::builder("pubsub", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::noop(),
            EngineOptions::default(),
        );
        let (kill, _) = watch::channel(());
        let mut subscriber = engine.pubsub.attach(1, kill);
        let channel = Bytes::from_static(b"durability");
        assert_eq!(
            engine
                .execute(
                    Job::Subscription(
                        1,
                        Subscription {
                            kind: Kind::Channel,
                            add: true,
                            names: vec![channel.clone()],
                        }
                    ),
                    128,
                )
                .await,
            Some(Reply::Silent)
        );
        assert!(subscriber.try_recv().is_some());

        let enqueue_without_receiver = |command| {
            let (response, receiver) = oneshot::channel();
            drop(receiver);
            engine
                .queue
                .try_send(Submission::single(Request {
                    admitted: Instant::now(),
                    client_write: ClientWrite::default(),
                    command,
                    access: Access::default(),
                    response,
                    size: 256,
                    permits: Some(Admission::Single {
                        _count: engine.count.clone().try_acquire_owned().unwrap(),
                        _bytes: engine.bytes.clone().try_acquire_many_owned(256).unwrap(),
                    }),
                }))
                .unwrap();
        };
        let publish = |payload| Action::Publish {
            kind: crate::command::pubsub::Kind::Channel,
            channel: channel.clone(),
            messages: vec![Bytes::from_static(payload)],
        };
        let exec = Job::Exec(Batch {
            commands: vec![
                crate::transaction::Queued::Data(data(&["SET", "gate", "exec"])),
                crate::transaction::Queued::PubSub(publish(b"first")),
                crate::transaction::Queued::PubSub(publish(b"second")),
            ],
            watched: Vec::new(),
            selected: None,
        });
        for (write, publication, value, messages) in [
            (
                Some(data(&["SET", "gate", "direct"])),
                Job::PubSub(publish(b"direct")),
                "direct",
                &[b"direct".as_slice()][..],
            ),
            (
                None,
                exec,
                "exec",
                &[b"first".as_slice(), b"second".as_slice()][..],
            ),
        ] {
            if let Some(write) = write {
                enqueue_without_receiver(write.into());
            }
            enqueue_without_receiver(publication);
            let sequence = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let txn = Txn::begin(&db).unwrap();
                    if matches!(
                        txn.get_root(b"gate").await.unwrap().map(|root| root.value),
                        Some(crate::storage::Value::String(current)) if current == value
                    ) {
                        break txn.snapshot_seq();
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(db.status().durable_seq < sequence);
            assert!(
                tokio::time::timeout(Duration::from_millis(50), subscriber.recv())
                    .await
                    .is_err()
            );
            db.flush().await.unwrap();
            for message in messages {
                let delivery = tokio::time::timeout(Duration::from_secs(2), subscriber.recv())
                    .await
                    .unwrap();
                assert!(db.status().durable_seq >= sequence);
                assert_eq!(
                    delivery.frames,
                    [Reply::Push(vec![
                        Reply::bulk("message"),
                        Reply::bulk(channel.clone()),
                        Reply::bulk(Bytes::from_static(message)),
                    ])]
                );
            }
        }
        drop(engine);
        worker.await.unwrap().unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn waiter_timeout_waits_for_durability_of_initial_empty_check() {
        let db = Arc::new(
            Db::builder("wait-timeout", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        evaluate(&db, data(&["RPUSH", "list", "durable-item"]), 0)
            .await
            .unwrap();
        db.flush().await.unwrap();
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::noop(),
            EngineOptions::default(),
        );
        let pop_engine = engine.clone();
        let pop = tokio::spawn(async move { pop_engine.execute(data(&["LPOP", "list"]), 1).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if Txn::begin(&db)
                    .unwrap()
                    .get_root(b"list")
                    .await
                    .unwrap()
                    .is_none()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let DataCommand::Blocking(command) = data(&["BLPOP", "list", ".01"]) else {
            unreachable!()
        };
        let wait_engine = engine.clone();
        let mut wait = tokio::spawn(async move {
            wait_engine
                .execute(
                    Job::Wait {
                        client: 1,
                        command,
                        ticket: None,
                        deadline: None,
                    },
                    1,
                )
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(75), &mut wait)
                .await
                .is_err()
        );
        assert_eq!(engine.count.available_permits(), WORK_COUNT - 1);
        db.flush().await.unwrap();
        assert_eq!(pop.await.unwrap(), Some(Reply::bulk("durable-item")));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), wait)
                .await
                .unwrap()
                .unwrap(),
            Some(Reply::NullArray),
        );
        drop(engine);
        worker.await.unwrap().unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn fenced_writer_drops_a_parked_waiter_and_its_trigger() {
        let store = Arc::new(InMemory::new());
        let db = Arc::new(
            Db::builder("fenced-waiter", store.clone())
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::noop(),
            EngineOptions::default(),
        );
        let DataCommand::Blocking(command) = data(&["BLPOP", "list", "0"]) else {
            unreachable!()
        };
        let (response, pending) = oneshot::channel();
        engine
            .queue
            .send(Submission::single(Request {
                admitted: Instant::now(),
                client_write: ClientWrite::default(),
                command: Job::Wait {
                    client: 1,
                    command,
                    ticket: None,
                    deadline: None,
                },
                access: Access::default(),
                response,
                size: 1,
                permits: Some(Admission::Single {
                    _count: engine.count.clone().acquire_owned().await.unwrap(),
                    _bytes: engine.bytes.clone().acquire_owned().await.unwrap(),
                }),
            }))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while engine.count.available_permits() != WORK_COUNT {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let push_engine = engine.clone();
        let push = tokio::spawn(async move {
            push_engine
                .execute(data(&["RPUSH", "list", "lost"]), 1)
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if Txn::begin(&db)
                    .unwrap()
                    .get_root(b"list")
                    .await
                    .unwrap()
                    .is_some()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let replacement = Db::open("fenced-waiter", store).await.unwrap();
        let _ = db.flush().await;
        assert!(
            tokio::time::timeout(Duration::from_secs(2), worker)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(pending.await.is_err());
        assert_eq!(push.await.unwrap(), None);
        assert!(
            Txn::begin(&replacement)
                .unwrap()
                .get_root(b"list")
                .await
                .unwrap()
                .is_none()
        );
        replacement.close().await.unwrap();
    }

    #[tokio::test]
    async fn paused_wal_blocks_noop_reads_and_wrongtype() {
        for slots in [0, 1] {
            paused_wal_drill(slots).await;
        }
    }

    async fn paused_wal_drill(slots: usize) {
        use crate::storage::{Root, Value};
        use slatedb_common::metrics::{DefaultMetricsRecorder, MetricLevel, MetricValue};
        let db = Arc::new(
            Db::builder("dependent", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let txn = Txn::begin(&db).unwrap();
        txn.replace_root(
            b"hash",
            None,
            Some(&Root {
                deadline: None,
                value: Value::Hash {
                    generation: 1,
                    count: 1,
                    deadlines: Default::default(),
                },
            }),
        )
        .unwrap();
        txn.commit().await.unwrap();
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            WORK_BUDGET,
            &MetricsRecorderHelper::new(recorder.clone(), MetricLevel::Info),
            EngineOptions {
                point_read_slots: slots,
                ..Default::default()
            },
        );
        let mut pending = Vec::new();
        for (args, expected) in [
            (&["INCR", "count"][..], Reply::Integer(1)),
            (&["INCR", "count"][..], Reply::Integer(2)),
            (&["GET", "count"][..], Reply::bulk("2")),
            (&["GET", "missing"][..], Reply::Bulk(None)),
            (&["GET", "hash"][..], crate::keyspace::wrong_type()),
            (&["SET", "count", "overwrite", "NX"][..], Reply::Bulk(None)),
            (
                &["SET", "hash", "overwrite", "NX", "GET"][..],
                crate::keyspace::wrong_type(),
            ),
        ] {
            let (response, mut reply) = oneshot::channel();
            engine
                .queue
                .send(Submission::single(Request {
                    admitted: Instant::now(),
                    client_write: ClientWrite::default(),
                    command: data(args).into(),
                    access: Access::default(),
                    response,
                    size: 1,
                    permits: Some(Admission::Single {
                        _count: engine.count.clone().acquire_owned().await.unwrap(),
                        _bytes: engine.bytes.clone().acquire_owned().await.unwrap(),
                    }),
                }))
                .await
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(25), &mut reply)
                    .await
                    .is_err()
            );
            pending.push((reply, expected));
        }
        let baseline = Txn::begin(&db).unwrap();
        let root = baseline.get_root(b"count").await.unwrap().unwrap();
        assert!(matches!(root.value, Value::String(value) if value == "2"));
        assert!(db.status().durable_seq < baseline.commit().await.unwrap());
        let snapshot = recorder.snapshot();
        let count = |name| {
            snapshot.all().iter().find_map(|metric| {
                if metric.name == name
                    && let MetricValue::Counter(count) = metric.value
                {
                    return Some(count);
                }
                None
            })
        };
        assert_eq!(
            count("kvslate.engine.snapshot_reads").unwrap_or(0),
            3 * slots as u64
        );
        assert_eq!(count("kvslate.engine.snapshot_fallbacks").unwrap_or(0), 0);
        assert_eq!(engine.count.available_permits(), WORK_COUNT - pending.len());
        db.flush().await.unwrap();
        for (reply, expected) in pending {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), reply)
                    .await
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        drop(engine);
        worker.await.unwrap().unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn expiry_boundary_rounding_and_clock_step_on_reopen() {
        let store = Arc::new(InMemory::new());
        let db = Db::open("clock", store.clone()).await.unwrap();
        let exec = |args, now| evaluate(&db, data(args), now);
        assert_eq!(
            exec(&["SET", "k", "v", "PXAT", "2000"], 1000)
                .await
                .unwrap()
                .0,
            Reply::Simple("OK")
        );
        assert_eq!(
            exec(&["TTL", "k"], 1500).await.unwrap().0,
            Reply::Integer(1)
        );
        assert_eq!(
            exec(&["TTL", "k"], 1501).await.unwrap().0,
            Reply::Integer(0)
        );
        assert_eq!(
            exec(&["PTTL", "k"], 2000).await.unwrap().0,
            Reply::Integer(0)
        );
        assert_eq!(
            exec(&["GET", "k"], 2001).await.unwrap().0,
            Reply::Bulk(None)
        );
        assert!(
            Txn::begin(&db)
                .unwrap()
                .get_root(b"k")
                .await
                .unwrap()
                .is_some()
        );
        db.close().await.unwrap();
        let db = Db::open("clock", store).await.unwrap();
        assert_eq!(
            evaluate(&db, data(&["GET", "k"]), 2001).await.unwrap().0,
            Reply::Bulk(None)
        );
        assert_eq!(
            evaluate(&db, data(&["GET", "k"]), 1999).await.unwrap().0,
            Reply::bulk("v")
        );
        assert_eq!(
            evaluate(&db, data(&["PEXPIREAT", "k", "2000"]), 2000)
                .await
                .unwrap()
                .0,
            Reply::Integer(1)
        );
        assert_eq!(
            evaluate(&db, data(&["GET", "k"]), 2000).await.unwrap().0,
            Reply::Bulk(None)
        );
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn stalled_wal_closes_admission_and_drops_pending_reply() {
        let db = Arc::new(
            Db::builder("stalled", Arc::new(InMemory::new()))
                .with_settings(Settings {
                    flush_interval: None,
                    ..Settings::default()
                })
                .build()
                .await
                .unwrap(),
        );
        let (engine, worker) = Engine::start(
            db.clone(),
            Duration::from_secs(60),
            Duration::from_millis(100),
            &MetricsRecorderHelper::noop(),
            EngineOptions::default(),
        );
        assert_eq!(
            engine.execute(data(&["SET", "applied", "v"]), 80).await,
            None
        );
        assert!(matches!(
            worker.await.unwrap(),
            Err(EngineError::Durability(crate::DurabilityError::Timeout))
        ));
        assert_eq!(
            engine
                .execute(data(&["SET", "after-failure", "v"]), 80)
                .await,
            None
        );
        let txn = Txn::begin(&db).unwrap();
        assert!(txn.get_root(b"applied").await.unwrap().is_some());
        assert!(txn.get_root(b"after-failure").await.unwrap().is_none());
        db.close().await.unwrap();
    }
}
