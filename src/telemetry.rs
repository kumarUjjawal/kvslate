use std::sync::Arc;
use std::time::Duration;

use slatedb_common::metrics::{CounterFn, HistogramFn, MetricsRecorderHelper};

const LATENCY_SECONDS: &[f64] = &[
    0.000_01, 0.000_025, 0.000_05, 0.000_1, 0.000_25, 0.000_5, 0.001, 0.0025, 0.005, 0.01, 0.025,
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 40.0,
];
const SEQUENCE_GAPS: &[f64] = &[0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0];

pub(crate) struct EngineMetrics {
    pub(crate) accepted: Arc<dyn CounterFn>,
    pub(crate) rejected: Arc<dyn CounterFn>,
    pub(crate) published: Arc<dyn CounterFn>,
    total: CommandTimings,
    get: CommandTimings,
    other: CommandTimings,
    sequence_gap: Arc<dyn HistogramFn>,
    pub(crate) snapshot_reads: Arc<dyn CounterFn>,
    pub(crate) snapshot_fallbacks: Arc<dyn CounterFn>,
    pub(crate) ttl_rewrite_bytes: Arc<dyn CounterFn>,
    pub(crate) maintenance_work: Arc<dyn HistogramFn>,
    pub(crate) expiry_candidates: Arc<dyn CounterFn>,
    pub(crate) reclaimed_jobs: Arc<dyn CounterFn>,
    pub(crate) reclaimed_rows: Arc<dyn CounterFn>,
    pub(crate) reclaimed_bytes: Arc<dyn CounterFn>,
    pub(crate) expiry_lag: Arc<dyn HistogramFn>,
    pub(crate) reclaim_age: Arc<dyn HistogramFn>,
    pub(crate) reclaim_unknown_age: Arc<dyn CounterFn>,
    pub(crate) untracked_retirements: Arc<dyn CounterFn>,
}

struct CommandTimings {
    queue: Arc<dyn HistogramFn>,
    execution: Arc<dyn HistogramFn>,
    durability: Arc<dyn HistogramFn>,
    reply: Arc<dyn HistogramFn>,
}

impl CommandTimings {
    fn new(recorder: &MetricsRecorderHelper, prefix: &str) -> Self {
        let seconds = |suffix, description| {
            recorder
                .histogram(&format!("{prefix}.{suffix}"), LATENCY_SECONDS)
                .description(description)
                .register()
        };
        Self {
            queue: seconds("queue_seconds", "Time from admission to execution"),
            execution: seconds(
                "execution_seconds",
                "Time from execution start to application",
            ),
            durability: seconds(
                "durability_seconds",
                "Time from application to durable eligibility",
            ),
            reply: seconds(
                "reply_seconds",
                "Time from admission to durable eligibility",
            ),
        }
    }
}

impl EngineMetrics {
    fn class(&self, point_read: bool) -> &CommandTimings {
        if point_read { &self.get } else { &self.other }
    }

    pub(crate) fn record_execution(
        &self,
        point_read: bool,
        queue: Duration,
        execution: Duration,
        sequence_gap: u64,
    ) {
        for timing in [&self.total, self.class(point_read)] {
            timing.queue.record(queue.as_secs_f64());
            timing.execution.record(execution.as_secs_f64());
        }
        self.sequence_gap.record(sequence_gap as f64);
    }

    pub(crate) fn record_publication(
        &self,
        point_read: bool,
        durability: Duration,
        reply: Duration,
    ) {
        for timing in [&self.total, self.class(point_read)] {
            timing.durability.record(durability.as_secs_f64());
            timing.reply.record(reply.as_secs_f64());
        }
    }

    pub(crate) fn new(recorder: &MetricsRecorderHelper) -> Self {
        let counter =
            |name, description| recorder.counter(name).description(description).register();
        let seconds = |name, description| {
            recorder
                .histogram(name, LATENCY_SECONDS)
                .description(description)
                .register()
        };
        Self {
            accepted: counter(
                "kvslate.engine.admitted",
                "Commands admitted to the data executor",
            ),
            rejected: counter(
                "kvslate.engine.rejected",
                "Commands refused because admission was full",
            ),
            published: counter(
                "kvslate.engine.published",
                "Commands eligible for a durable data reply",
            ),
            total: CommandTimings::new(recorder, "kvslate.engine"),
            get: CommandTimings::new(recorder, "kvslate.engine.get"),
            other: CommandTimings::new(recorder, "kvslate.engine.other"),
            snapshot_reads: counter(
                "kvslate.engine.snapshot_reads",
                "Standalone GET jobs dispatched with a snapshot",
            ),
            snapshot_fallbacks: counter(
                "kvslate.engine.snapshot_fallbacks",
                "Standalone GET jobs evaluated in order because all snapshot slots were in use",
            ),
            sequence_gap: recorder
                .histogram("kvslate.engine.sequence_gap", SEQUENCE_GAPS)
                .description("Observed sequence ahead of the durable frontier at application")
                .register(),
            ttl_rewrite_bytes: counter(
                "kvslate.engine.ttl_rewrite_bytes",
                "Inline string payload bytes rewritten by EXPIRE or PERSIST",
            ),
            maintenance_work: seconds(
                "kvslate.maintenance.work_seconds",
                "Time on the ordered engine for an expiry and reclamation pass",
            ),
            expiry_candidates: counter(
                "kvslate.maintenance.expiry_candidates",
                "Expiry index entries processed durably",
            ),
            reclaimed_jobs: counter(
                "kvslate.maintenance.reclaim_jobs_completed",
                "Retired generations fully reclaimed",
            ),
            reclaimed_rows: counter(
                "kvslate.maintenance.reclaimed_rows",
                "Retired collection rows removed durably",
            ),
            reclaimed_bytes: counter(
                "kvslate.maintenance.reclaimed_bytes",
                "Logical key and value bytes removed durably",
            ),
            expiry_lag: seconds(
                "kvslate.maintenance.expiry_lag_seconds",
                "Age of the oldest expired entry seen per durable sweep",
            ),
            reclaim_age: seconds(
                "kvslate.maintenance.reclaim_age_seconds",
                "Time from observed retirement to durable removal",
            ),
            reclaim_unknown_age: counter(
                "kvslate.maintenance.reclaim_unknown_age",
                "Jobs removed without a process-local retirement timestamp",
            ),
            untracked_retirements: counter(
                "kvslate.maintenance.untracked_retirements",
                "New jobs exceeding the retirement age tracker capacity",
            ),
        }
    }
}

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Instant, UNIX_EPOCH};

use bytes::Bytes;

use crate::resp::Reply;

pub(crate) struct ClientCounts {
    pub(crate) connected: usize,
    pub(crate) monitors: usize,
    pub(crate) pubsub_slow_disconnects: u64,
}

pub(crate) struct Traffic {
    started: Instant,
    port: u16,
    pub(crate) accepted: AtomicU64,
    pub(crate) rejected: AtomicU64,
    pub(crate) commands: AtomicU64,
    pub(crate) input_bytes: AtomicU64,
    pub(crate) output_bytes: AtomicU64,
}

impl Traffic {
    pub(crate) fn new(port: u16) -> Self {
        Self {
            started: Instant::now(),
            port,
            accepted: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            commands: AtomicU64::new(0),
            input_bytes: AtomicU64::new(0),
            output_bytes: AtomicU64::new(0),
        }
    }

    pub(crate) fn info(
        &self,
        sections: &[Bytes],
        clients: Option<ClientCounts>,
        (replication, keyspace): (Option<&str>, Option<&[u8]>),
        cluster_enabled: bool,
        persistence: crate::admin::Persistence,
    ) -> Reply {
        let includes = |section: &[u8]| info_includes(sections, section);
        let mut text = String::new();
        if includes(b"server") {
            let uptime = self.started.elapsed().as_secs();
            let now = UNIX_EPOCH.elapsed().unwrap_or_default().as_micros();
            let mode = if cluster_enabled {
                "cluster"
            } else {
                "standalone"
            };
            let _ = write!(
                text,
                "# Server\r\nkvslate_version:{}\r\nredis_mode:{mode}\r\n\
                 arch_bits:{}\r\nprocess_id:{}\r\ntcp_port:{}\r\nserver_time_usec:{}\r\n\
                 uptime_in_seconds:{}\r\nuptime_in_days:{}\r\n\r\n",
                env!("CARGO_PKG_VERSION"),
                usize::BITS,
                std::process::id(),
                self.port,
                now,
                uptime,
                uptime / 86_400,
            );
        }
        if let Some(ClientCounts {
            connected,
            monitors,
            ..
        }) = clients
            && includes(b"clients")
        {
            let max_clients = crate::server::MAX_CONNECTIONS;
            let _ = write!(
                text,
                "# Clients\r\nconnected_clients:{connected}\r\nmaxclients:{max_clients}\r\nmonitor_clients:{monitors}\r\n\r\n",
            );
        }
        if let Some(ClientCounts {
            pubsub_slow_disconnects,
            ..
        }) = clients
            && includes(b"stats")
        {
            let _ = write!(
                text,
                "# Stats\r\ntotal_connections_received:{}\r\nrejected_connections:{}\r\n\
                 total_commands_processed:{}\r\ntotal_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\n\
                 pubsub_slow_disconnects:{pubsub_slow_disconnects}\r\n\r\n",
                self.accepted.load(Relaxed),
                self.rejected.load(Relaxed),
                self.commands.load(Relaxed),
                self.input_bytes.load(Relaxed),
                self.output_bytes.load(Relaxed),
            );
        }
        if clients.is_some() && includes(b"persistence") {
            let _ = write!(
                text,
                "# Persistence\r\nrdb_last_save_time:{}\r\nrdb_bgsave_in_progress:{}\r\nrdb_last_bgsave_status:{}\r\n\r\n",
                persistence.last_save,
                u8::from(persistence.running),
                if persistence.ok { "ok" } else { "err" },
            );
        }
        if let Some(replication) = replication {
            text.push_str(replication);
        }
        if cluster_enabled && includes(b"cluster") {
            text.push_str("# Cluster\r\ncluster_enabled:1\r\n\r\n");
        }
        let mut text = text.into_bytes();
        if let Some(keyspace) = keyspace {
            text.extend_from_slice(keyspace);
        }
        Reply::Text(text.into())
    }
}

pub(crate) fn info_includes(sections: &[Bytes], section: &[u8]) -> bool {
    sections.is_empty()
        || sections.iter().any(|item| {
            [section, b"default", b"all", b"everything"]
                .iter()
                .any(|selector| item.eq_ignore_ascii_case(selector))
        })
}

use crate::command::connection::Inspection;
use crate::keyspace::{Effects, WorkBudget};
use crate::storage::{StorageError, Txn, Value, live_hash_count};

pub(crate) async fn inspect(
    txn: &Txn,
    key: &[u8],
    command: Inspection,
    now: i64,
    budget: &WorkBudget,
) -> Result<Effects, StorageError> {
    let Some(root) = txn.load_live(key, now).await? else {
        return Ok(match command {
            Inspection::Dump => Reply::Array(Vec::new()),
            _ => Reply::Bulk(None),
        }
        .into());
    };
    let count = match &root.value {
        Value::String(value) | Value::Json(value) => value.len() as u64,
        Value::TDigest(_) | Value::TimeSeries(_) => 0,
        Value::Hash {
            count, deadlines, ..
        } => live_hash_count(*count, deadlines, now),
        Value::Set { count, .. } | Value::Zset { count, .. } => *count,
        Value::Bloom { metadata, .. } => metadata.count,
        Value::SortedInt { count, .. } => *count,
        Value::List { left, right, .. } => (i128::from(*right) - i128::from(*left) + 1) as u64,
        Value::Stream(metadata) => metadata.count,
    };
    Ok(match command {
        Inspection::Encoding => Reply::bulk(if root.generation().is_some() {
            "slatedb-generation"
        } else {
            "inline"
        }),
        Inspection::Dump => {
            let deadline = root.deadline.unwrap_or(0);
            let fields = [
                ("namespace", "default".to_owned()),
                ("type", root.value.kind().to_owned()),
                ("size", count.to_string()),
                ("pexpire", deadline.to_string()),
                ("expire", (deadline / 1_000).to_string()),
                ("generation", root.generation().unwrap_or(0).to_string()),
            ];
            Reply::Array(
                fields
                    .into_iter()
                    .flat_map(|(name, value)| [Reply::bulk(name), Reply::bulk(value)])
                    .collect(),
            )
        }
        Inspection::Memory => {
            let rows = match root.value {
                Value::String(_) | Value::Json(_) | Value::TDigest(_) | Value::TimeSeries(_) => 0,
                Value::Bloom { metadata, .. } => u64::from(metadata.layers),
                Value::Zset { .. } => count.saturating_mul(2),
                _ => count,
            };
            let bytes = if rows <= budget.rows as u64 {
                txn.live_record_bytes(key, &root, rows, now, budget.temporary_bytes)
                    .await?
            } else {
                None
            };
            bytes.map_or_else(
                || Reply::error("ERR Kvslate MEMORY USAGE exceeds its measurement limit"),
                |bytes| Reply::Integer(bytes as i64),
            )
        }
    }
    .into())
}

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use tokio::sync::broadcast;

use crate::command::connection::{ConfigCommand, DiagnosticCommand};

const LATENCY_HISTORY: usize = 128;
const MONITOR_BACKLOG: usize = 128;
const HISTOGRAM_BOUNDS: [i64; 19] = [
    1,
    2,
    4,
    8,
    16,
    32,
    64,
    128,
    256,
    512,
    1_024,
    2_048,
    4_096,
    8_192,
    16_384,
    32_768,
    65_536,
    1_048_576,
    i64::MAX,
];

#[derive(Clone, Copy)]
struct DiagnosticSettings {
    slowlog_threshold_us: i64,
    slowlog_capacity: usize,
    latency_threshold_ms: i64,
}

impl Default for DiagnosticSettings {
    fn default() -> Self {
        Self {
            slowlog_threshold_us: 10_000,
            slowlog_capacity: 128,
            latency_threshold_ms: 0,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct MonitorEvent {
    command: &'static str,
    timestamp: Duration,
    client_id: i64,
}

impl MonitorEvent {
    pub(crate) fn line(self) -> String {
        format!(
            "+{}.{:06} [0 client:{}] \"{}\"\r\n",
            self.timestamp.as_secs(),
            self.timestamp.subsec_micros(),
            self.client_id,
            self.command,
        )
    }
}

struct SlowEntry {
    id: i64,
    event: MonitorEvent,
    elapsed_us: i64,
}

impl SlowEntry {
    fn reply(&self) -> Reply {
        Reply::Array(vec![
            Reply::Integer(self.id),
            Reply::Integer(self.event.timestamp.as_secs() as i64),
            Reply::Integer(self.elapsed_us),
            Reply::Array(vec![Reply::bulk(self.event.command)]),
            Reply::bulk(format!("client:{}", self.event.client_id)),
            Reply::bulk(""),
        ])
    }
}

#[derive(Default)]
struct Histogram {
    buckets: [i64; HISTOGRAM_BOUNDS.len()],
    count: i64,
}

impl Histogram {
    fn record(&mut self, micros: i64) {
        let bucket = HISTOGRAM_BOUNDS.partition_point(|bound| *bound < micros);
        self.buckets[bucket] = self.buckets[bucket].saturating_add(1);
        self.count = self.count.saturating_add(1);
    }

    fn reply(&self) -> Reply {
        let mut sum = 0_i64;
        let buckets = self
            .buckets
            .iter()
            .zip(HISTOGRAM_BOUNDS)
            .filter_map(|(&count, bound)| {
                sum = sum.saturating_add(count);
                (count != 0).then_some((Reply::Integer(bound), Reply::Integer(sum)))
            });
        Reply::Map(vec![
            (Reply::bulk("calls"), Reply::Integer(self.count)),
            (Reply::bulk("histogram_usec"), Reply::Map(buckets.collect())),
        ])
    }
}

#[derive(Default)]
struct DiagnosticHistory {
    settings: DiagnosticSettings,
    next_slow_id: i64,
    slow: VecDeque<SlowEntry>,
    latency: VecDeque<(i64, i64)>,
    latency_peak: i64,
    histograms: BTreeMap<&'static str, Histogram>,
}

pub(crate) struct Diagnostics {
    history: Mutex<DiagnosticHistory>,
    monitor: broadcast::Sender<MonitorEvent>,
    settings_path: Option<std::path::PathBuf>,
    config_lock: Arc<tokio::sync::Mutex<()>>,
}

impl Diagnostics {
    pub(crate) fn new() -> std::io::Result<Self> {
        let settings_path = std::env::var_os("KVSLATE_CONFIG_FILE").map(std::path::PathBuf::from);
        let settings = match &settings_path {
            Some(path) => DiagnosticSettings::load(path)?,
            None => DiagnosticSettings::default(),
        };
        Ok(Self {
            history: Mutex::new(DiagnosticHistory {
                settings,
                ..DiagnosticHistory::default()
            }),
            monitor: broadcast::Sender::new(MONITOR_BACKLOG),
            settings_path,
            config_lock: Arc::default(),
        })
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<MonitorEvent> {
        self.monitor.subscribe()
    }

    pub(crate) fn monitor_count(&self) -> usize {
        self.monitor.receiver_count()
    }

    pub(crate) fn record(&self, command: &'static str, client_id: i64, elapsed: Duration) {
        let timestamp = UNIX_EPOCH.elapsed().unwrap_or_default();
        let event = MonitorEvent {
            command,
            timestamp,
            client_id,
        };
        if !matches!(
            command,
            "auth" | "hello" | "client" | "config" | "monitor" | "namespace" | "unknown"
        ) {
            let _ = self.monitor.send(event);
        }
        if matches!(command, "slowlog" | "latency" | "monitor" | "unknown") {
            return;
        }
        let micros = i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX);
        let millis = micros / 1_000;
        let mut history = self.history.lock().unwrap();
        let settings = history.settings;
        history
            .histograms
            .entry(command)
            .or_default()
            .record(micros);
        if settings.slowlog_capacity > 0
            && settings.slowlog_threshold_us >= 0
            && micros >= settings.slowlog_threshold_us
        {
            let id = history.next_slow_id;
            history.next_slow_id = id.saturating_add(1);
            if history.slow.len() == settings.slowlog_capacity {
                history.slow.pop_back();
            }
            history.slow.push_front(SlowEntry {
                id,
                event,
                elapsed_us: micros,
            });
        }
        if settings.latency_threshold_ms > 0 && millis >= settings.latency_threshold_ms {
            let seconds = timestamp.as_secs() as i64;
            history.latency_peak = history.latency_peak.max(millis);
            if let Some((last, peak)) = history.latency.back_mut()
                && *last == seconds
            {
                *peak = (*peak).max(millis);
            } else {
                if history.latency.len() == LATENCY_HISTORY {
                    history.latency.pop_front();
                }
                history.latency.push_back((seconds, millis));
            }
        }
    }

    pub(crate) fn reply(
        &self,
        command: DiagnosticCommand,
        traffic: &Traffic,
        operator: bool,
    ) -> Reply {
        use DiagnosticCommand::*;
        if matches!(command, SlowlogReset | LatencyReset(_)) && !operator {
            return crate::session::operator_required();
        }
        let mut history = self.history.lock().unwrap();
        match command {
            Stats => Reply::bulk(
                serde_json::json!({
                    "kvslate.total_connections_received": traffic.accepted.load(Relaxed),
                    "kvslate.total_commands_processed": traffic.commands.load(Relaxed),
                    "kvslate.total_net_input_bytes": traffic.input_bytes.load(Relaxed),
                    "kvslate.total_net_output_bytes": traffic.output_bytes.load(Relaxed),
                    "kvslate.retained_slowlog_entries": history.slow.len(),
                    "kvslate.retained_latency_events": history.latency.len(),
                    "kvslate.monitor_clients": self.monitor_count(),
                })
                .to_string(),
            ),
            SlowlogGet(count) => Reply::Array(
                history
                    .slow
                    .iter()
                    .take(count)
                    .map(SlowEntry::reply)
                    .collect(),
            ),
            SlowlogLen => Reply::Integer(history.slow.len() as i64),
            SlowlogReset => {
                history.slow.clear();
                Reply::Simple("OK")
            }
            LatencyHistogram(names) => Reply::Map(
                history
                    .histograms
                    .iter()
                    .filter(|(name, _)| {
                        names.is_empty()
                            || names
                                .iter()
                                .any(|needle| needle.eq_ignore_ascii_case(name.as_bytes()))
                    })
                    .map(|(&name, histogram)| (Reply::bulk(name), histogram.reply()))
                    .collect(),
            ),
            LatencyHistory(name) if name.eq_ignore_ascii_case(b"command") => Reply::Array(
                history
                    .latency
                    .iter()
                    .map(|&(second, millis)| {
                        Reply::Array(vec![Reply::Integer(second), Reply::Integer(millis)])
                    })
                    .collect(),
            ),
            LatencyHistory(_) => Reply::Array(Vec::new()),
            LatencyLatest => Reply::Array(
                history
                    .latency
                    .back()
                    .map(|&(second, millis)| {
                        Reply::Array(vec![
                            Reply::bulk("command"),
                            Reply::Integer(second),
                            Reply::Integer(millis),
                            Reply::Integer(history.latency_peak),
                        ])
                    })
                    .into_iter()
                    .collect(),
            ),
            LatencyReset(names) => {
                let clear = (names.is_empty()
                    || names
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(b"command")))
                    && !history.latency.is_empty();
                if clear {
                    history.latency.clear();
                    history.latency_peak = 0;
                }
                Reply::Integer(i64::from(clear))
            }
        }
    }
}

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write as IoWrite};
use std::path::Path;

const SETTINGS_LIMIT: u64 = 4096;
const SLOWLOG_MAX_CAPACITY: usize = 1024;

#[derive(Clone, Copy)]
enum Setting {
    LatencyThreshold,
    SlowlogThreshold,
    SlowlogCapacity,
}

const MAPPED_SETTINGS: [Setting; 3] = [
    Setting::LatencyThreshold,
    Setting::SlowlogThreshold,
    Setting::SlowlogCapacity,
];

impl Setting {
    fn name(self) -> &'static str {
        match self {
            Self::LatencyThreshold => "latency-monitor-threshold",
            Self::SlowlogThreshold => "slowlog-log-slower-than",
            Self::SlowlogCapacity => "slowlog-max-len",
        }
    }

    fn find(name: &[u8]) -> Option<Self> {
        MAPPED_SETTINGS
            .into_iter()
            .find(|setting| name.eq_ignore_ascii_case(setting.name().as_bytes()))
    }

    fn value(self, settings: DiagnosticSettings) -> i64 {
        match self {
            Self::LatencyThreshold => settings.latency_threshold_ms,
            Self::SlowlogThreshold => settings.slowlog_threshold_us,
            Self::SlowlogCapacity => settings.slowlog_capacity as i64,
        }
    }

    fn update(self, settings: &mut DiagnosticSettings, value: &[u8]) -> Result<(), Reply> {
        let value = crate::command::integer(value)?;
        match self {
            Self::LatencyThreshold if value >= 0 => settings.latency_threshold_ms = value,
            Self::SlowlogThreshold if value >= -1 => settings.slowlog_threshold_us = value,
            Self::SlowlogCapacity if (0..=SLOWLOG_MAX_CAPACITY as i64).contains(&value) => {
                settings.slowlog_capacity = value as usize;
            }
            _ => return Err(Reply::error("ERR Kvslate configuration value out of range")),
        }
        Ok(())
    }
}

fn invalid_settings_file() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid KVSLATE_CONFIG_FILE settings",
    )
}

impl DiagnosticSettings {
    fn load(path: &Path) -> io::Result<Self> {
        if path.as_os_str().is_empty() {
            return Err(invalid_settings_file());
        }
        let metadata = match fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        if !metadata.is_file() {
            return Err(invalid_settings_file());
        }
        let mut contents = String::new();
        File::open(path)?
            .take(SETTINGS_LIMIT + 1)
            .read_to_string(&mut contents)?;
        if contents.len() as u64 > SETTINGS_LIMIT {
            return Err(invalid_settings_file());
        }
        let mut settings = Self::default();
        for line in contents.lines().filter(|line| !line.trim().is_empty()) {
            let mut words = line.split_ascii_whitespace();
            let (Some(name), Some(value), None) = (words.next(), words.next(), words.next()) else {
                return Err(invalid_settings_file());
            };
            let field = Setting::find(name.as_bytes()).ok_or_else(invalid_settings_file)?;
            field
                .update(&mut settings, value.as_bytes())
                .map_err(|_| invalid_settings_file())?;
        }
        Ok(settings)
    }

    fn persist(self, path: &Path) -> io::Result<()> {
        let directory = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let temporary = directory.join(format!(".kvslate-config-{}.tmp", uuid::Uuid::new_v4()));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        let result = (|| {
            for field in MAPPED_SETTINGS {
                writeln!(file, "{} {}", field.name(), field.value(self))?;
            }
            file.sync_all()?;
            fs::rename(&temporary, path)?;
            File::open(directory)?.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }
}

fn backend_setting(name: &[u8]) -> bool {
    [
        b"rocksdb.".as_slice(),
        b"rocksdb-",
        b"slatedb.",
        b"slatedb-",
    ]
    .into_iter()
    .any(|prefix| {
        name.get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
    })
}

fn unavailable_backend_settings() -> Reply {
    Reply::error("ERR Kvslate does not expose backend fields through CONFIG")
}

impl Diagnostics {
    pub(crate) async fn configure(&self, command: ConfigCommand) -> Reply {
        match command {
            ConfigCommand::Get(patterns) => self.config_get(&patterns),
            ConfigCommand::Set(changes) => {
                let _guard = self.config_lock.lock().await;
                let mut history = self.history.lock().unwrap();
                let mut candidate = history.settings;
                for (name, value) in changes {
                    let Some(setting) = Setting::find(&name) else {
                        return if backend_setting(&name) {
                            unavailable_backend_settings()
                        } else {
                            Reply::error("ERR unsupported Kvslate configuration field")
                        };
                    };
                    if let Err(error) = setting.update(&mut candidate, &value) {
                        return error;
                    }
                }
                history.settings = candidate;
                history.slow.truncate(candidate.slowlog_capacity);
                Reply::Simple("OK")
            }
            ConfigCommand::Rewrite => {
                let Some(path) = self.settings_path.clone() else {
                    return Reply::error("ERR The server is running without a config file");
                };
                let guard = self.config_lock.clone().lock_owned().await;
                let settings = self.history.lock().unwrap().settings;
                match tokio::task::spawn_blocking(move || {
                    let _guard = guard;
                    settings.persist(&path)
                })
                .await
                {
                    Ok(Ok(())) => Reply::Simple("OK"),
                    Ok(Err(error)) => Reply::error(format!(
                        "ERR Kvslate CONFIG REWRITE failed ({})",
                        error.kind()
                    )),
                    Err(_) => Reply::error("ERR Kvslate CONFIG REWRITE task failed"),
                }
            }
        }
    }

    fn config_get(&self, patterns: &[Bytes]) -> Reply {
        let mut include = [false; MAPPED_SETTINGS.len()];
        for pattern in patterns {
            if backend_setting(pattern) {
                return unavailable_backend_settings();
            }
            if pattern.len() > 127 {
                return Reply::error("ERR Kvslate CONFIG GET patterns are limited to 127 bytes");
            }
            let glob = match crate::scan::Glob::compile(&pattern.to_ascii_lowercase()) {
                Ok(glob) => glob,
                Err(error) => return error,
            };
            for (index, setting) in MAPPED_SETTINGS.iter().enumerate() {
                include[index] |= glob.matches(setting.name().as_bytes());
            }
        }
        let settings = self.history.lock().unwrap().settings;
        Reply::Map(
            MAPPED_SETTINGS
                .into_iter()
                .zip(include)
                .filter_map(|(setting, matched)| {
                    matched.then_some((
                        Reply::bulk(setting.name()),
                        Reply::bulk(setting.value(settings).to_string()),
                    ))
                })
                .collect(),
        )
    }
}
