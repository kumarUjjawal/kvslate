use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use slatedb::Db;
use slatedb::config::{GarbageCollectorDirectoryOptions, Settings};
use slatedb::object_store::{ObjectStore, local::LocalFileSystem, path::Path};
use tokio::net::TcpListener;
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let logger = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env());
    if kvslate::point_read_tracing_enabled() {
        logger
            .with_ansi(false)
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
            .init();
    } else {
        logger.init();
    }
    let address: SocketAddr = std::env::var("KVSLATE_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:6379".into())
        .parse()?;
    let password = optional_env("KVSLATE_PASSWORD")?.map(bytes::Bytes::from);
    let tls = tls_config()?;
    if tls.is_some() && password.as_ref().is_none_or(bytes::Bytes::is_empty) {
        return Err("TLS requires a nonempty KVSLATE_PASSWORD".into());
    }
    if !address.ip().is_loopback() && tls.is_none() {
        return Err("KVSLATE_LISTEN must be a loopback address or use authenticated TLS".into());
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut managed = match args.as_slice() {
        [mode, ticket] if mode == "managed-launch" => {
            Some(kvslate::failover::Managed::claim(uuid::Uuid::parse_str(ticket)?).await?)
        }
        _ => None,
    };
    let (store, prefix, backend, address) = match &managed {
        Some(launch) => {
            let backend = if launch.local {
                Backend::Local(std::path::PathBuf::new())
            } else {
                Backend::S3(String::new())
            };
            if !launch.address.ip().is_loopback() && tls.is_none()
                || !launch.local && password.as_ref().is_none_or(bytes::Bytes::is_empty)
            {
                return Err("managed listener requires authenticated TLS for remote access".into());
            }
            (
                launch.store.clone(),
                launch.prefix.clone(),
                backend,
                launch.address,
            )
        }
        None => {
            let (store, prefix, backend) = object_store(password.as_ref())?;
            (store, prefix, backend, address)
        }
    };
    match args.as_slice() {
        [] => kvslate::failover::reject_unmanaged_shard(store.as_ref(), &prefix).await?,
        _ if managed.is_some() => {}
        [mode] if mode == "inventory" => {
            println!("{}", kvslate::operations::inventory(store, prefix).await?);
            return Ok(());
        }
        [mode, id] if mode == "inspect-checkpoint" => {
            println!("{}", kvslate::operations::inspect_checkpoint(store, prefix, id.parse()?).await?);
            return Ok(());
        }
        [mode, id] if mode == "checkpoint-position" => {
            let position = kvslate::operations::checkpoint_position(store, prefix, id.parse()?).await?;
            println!("{} {}", position.stream, position.next);
            return Ok(());
        }
        [mode, destination] if mode == "verify-changes" => {
            let records = kvslate::operations::verify_changes(store, prefix, Path::parse(destination)?).await?;
            println!("verified {records} change records");
            return Ok(());
        }
        [mode] if mode == "checkpoint" => {
            kvslate::failover::reject_unmanaged_shard(store.as_ref(), &prefix).await?;
            println!("{}", kvslate::operations::checkpoint(store, prefix).await?);
            return Ok(());
        }
        [mode, id, destination, options @ ..] if mode == "restore" => {
            let target = restore_store(&backend, &store, options)?;
            let rows = kvslate::operations::restore(
                store, prefix, id.parse()?, target, Path::parse(destination)?,
            ).await?;
            println!("restored {rows} rows");
            return Ok(());
        }
        [mode] if mode == "probe-conditional-create" => {
            kvslate::operations::conditional_create_probe(store, prefix.join("qualification")).await?;
            println!("conditional create verified");
            return Ok(());
        }
        _ => return Err("usage: kvslated [inventory | checkpoint | checkpoint-position CHECKPOINT | inspect-checkpoint CHECKPOINT | verify-changes DESTINATION | restore CHECKPOINT DESTINATION [--local-dir DIRECTORY | --s3-bucket BUCKET --region REGION] | probe-conditional-create]".into()),
    }
    let flush = optional_env("KVSLATE_FLUSH_MS")?
        .map(|value| value.parse::<u64>())
        .transpose()?
        .unwrap_or(match backend {
            Backend::Local(_) => 0,
            Backend::S3(_) => 100,
        });
    if flush > 2000 {
        return Err("KVSLATE_FLUSH_MS must be between 0 and 2000".into());
    }
    // Zero flushes when a reply waits. The timer then covers background commits only.
    let eager_flush = flush == 0;
    let flush = if eager_flush { 10 } else { flush };
    let point_read_slots = optional_env("KVSLATE_POINT_READ_SLOTS")?
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(0);
    if point_read_slots > kvslate::server::MAX_POINT_READ_SLOTS {
        return Err("KVSLATE_POINT_READ_SLOTS must be between 0 and 8".into());
    }
    let cluster_enabled = match optional_env("KVSLATE_CLUSTER")?.as_deref() {
        None | Some("0") => false,
        Some("1") => true,
        _ => return Err("KVSLATE_CLUSTER must be 0 or 1".into()),
    };
    let control = match &mut managed {
        Some(launch) => launch.cluster.take(),
        None => optional_env("KVSLATE_CLUSTER_FAILOVER_CONFIG")?
            .map(|file| {
                let node = std::env::var("KVSLATE_CLUSTER_NODE_ID")?;
                kvslate::failover::ClusterControl::peer(std::path::Path::new(&file), node, address)
            })
            .transpose()?,
    };
    if control.is_some() && !cluster_enabled
        || managed.is_some() && cluster_enabled && control.is_none()
    {
        return Err(
            "managed cluster launch requires shard failover configuration and KVSLATE_CLUSTER=1"
                .into(),
        );
    }
    let capture_enabled = match optional_env("KVSLATE_CHANGE_CAPTURE")?.as_deref() {
        None | Some("0") => false,
        Some("1") => true,
        _ => return Err("KVSLATE_CHANGE_CAPTURE must be 0 or 1".into()),
    };
    let mut metrics_output = std::env::var_os("KVSLATE_METRICS_FILE")
        .map(|path| {
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
        })
        .transpose()?;
    let started = std::time::Instant::now();
    let metrics = Arc::new(slatedb_common::metrics::DefaultMetricsRecorder::new());
    let cache_mib = optional_env("KVSLATE_CACHE_MIB")?
        .map(|value| value.parse::<u64>())
        .transpose()?
        .unwrap_or(0);
    let stop_context = match &managed {
        Some(launch) if control.is_none() => Some(launch.stop_context()),
        Some(_) => None,
        None => Some(kvslate::failover::StopContext::standalone(
            store.clone(),
            match &backend {
                Backend::Local(directory) => Some(directory.clone()),
                Backend::S3(_) => None,
            },
            prefix.clone(),
        )),
    };
    let mut settings = Settings {
        flush_interval: Some(Duration::from_millis(flush)),
        ..Settings::default()
    };
    if eager_flush {
        // Eager flushes can create thousands of WAL files each second. Collect them
        // early. Fence files protect against stale writers and have a separate policy.
        settings
            .garbage_collector_options
            .get_or_insert_default()
            .wal_options = Some(GarbageCollectorDirectoryOptions {
            interval: Some(Duration::from_secs(5)),
            min_age: Duration::from_secs(10),
            dry_run: false,
        });
    }
    let builder = Db::builder(prefix.clone(), store.clone())
        .with_settings(settings)
        .with_metrics_recorder(metrics.clone());
    let builder = if cache_mib == 0 {
        builder.with_db_cache_disabled()
    } else {
        use slatedb::db_cache::moka::{MokaCache, MokaCacheOptions};
        let capacity = cache_mib
            .checked_mul(1024 * 1024)
            .ok_or("KVSLATE_CACHE_MIB exceeds supported size")?;
        builder.with_db_cache(
            Arc::new(MokaCache::new_with_opts(MokaCacheOptions {
                max_capacity: capacity,
                ..Default::default()
            })),
            0,
        )
    };
    let db = Arc::new(tokio::time::timeout(Duration::from_secs(60), builder.build()).await??);
    kvslate::server::initialize(&db).await?;
    let cluster = match control {
        Some(control) => {
            let replication = optional_env("KVSLATE_REPLICATION")?.as_deref() == Some("1");
            Some(control.open(&db, prefix, store, replication).await?)
        }
        None => {
            kvslate::server::configure_cluster_with_store(&db, cluster_enabled, prefix, store)
                .await?
        }
    };
    let replication = kvslate::server::configure_replication(
        db.clone(),
        capture_enabled,
        password.as_ref(),
        tls.is_some(),
    )
    .await?;
    let serve_capture = capture_enabled
        && replication
            .as_ref()
            .is_none_or(|replication| replication.source());
    let capture = kvslate::server::configure_capture(&db, serve_capture).await?;
    if let Some(launch) = &managed {
        launch.allow_listener().await?;
    }
    let listener = TcpListener::bind(address).await?;
    if let Some(launch) = &managed {
        launch.listening().await?;
    }
    let app_metrics = slatedb_common::metrics::MetricsRecorderHelper::new(
        metrics.clone(),
        slatedb_common::metrics::MetricLevel::Info,
    );
    snapshot(&mut metrics_output, &metrics, "ready")?;
    tracing::info!(open_ms = started.elapsed().as_millis() as u64, "ready");
    println!("READY {}", listener.local_addr()?);
    let report_db = db.clone();
    let recorder = metrics.clone();
    let report = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            tracing::debug!(durable_seq = report_db.status().durable_seq,
                metrics = ?recorder.snapshot().all(), "SlateDB metrics");
        }
    });
    let result = kvslate::server::serve_configured(
        db,
        listener,
        password,
        tls,
        &app_metrics,
        kvslate::server::EngineOptions {
            eager_flush,
            point_read_slots,
            capture,
            replication,
            cluster,
            stop_context,
        },
        shutdown(),
    )
    .await;
    report.abort();
    let _ = report.await;
    snapshot(&mut metrics_output, &metrics, "closed")?;
    result
}

fn tls_config() -> Result<Option<TlsAcceptor>, StartupError> {
    match (
        std::env::var_os("KVSLATE_TLS_CERT"),
        std::env::var_os("KVSLATE_TLS_KEY"),
    ) {
        (None, None) => Ok(None),
        (Some(chain), Some(key)) => {
            let chain = CertificateDer::pem_file_iter(chain)?.collect::<Result<Vec<_>, _>>()?;
            let key = PrivateKeyDer::from_pem_file(key)?;
            let config = ServerConfig::builder_with_provider(Arc::new(
                tokio_rustls::rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(chain, key)?;
            Ok(Some(TlsAcceptor::from(Arc::new(config))))
        }
        _ => Err("set both KVSLATE_TLS_CERT and KVSLATE_TLS_KEY".into()),
    }
}

fn snapshot(
    output: &mut Option<std::fs::File>,
    recorder: &slatedb_common::metrics::DefaultMetricsRecorder,
    phase: &str,
) -> Result<(), StartupError> {
    use slatedb_common::metrics::MetricValue;
    let Some(output) = output else { return Ok(()) };
    let entries = recorder.snapshot();
    let rows: Vec<_> = entries
        .all()
        .iter()
        .map(|metric| {
            let value = match &metric.value {
                MetricValue::Counter(value) => serde_json::json!(value),
                MetricValue::Gauge(value) | MetricValue::UpDownCounter(value) => {
                    serde_json::json!(value)
                }
                MetricValue::Histogram {
                    count,
                    sum,
                    min,
                    max,
                    boundaries,
                    bucket_counts,
                } => serde_json::json!({
                    "count": count, "sum": sum, "min": min, "max": max,
                    "boundaries": boundaries, "bucket_counts": bucket_counts,
                }),
            };
            serde_json::json!({ "name": metric.name, "labels": metric.labels, "value": value })
        })
        .collect();
    serde_json::to_writer(
        &mut *output,
        &serde_json::json!({ "phase": phase, "metrics": rows }),
    )?;
    writeln!(output)?;
    Ok(())
}

type StartupError = Box<dyn std::error::Error + Send + Sync>;

fn optional_env(name: &str) -> Result<Option<String>, std::env::VarError> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error),
    }
}

enum Backend {
    Local(std::path::PathBuf),
    S3(String),
}

fn object_store(
    password: Option<&bytes::Bytes>,
) -> Result<(Arc<dyn ObjectStore>, Path, Backend), StartupError> {
    match optional_env("KVSLATE_S3_BUCKET")? {
        Some(bucket) => {
            if password.is_none_or(bytes::Bytes::is_empty) {
                return Err("S3 mode requires a nonempty KVSLATE_PASSWORD".into());
            }
            let prefix = Path::parse(std::env::var("KVSLATE_S3_PREFIX")?)?;
            if prefix.as_ref().is_empty() || bucket.is_empty() {
                return Err("S3 mode requires a bucket and a dedicated prefix".into());
            }
            let region = std::env::var("AWS_REGION")?;
            let store = kvslate::operations::s3_store(&bucket, &region)?;
            Ok((store, prefix, Backend::S3(bucket)))
        }
        None => {
            if optional_env("KVSLATE_S3_PREFIX")?.is_some() {
                return Err("KVSLATE_S3_PREFIX requires KVSLATE_S3_BUCKET".into());
            }
            let directory =
                std::env::var_os("KVSLATE_DATA_DIR").unwrap_or_else(|| "kvslate-data".into());
            std::fs::create_dir_all(&directory)?;
            let directory = std::fs::canonicalize(directory)?;
            let store = LocalFileSystem::new_with_prefix(&directory)?;
            let prefix = Path::parse(
                optional_env("KVSLATE_LOCAL_PREFIX")?.unwrap_or_else(|| "kvslate".into()),
            )?;
            if prefix.as_ref().is_empty() {
                return Err("local mode requires a nonempty prefix".into());
            }
            Ok((Arc::new(store), prefix, Backend::Local(directory)))
        }
    }
}

fn restore_store(
    source: &Backend,
    current: &Arc<dyn ObjectStore>,
    options: &[String],
) -> Result<Arc<dyn ObjectStore>, StartupError> {
    match options {
        [] => Ok(current.clone()),
        [mode, directory] if mode == "--local-dir" => {
            // Require the independent root to be provisioned by the operator.
            let directory = std::fs::canonicalize(directory)?;
            if let Backend::Local(source) = source
                && (directory.starts_with(source) || source.starts_with(&directory))
            {
                return Err("backup storage root must be separate from the source".into());
            }
            Ok(Arc::new(LocalFileSystem::new_with_prefix(directory)?))
        }
        [mode, bucket, region_flag, region] if mode == "--s3-bucket" && region_flag == "--region" => {
            if let Backend::S3(source) = source
                && source == bucket
            {
                return Err("independent backup requires a different S3 bucket".into());
            }
            kvslate::operations::s3_store(bucket, region)
        }
        _ => Err("restore destination options are --local-dir DIRECTORY or --s3-bucket BUCKET --region REGION".into()),
    }
}

#[cfg(unix)]
async fn shutdown() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

#[cfg(not(unix))]
async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}
