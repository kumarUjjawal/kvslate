use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use slatedb::Db;
use slatedb::config::Settings;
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
    let (store, prefix, backend) = object_store(password.as_ref())?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => {}
        [mode] if mode == "inventory" => {
            println!("{}", kvslate::operations::inventory(store, prefix).await?);
            return Ok(());
        }
        [mode, id] if mode == "inspect-checkpoint" => {
            println!("{}", kvslate::operations::inspect_checkpoint(store, prefix, id.parse()?).await?);
            return Ok(());
        }
        [mode] if mode == "checkpoint" => {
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
        _ => return Err("usage: kvslated [inventory | checkpoint | inspect-checkpoint CHECKPOINT | restore CHECKPOINT DESTINATION [--local-dir DIRECTORY | --s3-bucket BUCKET --region REGION] | probe-conditional-create]".into()),
    }
    let flush = optional_env("KVSLATE_FLUSH_MS")?
        .map(|value| value.parse::<u64>())
        .transpose()?
        .unwrap_or(match backend {
            Backend::Local(_) => 10,
            Backend::S3(_) => 100,
        });
    if !(1..=2000).contains(&flush) {
        return Err("KVSLATE_FLUSH_MS must be between 1 and 2000".into());
    }
    let point_read_slots = optional_env("KVSLATE_POINT_READ_SLOTS")?
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(0);
    if point_read_slots > kvslate::server::MAX_POINT_READ_SLOTS {
        return Err("KVSLATE_POINT_READ_SLOTS must be between 0 and 8".into());
    }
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
    let builder = Db::builder(prefix, store)
        .with_settings(Settings {
            flush_interval: Some(Duration::from_millis(flush)),
            ..Settings::default()
        })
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
    let listener = TcpListener::bind(address).await?;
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
    let result = kvslate::server::serve_with_point_reads(
        db,
        listener,
        password,
        tls,
        &app_metrics,
        point_read_slots,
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
