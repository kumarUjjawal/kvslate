use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::sync::{Arc, atomic::Ordering::Relaxed};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use slatedb::Db;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

use crate::admin::Stop;
use crate::command::pipeline_command;
use crate::engine::{Engine, WORK_BUDGET};
use crate::pubsub::{Delivery, Inbox, QUEUE_ENTRIES};
use crate::resp::{Decoder, MAX_FRAME, MAX_REPLY, Protocol, Reply};
use crate::session::{Connections, Session};
use crate::storage;
use crate::telemetry::MonitorEvent;

pub(crate) const MAX_CONNECTIONS: usize = 128;
const MAX_PIPELINE: usize = 16;
const WRITE_BUDGET: Duration = Duration::from_secs(2);
pub const MAX_POINT_READ_SLOTS: usize = 8;
pub use crate::cluster::Cluster;
pub use crate::replication::Replication;

pub async fn configure_cluster(
    db: &Arc<Db>,
    enabled: bool,
) -> Result<Option<Arc<Cluster>>, Box<dyn std::error::Error + Send + Sync>> {
    Cluster::open(db, enabled, None, None).await
}

pub async fn configure_cluster_with_store(
    db: &Arc<Db>,
    enabled: bool,
    path: slatedb::object_store::path::Path,
    store: Arc<dyn slatedb::object_store::ObjectStore>,
) -> Result<Option<Arc<Cluster>>, Box<dyn std::error::Error + Send + Sync>> {
    Cluster::open(db, enabled, Some((path, store)), None).await
}

pub async fn configure_replication(
    db: Arc<Db>,
    capture: bool,
    password: Option<&Bytes>,
    tls: bool,
) -> Result<Option<Arc<Replication>>, Box<dyn std::error::Error + Send + Sync>> {
    use tokio_rustls::rustls::{
        ClientConfig, RootCertStore,
        crypto::aws_lc_rs,
        pki_types::{CertificateDer, pem::PemObject},
    };
    let enabled = match std::env::var("KVSLATE_REPLICATION").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("0") => false,
        Ok("1") => true,
        _ => return Err("KVSLATE_REPLICATION must be 0 or 1".into()),
    };
    if !enabled {
        return Replication::open(db, false, None, None).await;
    }
    if !tls || !capture || password.is_none_or(Bytes::is_empty) {
        return Err("replication requires change capture and password-authenticated TLS".into());
    }
    let operator = std::env::var("KVSLATE_OPERATOR_PASSWORD")
        .ok()
        .filter(|secret| {
            !secret.is_empty()
                && password.is_none_or(|password| password.as_ref() != secret.as_bytes())
        })
        .map(Bytes::from)
        .ok_or("replication requires a distinct KVSLATE_OPERATOR_PASSWORD")?;
    if operator.len() > 1024 {
        return Err("replication operator password exceeds the size limit".into());
    }
    let ca = std::env::var_os("KVSLATE_REPLICATION_CA")
        .ok_or("replication requires KVSLATE_REPLICATION_CA")?;
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(ca)? {
        roots.add(cert?)?;
    }
    if roots.is_empty() {
        return Err("replication CA file contains no certificates".into());
    }
    let config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Replication::open(
        db,
        true,
        Some(tokio_rustls::TlsConnector::from(Arc::new(config))),
        Some(operator),
    )
    .await
}

#[derive(Clone, Copy, Default)]
pub struct CaptureMode {
    pub(crate) enabled: bool,
    pub(crate) initialized: bool,
}

pub async fn configure_capture(
    db: &Db,
    enabled: bool,
) -> Result<CaptureMode, Box<dyn std::error::Error + Send + Sync>> {
    let txn = storage::Txn::begin(db)?;
    let initialized = txn.configure_capture(enabled).await?;
    let snapshot = txn.snapshot_seq();
    let committed = txn.commit().await?;
    if committed > snapshot {
        tokio::time::timeout(WORK_BUDGET, db.flush()).await??;
        crate::wait_durable(db.subscribe(), committed, WORK_BUDGET).await?;
    }
    Ok(CaptureMode {
        enabled,
        initialized,
    })
}

#[derive(Clone, Default)]
pub struct EngineOptions {
    /// Flush the WAL when a reply waits for it, without a wait for the flush timer.
    pub eager_flush: bool,
    pub point_read_slots: usize,
    pub capture: CaptureMode,
    pub replication: Option<Arc<Replication>>,
    pub cluster: Option<Arc<Cluster>>,
    pub stop_context: Option<crate::failover::StopContext>,
}

pub async fn initialize(db: &Db) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    storage::initialize(db, WORK_BUDGET).await?;
    Ok(())
}

pub async fn serve(
    db: Arc<Db>,
    listener: TcpListener,
    password: Option<Bytes>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    recorder: &slatedb_common::metrics::MetricsRecorderHelper,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_with_point_reads(db, listener, password, tls, recorder, 0, shutdown).await
}

pub async fn serve_with_point_reads(
    db: Arc<Db>,
    listener: TcpListener,
    password: Option<Bytes>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    recorder: &slatedb_common::metrics::MetricsRecorderHelper,
    point_read_slots: usize,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    configure_cluster(&db, false).await?;
    Replication::open(db.clone(), false, None, None).await?;
    let capture = configure_capture(&db, false).await?;
    serve_configured(
        db,
        listener,
        password,
        tls,
        recorder,
        EngineOptions {
            eager_flush: false,
            point_read_slots,
            capture,
            replication: None,
            cluster: None,
            stop_context: None,
        },
        shutdown,
    )
    .await
}

pub async fn serve_configured(
    db: Arc<Db>,
    listener: TcpListener,
    password: Option<Bytes>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    recorder: &slatedb_common::metrics::MetricsRecorderHelper,
    options: EngineOptions,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(cluster) = &options.cluster {
        if !cluster.belongs_to(&db) {
            return Err("cluster configuration belongs to a different database".into());
        }
    } else {
        configure_cluster(&db, false).await?;
    }
    if options.point_read_slots > MAX_POINT_READ_SLOTS {
        return Err("point-read slots exceed the server limit".into());
    }
    let directory = Arc::new(Connections::new(
        password.as_ref(),
        listener.local_addr()?.port(),
    )?);
    if options.replication.is_none() {
        Replication::open(db.clone(), false, None, None).await?;
    } else if tls.is_none() {
        return Err("replication requires TLS".into());
    }
    let port = listener.local_addr()?.port();
    let (engine, mut worker) = Engine::start(
        db.clone(),
        Duration::from_millis(50),
        WORK_BUDGET,
        recorder,
        options,
    );
    let follower = engine
        .replication
        .clone()
        .map(|replication| tokio::spawn(replication.run(engine.clone(), port)));
    let mut connections = JoinSet::new();
    let admin = engine.admin.clone();
    let drain = &admin.drain;
    let mut command_stop = drain.subscribe();
    let mut next_id = 1;
    tokio::pin!(shutdown);
    let cluster = engine.cluster.clone();
    let retired = async {
        match &cluster {
            Some(cluster) => cluster.retired().await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(retired);
    let early_exit = loop {
        tokio::select! {
            biased;
            _ = command_stop.changed() => break None,
            () = &mut retired => break None,
            result = &mut worker => break Some(result),
            _ = &mut shutdown => break None,
            Some(_) = connections.join_next() => {}
            incoming = listener.accept() => {
                match incoming {
                    Ok((stream, _)) if connections.len() < MAX_CONNECTIONS => {
                        directory.traffic.accepted.fetch_add(1, Relaxed);
                        connections.spawn(accept_connection(stream, engine.clone(), next_id, password.clone(), drain.subscribe(), tls.clone(), directory.clone()));
                        next_id += 1;
                    }
                    Ok((mut stream, _)) => {
                        directory.traffic.rejected.fetch_add(1, Relaxed);
                        if tls.is_none() {
                            const REJECTED: &[u8] = b"-TRYAGAIN Kvslate connection limit\r\n";
                            if tokio::time::timeout(Duration::from_millis(25), stream.write_all(REJECTED))
                                .await.is_ok_and(|written| written.is_ok())
                            {
                                directory.traffic.output_bytes.fetch_add(REJECTED.len() as u64, Relaxed);
                            }
                        }
                    }
                    Err(error) => {
                        tracing::warn!(kind = ?error.kind(), "accept failed");
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            }
        }
    };
    drop(listener);
    if let Some(follower) = follower {
        follower.abort();
        let _ = follower.await;
    }
    if early_exit.is_none() {
        drain.send_if_modified(|stop| {
            if stop.is_some() {
                return false;
            }
            *stop = Some(Stop::Signal);
            true
        });
        let _ = tokio::time::timeout(WORK_BUDGET + WRITE_BUDGET, async {
            while connections.join_next().await.is_some() {}
        })
        .await;
    }
    connections.shutdown().await;
    drop(engine);
    let result = match early_exit {
        Some(result) => result,
        None => match tokio::time::timeout(WORK_BUDGET * 2, &mut worker).await {
            Ok(result) => result,
            Err(error) => {
                worker.abort();
                let _ = worker.await;
                let _ = tokio::time::timeout(WORK_BUDGET, db.close()).await;
                return Err(error.into());
            }
        },
    };
    let finalize = async {
        let stop = *drain.borrow();
        if stop.is_some() {
            admin.wait_for_save().await;
        }
        if let Some(Stop::Command { save }) = stop {
            db.flush().await?;
            if save {
                crate::operations::create_checkpoint(&db).await?;
            }
        }
        Ok::<_, crate::operations::Error>(())
    };
    let flushed = tokio::time::timeout(WORK_BUDGET, finalize).await;
    tokio::time::timeout(WORK_BUDGET, db.close()).await??;
    result??;
    flushed??;
    tokio::time::timeout(WORK_BUDGET, admin.finish_stop()).await??;
    Ok(())
}

async fn accept_connection(
    stream: TcpStream,
    engine: Engine,
    id: i64,
    password: Option<Bytes>,
    mut drain: watch::Receiver<Option<Stop>>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    directory: Arc<Connections>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let address = stream.peer_addr()?;
    let local = stream.local_addr()?;
    if let Some(tls) = tls {
        let stream = tokio::select! {
            biased;
            _ = drain.changed() => return Ok(()),
            accepted = tokio::time::timeout(WRITE_BUDGET, tls.accept(stream)) => accepted??,
        };
        let (session, killed, inbox) = Session::new(
            id,
            password,
            directory,
            address,
            local,
            engine.pubsub.clone(),
        );
        run_connection(stream, engine, session, drain, killed, inbox).await
    } else {
        let (session, killed, inbox) = Session::new(
            id,
            password,
            directory,
            address,
            local,
            engine.pubsub.clone(),
        );
        run_connection(stream, engine, session, drain, killed, inbox).await
    }
}

async fn run_connection(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    engine: Engine,
    session: Session,
    drain: watch::Receiver<Option<Stop>>,
    mut killed: watch::Receiver<()>,
    inbox: Inbox,
) -> io::Result<()> {
    let cluster = engine.cluster.clone();
    let serving = connection(stream, engine, session, drain, inbox);
    tokio::pin!(serving);
    let serving = std::future::poll_fn(|cx| {
        // Check again if a socket wakes before its expiry timer after host suspend.
        if cluster.as_ref().is_some_and(|cluster| !cluster.admitted()) {
            return std::task::Poll::Ready(Ok(()));
        }
        serving.as_mut().poll(cx)
    });
    tokio::select! {
        biased;
        () = async {
            match &cluster {
                Some(cluster) => cluster.admission_expired().await,
                None => std::future::pending().await,
            }
        } => Ok(()),
        () = async {
            if killed.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        } => Ok(()),
        result = serving => result,
    }
}

type Frame = (Vec<Bytes>, usize);
type DecodedFrame = Result<Frame, &'static str>;

fn next_frame(
    decoder: &mut Decoder,
    input: &mut BytesMut,
    lookahead: &mut VecDeque<DecodedFrame>,
) -> Result<Option<Frame>, &'static str> {
    match lookahead.pop_front() {
        Some(frame) => frame.map(Some),
        None => decoder.decode(input),
    }
}

async fn connection(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    engine: Engine,
    mut session: Session,
    mut drain: watch::Receiver<Option<Stop>>,
    mut inbox: Inbox,
) -> io::Result<()> {
    let mut monitor = None;
    let mut decoder = Decoder::default();
    let mut input = BytesMut::new();
    let mut chunk = [0; 8192];
    let mut lookahead = VecDeque::new();
    while drain.borrow().is_none() {
        let (args, size) = match next_frame(&mut decoder, &mut input, &mut lookahead) {
            Ok(Some(frame)) => frame,
            Ok(None) if input.len() < MAX_FRAME => {
                let count = tokio::select! {
                    biased;
                    _ = drain.changed() => return Ok(()),
                    event = next_monitor(&mut monitor) => {
                        let Ok(event) = event else {
                            return Ok(());
                        };
                        let line = event.line();
                        tokio::time::timeout(WRITE_BUDGET, stream.write_all(line.as_bytes())).await??;
                        session.traffic().output_bytes.fetch_add(line.len() as u64, Relaxed);
                        continue;
                    }
                    read = stream.read(&mut chunk) => read?,
                    push = inbox.recv() => {
                        let written = write_delivery(&mut stream, push, session.protocol).await?;
                        session.traffic().output_bytes.fetch_add(written as u64, Relaxed);
                        continue;
                    }
                };
                if count == 0 {
                    return Ok(());
                }
                session
                    .traffic()
                    .input_bytes
                    .fetch_add(count as u64, Relaxed);
                input.extend_from_slice(&chunk[..count]);
                continue;
            }
            result => {
                let message = result.err().unwrap_or("frame too large");
                let written = write_reply(
                    &mut stream,
                    &Reply::error(format!("ERR Protocol error: {message}")),
                    session.protocol,
                    WRITE_BUDGET,
                )
                .await?;
                session
                    .traffic()
                    .output_bytes
                    .fetch_add(written as u64, Relaxed);
                return Ok(());
            }
        };
        if let Some(replication) = &engine.replication
            && crate::replication::Upgrade::is_request(&args)
        {
            if let (Some(upgrade), Some(ip)) = (
                crate::replication::Upgrade::parse(&args),
                session.replication_ip(),
            ) && input.is_empty()
                && lookahead.is_empty()
                && upgrade.accepts(engine.cluster.as_deref())
            {
                return tokio::select! {
                    _ = drain.changed() => Ok(()),
                    result = upgrade.serve(replication, ip, stream) => result,
                };
            }
            write_reply(
                &mut stream,
                &Reply::error("ERR invalid or unauthorized Kvslate PSYNC"),
                session.protocol,
                WRITE_BUDGET,
            )
            .await?;
            return Ok(());
        }
        {
            let waiting = session.wait_to_admit(&args);
            tokio::pin!(waiting);
            loop {
                // A paused command stays outside the engine and retains at most one
                // frame of pipelined input. Reading also observes a peer disconnect.
                let capacity = (MAX_FRAME.saturating_sub(input.len()) + 1).min(chunk.len());
                let count = tokio::select! {
                    biased;
                    _ = drain.changed() => return Ok(()),
                    () = &mut waiting => break,
                    read = stream.read(&mut chunk[..capacity]) => read?,
                    push = inbox.recv() => {
                        let written = write_delivery(&mut stream, push, session.protocol).await?;
                        session.traffic().output_bytes.fetch_add(written as u64, Relaxed);
                        continue;
                    }
                };
                if count == 0 {
                    return Ok(());
                }
                session
                    .traffic()
                    .input_bytes
                    .fetch_add(count as u64, Relaxed);
                if input.len() + count > MAX_FRAME {
                    let written = write_reply(
                        &mut stream,
                        &Reply::error("ERR Kvslate paused input exceeds its size limit"),
                        session.protocol,
                        WRITE_BUDGET,
                    )
                    .await?;
                    session
                        .traffic()
                        .output_bytes
                        .fetch_add(written as u64, Relaxed);
                    return Ok(());
                }
                input.extend_from_slice(&chunk[..count]);
            }
        }
        if (!input.is_empty() || !lookahead.is_empty())
            && pipeline_command(&args[0])
            && session.can_pipeline()
        {
            // Use complete frames already in memory. Session commands, scripts,
            // and commands that can park are barriers between groups.
            let mut frames = VecDeque::new();
            let mut bytes = size;
            for _ in 1..MAX_PIPELINE {
                match next_frame(&mut decoder, &mut input, &mut lookahead).transpose() {
                    Some(Ok((args, size))) if pipeline_command(&args[0]) => {
                        frames.push_back((args, size));
                        bytes += size;
                    }
                    Some(frame) => {
                        lookahead.push_front(frame);
                        break;
                    }
                    None => break,
                }
            }
            if !frames.is_empty() {
                let started = std::time::Instant::now();
                let Some(mut pipeline) = engine.pipeline(1 + frames.len(), bytes).await else {
                    return Ok(());
                };
                let mut replies = Vec::with_capacity(1 + frames.len());
                for (args, size) in std::iter::once((args, size)).chain(frames) {
                    let Some((reply, _)) = session
                        .handle(args, size, &engine, Some(&mut pipeline))
                        .await
                    else {
                        return Ok(());
                    };
                    replies.push((
                        reply,
                        pipeline.pending.take(),
                        session.command_name(),
                        started,
                    ));
                }
                if pipeline.submit(&engine).await.is_none() {
                    return Ok(());
                }
                let mut output = Vec::new();
                for (reply, pending, command, started) in replies {
                    let reply = if let Some(pending) = pending {
                        let Ok(reply) = pending.await else {
                            return Ok(());
                        };
                        reply
                    } else {
                        reply
                    };
                    session.complete_command(command, started.elapsed());
                    if output.len() + reply.encoded_upper_bound() > MAX_REPLY && !output.is_empty()
                    {
                        let written = write_encoded(&mut stream, &output, WRITE_BUDGET).await?;
                        session
                            .traffic()
                            .output_bytes
                            .fetch_add(written as u64, Relaxed);
                        output.clear();
                    }
                    reply.encode(&mut output, session.protocol);
                }
                let written = write_encoded(&mut stream, &output, WRITE_BUDGET).await?;
                session
                    .traffic()
                    .output_bytes
                    .fetch_add(written as u64, Relaxed);
                continue;
            }
        }
        let started = std::time::Instant::now();
        let can_park = session.may_block(&args[0])
            || (engine.cluster.is_none() || engine.replication.is_some())
                && crate::command::replication::is_wait(&args[0]);
        let protocol = session.protocol;
        let mut buffered_bytes = 0;
        let mut push_bytes = 0;
        let response = {
            let handling = session.handle(args, size, &engine, None);
            tokio::pin!(handling);
            loop {
                // Observe disconnect while parked and preserve pipeline order.
                let capacity = (MAX_FRAME.saturating_sub(input.len()) + 1).min(chunk.len());
                tokio::select! {
                    biased;
                    _ = drain.changed(), if can_park => return Ok(()),
                    reply = &mut handling => break reply,
                    read = stream.read(&mut chunk[..capacity]), if can_park => {
                        let count = read?;
                        if count == 0 || input.len() + count > MAX_FRAME {
                            return Ok(());
                        }
                        buffered_bytes += count as u64;
                        input.extend_from_slice(&chunk[..count]);
                    }
                    push = inbox.recv() => push_bytes += write_delivery(&mut stream, push, protocol).await?,
                }
            }
        };
        session
            .traffic()
            .input_bytes
            .fetch_add(buffered_bytes, Relaxed);
        session
            .traffic()
            .output_bytes
            .fetch_add(push_bytes as u64, Relaxed);
        let Some((reply, stop)) = response else {
            return Ok(());
        };
        session.complete_command(session.command_name(), started.elapsed());
        // A command's own pushes precede its normal reply. Limit each pass
        // so a continuously publishing peer cannot starve pipelined commands.
        for _ in 0..QUEUE_ENTRIES {
            let Some(push) = inbox.try_recv() else {
                break;
            };
            let written = write_delivery(&mut stream, push, session.protocol).await?;
            session
                .traffic()
                .output_bytes
                .fetch_add(written as u64, Relaxed);
        }
        if session.monitoring {
            if monitor.is_none() {
                monitor = Some(session.diagnostics().subscribe());
            }
        } else {
            monitor = None;
        }
        if !session.suppress_reply && reply != Reply::Silent {
            let written = write_reply(&mut stream, &reply, session.protocol, WRITE_BUDGET).await?;
            session
                .traffic()
                .output_bytes
                .fetch_add(written as u64, Relaxed);
        }
        if stop {
            return Ok(());
        }
    }
    Ok(())
}

async fn next_monitor(
    monitor: &mut Option<broadcast::Receiver<MonitorEvent>>,
) -> Result<MonitorEvent, broadcast::error::RecvError> {
    match monitor {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

async fn write_reply(
    out: &mut (impl AsyncWrite + Unpin),
    reply: &Reply,
    protocol: Protocol,
    budget: Duration,
) -> io::Result<usize> {
    if let Reply::Encoded(encoded) = reply {
        return write_bytes(out, encoded, budget).await;
    }
    write_replies(out, std::slice::from_ref(reply), protocol, budget).await
}

async fn write_delivery(
    out: &mut (impl AsyncWrite + Unpin),
    delivery: Delivery,
    protocol: Protocol,
) -> io::Result<usize> {
    // Retain the byte permit until the entire queued item is written.
    write_replies(out, &delivery.frames, protocol, WRITE_BUDGET).await
}

async fn write_replies(
    out: &mut (impl AsyncWrite + Unpin),
    replies: &[Reply],
    protocol: Protocol,
    budget: Duration,
) -> io::Result<usize> {
    let mut encoded = Vec::new();
    for reply in replies {
        reply.encode(&mut encoded, protocol);
    }
    write_encoded(out, &encoded, budget).await
}

async fn write_encoded(
    out: &mut (impl AsyncWrite + Unpin),
    encoded: &[u8],
    budget: Duration,
) -> io::Result<usize> {
    if encoded.len() > MAX_REPLY {
        return Err(io::Error::other("response exceeds limit"));
    }
    write_bytes(out, encoded, budget).await
}

async fn write_bytes(
    out: &mut (impl AsyncWrite + Unpin),
    encoded: &[u8],
    budget: Duration,
) -> io::Result<usize> {
    tokio::time::timeout(budget, async {
        out.write_all(encoded).await?;
        // TLS can buffer ciphertext when the socket cannot accept it yet.
        out.flush().await
    })
    .await??;
    Ok(encoded.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn slow_reader_hits_write_deadline() {
        let (mut writer, _reader) = tokio::io::duplex(16);
        let reply = Reply::bulk(vec![0u8; 4096]);
        let error = write_reply(
            &mut writer,
            &reply,
            Protocol::Resp2,
            Duration::from_millis(20),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }
}
