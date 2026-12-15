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

use crate::engine::{Engine, WORK_BUDGET};
use crate::resp::{Decoder, MAX_FRAME, MAX_REPLY, Protocol, Reply};
use crate::session::{Connections, Session};
use crate::storage;
use crate::telemetry::MonitorEvent;

pub(crate) const MAX_CONNECTIONS: usize = 64;
const WRITE_BUDGET: Duration = Duration::from_secs(2);
pub const MAX_POINT_READ_SLOTS: usize = 8;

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
    if point_read_slots > MAX_POINT_READ_SLOTS {
        return Err("point-read slots exceed the server limit".into());
    }
    let directory = Arc::new(Connections::new(
        password.as_ref(),
        listener.local_addr()?.port(),
    )?);
    let (engine, mut worker) = Engine::start(
        db.clone(),
        Duration::from_millis(50),
        WORK_BUDGET,
        recorder,
        point_read_slots,
    );
    let mut connections = JoinSet::new();
    let (drain, _) = watch::channel(false);
    let mut next_id = 1;
    tokio::pin!(shutdown);
    let early_exit = loop {
        tokio::select! {
            biased;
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
    if early_exit.is_none() {
        let _ = drain.send(true);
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
                return Err(error.into());
            }
        },
    };
    tokio::time::timeout(WORK_BUDGET, db.close()).await??;
    result??;
    Ok(())
}

async fn accept_connection(
    stream: TcpStream,
    engine: Engine,
    id: i64,
    password: Option<Bytes>,
    mut drain: watch::Receiver<bool>,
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
        let (session, killed) = Session::new(id, password, directory, address, local);
        run_connection(stream, engine, session, drain, killed).await
    } else {
        let (session, killed) = Session::new(id, password, directory, address, local);
        run_connection(stream, engine, session, drain, killed).await
    }
}

async fn run_connection(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    engine: Engine,
    session: Session,
    drain: watch::Receiver<bool>,
    mut killed: watch::Receiver<()>,
) -> io::Result<()> {
    tokio::select! {
        biased;
        () = async {
            if killed.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        } => Ok(()),
        result = connection(stream, engine, session, drain) => result,
    }
}

async fn connection(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    engine: Engine,
    mut session: Session,
    mut drain: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut monitor = None;
    let mut decoder = Decoder::default();
    let mut input = BytesMut::new();
    let mut chunk = [0; 8192];
    while !*drain.borrow() {
        let (args, size) = match decoder.decode(&mut input) {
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
        let started = std::time::Instant::now();
        let can_park = session.may_block(&args[0]);
        let mut buffered_bytes = 0;
        let result = if can_park {
            let handling = session.handle(args, size, &engine);
            tokio::pin!(handling);
            loop {
                // Keep reading while parked so a disconnected client releases its waiter.
                // Buffered commands still run in normal pipeline order after the reply.
                let capacity = (MAX_FRAME.saturating_sub(input.len()) + 1).min(chunk.len());
                let count = tokio::select! {
                    biased;
                    _ = drain.changed() => return Ok(()),
                    result = &mut handling => break result,
                    read = stream.read(&mut chunk[..capacity]) => read?,
                };
                if count == 0 || input.len() + count > MAX_FRAME {
                    return Ok(());
                }
                buffered_bytes += count as u64;
                input.extend_from_slice(&chunk[..count]);
            }
        } else {
            session.handle(args, size, &engine).await
        };
        session
            .traffic()
            .input_bytes
            .fetch_add(buffered_bytes, Relaxed);
        let Some((reply, stop)) = result else {
            return Ok(());
        };
        session.complete_command(started.elapsed());
        if session.monitoring {
            if monitor.is_none() {
                monitor = Some(session.diagnostics().subscribe());
            }
        } else {
            monitor = None;
        }
        if !session.suppress_reply {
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
    let mut encoded = Vec::new();
    reply.encode(&mut encoded, protocol);
    if encoded.len() > MAX_REPLY {
        return Err(io::Error::other("response exceeds limit"));
    }
    tokio::time::timeout(budget, out.write_all(&encoded)).await??;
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
