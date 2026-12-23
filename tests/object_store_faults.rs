mod common;

use std::{
    net::SocketAddr,
    ops::Range,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use futures::stream::BoxStream;
use kvslate::wait_durable;
use slatedb::object_store::{
    self as store, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
    path::Path,
};
use slatedb::{Db, config::Settings};
use slatedb_common::metrics::{
    DefaultMetricsRecorder, MetricLevel, MetricValue, MetricsRecorderHelper,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    task::JoinHandle,
};

const DELAY_WAL_PUT: u8 = 1;
const FAIL_WAL_PUT: u8 = 2;
const LOSE_WAL_PUT_RESPONSE: u8 = 3;

#[derive(Debug)]
struct FaultStore {
    backend: Arc<dyn ObjectStore>,
    wal_fault: AtomicU8,
    lost_response: OnceLock<Path>,
    retry_conflicted: AtomicBool,
    pause_sst: AtomicBool,
    attempt: Notify,
    release: Notify,
}

impl Default for FaultStore {
    fn default() -> Self {
        Self::new(Arc::new(InMemory::new()))
    }
}

impl FaultStore {
    fn new(backend: Arc<dyn ObjectStore>) -> Self {
        Self {
            backend,
            wal_fault: AtomicU8::default(),
            lost_response: OnceLock::new(),
            retry_conflicted: AtomicBool::default(),
            pause_sst: AtomicBool::default(),
            attempt: Notify::new(),
            release: Notify::new(),
        }
    }

    async fn pause_first_sst_read(&self, key: &Path) {
        if key.as_ref().contains("/compacted/") && self.pause_sst.swap(false, Ordering::AcqRel) {
            let release = self.release.notified();
            self.attempt.notify_one();
            release.await;
        }
    }
}

impl std::fmt::Display for FaultStore {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("controlled object store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        key: &Path,
        data: PutPayload,
        options: PutOptions,
    ) -> store::Result<PutResult> {
        if key.as_ref().contains("/wal/") {
            match self.wal_fault.load(Ordering::Acquire) {
                DELAY_WAL_PUT => {
                    let release = self.release.notified();
                    self.attempt.notify_one();
                    release.await;
                }
                FAIL_WAL_PUT => {
                    self.attempt.notify_one();
                    return Err(store::Error::Generic {
                        store: "controlled",
                        source: std::io::Error::other("injected PUT failure").into(),
                    });
                }
                LOSE_WAL_PUT_RESPONSE
                    if self
                        .wal_fault
                        .compare_exchange(
                            LOSE_WAL_PUT_RESPONSE,
                            0,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok() =>
                {
                    assert!(matches!(options.mode, store::PutMode::Create));
                    self.backend.put_opts(key, data, options).await?;
                    self.lost_response.set(key.clone()).unwrap();
                    let release = self.release.notified();
                    self.attempt.notify_one();
                    release.await;
                    return Err(store::Error::Generic {
                        store: "controlled",
                        source: std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "lost PUT response",
                        )
                        .into(),
                    });
                }
                _ => {}
            }
        }
        let result = self.backend.put_opts(key, data, options).await;
        if self.lost_response.get() == Some(key)
            && matches!(
                result,
                Err(store::Error::AlreadyExists { .. } | store::Error::Precondition { .. })
            )
        {
            self.retry_conflicted.store(true, Ordering::Release);
        }
        result
    }

    async fn get_opts(&self, key: &Path, options: GetOptions) -> store::Result<GetResult> {
        self.pause_first_sst_read(key).await;
        self.backend.get_opts(key, options).await
    }

    async fn get_ranges(&self, key: &Path, ranges: &[Range<u64>]) -> store::Result<Vec<Bytes>> {
        self.pause_first_sst_read(key).await;
        self.backend.get_ranges(key, ranges).await
    }

    async fn put_multipart_opts(
        &self,
        key: &Path,
        options: PutMultipartOptions,
    ) -> store::Result<Box<dyn MultipartUpload>> {
        self.backend.put_multipart_opts(key, options).await
    }

    fn delete_stream(
        &self,
        keys: BoxStream<'static, store::Result<Path>>,
    ) -> BoxStream<'static, store::Result<Path>> {
        self.backend.delete_stream(keys)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, store::Result<ObjectMeta>> {
        self.backend.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> store::Result<ListResult> {
        self.backend.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> store::Result<()> {
        self.backend.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn delayed_and_failed_object_puts_hold_the_actual_wal_frontier() {
    wal_fault_drill(
        FaultStore::default(),
        Path::from("objects"),
        Duration::from_secs(3),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires an explicitly configured S3 scratch prefix"]
async fn real_s3_delayed_and_failed_wal_puts() {
    let prefix = common::unique_s3_prefix("wal-fault");
    let backend = common::s3_store();
    tokio::time::timeout(
        Duration::from_secs(240),
        wal_fault_drill(FaultStore::new(backend), prefix, Duration::from_secs(60)),
    )
    .await
    .expect("S3 WAL fault drill deadline");
}

async fn wal_fault_drill(fault: FaultStore, prefix: Path, wait: Duration) {
    let fault = Arc::new(fault);
    let db = Arc::new(
        Db::builder(prefix.clone(), fault.clone())
            .with_settings(Settings {
                flush_interval: None,
                ..Default::default()
            })
            .build()
            .await
            .unwrap(),
    );
    fault.wal_fault.store(DELAY_WAL_PUT, Ordering::Release);
    let good = db.put(b"recoverable", b"first").await.unwrap();
    let flushing = tokio::spawn({
        let db = db.clone();
        async move { db.flush().await }
    });
    tokio::time::timeout(wait, fault.attempt.notified())
        .await
        .unwrap();
    assert!(matches!(
        wait_durable(db.subscribe(), good.seqnum(), Duration::from_millis(50)).await,
        Err(kvslate::DurabilityError::Timeout)
    ));
    fault.wal_fault.store(0, Ordering::Release);
    fault.release.notify_one();
    tokio::time::timeout(wait, flushing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    wait_durable(db.subscribe(), good.seqnum(), wait)
        .await
        .unwrap();

    fault.wal_fault.store(FAIL_WAL_PUT, Ordering::Release);
    let missing = db.put(b"unacknowledged", b"second").await.unwrap();
    let failed = tokio::spawn({
        let db = db.clone();
        async move { db.flush().await }
    });
    tokio::time::timeout(wait, fault.attempt.notified())
        .await
        .unwrap();
    assert!(
        wait_durable(db.subscribe(), missing.seqnum(), Duration::from_millis(50))
            .await
            .is_err()
    );
    let replacement = Db::open(prefix, fault.backend.clone()).await.unwrap();
    assert_eq!(
        replacement.get(b"recoverable").await.unwrap(),
        Some(Bytes::from_static(b"first"))
    );
    assert_eq!(replacement.get(b"unacknowledged").await.unwrap(), None);
    fault.wal_fault.store(0, Ordering::Release);
    assert!(
        tokio::time::timeout(wait, failed)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    replacement.close().await.unwrap();
}

#[tokio::test]
async fn lost_wal_put_response_holds_dependent_replies() {
    lost_response_drill(FaultStore::default(), Path::from("lost-response")).await;
}

#[tokio::test]
#[ignore = "requires an explicitly configured S3 scratch prefix"]
async fn real_s3_lost_wal_put_response() {
    lost_response_drill(
        FaultStore::new(common::s3_store()),
        common::unique_s3_prefix("lost-response"),
    )
    .await;
}

async fn lost_response_drill(fault: FaultStore, prefix: Path) {
    const WAIT: Duration = Duration::from_secs(60);
    const WRITE: &[u8] = b"*5\r\n$4\r\nMSET\r\n$4\r\nleft\r\n$1\r\na\r\n$5\r\nright\r\n$1\r\nb\r\n";
    const READ: &[u8] = b"*3\r\n$4\r\nMGET\r\n$4\r\nleft\r\n$5\r\nright\r\n";
    const VALUES: &[u8] = b"*2\r\n$1\r\na\r\n$1\r\nb\r\n";
    tokio::time::timeout(WAIT, async {
        let fault = Arc::new(fault);
        let db = Arc::new(Db::open(prefix.clone(), fault.clone()).await.unwrap());
        kvslate::server::initialize(&db).await.unwrap();
        let frontier = db.status().durable_seq;
        let (address, stop, server, _) = start_server(db.clone(), 0).await;
        let mut writer = TcpStream::connect(address).await.unwrap();
        let mut reader = TcpStream::connect(address).await.unwrap();

        fault.wal_fault.store(LOSE_WAL_PUT_RESPONSE, Ordering::Release);
        writer.write_all(WRITE).await.unwrap();
        fault.attempt.notified().await;
        let key = fault.lost_response.get().unwrap();
        let stored = fault.backend.get_opts(key, GetOptions { head: true, ..Default::default() }).await.unwrap();
        assert!(stored.meta.size > 0);
        reader.write_all(READ).await.unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(50), writer.read_u8()).await.is_err());
        assert!(tokio::time::timeout(Duration::from_millis(50), reader.read_u8()).await.is_err());
        assert_eq!(db.status().durable_seq, frontier);

        fault.release.notify_one();
        let mut write_reply = [0; 5];
        writer.read_exact(&mut write_reply).await.unwrap();
        assert_eq!(&write_reply, b"+OK\r\n");
        let mut read_reply = vec![0; VALUES.len()];
        reader.read_exact(&mut read_reply).await.unwrap();
        assert_eq!(read_reply, VALUES);
        assert!(fault.retry_conflicted.load(Ordering::Acquire));
        assert!(db.status().durable_seq > frontier);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();

        let reopened = Arc::new(Db::open(prefix, fault.backend.clone()).await.unwrap());
        let (address, stop, server, _) = start_server(reopened, 0).await;
        let mut reader = TcpStream::connect(address).await.unwrap();
        reader.write_all(READ).await.unwrap();
        reader.read_exact(&mut read_reply).await.unwrap();
        assert_eq!(read_reply, VALUES);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        println!("WAL object present before acknowledgement; conditional retry reconciled, dependent MGET waited, both values recovered");
    })
    .await
    .expect("lost WAL response drill deadline");
}

type ServerTask = JoinHandle<Result<(), Box<dyn std::error::Error + Send + Sync>>>;

async fn start_server(
    db: Arc<Db>,
    point_read_slots: usize,
) -> (
    SocketAddr,
    oneshot::Sender<()>,
    ServerTask,
    Arc<DefaultMetricsRecorder>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let metrics = MetricsRecorderHelper::new(recorder.clone(), MetricLevel::Info);
    let server = tokio::spawn(async move {
        kvslate::server::serve_with_point_reads(
            db,
            listener,
            None,
            None,
            &metrics,
            point_read_slots,
            async {
                let _ = stopped.await;
            },
        )
        .await
    });
    (address, stop, server, recorder)
}

const WAIT: Duration = Duration::from_secs(3);
const GET_COLD: &[u8] = b"*2\r\n$3\r\nGET\r\n$4\r\ncold\r\n";
const WRITE: &[u8] = b"*3\r\n$3\r\nSET\r\n$7\r\nwaiting\r\n$7\r\nwritten\r\n";
const OVERWRITE: &[u8] = b"*3\r\n$3\r\nSET\r\n$4\r\ncold\r\n$5\r\nnewer\r\n";
const OLD_VALUE: &[u8; 11] = b"$5\r\nvalue\r\n";
const NEW_VALUE: &[u8; 11] = b"$5\r\nnewer\r\n";

async fn cold_store(deadline: Option<i64>) -> (Arc<Db>, Arc<FaultStore>) {
    use slatedb::config::{FlushOptions, FlushType};
    let fault = Arc::new(FaultStore::default());
    let seeded = Db::open("cold-store", fault.clone()).await.unwrap();
    kvslate::server::initialize(&seeded).await.unwrap();
    let mut row = vec![1, 1, u8::from(deadline.is_some())];
    if let Some(deadline) = deadline {
        row.extend_from_slice(&deadline.to_be_bytes());
    }
    row.extend_from_slice(b"value");
    seeded.put(b"\x10\0\0cold\0\0", row).await.unwrap();
    seeded.flush().await.unwrap();
    seeded
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    seeded.close().await.unwrap();
    let db = Arc::new(
        Db::builder("cold-store", fault.clone())
            .with_db_cache_disabled()
            .build()
            .await
            .unwrap(),
    );
    (db, fault)
}

async fn pause_cold_get(client: &mut TcpStream, fault: &FaultStore) {
    fault.pause_sst.store(true, Ordering::Release);
    client.write_all(GET_COLD).await.unwrap();
    tokio::time::timeout(WAIT, fault.attempt.notified())
        .await
        .expect("cold GET reached object storage");
}

async fn check_reply<const N: usize>(client: &mut TcpStream, expected: &[u8; N]) {
    let mut reply = [0; N];
    tokio::time::timeout(WAIT, client.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&reply, expected);
}

fn report_independent_write(recorder: &DefaultMetricsRecorder, slots: usize, elapsed: Duration) {
    let snapshot = recorder.snapshot();
    let stage = |phase| {
        let name = format!("kvslate.engine.other.{phase}_seconds");
        match snapshot.by_name_and_labels(&name, &[]).unwrap().value {
            MetricValue::Histogram { count: 1, sum, .. } => sum * 1000.0,
            _ => panic!("expected one sample for the independent write"),
        }
    };
    let (queue, execution, durability, reply) = (
        stage("queue"),
        stage("execution"),
        stage("durability"),
        stage("reply"),
    );
    let wire = elapsed.as_secs_f64() * 1000.0;
    println!(
        "slots={slots} independent SET ms: wire={wire:.3} queue={queue:.3} execution={execution:.3} durability={durability:.3} engine={reply:.3}"
    );
}

#[tokio::test]
async fn cold_object_read_holds_the_ordered_lane_without_blocking_sessions() {
    let (db, fault) = cold_store(None).await;
    let (address, stop, server, recorder) = start_server(db, 0).await;
    let mut cold = TcpStream::connect(address).await.unwrap();
    let mut independent = TcpStream::connect(address).await.unwrap();
    let mut session = TcpStream::connect(address).await.unwrap();

    pause_cold_get(&mut cold, &fault).await;
    let queued = tokio::time::Instant::now();
    independent.write_all(WRITE).await.unwrap();

    session.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    check_reply(&mut session, b"+PONG\r\n").await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), independent.read_u8())
            .await
            .is_err()
    );
    fault.release.notify_one();
    check_reply(&mut cold, OLD_VALUE).await;
    check_reply(&mut independent, b"+OK\r\n").await;
    report_independent_write(&recorder, 0, queued.elapsed());
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn stalled_mget_times_out_without_closing_the_writer() {
    const MGET: &[u8] = b"*3\r\n$4\r\nMGET\r\n$4\r\ncold\r\n$7\r\nmissing\r\n";
    const LIMIT: &[u8] = b"-TRYAGAIN Kvslate multi-key read timed out\r\n";
    let (db, fault) = cold_store(None).await;
    let (address, stop, server, _) = start_server(db, 0).await;
    let mut reader = TcpStream::connect(address).await.unwrap();
    let mut writer = TcpStream::connect(address).await.unwrap();

    fault.pause_sst.store(true, Ordering::Release);
    reader.write_all(MGET).await.unwrap();
    tokio::time::timeout(WAIT, fault.attempt.notified())
        .await
        .expect("MGET reached the stalled SST read");

    writer.write_all(WRITE).await.unwrap();
    check_reply(&mut writer, b"+OK\r\n").await;
    let mut reply = vec![0; LIMIT.len()];
    tokio::time::timeout(Duration::from_secs(15), reader.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, LIMIT);

    reader.write_all(MGET).await.unwrap();
    check_reply(&mut reader, b"*2\r\n$5\r\nvalue\r\n$-1\r\n").await;
    writer
        .write_all(b"*2\r\n$3\r\nGET\r\n$7\r\nwaiting\r\n")
        .await
        .unwrap();
    check_reply(&mut writer, b"$7\r\nwritten\r\n").await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn cold_snapshot_preserves_fifo_and_lets_later_writes_reply() {
    for slots in [1, 2, 4] {
        let (db, fault) = cold_store(None).await;
        let (address, stop, server, recorder) = start_server(db, slots).await;
        let mut cold = TcpStream::connect(address).await.unwrap();
        let mut independent = TcpStream::connect(address).await.unwrap();
        pause_cold_get(&mut cold, &fault).await;
        cold.write_all(GET_COLD).await.unwrap();
        let queued = tokio::time::Instant::now();
        independent.write_all(WRITE).await.unwrap();
        check_reply(&mut independent, b"+OK\r\n").await;
        report_independent_write(&recorder, slots, queued.elapsed());
        independent.write_all(OVERWRITE).await.unwrap();
        check_reply(&mut independent, b"+OK\r\n").await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), cold.read_u8())
                .await
                .is_err()
        );
        fault.release.notify_one();
        check_reply(&mut cold, OLD_VALUE).await;
        check_reply(&mut cold, NEW_VALUE).await;
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn saturated_snapshot_workers_fall_back_to_the_ordered_lane() {
    let (db, fault) = cold_store(None).await;
    let (address, stop, server, recorder) = start_server(db, 1).await;
    let mut first = TcpStream::connect(address).await.unwrap();
    let mut second = TcpStream::connect(address).await.unwrap();
    let mut writer = TcpStream::connect(address).await.unwrap();
    pause_cold_get(&mut first, &fault).await;
    pause_cold_get(&mut second, &fault).await;
    writer.write_all(WRITE).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), writer.read_u8())
            .await
            .is_err()
    );
    fault.release.notify_waiters();
    check_reply(&mut first, OLD_VALUE).await;
    check_reply(&mut second, OLD_VALUE).await;
    check_reply(&mut writer, b"+OK\r\n").await;
    let snapshot = recorder.snapshot();
    for counter in ["snapshot_reads", "snapshot_fallbacks"] {
        let name = format!("kvslate.engine.{counter}");
        let metric = snapshot.by_name_and_labels(&name, &[]).unwrap();
        assert!(matches!(metric.value, MetricValue::Counter(1)));
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_fenced_writer_discards_an_in_flight_snapshot_reply() {
    let (db, fault) = cold_store(None).await;
    let (address, _stop, server, _) = start_server(db, 1).await;
    let mut cold = TcpStream::connect(address).await.unwrap();
    let mut stale = TcpStream::connect(address).await.unwrap();
    pause_cold_get(&mut cold, &fault).await;
    let replacement = Db::open("cold-store", fault.clone()).await.unwrap();
    stale.write_all(WRITE).await.unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, stale.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert_eq!(
        tokio::time::timeout(WAIT, cold.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(server.await.unwrap().is_err());
    replacement.close().await.unwrap();
}

#[tokio::test]
async fn cold_snapshot_evaluates_expiry_at_dequeue() {
    let now_ms = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    };
    // Leave time for the SST flush and reopen before the first GET dequeues.
    let deadline = now_ms() + 5_000;
    let (db, fault) = cold_store(Some(deadline)).await;
    let (address, stop, server, _) = start_server(db, 1).await;
    let mut cold = TcpStream::connect(address).await.unwrap();
    pause_cold_get(&mut cold, &fault).await;
    assert!(now_ms() < deadline);
    while now_ms() <= deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    fault.release.notify_one();
    check_reply(&mut cold, OLD_VALUE).await;
    cold.write_all(GET_COLD).await.unwrap();
    check_reply(&mut cold, b"$-1\r\n").await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn shutdown_drains_a_snapshot_after_its_client_disconnects() {
    let (db, fault) = cold_store(None).await;
    let (address, stop, server, _) = start_server(db, 1).await;
    let mut cold = TcpStream::connect(address).await.unwrap();
    pause_cold_get(&mut cold, &fault).await;
    drop(cold);
    let mut writer = TcpStream::connect(address).await.unwrap();
    writer.write_all(WRITE).await.unwrap();
    check_reply(&mut writer, b"+OK\r\n").await;
    stop.send(()).unwrap();
    fault.release.notify_one();
    tokio::time::timeout(WAIT, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reopened = Db::open("cold-store", fault).await.unwrap();
    assert_eq!(
        reopened.get(b"\x10\0\0waiting\0\0").await.unwrap(),
        Some(Bytes::from_static(b"\x01\x01\0written"))
    );
    reopened.close().await.unwrap();
}
