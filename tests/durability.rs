mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kvslate::wait_durable;
use slatedb::config::{DurabilityLevel, ReadOptions, Settings};
use slatedb::object_store::{ObjectStore, local::LocalFileSystem, memory::InMemory, path::Path};
use slatedb::{CloseReason, Db, IsolationLevel, WriteHandle};

const BUDGET: Duration = Duration::from_secs(5);

async fn open(store: Arc<dyn ObjectStore>) -> Db {
    open_at(store, Path::from("spike")).await
}

async fn open_at(store: Arc<dyn ObjectStore>, prefix: Path) -> Db {
    Db::builder(prefix, store)
        .with_settings(Settings {
            flush_interval: None,
            ..Settings::default()
        })
        .build()
        .await
        .unwrap()
}

fn local(path: &std::path::Path) -> Arc<dyn ObjectStore> {
    Arc::new(LocalFileSystem::new_with_prefix(path).unwrap())
}

async fn increment(db: &Db) -> (i64, WriteHandle) {
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let value = txn.get(b"count").await.unwrap().map_or(0, |old| {
        std::str::from_utf8(&old).unwrap().parse::<i64>().unwrap()
    }) + 1;
    txn.put(b"count", value.to_string()).unwrap();
    (value, txn.commit().await.unwrap().unwrap())
}

#[tokio::test]
async fn paused_flush_orders_reads_ranges_and_noops() {
    let store = Arc::new(InMemory::new());
    let db = open(store.clone()).await;
    // First compare a lane that cannot advance until its write is durable.
    let (value, first) = increment(&db).await;
    assert_eq!(value, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(25), first.await_durable())
            .await
            .is_err()
    );
    let snapshot = db.begin(IsolationLevel::Snapshot).unwrap();
    assert_eq!(snapshot.get(b"count").await.unwrap().unwrap(), "1");
    let remote = ReadOptions {
        durability_filter: DurabilityLevel::Remote,
        ..ReadOptions::default()
    };
    assert_eq!(
        snapshot.get_with_options(b"count", &remote).await.unwrap(),
        None
    );

    // Advance the ordered lane with the first write still pending.
    let (value, second) = increment(&db).await;
    assert_eq!(value, 2);
    assert_eq!(snapshot.get(b"count").await.unwrap().unwrap(), "1");
    let read = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut range = read.scan_prefix(b"cou", ..).await.unwrap();
    assert_eq!(range.next().await.unwrap().unwrap().value, "2");
    assert!(range.next().await.unwrap().is_none());
    assert_eq!(read.get(b"count").await.unwrap().unwrap(), "2");
    let read_seq = read.seqnum();
    assert!(read.commit().await.unwrap().is_none()); // SET NX would decline
    for seq in [first.seqnum(), second.seqnum(), read_seq] {
        assert!(
            wait_durable(db.subscribe(), seq, Duration::from_millis(25))
                .await
                .is_err()
        );
    }

    let subscribed_before_flush = db.subscribe();
    db.flush().await.unwrap();
    for handle in [first, second] {
        tokio::time::timeout(BUDGET, handle.await_durable())
            .await
            .unwrap()
            .unwrap();
        assert!(db.status().durable_seq >= handle.seqnum());
    }
    wait_durable(subscribed_before_flush, read_seq, BUDGET)
        .await
        .unwrap();
    wait_durable(db.subscribe(), read_seq, BUDGET)
        .await
        .unwrap();
    let waiter = tokio::spawn(wait_durable(db.subscribe(), u64::MAX, BUDGET));
    db.close().await.unwrap();
    assert!(matches!(
        waiter.await.unwrap(),
        Err(kvslate::DurabilityError::Closed)
    ));
    let replacement = open(store).await;
    assert_eq!(replacement.get(b"count").await.unwrap().unwrap(), "2");
    replacement.close().await.unwrap();
}

#[tokio::test]
async fn replacement_fences_pending_writer() {
    let store = Arc::new(InMemory::new());
    let first = open(store.clone()).await;
    let (_, applied) = increment(&first).await;
    let replacement = open(store).await;
    assert_eq!(replacement.get(b"count").await.unwrap(), None);
    let _ = first.flush().await;
    assert!(
        wait_durable(first.subscribe(), applied.seqnum(), BUDGET)
            .await
            .is_err()
    );
    assert_eq!(first.status().close_reason, Some(CloseReason::Fenced));
    let (_, applied) = increment(&replacement).await;
    replacement.flush().await.unwrap();
    applied.await_durable().await.unwrap();
    replacement.close().await.unwrap();
}

#[tokio::test]
#[ignore = "subprocess fixture"]
async fn crash_child() {
    let phase = std::env::var("KVSLATE_SPIKE_PHASE").unwrap();
    let db = if let Ok(prefix) = std::env::var("KVSLATE_SPIKE_S3_PATH") {
        open_at(common::s3_store(), Path::parse(prefix).unwrap()).await
    } else {
        let path = std::env::var_os("KVSLATE_SPIKE_PATH").unwrap();
        open(local(std::path::Path::new(&path))).await
    };
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    txn.put(b"row-a", b"value-a").unwrap();
    txn.put(b"row-b", b"value-b").unwrap();
    let handle = txn.commit().await.unwrap().unwrap();
    if phase == "applied" {
        assert!(db.status().durable_seq < handle.seqnum());
    } else {
        db.flush().await.unwrap();
        handle.await_durable().await.unwrap();
        assert!(db.status().durable_seq >= handle.seqnum());
    }
    println!("checkpoint:{phase}");
    if phase == "reply" {
        println!("reply:OK");
    }
    std::io::stdout().flush().unwrap();
    std::future::pending::<()>().await;
}

#[tokio::test]
async fn kill_at_all_three_boundaries() {
    for phase in ["applied", "durable", "reply"] {
        let dir = tempfile::tempdir().unwrap();
        run_crash_boundary(
            phase,
            ("KVSLATE_SPIKE_PATH", dir.path().as_os_str()),
            local(dir.path()),
            Path::from("spike"),
            BUDGET,
        )
        .await;
    }
}

#[tokio::test]
#[ignore = "requires an explicitly configured S3 scratch prefix"]
async fn real_s3_kill_at_all_three_boundaries() {
    for phase in ["applied", "durable", "reply"] {
        let prefix = common::unique_s3_prefix(phase);
        run_crash_boundary(
            phase,
            (
                "KVSLATE_SPIKE_S3_PATH",
                std::ffi::OsStr::new(prefix.as_ref()),
            ),
            common::s3_store(),
            prefix.clone(),
            Duration::from_secs(120),
        )
        .await;
    }
}

async fn run_crash_boundary(
    phase: &str,
    access: (&str, &std::ffi::OsStr),
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    budget: Duration,
) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "crash_child", "--nocapture"])
        .env_remove("KVSLATE_SPIKE_PATH")
        .env_remove("KVSLATE_SPIKE_S3_PATH")
        .env(access.0, access.1)
        .env("KVSLATE_SPIKE_PHASE", phase)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = BufReader::new(child.stdout.take().unwrap());
    let expected = if phase == "reply" {
        "reply:OK".into()
    } else {
        format!("checkpoint:{phase}")
    };
    let observed = tokio::task::spawn_blocking(move || {
        lines
            .lines()
            .map_while(Result::ok)
            .any(|line| line.contains(&expected))
    });
    let matched = tokio::time::timeout(budget, observed).await;
    let _ = child.kill();
    child.wait().unwrap();
    assert!(matched.unwrap().unwrap(), "{phase}");
    tokio::time::timeout(budget, async {
        let reopened = open_at(store, prefix).await;
        for (key, value) in [(b"row-a", b"value-a"), (b"row-b", b"value-b")] {
            assert_eq!(
                reopened.get(key).await.unwrap(),
                (phase != "applied").then(|| Bytes::from_static(value)),
                "{phase}"
            );
        }
        reopened.close().await.unwrap();
    })
    .await
    .unwrap();
    println!("{phase}: both rows matched the expected replay outcome");
}
