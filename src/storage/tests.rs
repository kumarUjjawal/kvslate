use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::Arc;

use slatedb::config::Settings;
use slatedb::object_store::{local::LocalFileSystem, memory::InMemory};

use super::*;
use crate::command::{DataCommand, hashes::HashCommand, keys::KeyCommand};
use crate::engine::Engine;
use crate::keyspace::{Scope, WorkBudget};
use crate::resp::Reply;

const KEY: &[u8] = b"binary\0\xff";
const FIELDS: usize = 96;
const BUDGET: Duration = Duration::from_secs(5);

async fn open_local(path: &std::path::Path) -> Db {
    Db::builder(
        "reclamation",
        Arc::new(LocalFileSystem::new_with_prefix(path).unwrap()),
    )
    .with_settings(Settings {
        flush_interval: None,
        ..Settings::default()
    })
    .build()
    .await
    .unwrap()
}

fn fields() -> Vec<(Bytes, Bytes)> {
    (0..FIELDS)
        .map(|field| {
            (
                vec![field as u8, 0, 255].into(),
                Bytes::from_static(b"value"),
            )
        })
        .collect()
}

async fn hash(txn: &Txn, command: HashCommand) -> Reply {
    crate::hashes::evaluate(
        txn,
        Scope::DEFAULT,
        KEY,
        command,
        1000,
        &mut WorkBudget::default(),
    )
    .await
    .unwrap()
    .into_reply()
}

async fn row_count(db: &Db, tag: u8) -> usize {
    let txn = Txn::begin(db).unwrap();
    let mut rows = txn.inner.scan_prefix([tag], ..).await.unwrap();
    let mut count = 0;
    while rows.next().await.unwrap().is_some() {
        count += 1;
    }
    count
}

#[tokio::test]
async fn idle_maintenance_reuses_index_blocks_after_reopen() {
    use slatedb::config::{FlushOptions, FlushType};
    use slatedb::db_cache::moka::{MokaCache, MokaCacheOptions};
    use slatedb_common::metrics::{DefaultMetricsRecorder, MetricValue};

    let store = Arc::new(InMemory::new());
    let settings = Settings {
        compactor_options: None,
        garbage_collector_options: None,
        ..Settings::default()
    };
    let flush = FlushOptions {
        flush_type: FlushType::MemTable,
    };
    let db = Db::builder("maintenance", store.clone())
        .with_settings(settings.clone())
        .build()
        .await
        .unwrap();
    initialize(&db, BUDGET).await.unwrap();
    let seeded = Txn::begin(&db).unwrap();
    let mut expired = Root::string(Bytes::from_static(b"expired"));
    expired.deadline = Some(1);
    seeded
        .replace_root(b"expired", None, Some(&expired))
        .unwrap();
    assert_eq!(
        hash(&seeded, HashCommand::Set(fields())).await,
        Reply::Integer(FIELDS as i64)
    );
    let hash_root = seeded.get_root(KEY).await.unwrap().unwrap();
    seeded.replace_root(KEY, Some(&hash_root), None).unwrap();
    seeded.commit().await.unwrap();
    db.flush_with_options(flush.clone()).await.unwrap();

    let maintenance = Txn::begin(&db).unwrap();
    assert_eq!(maintenance.sweep_expired(2, 32).await.unwrap().entries, 1);
    let retired = maintenance.reclaim_page(FIELDS + 1).await.unwrap();
    assert_eq!(retired.rows, FIELDS as u64);
    assert!(retired.completed_generation.is_some());
    maintenance.commit().await.unwrap();
    db.flush_with_options(flush).await.unwrap();
    db.close().await.unwrap();

    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let db = Db::builder("maintenance", store)
        .with_settings(settings)
        .with_metrics_recorder(recorder.clone())
        .with_db_cache(
            Arc::new(MokaCache::new_with_opts(MokaCacheOptions {
                max_capacity: 8 * 1024 * 1024,
                ..Default::default()
            })),
            0,
        )
        .build()
        .await
        .unwrap();
    let range_reads = || {
        recorder
            .snapshot()
            .all()
            .iter()
            .filter(|metric| {
                metric.name == "slatedb.object_store.request_count"
                    && metric.labels.iter().any(|(name, value)| {
                        name == "api" && matches!(value.as_str(), "get_range" | "get_ranges")
                    })
            })
            .map(|metric| match metric.value {
                MetricValue::Counter(value) => value,
                _ => unreachable!("request count must be a counter"),
            })
            .sum::<u64>()
    };
    let before = range_reads();
    for pass in 0..3 {
        let maintenance = Txn::begin(&db).unwrap();
        assert_eq!(maintenance.sweep_expired(2, 32).await.unwrap().entries, 0);
        assert!(!maintenance.reclaim_page(64).await.unwrap().worked());
        maintenance.commit().await.unwrap();
        if pass == 0 {
            assert!(
                range_reads() > before,
                "the first pass must fetch index blocks"
            );
        }
    }
    let warmed = range_reads();
    let maintenance = Txn::begin(&db).unwrap();
    assert_eq!(maintenance.sweep_expired(2, 32).await.unwrap().entries, 0);
    assert!(!maintenance.reclaim_page(64).await.unwrap().worked());
    maintenance.commit().await.unwrap();
    assert_eq!(
        range_reads(),
        warmed,
        "idle passes should reuse their SST blocks"
    );
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "subprocess fixture"]
async fn reclamation_crash_child() {
    let path = std::env::var_os("KVSLATE_RECLAIM_PATH").unwrap();
    let db = open_local(std::path::Path::new(&path)).await;
    initialize(&db, BUDGET).await.unwrap();
    let txn = Txn::begin(&db).unwrap();
    assert_eq!(
        hash(&txn, HashCommand::Set(fields())).await,
        Reply::Integer(FIELDS as i64)
    );
    txn.commit().await.unwrap();
    let txn = Txn::begin(&db).unwrap();
    let old = txn.get_root(KEY).await.unwrap().unwrap();
    txn.replace_root(KEY, Some(&old), None).unwrap();
    assert_eq!(
        hash(
            &txn,
            HashCommand::Set(vec![(vec![0, 0, 255].into(), "recreated".into())])
        )
        .await,
        Reply::Integer(1)
    );
    txn.commit().await.unwrap();
    let txn = Txn::begin(&db).unwrap();
    assert_eq!(txn.reclaim_page(20).await.unwrap().rows, 20);
    let seq = txn.commit().await.unwrap();
    db.flush().await.unwrap();
    crate::wait_durable(db.subscribe(), seq, BUDGET)
        .await
        .unwrap();
    println!("reclamation checkpoint");
    std::io::stdout().flush().unwrap();
    std::future::pending::<()>().await;
}

#[tokio::test]
async fn reclamation_resumes_after_sigkill_and_preserves_the_recreated_key() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "storage::tests::reclamation_crash_child",
            "--nocapture",
        ])
        .env("KVSLATE_RECLAIM_PATH", dir.path())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let checkpoint = tokio::task::spawn_blocking(move || {
        BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
            .any(|line| line.contains("reclamation checkpoint"))
    });
    let observed = tokio::time::timeout(BUDGET, checkpoint).await;
    let _ = child.kill();
    child.wait().unwrap();
    assert!(observed.unwrap().unwrap());

    let db = open_local(dir.path()).await;
    initialize(&db, BUDGET).await.unwrap();
    assert_eq!(row_count(&db, codec::FIELD).await, FIELDS - 20 + 1);
    assert_eq!(row_count(&db, codec::RETIRED).await, 1);
    let expiry_txn = Txn::begin(&db).unwrap();
    let mut expired = Root::string(Bytes::from_static(b"expired"));
    expired.deadline = Some(1);
    expiry_txn
        .replace_root(b"expired-string", None, Some(&expired))
        .unwrap();
    expiry_txn.commit().await.unwrap();
    let checkpoint = db
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &slatedb::config::CheckpointOptions::default(),
        )
        .await
        .unwrap();
    let backlog = crate::operations::inspect_checkpoint(
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
        slatedb::object_store::path::Path::from("reclamation"),
        checkpoint.id,
    )
    .await
    .unwrap();
    assert_eq!(backlog["retired_jobs"], 1);
    assert_eq!(backlog["retired_rows"], FIELDS - 20);
    assert_eq!(backlog["expired_index_rows"], 1);
    assert!(backlog["oldest_expiry_lag_ms"].as_u64().unwrap() > 0);
    assert!(backlog["retired_logical_bytes"].as_u64().unwrap() > 0);
    let txn = Txn::begin(&db).unwrap();
    assert_eq!(
        txn.get_root(KEY).await.unwrap().unwrap().generation(),
        Some(2)
    );
    assert_eq!(
        hash(&txn, HashCommand::Get(vec![0, 0, 255].into())).await,
        Reply::bulk("recreated")
    );
    assert_eq!(txn.reclaim_page(64).await.unwrap().rows, 64);
    txn.commit().await.unwrap();
    assert_eq!(row_count(&db, codec::FIELD).await, FIELDS - 84 + 1);
    let txn = Txn::begin(&db).unwrap();
    let page = txn.reclaim_page(64).await.unwrap();
    assert_eq!(
        (page.completed_generation, page.rows),
        (Some(1), (FIELDS - 84) as u64)
    );
    txn.commit().await.unwrap();
    assert_eq!(row_count(&db, codec::RETIRED).await, 0);
    assert_eq!(row_count(&db, codec::FIELD).await, 1);
    let txn = Txn::begin(&db).unwrap();
    assert_eq!(
        hash(&txn, HashCommand::Get(vec![0, 0, 255].into())).await,
        Reply::bulk("recreated")
    );
    assert_eq!(txn.allocate_generation().await.unwrap(), 3);
    drop(txn);
    db.close().await.unwrap();
}

#[tokio::test]
async fn reclamation_soak_catches_up() {
    let db = Arc::new(
        Db::builder("soak", Arc::new(InMemory::new()))
            .with_settings(Settings {
                flush_interval: Some(Duration::from_millis(2)),
                ..Settings::default()
            })
            .build()
            .await
            .unwrap(),
    );
    let (engine, worker) = Engine::start(
        db.clone(),
        Duration::from_millis(10),
        BUDGET,
        &slatedb_common::metrics::MetricsRecorderHelper::noop(),
        crate::server::EngineOptions::default(),
    );
    let key = Bytes::from_static(KEY);
    let mut peak_jobs = 0;
    let mut peak_fields = 0;
    for _ in 0..100 {
        assert_eq!(
            engine
                .execute(
                    DataCommand::Hash(key.clone(), HashCommand::Set(fields())),
                    2048
                )
                .await,
            Some(Reply::Integer(FIELDS as i64))
        );
        assert_eq!(
            engine
                .execute(
                    DataCommand::Key(KeyCommand::Del(vec![key.clone()])),
                    KEY.len()
                )
                .await,
            Some(Reply::Integer(1))
        );
        peak_jobs = peak_jobs.max(row_count(&db, codec::RETIRED).await);
        peak_fields = peak_fields.max(row_count(&db, codec::FIELD).await);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let quiesced = tokio::time::Instant::now();
    tokio::time::timeout(BUDGET, async {
        while row_count(&db, codec::RETIRED).await > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(row_count(&db, codec::FIELD).await, 0);
    assert!(
        peak_jobs <= 16 && peak_fields <= 16 * FIELDS,
        "peak jobs {peak_jobs}, peak fields {peak_fields}"
    );
    println!(
        "100 generations x {FIELDS} fields, sampled peak {peak_jobs} jobs and {peak_fields} rows, catch-up {:?} after the final pause",
        quiesced.elapsed()
    );
    drop(engine);
    worker.await.unwrap().unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn format_marker_requires_an_empty_store_or_a_known_version() {
    for (key, value) in [(b"foreign".as_slice(), &[1][..]), (&FORMAT[..], &[255][..])] {
        let db = Db::open("format", Arc::new(InMemory::new())).await.unwrap();
        let write = db.put(key, value).await.unwrap();
        db.flush().await.unwrap();
        write.await_durable().await.unwrap();
        assert!(matches!(
            initialize(&db, BUDGET).await,
            Err(StorageError::Format)
        ));
        assert_eq!(db.get(key).await.unwrap().unwrap(), value);
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn pexpiretime_uses_the_snapshot_time_at_the_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_local(dir.path()).await;
    initialize(&db, BUDGET).await.unwrap();
    let txn = Txn::begin(&db).unwrap();
    let mut root = Root::string(Bytes::from_static(b"value"));
    root.deadline = Some(1234);
    txn.replace_root(KEY, None, Some(&root)).unwrap();
    txn.commit().await.unwrap();

    let txn = Txn::begin(&db).unwrap();
    for (now, expected) in [(1233, 1234), (1234, 1234), (1235, -2)] {
        let command = DataCommand::Key(KeyCommand::PexpireTime(Bytes::from_static(KEY)));
        assert_eq!(
            crate::keyspace::evaluate(
                &txn,
                Scope::DEFAULT,
                command,
                now,
                &mut WorkBudget::default()
            )
            .await
            .unwrap()
            .into_reply(),
            Reply::Integer(expected)
        );
    }
}

#[tokio::test]
async fn epoch_upgrade_keeps_legacy_rows_readable_and_reclaims_flushed_rows() {
    let db = Db::open("epochs", Arc::new(InMemory::new())).await.unwrap();
    initialize(&db, BUDGET).await.unwrap();
    let legacy = Txn::begin(&db).unwrap();
    assert_eq!(
        hash(&legacy, HashCommand::Set(fields())).await,
        Reply::Integer(96)
    );
    let root = legacy.get_root(KEY).await.unwrap().unwrap();
    let generation = root.generation().unwrap();
    legacy.change_deadline(KEY, root, Some(5678)).unwrap();
    legacy.commit().await.unwrap();

    let flush = Txn::begin(&db).unwrap();
    assert_eq!(flush.resolve_epoch(0).await.unwrap(), 0);
    assert!(flush.load_live(KEY, 5000).await.unwrap().is_some());
    assert_eq!(
        flush.inner.get(FORMAT).await.unwrap().unwrap(),
        [1].as_slice()
    );
    let epoch = flush.rotate_epoch(0).await.unwrap();
    flush.set_epoch(epoch);
    assert!(flush.get_root(KEY).await.unwrap().is_none());
    assert_eq!(
        hash(&flush, HashCommand::Set(vec![fields()[0].clone()])).await,
        Reply::Integer(1)
    );
    assert_eq!(
        flush.inner.get(FORMAT).await.unwrap().unwrap(),
        [10].as_slice()
    );
    flush.commit().await.unwrap();

    let cleanup = Txn::begin(&db).unwrap();
    assert_eq!(cleanup.resolve_epoch(0).await.unwrap(), epoch);
    assert!(cleanup.reclaim_page(64).await.unwrap().worked());
    assert_eq!(cleanup.reclaim_page(64).await.unwrap().rows, 64);
    let last = cleanup.reclaim_page(64).await.unwrap();
    assert_eq!(last.rows, 32);
    assert_eq!(last.completed_generation, Some(generation));
    cleanup.reclaim_page(64).await.unwrap();
    cleanup.commit().await.unwrap();

    let fresh = Txn::begin(&db).unwrap();
    assert!(fresh.get_root(KEY).await.unwrap().is_none());
    fresh.set_epoch(epoch);
    assert!(matches!(
        fresh.get_root(KEY).await.unwrap().unwrap().value,
        Value::Hash { count: 1, .. }
    ));
    assert_eq!(row_count(&db, codec::FIELD).await, 1);
    assert_eq!(row_count(&db, codec::EXPIRY).await, 0);
}

#[tokio::test]
async fn hash_field_sweep_is_bounded_and_rechecks_deadline_and_generation() {
    let db = Db::open("hash-deadlines", Arc::new(InMemory::new()))
        .await
        .unwrap();
    initialize(&db, BUDGET).await.unwrap();
    let txn = Txn::begin(&db).unwrap();
    let epoch = txn.rotate_epoch(0).await.unwrap();
    txn.set_epoch(epoch);
    let json = Root {
        deadline: None,
        value: Value::Json(Bytes::from_static(b"null")),
    };
    txn.replace_root(b"json", None, Some(&json)).unwrap();
    let key = b"h\0\xff";
    let generation = txn.allocate_generation().await.unwrap();
    for (field, deadline) in [(b"\xff".as_slice(), 20), (b"\0", 10), (b"", 10)] {
        txn.put_field(key, generation, field, Bytes::from_static(b"value"))
            .unwrap();
        txn.change_hash_field_deadline(key, generation, field, None, Some(deadline))
            .unwrap();
    }
    txn.replace_root(
        key,
        None,
        Some(&Root {
            deadline: None,
            value: Value::Hash {
                generation,
                count: 3,
                deadlines: HashDeadlines::from([(10, 2), (20, 1)]),
            },
        }),
    )
    .unwrap();
    // Neither a former deadline on this generation nor a row from an older
    // generation can expire the field whose actual deadline is 20.
    for generation in [generation, generation + 1] {
        txn.put(
            codec::field_expiry_key(epoch, 1, key, generation, b"\xff"),
            Bytes::new(),
        )
        .unwrap();
    }
    assert_eq!(txn.commit().await.unwrap(), db.snapshot().unwrap().seq());
    assert_eq!(
        db.get(FORMAT).await.unwrap().as_deref(),
        Some(&[codec::JSON_FORMAT, EPOCH_FORMAT, codec::HASH_FIELD_FORMAT][..])
    );

    let txn = Txn::begin(&db).unwrap();
    assert_eq!(txn.sweep_expired(10, 1).await.unwrap().entries, 1);
    assert_eq!(txn.sweep_expired(10, 1).await.unwrap().entries, 1);
    txn.set_epoch(epoch);
    assert!(
        txn.get_field(key, generation, b"\xff")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        txn.get_field(key, generation, b"\0")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(txn.sweep_expired(10, 1).await.unwrap().entries, 1);
    assert_eq!(txn.sweep_expired(10, 1).await.unwrap().entries, 1);
    assert_eq!(txn.sweep_expired(10, 1).await.unwrap().entries, 0);
    assert_eq!(
        txn.hash_field_deadline(key, generation, b"\0")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        txn.hash_field_deadline(key, generation, b"\xff")
            .await
            .unwrap(),
        Some(20)
    );
    assert!(txn.load_live(key, 19).await.unwrap().is_some());
    assert!(txn.load_live(key, 20).await.unwrap().is_none());
    assert_eq!(txn.sweep_expired(20, 1).await.unwrap().entries, 1);
    assert!(txn.get_root(key).await.unwrap().is_none());
    txn.commit().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn reclaim_removes_field_deadline_rows_with_a_retired_hash() {
    let db = Db::open("retired-hash-deadlines", Arc::new(InMemory::new()))
        .await
        .unwrap();
    let key = b"binary\0";
    let txn = Txn::begin(&db).unwrap();
    let epoch = txn.rotate_epoch(0).await.unwrap();
    txn.set_epoch(epoch);
    let generation = txn.allocate_generation().await.unwrap();
    let deadline = 1000;
    for byte in 0..=70 {
        txn.put_field(key, generation, &[byte], Bytes::new())
            .unwrap();
        txn.change_hash_field_deadline(key, generation, &[byte], None, Some(deadline))
            .unwrap();
    }
    let root = Root {
        deadline: None,
        value: Value::Hash {
            generation,
            count: 71,
            deadlines: HashDeadlines::from([(deadline, 71)]),
        },
    };
    txn.replace_root(key, None, Some(&root)).unwrap();
    txn.rotate_epoch(0).await.unwrap();
    txn.commit().await.unwrap();

    let txn = Txn::begin(&db).unwrap();
    assert!(txn.reclaim_page(64).await.unwrap().completed_epoch);
    assert_eq!(txn.reclaim_page(64).await.unwrap().rows, 1);
    assert_eq!(txn.reclaim_page(64).await.unwrap().rows, 64);
    txn.commit().await.unwrap();
    let txn = Txn::begin(&db).unwrap();
    let page = txn.reclaim_page(64).await.unwrap();
    assert_eq!(page.rows, 7);
    assert_eq!(page.completed_generation, Some(generation));
    assert_eq!(txn.sweep_expired(deadline, 128).await.unwrap().entries, 0);
    txn.set_epoch(epoch);
    for byte in 0..=70 {
        assert!(
            txn.hash_field_deadline(key, generation, &[byte])
                .await
                .unwrap()
                .is_none()
        );
    }
    txn.commit().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn json_format_survives_epoch_activation_and_collection_writes() {
    for json_first in [false, true] {
        let db = Db::open("json-epochs", Arc::new(InMemory::new()))
            .await
            .unwrap();
        initialize(&db, BUDGET).await.unwrap();
        if !json_first {
            let txn = Txn::begin(&db).unwrap();
            txn.rotate_epoch(0).await.unwrap();
            txn.commit().await.unwrap();
        }

        let json = Txn::begin(&db).unwrap();
        json.set_epoch(json.resolve_epoch(0).await.unwrap());
        let root = Root {
            deadline: None,
            value: Value::Json(Bytes::from_static(b"null")),
        };
        json.replace_root(b"json", None, Some(&root)).unwrap();
        json.commit().await.unwrap();
        let marker = if json_first { &[3][..] } else { &[10, 3][..] };
        assert_eq!(db.get(FORMAT).await.unwrap().unwrap(), marker);

        let set = Txn::begin(&db).unwrap();
        set.set_epoch(set.resolve_epoch(0).await.unwrap());
        let generation = set.allocate_generation().await.unwrap();
        let root = Root {
            deadline: None,
            value: Value::Set {
                generation,
                count: 1,
            },
        };
        set.replace_root(b"set", None, Some(&root)).unwrap();
        set.commit().await.unwrap();
        assert_eq!(db.get(FORMAT).await.unwrap().unwrap(), marker);

        let rotate = Txn::begin(&db).unwrap();
        rotate.rotate_epoch(0).await.unwrap();
        rotate.commit().await.unwrap();
        assert_eq!(db.get(FORMAT).await.unwrap().unwrap(), [10, 3].as_slice());
        let restarted = Txn::begin(&db).unwrap();
        restarted.read_format().await.unwrap();
        assert!(restarted.epoch_format());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn group_rows_and_format_marker_commit_together() {
    let db = Db::open("stream-group-format", Arc::new(InMemory::new()))
        .await
        .unwrap();
    initialize(&db, BUDGET).await.unwrap();
    let txn = Txn::begin(&db).unwrap();
    txn.rotate_epoch(0).await.unwrap();
    let generation = txn.allocate_generation().await.unwrap();
    let mut metadata = crate::streams::Metadata::default();
    metadata.generation = generation;
    let root = Root {
        deadline: None,
        value: Value::Stream(metadata),
    };
    txn.replace_root(b"stream", None, Some(&root)).unwrap();
    txn.commit().await.unwrap();

    let old_marker = [codec::STREAM_FORMAT, EPOCH_FORMAT];
    let new_marker = [codec::STREAM_FORMAT, EPOCH_FORMAT, STREAM_GROUPS_FORMAT];
    for commit in [false, true] {
        let txn = Txn::begin(&db).unwrap();
        txn.require_format(STREAM_GROUPS_FORMAT);
        txn.put_field(
            b"stream",
            generation,
            b"ggroup",
            Bytes::from_static(&[1; 25]),
        )
        .unwrap();
        if commit {
            txn.commit().await.unwrap();
        } else {
            drop(txn);
        }
        let current = Txn::begin(&db).unwrap();
        assert_eq!(
            current.inner.get(FORMAT).await.unwrap().unwrap(),
            if commit {
                &new_marker[..]
            } else {
                &old_marker[..]
            }
        );
        assert_eq!(
            current
                .get_field(b"stream", generation, b"ggroup")
                .await
                .unwrap()
                .is_some(),
            commit
        );
    }
    assert!(known_format(&new_marker));
    assert!(!known_format(&[STREAM_GROUPS_FORMAT]));
    db.close().await.unwrap();
}
