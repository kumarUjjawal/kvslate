use super::*;
use crate::storage::{Root, Txn, Value};
use slatedb::{IsolationLevel, config::Settings, object_store::memory::InMemory};

const BUDGET: Duration = Duration::from_secs(5);

async fn open() -> Db {
    let db = Db::builder("change-tests", Arc::new(InMemory::new()))
        .with_settings(Settings {
            flush_interval: None,
            ..Settings::default()
        })
        .build()
        .await
        .unwrap();
    crate::server::initialize(&db).await.unwrap();
    crate::server::configure_capture(&db, true).await.unwrap();
    db
}

#[tokio::test]
async fn snapshot_and_feed_share_the_durable_commit_boundary() {
    let db = open().await;
    let before = Snapshot::open(&db, BUDGET).await.unwrap();
    let start = before.next();
    assert_eq!(start.next, 1);

    let now = wall_ms();
    let value = Bytes::from(vec![0xff; 2 * PAGE_BYTES + 17]);
    let root = Root {
        deadline: Some(now + 2000),
        value: Value::String(value.clone()),
    };
    let txn = Txn::begin_capturing(&db, true).unwrap();
    txn.replace_root(b"discarded", None, Some(&root)).unwrap();
    drop(txn);
    let txn = Txn::begin_capturing(&db, true).unwrap();
    txn.commit_at(now).await.unwrap();
    let txn = Txn::begin_capturing(&db, true).unwrap();
    txn.replace_root(b"binary\0", None, Some(&root)).unwrap();
    let commit = txn.commit_at(now).await.unwrap();

    assert!(db.status().durable_seq < commit);
    assert!(matches!(
        Snapshot::open(&db, Duration::from_millis(20)).await,
        Err(Error::Durability(crate::DurabilityError::Timeout))
    ));
    assert!(before.read(start, 1).await.unwrap().is_empty());
    let mut old_rows = before.rows().await.unwrap();
    assert_eq!(
        old_rows.next().await.unwrap().unwrap().key.as_ref(),
        crate::storage::FORMAT
    );
    assert!(old_rows.next().await.unwrap().is_none());

    db.flush().await.unwrap();
    let after = Snapshot::open(&db, BUDGET).await.unwrap();
    assert_eq!(after.next().next, 2);
    let records = after.read(start, MAX_BATCH).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        (
            records[0].offset(),
            records[0].time_ms(),
            records[0].pages()
        ),
        (1, now, 3)
    );
    let mut effects = after.effects(records[0]).await.unwrap();
    let effect = effects.next().await.unwrap().unwrap();
    assert_eq!(
        effect.root_key().unwrap(),
        Some((0, Bytes::from_static(b"binary\0")))
    );
    let mut rows = after.rows().await.unwrap();
    loop {
        let row = rows.next().await.unwrap().unwrap();
        if row.key == effect.key {
            assert_eq!(Some(row.value), effect.value);
            break;
        }
    }
    let root = Txn::begin(&db)
        .unwrap()
        .get_root(b"binary\0")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(root.deadline, Some(now + 2000));
    assert!(matches!(root.value, Value::String(stored) if stored == value));
    assert!(
        effects
            .next()
            .await
            .unwrap()
            .unwrap()
            .root_key()
            .unwrap()
            .is_none()
    );
    assert!(effects.next().await.unwrap().is_none());
    db.close().await.unwrap();
}

async fn manage(db: &Db, request: Request, time: i64) -> Result<crate::resp::Reply, Error> {
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let reply = evaluate_diagnostic(&txn, request, time).await?;
    txn.commit().await.unwrap();
    Ok(reply)
}

async fn write(db: &Db, now: i64, count: u64) {
    for index in 0..count {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let effects = [(
            Bytes::from_static(b"\x10key"),
            Some(Bytes::copy_from_slice(&index.to_be_bytes())),
        )]
        .into();
        append(&txn, effects, now).await.unwrap();
        txn.commit().await.unwrap();
    }
}

async fn trim_once(db: &Db, now: i64) -> State {
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    trim(&txn, now, false).await.unwrap();
    let state = State::decode(txn.get(STATE).await.unwrap().unwrap()).unwrap();
    txn.commit().await.unwrap();
    state
}

#[tokio::test]
async fn slow_consumer_and_hard_retention_limits() {
    let db = open().await;
    let start = Snapshot::open(&db, BUDGET).await.unwrap().next();
    let now = wall_ms();
    let fast = Bytes::from_static(b"fast");
    let slow = Bytes::from_static(b"slow");
    manage(&db, Request::Register(fast.clone(), start), now)
        .await
        .unwrap();
    manage(&db, Request::Register(slow.clone(), start), now)
        .await
        .unwrap();

    write(&db, now, TRIM_ROWS + 2).await;
    let caught_up = Position {
        next: TRIM_ROWS + 3,
        ..start
    };
    manage(&db, Request::Ack(fast.clone(), caught_up), now)
        .await
        .unwrap();
    assert_eq!(trim_once(&db, now).await.first, 1);
    manage(&db, Request::Ack(slow.clone(), caught_up), now)
        .await
        .unwrap();
    assert_eq!(trim_once(&db, now).await.first, 1 + TRIM_ROWS);
    let state = trim_once(&db, now).await;
    assert_eq!(
        (state.first, state.page_first),
        (caught_up.next, state.page_next)
    );

    write(&db, now, 1).await;
    assert!(matches!(
        manage(&db, Request::Read(caught_up, 1), now + AGE_MS).await,
        Err(Error::Resync)
    ));
    assert_eq!(trim_once(&db, now + AGE_MS).await.first, caught_up.next + 1);
    assert!(matches!(
        manage(&db, Request::Consumer(slow), now).await,
        Err(Error::Resync)
    ));

    // Saturate the header ring before running maintenance.
    write(&db, now, RECORD_SLOTS + 2).await;
    let state = State::decode(db.get(STATE).await.unwrap().unwrap()).unwrap();
    let oldest = Position {
        next: state.count_floor(),
        ..start
    };
    assert!(matches!(
        manage(&db, Request::Consumer(fast), now).await,
        Err(Error::Resync)
    ));
    assert!(
        manage(&db, Request::Read(oldest, MAX_BATCH), now)
            .await
            .is_ok()
    );
    assert_eq!(trim_once(&db, now).await.first, oldest.next);
    assert!(state.expired(
        Record {
            start: 2,
            offset: 1,
            time_ms: now,
            pages: 1,
            stream: start.stream
        },
        now + AGE_MS
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn page_ring_evicts_an_entire_record_when_its_first_page_wraps() {
    let db = open().await;
    let now = wall_ms();
    // Start close to wrapping. Bounded synthetic history keeps the test small.
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut state = State::decode(txn.get(STATE).await.unwrap().unwrap()).unwrap();
    let start = state.head();
    state.page_next = PAGE_SLOTS - 1;
    state.page_first = state.page_next;
    put(&txn, STATE, state.encode()).unwrap();
    append(
        &txn,
        [(
            Bytes::from_static(b"\x10k"),
            Some(vec![1u8; PAGE_BYTES].into()),
        )]
        .into(),
        now,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let mut state = State::decode(txn.get(STATE).await.unwrap().unwrap()).unwrap();
    let record = header_at(View::Transaction(&txn), &state, 1, now)
        .await
        .unwrap();
    assert_eq!((record.start, record.pages), (PAGE_SLOTS - 1, 2));
    assert!(page_at(View::Transaction(&txn), record, 0).await.is_ok());
    assert!(page_at(View::Transaction(&txn), record, 1).await.is_ok());
    state.page_next = record.start + PAGE_SLOTS + 1;
    put(&txn, STATE, state.encode()).unwrap();
    assert!(matches!(
        header_at(View::Transaction(&txn), &state, start.next, now).await,
        Err(Error::Resync)
    ));
    db.close().await.unwrap();
}
