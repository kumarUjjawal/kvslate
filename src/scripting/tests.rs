use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use slatedb::Db;
use slatedb::object_store::local::LocalFileSystem;
use slatedb_common::metrics::MetricsRecorderHelper;
use tokio::sync::mpsc;

use super::{Access, Control, Running, Runtime, Scripting, Txn, not_busy, runtime};
use crate::command;
use crate::engine::{Engine, Job, WORK_BUDGET};
use crate::resp::Reply;

impl Scripting {
    pub(super) async fn test_pause_after_call(&self) {
        let path = self.pause_after_call.lock().unwrap().take();
        if let Some(path) = path {
            std::fs::write(path, b"nested call completed inside the open transaction").unwrap();
            std::future::pending::<()>().await;
        }
    }
}

#[tokio::test]
async fn only_owner_can_kill_and_a_write_fences_kill() {
    let scripting = Scripting::default();
    let owner = Access::default();
    let other = Access {
        namespace: 16,
        revision: Some(1),
        ..Access::default()
    };
    let control = Arc::new(Control::default());
    *scripting.active.lock().unwrap() = Some(Running {
        owner,
        control: control.clone(),
        function: false,
    });
    let (send, mut receive) = mpsc::channel(1);
    let worker = tokio::task::spawn_blocking({
        let control = control.clone();
        move || {
            let vm = Runtime::new(control).unwrap();
            vm.install_bridge(send).unwrap();
            let script = vm
                .compile(
                    "test",
                    b"redis.call('PING'); while true do pcall(function() end) end",
                )
                .unwrap();
            vm.run(script, ()).unwrap_err().to_string()
        }
    });
    let runtime::Call { args, reply } = receive.recv().await.unwrap();
    assert_eq!(args, [Bytes::from_static(b"PING")]);
    assert_eq!(scripting.kill(other, false), not_busy());
    assert_eq!(scripting.kill(owner, true), not_busy());
    assert_eq!(scripting.kill(owner, false), Reply::Simple("OK"));
    reply.send(Ok(Reply::Simple("PONG"))).unwrap();
    assert!(worker.await.unwrap().contains("Script killed by user"));
    assert!(!control.begin_write());

    let control = Arc::new(Control::default());
    assert!(control.begin_write());
    *scripting.active.lock().unwrap() = Some(Running {
        owner,
        control,
        function: true,
    });
    assert!(
        matches!(scripting.kill(owner, true), Reply::Error(error) if error.starts_with("UNKILLABLE"))
    );
}

async fn local_db(path: &Path) -> Db {
    let store = LocalFileSystem::new_with_prefix(path).unwrap();
    Db::open("db", Arc::new(store)).await.unwrap()
}

#[tokio::test]
#[ignore = "spawned by sigkill_during_lua_discards_staged_writes"]
async fn script_crash_child() {
    let root = std::path::PathBuf::from(std::env::var_os("KVSLATE_SCRIPT_CRASH_TEST").unwrap());
    let db = Arc::new(local_db(&root).await);
    let (engine, _) = Engine::start(
        db,
        Duration::from_secs(60),
        WORK_BUDGET,
        &MetricsRecorderHelper::noop(),
        crate::server::EngineOptions::default(),
    );
    *engine.scripting.pause_after_call.lock().unwrap() = Some(root.join("during-script"));
    let args = [
        "EVAL",
        "redis.call('SET',KEYS[1],'changed'); return redis.call('SET',KEYS[2],'created')",
        "2",
        "existing",
        "new",
    ];
    let command::Command::Script(script) =
        command::parse(args.into_iter().map(Bytes::from).collect())
            .ok()
            .unwrap()
    else {
        unreachable!()
    };
    let _ = engine.execute(Job::Script(script), 128).await;
    panic!("script must be killed while waiting for its first nested result");
}

#[tokio::test]
async fn sigkill_during_lua_discards_staged_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(local_db(dir.path()).await);
    let (engine, worker) = Engine::start(
        db.clone(),
        Duration::from_secs(60),
        WORK_BUDGET,
        &MetricsRecorderHelper::noop(),
        crate::server::EngineOptions::default(),
    );
    let command::Command::Data(seed) = command::parse(
        ["SET", "existing", "original"]
            .into_iter()
            .map(Bytes::from)
            .collect(),
    )
    .ok()
    .unwrap() else {
        unreachable!()
    };
    assert_eq!(engine.execute(seed, 128).await, Some(Reply::Simple("OK")));
    drop(engine);
    worker.await.unwrap().unwrap();
    db.close().await.unwrap();

    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "scripting::tests::script_crash_child",
        ])
        .env("KVSLATE_SCRIPT_CRASH_TEST", dir.path())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if dir.path().join("during-script").exists() || child.try_wait().unwrap().is_some() {
                break dir.path().join("during-script").exists();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let _ = child.kill();
    let status = child.wait().unwrap();
    assert!(
        ready.unwrap(),
        "Lua test child stopped before the nested write"
    );
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(9));

    let db = local_db(dir.path()).await;
    let txn = Txn::begin(&db).unwrap();
    let before = txn.get_root(b"existing").await.unwrap().unwrap();
    assert!(
        matches!(before.value, crate::storage::Value::String(bytes) if bytes == b"original"[..])
    );
    assert!(txn.get_root(b"new").await.unwrap().is_none());
    drop(txn);
    db.close().await.unwrap();
}
