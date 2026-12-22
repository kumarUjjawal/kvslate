#[path = "kvslate_supervisor/host.rs"]
mod host;
#[path = "kvslate_supervisor/probe.rs"]
mod probe;
#[path = "kvslate_supervisor/route.rs"]
mod route;
#[path = "kvslate_supervisor/supervisor.rs"]
mod supervisor;

use kvslate::failover::{Config, Journal, Result, prepare_detach, release_detached};
use std::path::Path;
use supervisor::Supervisor;

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("failover: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [command, file, selector @ ..] = args.as_slice() else {
        return Err(
            "usage: kvslate-supervisor <init|run|route|status|switchover|retire|prepare-detach|release-detached> CONFIG [SHARD_ID]".into(),
        );
    };
    let id = match selector {
        [] => None,
        [id] => Some(id.to_str().ok_or("invalid shard ID")?),
        _ => return Err("specify at most one shard ID".into()),
    };
    let path = Path::new(file)
        .canonicalize()
        .map_err(|_| "cannot locate failover configuration")?;
    let (config, digest) = Config::load(&path)?;
    let config = match (command.to_str(), id) {
        (Some("init" | "retire"), Some(_)) => {
            return Err("this command applies to the full configuration without a shard ID".into());
        }
        (Some("init" | "status" | "retire"), None) => config,
        _ => config.select(id)?,
    };
    let journal = Journal::new(&config, digest)?;
    match command.to_str() {
        Some("status") => {
            let status = journal.status().await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Some("route") => route::run(&config, &journal).await?,
        Some("init") => supervisor::init(&config, &journal).await?,
        Some("retire") => journal.retire().await?,
        Some("prepare-detach") => prepare_detach(&config, &journal).await?,
        Some("release-detached") => release_detached(&config, &journal).await?,
        Some("run") => Supervisor::new(&config, &journal, &path)?.run().await?,
        Some("switchover") => supervisor::request_switchover(&journal).await?,
        _ => return Err("unknown failover command".into()),
    }
    Ok(())
}
