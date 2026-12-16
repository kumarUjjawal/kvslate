#[path = "kvslate_supervisor/host.rs"]
mod host;
#[path = "kvslate_supervisor/probe.rs"]
mod probe;
#[path = "kvslate_supervisor/route.rs"]
mod route;
#[path = "kvslate_supervisor/supervisor.rs"]
mod supervisor;

use kvslate::failover::{Config, Journal, Result};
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
    let [command, file] = args.as_slice() else {
        return Err("usage: kvslate-supervisor <init|run|route|status|switchover> CONFIG".into());
    };
    let path = Path::new(file)
        .canonicalize()
        .map_err(|_| "cannot locate failover configuration")?;
    let (config, digest) = Config::load(&path)?;
    let journal = Journal::new(&config, digest)?;
    match command.to_str() {
        Some("status") => {
            let status = journal
                .read()
                .await?
                .ok_or("failover deployment is uninitialized")?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Some("route") => route::run(&config, &journal).await?,
        Some("init") => supervisor::init(&config, &journal).await?,
        Some("run") => Supervisor::new(&config, &journal, &path)?.run().await?,
        Some("switchover") => supervisor::request_switchover(&journal).await?,
        _ => return Err("unknown failover command".into()),
    }
    Ok(())
}
