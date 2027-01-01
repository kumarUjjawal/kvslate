#[path = "kvslate_supervisor/host.rs"]
mod host;
#[path = "kvslate_supervisor/probe.rs"]
mod probe;
#[path = "kvslate_supervisor/route.rs"]
mod route;
#[path = "kvslate_supervisor/supervisor.rs"]
mod supervisor;

use kvslate::failover::{Config, Journal, Result, prepare_detach, release_detached};
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use supervisor::Supervisor;

const HELP: &str = "Usage: kvslate-supervisor COMMAND CONFIG [SHARD_ID] [--help | --version]

Commands:
  init CONFIG                         Initialize the failover journal.
  run CONFIG [SHARD_ID]                Supervise the active writer and its replacement.
  route CONFIG [SHARD_ID]             Route connections to the active writer.
  status CONFIG [SHARD_ID]            Show the failover journal status.
  switchover CONFIG [SHARD_ID]         Request a planned change of writer.
  retire CONFIG                       Stop the supervised writers for cluster detach.
  prepare-detach CONFIG [SHARD_ID]     Save the final topology and keep the startup guard.
  release-detached CONFIG [SHARD_ID]   Verify the topology and release the startup guard.

Options:
  -h, --help      Show this help.
  -V, --version   Show the program version.

Use CONFIG for failover settings. See docs/commands/failover.md for configuration.
Use kvslated with no arguments to start a standalone server.
";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Init,
    Run,
    Route,
    Status,
    Switchover,
    Retire,
    PrepareDetach,
    ReleaseDetached,
}

#[derive(Debug, PartialEq, Eq)]
struct Command {
    action: Action,
    file: PathBuf,
    shard: Option<String>,
}

fn parse_command(args: &[OsString]) -> std::result::Result<Command, &'static str> {
    let [command, file, selector @ ..] = args else {
        return Err("specify a command and its configuration file");
    };
    let action = match cli::text(command)? {
        "init" => Action::Init,
        "run" => Action::Run,
        "route" => Action::Route,
        "status" => Action::Status,
        "switchover" => Action::Switchover,
        "retire" => Action::Retire,
        "prepare-detach" => Action::PrepareDetach,
        "release-detached" => Action::ReleaseDetached,
        _ => return Err("unknown failover command"),
    };
    let shard = match selector {
        [] => None,
        [_] if matches!(action, Action::Init | Action::Retire) => {
            return Err("this command takes no shard ID");
        }
        [id] => Some(cli::text(id)?.to_owned()),
        _ => return Err("specify at most one shard ID"),
    };
    Ok(Command {
        action,
        file: PathBuf::from(file),
        shard,
    })
}

fn main() -> ExitCode {
    let command = match cli::command(HELP, None, parse_command) {
        Ok(command) => command,
        Err(status) => return status,
    };
    if let Err(error) = run(command) {
        eprintln!("failover: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[tokio::main]
async fn run(command: Command) -> Result<()> {
    let path = command
        .file
        .canonicalize()
        .map_err(|_| "cannot locate failover configuration")?;
    let (config, digest) = Config::load(&path)?;
    let config = match (command.action, command.shard.as_deref()) {
        (Action::Init | Action::Status | Action::Retire, None) => config,
        (_, id) => config.select(id)?,
    };
    let journal = Journal::new(&config, digest)?;
    match command.action {
        Action::Status => {
            let status = journal.status().await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Action::Route => route::run(&config, &journal).await?,
        Action::Init => supervisor::init(&config, &journal).await?,
        Action::Retire => journal.retire().await?,
        Action::PrepareDetach => prepare_detach(&config, &journal).await?,
        Action::ReleaseDetached => release_detached(&config, &journal).await?,
        Action::Run => Supervisor::new(&config, &journal, &path)?.run().await?,
        Action::Switchover => supervisor::request_switchover(&journal).await?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cli::args;

    #[test]
    fn parses_configuration_and_shard_selection() {
        let file = "config file.json";
        assert_eq!(
            parse_command(&args(&["status", file])),
            Ok(Command {
                action: Action::Status,
                file: file.into(),
                shard: None
            }),
        );
        assert_eq!(
            parse_command(&args(&["switchover", file, "primary-1"])),
            Ok(Command {
                action: Action::Switchover,
                file: file.into(),
                shard: Some("primary-1".into())
            }),
        );
        assert!(parse_command(&args(&["unknown", file])).is_err());
        for action in ["init", "retire"] {
            assert!(parse_command(&args(&[action, file, "primary-1"])).is_err());
        }
        assert!(parse_command(&args(&["run", file, "primary-1", "primary-2"])).is_err());
    }
}
mod cli;
