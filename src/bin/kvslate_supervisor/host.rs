use kvslate::failover::{HostConfig, Launch, Result, Target};
use std::{collections::HashMap, path::Path, process::Stdio};
use tokio::process::{Child, Command};
use uuid::Uuid;

#[derive(PartialEq, Eq)]
pub enum Service {
    Running,
    Stopped,
    Pending,
    Unknown,
}

/// An operation owns a service invocation for one launch ticket. Stop compares
/// the invocation and never acts on a replacement. Unknown state must halt.
pub trait Host {
    async fn start(&mut self, target: usize, ticket: Uuid) -> Result<()>;
    async fn inspect(&mut self, target: usize, ticket: Uuid, launch: &Launch) -> Result<Service>;
    // Automation leaves an isolated fenced source available for diagnosis.
    #[allow(dead_code)]
    async fn stop(&mut self, target: usize, ticket: Uuid, launch: &Launch) -> Result<()>;
}

pub struct Hosts<'a> {
    pub config: &'a Path,
    pub targets: &'a [Target],
    pub shard: Option<&'a str>,
    pub children: HashMap<Uuid, Child>,
}

impl Host for Hosts<'_> {
    async fn start(&mut self, target: usize, ticket: Uuid) -> Result<()> {
        match &self.targets[target].host {
            HostConfig::Local {
                binary,
                environment_file,
            } => {
                if self.children.contains_key(&ticket) {
                    return Ok(());
                }
                let input = std::fs::read(environment_file)
                    .map_err(|_| "cannot read writer environment")?;
                let environment: HashMap<String, String> =
                    serde_json::from_slice(&input).map_err(|_| "invalid writer environment")?;
                let mut command = Command::new(binary);
                command
                    .env_clear()
                    .envs(environment)
                    .env("KVSLATE_FAILOVER_CONFIG", self.config)
                    .env("KVSLATE_FAILOVER_TARGET", target.to_string())
                    .arg("managed-launch")
                    .arg(ticket.to_string())
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null());
                if let Some(shard) = self.shard {
                    command.env("KVSLATE_FAILOVER_SHARD", shard);
                } else {
                    command.env_remove("KVSLATE_FAILOVER_SHARD");
                }
                let child = command
                    .spawn()
                    .map_err(|_| "cannot start local writer process")?;
                self.children.insert(ticket, child);
            }
            HostConfig::Systemd { machine } => {
                let ok = systemctl(machine)
                    .args(["--no-block", "start", &unit(ticket)])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .await?
                    .success();
                if !ok {
                    return Err("systemd start outcome is unknown".into());
                }
            }
            HostConfig::Warm => return Err("cannot start an externally provisioned replica".into()),
        }
        Ok(())
    }

    async fn inspect(&mut self, target: usize, ticket: Uuid, launch: &Launch) -> Result<Service> {
        match &self.targets[target].host {
            HostConfig::Local { .. } => {
                if let Some(child) = self.children.get_mut(&ticket) {
                    if child.try_wait()?.is_some() {
                        return Ok(Service::Stopped);
                    }
                    return Ok(if child.id() == Some(launch.pid) {
                        Service::Running
                    } else {
                        Service::Unknown
                    });
                }
                let output = Command::new("ps")
                    .args(["-p", &launch.pid.to_string(), "-o", "command="])
                    .stderr(Stdio::null())
                    .output()
                    .await?;
                let command = String::from_utf8_lossy(&output.stdout);
                if output.status.code() == Some(1) && command.trim().is_empty() {
                    return Ok(Service::Stopped);
                }
                Ok(
                    if output.status.success()
                        && command
                            .trim_end()
                            .ends_with(&format!(" managed-launch {ticket}"))
                    {
                        Service::Running
                    } else {
                        Service::Unknown
                    },
                )
            }
            HostConfig::Systemd { machine } => {
                let output = systemctl(machine)
                    .args([
                        "show",
                        "--property=LoadState,ActiveState,InvocationID,MainPID,Job",
                        &unit(ticket),
                    ])
                    .stderr(Stdio::null())
                    .output()
                    .await?;
                Ok(parse_systemd(
                    output.status.success(),
                    &String::from_utf8_lossy(&output.stdout),
                    launch,
                ))
            }
            HostConfig::Warm => Ok(Service::Unknown),
        }
    }

    async fn stop(&mut self, target: usize, ticket: Uuid, launch: &Launch) -> Result<()> {
        match self.inspect(target, ticket, launch).await? {
            Service::Stopped => return Ok(()),
            Service::Running => {}
            Service::Pending | Service::Unknown => {
                return Err("cannot attribute service invocation to stop".into());
            }
        }
        match &self.targets[target].host {
            HostConfig::Local { .. } => {
                let child = self
                    .children
                    .get_mut(&ticket)
                    .ok_or("cannot stop a local writer adopted after restart")?;
                child.kill().await?;
            }
            HostConfig::Systemd { machine } => {
                if !systemctl(machine)
                    .args(["--no-block", "stop", &unit(ticket)])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .await?
                    .success()
                {
                    return Err("systemd stop outcome is unknown".into());
                }
            }
            HostConfig::Warm => {
                return Err("externally provisioned replica cannot be stopped".into());
            }
        }
        Ok(())
    }
}

fn unit(ticket: Uuid) -> String {
    format!("kvslated-failover@{ticket}.service")
}

fn systemctl(machine: &Option<String>) -> Command {
    let mut command = Command::new("systemctl");
    command
        .args(["--no-pager", "--no-ask-password"])
        .kill_on_drop(true);
    if let Some(machine) = machine {
        command.arg("--host").arg(machine);
    }
    command
}

fn parse_systemd(ok: bool, output: &str, launch: &Launch) -> Service {
    if !ok {
        return Service::Unknown;
    }
    let fields: HashMap<_, _> = output
        .lines()
        .filter_map(|line| line.split_once('='))
        .collect();
    if fields.get("LoadState") != Some(&"loaded") {
        return Service::Unknown;
    }
    if fields
        .get("Job")
        .is_some_and(|job| !job.is_empty() && *job != "0")
    {
        return Service::Pending;
    }
    match fields.get("ActiveState") {
        Some(&"activating" | &"deactivating" | &"reloading") => Service::Pending,
        Some(&"inactive" | &"failed") if fields.get("MainPID") == Some(&"0") => Service::Stopped,
        Some(&"active")
            if fields.get("MainPID").and_then(|pid| pid.parse().ok()) == Some(launch.pid)
                && fields
                    .get("InvocationID")
                    .and_then(|id| Uuid::parse_str(id).ok())
                    == Some(launch.invocation) =>
        {
            Service::Running
        }
        _ => Service::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvslate::failover::LaunchPhase;
    #[test]
    fn systemd_checks_invocation_and_pending_job() {
        let launch = Launch {
            invocation: Uuid::new_v4(),
            pid: 19,
            phase: LaunchPhase::Listening,
        };
        let output = format!(
            "LoadState=loaded\nActiveState=active\nMainPID=19\nInvocationID={}\nJob=",
            launch.invocation.simple()
        );
        assert!(parse_systemd(true, &output, &launch) == Service::Running);
        assert!(parse_systemd(true, &format!("{output}44"), &launch) == Service::Pending);
        assert!(
            parse_systemd(true, &output.replace("MainPID=19", "MainPID=20"), &launch)
                == Service::Unknown
        );
        assert!(
            parse_systemd(
                true,
                "LoadState=loaded\nActiveState=failed\nMainPID=0\nJob=",
                &launch
            ) == Service::Stopped
        );
    }
}
