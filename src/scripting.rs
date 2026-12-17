mod functions;
mod helpers;
mod replies;
mod runtime;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU8, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use sha1::{Digest, Sha1};
use tokio::sync::mpsc;

use crate::command::scripting::{Invocation, Nested, Request, Target, nested};
use crate::keyspace::{self, Access, Effects, Scope, WorkBudget};
use crate::resp::{MAX_FRAME, Reply};
use crate::storage::{NAMESPACE_LIMIT, StorageError, Txn};

use runtime::{MAX_SOURCE, Runtime};

const CACHE_ENTRIES: usize = 128;
const CACHE_BYTES: usize = 4 * 1024 * 1024;
const NAMESPACE_CACHE_ENTRIES: usize = 32;
const MAX_COMMANDS: usize = 32;
const COMMAND_LIMIT: &str = "Kvslate script command limit exceeded";

const RUNNING: u8 = 0;
const WRITING: u8 = 1;
const KILLED: u8 = 2;

#[derive(Default)]
pub(crate) struct Scripting {
    cache: Mutex<ScriptCaches>,
    active: Mutex<Option<Running>>,
    #[cfg(test)]
    pause_after_call: Mutex<Option<std::path::PathBuf>>,
}

#[derive(Default)]
struct Control(AtomicU8);

impl Control {
    fn killed(&self) -> bool {
        self.0.load(Relaxed) == KILLED
    }

    fn begin_write(&self) -> bool {
        self.0.compare_exchange(RUNNING, WRITING, Relaxed, Relaxed) != Err(KILLED)
    }
}

struct Running {
    owner: Access,
    control: Arc<Control>,
    function: bool,
}

enum Program {
    Script {
        source: Bytes,
        read_only: bool,
    },
    Function {
        library: functions::Library,
        name: Vec<u8>,
        read_only: bool,
    },
}

struct Active<'a>(&'a Scripting);

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.active.lock().unwrap().take();
    }
}

#[derive(Default)]
struct ScriptCaches {
    default: Cache,
    named: BTreeMap<u64, (u64, Cache)>,
}

impl ScriptCaches {
    fn for_access(&self, access: Access) -> Option<&Cache> {
        if access.revision.is_none() {
            return Some(&self.default);
        }
        self.named
            .get(&access.namespace)
            .filter(|(image, _)| *image == access.image)
            .map(|(_, cache)| cache)
    }

    fn lookup(&self, access: Access, sha: &[u8]) -> Option<Bytes> {
        self.for_access(access)?.lookup(access.namespace, sha)
    }

    fn flush(&mut self, access: Access) {
        if access.revision.is_some() {
            self.named.remove(&access.namespace);
        } else {
            self.default.flush(access.namespace);
        }
    }
}

#[derive(Default)]
struct Cache {
    entries: VecDeque<(u64, String, Bytes)>,
    bytes: usize,
}

impl Cache {
    fn lookup(&self, tenant: u64, digest: &[u8]) -> Option<Bytes> {
        self.entries
            .iter()
            .find(|(owner, sha, _)| *owner == tenant && digest.eq_ignore_ascii_case(sha.as_bytes()))
            .map(|(_, _, source)| source.clone())
    }

    fn insert(&mut self, tenant: u64, sha: String, source: Bytes, entries: usize, bytes: usize) {
        if let Some(index) = self
            .entries
            .iter()
            .position(|(owner, old, _)| *owner == tenant && *old == sha)
        {
            self.bytes -= self.entries.remove(index).unwrap().2.len();
        }
        while self.entries.len() == entries || self.bytes + source.len() > bytes {
            self.bytes -= self.entries.pop_front().unwrap().2.len();
        }
        self.bytes += source.len();
        self.entries.push_back((tenant, sha, source));
    }

    fn flush(&mut self, tenant: u64) {
        self.entries.retain(|(owner, _, source)| {
            if *owner == tenant {
                self.bytes -= source.len();
                false
            } else {
                true
            }
        });
    }
}

fn digest(source: &[u8]) -> String {
    format!("{:x}", Sha1::digest(source))
}

fn not_busy() -> Reply {
    Reply::error("NOTBUSY No scripts in execution right now.")
}

fn lua_message(error: &mlua::Error) -> String {
    match error {
        mlua::Error::RuntimeError(message) | mlua::Error::SyntaxError { message, .. } => {
            replies::line(message.as_bytes())
        }
        mlua::Error::CallbackError { cause, .. } => lua_message(cause),
        mlua::Error::MemoryError(_) => "Kvslate script memory limit exceeded".to_owned(),
        other => replies::line(other.to_string().as_bytes()),
    }
}

fn lua_error(error: &mlua::Error) -> Reply {
    let message = lua_message(error);
    // User-supplied runtime errors can be much larger than a normal diagnostic.
    let message: String = message.chars().take(4096).collect();
    Reply::error(format!("ERR {message}"))
}

fn script_source(source: &[u8]) -> Result<(&[u8], bool), Reply> {
    if source.len() > MAX_SOURCE {
        return Err(Reply::error("ERR Kvslate script source limit exceeded"));
    }
    let Some(header) = source.strip_prefix(b"#!") else {
        return Ok((source, false));
    };
    let end = header
        .iter()
        .position(|&b| b == b'\n')
        .unwrap_or(header.len());
    let mut tokens = header[..end]
        .split(|b| b.is_ascii_whitespace())
        .filter(|s| !s.is_empty());
    if tokens.next() != Some(b"lua") {
        return Err(Reply::error("ERR Unexpected engine in script shebang"));
    }
    let mut read_only = false;
    for token in tokens {
        let flags = token
            .strip_prefix(b"flags=")
            .ok_or_else(|| Reply::error("ERR Invalid script shebang"))?;
        for flag in flags.split(|&b| b == b',') {
            if flag == b"no-writes" {
                read_only = true;
            } else {
                return Err(Reply::error("ERR Unsupported script flag"));
            }
        }
    }
    Ok((&header[(end + 1).min(header.len())..], read_only))
}

pub(crate) struct Budget {
    commands: usize,
    bytes: usize,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            commands: MAX_COMMANDS,
            bytes: MAX_FRAME,
        }
    }
}

impl Budget {
    fn charge(&mut self, args: &[Bytes]) -> Result<(), &'static str> {
        self.commands = self.commands.checked_sub(1).ok_or(COMMAND_LIMIT)?;
        let bytes = 16 + args.iter().map(|arg| arg.len() + 16).sum::<usize>();
        let left = self
            .bytes
            .checked_sub(bytes)
            .ok_or("Kvslate script command byte limit exceeded");
        self.bytes = left.unwrap_or_default();
        left.map(|_| ())
    }
}

struct Evaluator<'a> {
    txn: &'a Txn,
    scope: Scope,
    now: i64,
    control: &'a Control,
}

impl Evaluator<'_> {
    async fn call(
        &self,
        args: Vec<Bytes>,
        keys: &[Bytes],
        read_only: bool,
    ) -> Result<Reply, StorageError> {
        let reply = match nested(args, keys, read_only) {
            Ok(Nested::Data(command, writes)) => {
                if self.control.killed() || (writes && !self.control.begin_write()) {
                    return Ok(Reply::error("ERR Script killed by user"));
                }
                keyspace::evaluate(
                    self.txn,
                    self.scope,
                    command,
                    self.now,
                    &mut WorkBudget::default(),
                )
                .await?
                .into_reply()
            }
            Err(Reply::Error(message)) if message == crate::command::scripting::UNDECLARED_KEY => {
                self.txn.reject_cluster_script_key();
                Reply::Error(message)
            }
            Ok(Nested::Immediate(reply)) | Err(reply) => reply,
            Ok(Nested::Time) => Reply::Array(vec![
                Reply::bulk(self.now.div_euclid(1000).to_string()),
                Reply::bulk((self.now.rem_euclid(1000) * 1000).to_string()),
            ]),
        };
        Ok(reply)
    }
}

impl Scripting {
    async fn remember(
        &self,
        txn: &Txn,
        access: Access,
        sha: String,
        source: Bytes,
    ) -> Result<(), StorageError> {
        let tenant = access.namespace;
        if access.revision.is_none() {
            self.cache.lock().unwrap().default.insert(
                tenant,
                sha,
                source,
                CACHE_ENTRIES,
                CACHE_BYTES,
            );
            return Ok(());
        }
        let prune = {
            let cache = self.cache.lock().unwrap();
            cache.named.len() >= NAMESPACE_LIMIT && !cache.named.contains_key(&tenant)
        };
        let live = if prune {
            Some(txn.namespaces().await?)
        } else {
            None
        };
        let mut cache = self.cache.lock().unwrap();
        if let Some(live) = live {
            cache.named.retain(|id, (image, _)| {
                *image == access.image && live.iter().any(|record| record.id == *id)
            });
        }
        let (image, current) = cache.named.entry(tenant).or_default();
        if *image != access.image {
            *current = Cache::default();
            *image = access.image;
        }
        current.insert(tenant, sha, source, NAMESPACE_CACHE_ENTRIES, MAX_SOURCE);
        Ok(())
    }

    pub(crate) fn kill(&self, access: Access, function: bool) -> Reply {
        let active = self.active.lock().unwrap();
        let Some(running) = active.as_ref() else {
            return not_busy();
        };
        if running.owner != access || running.function != function {
            return not_busy();
        }
        match running
            .control
            .0
            .compare_exchange(RUNNING, KILLED, Relaxed, Relaxed)
        {
            Err(WRITING) => {
                Reply::error("UNKILLABLE Sorry the script already executed write commands.")
            }
            _ => Reply::Simple("OK"),
        }
    }

    pub(crate) async fn evaluate(
        &self,
        txn: &Txn,
        scope: Scope,
        access: Access,
        request: Request,
        now: i64,
        budget: &mut Budget,
    ) -> Result<Effects, StorageError> {
        let tenant = access.namespace;
        let reply = match request {
            Request::Invoke(invocation) => {
                self.invoke(txn, scope, access, invocation, now, budget)
                    .await?
            }
            Request::Function(request) => functions::evaluate(txn, tenant, request).await?,
            Request::Load(source) => match script_source(&source) {
                Ok((body, _)) => {
                    match Runtime::new(Arc::default())
                        .and_then(|vm| vm.compile("@user_script", body))
                        .map(|_| ())
                        .map_err(|err| compile_error(&err))
                    {
                        Ok(()) => {
                            let sha = digest(&source);
                            self.remember(txn, access, sha.clone(), source).await?;
                            Reply::bulk(sha)
                        }
                        Err(reply) => reply,
                    }
                }
                Err(reply) => reply,
            },
            Request::Exists(digests) => {
                let cache = self.cache.lock().unwrap();
                Reply::Array(
                    digests
                        .iter()
                        .map(|sha| Reply::Integer(i64::from(cache.lookup(access, sha).is_some())))
                        .collect(),
                )
            }
            Request::Flush => {
                self.cache.lock().unwrap().flush(access);
                Reply::Simple("OK")
            }
            Request::Kill { .. } => not_busy(),
        };
        Ok(reply.into())
    }

    async fn invoke(
        &self,
        txn: &Txn,
        scope: Scope,
        access: Access,
        invocation: Invocation,
        now: i64,
        budget: &mut Budget,
    ) -> Result<Reply, StorageError> {
        let Invocation {
            keys,
            args,
            read_only,
            target,
        } = invocation;
        let to_cache = if let Target::Script(source) = &target {
            Some(source.clone())
        } else {
            None
        };
        let program = match target {
            Target::Function(name) => {
                let Some((library, metadata)) =
                    functions::lookup(txn, access.namespace, &name).await?
                else {
                    return Ok(Reply::error("ERR Function not found"));
                };
                if read_only && !metadata.no_writes {
                    return Ok(Reply::error(
                        "ERR Can not execute a script with write flag using *_ro command.",
                    ));
                }
                Program::Function {
                    library,
                    name: name.to_ascii_lowercase(),
                    read_only: read_only || metadata.no_writes,
                }
            }
            target => {
                let source = match target {
                    Target::Script(source) => source,
                    Target::Digest(sha) => {
                        let Some(source) = self.cache.lock().unwrap().lookup(access, &sha) else {
                            return Ok(Reply::error(
                                "NOSCRIPT No matching script. Please use EVAL.",
                            ));
                        };
                        source
                    }
                    Target::Function(_) => unreachable!(),
                };
                let (_, header_read_only) = match script_source(&source) {
                    Ok(script) => script,
                    Err(reply) => return Ok(reply),
                };
                Program::Script {
                    source,
                    read_only: read_only || header_read_only,
                }
            }
        };
        let read_only = match &program {
            Program::Script { read_only, .. } | Program::Function { read_only, .. } => *read_only,
        };
        let control = Arc::new(Control::default());
        *self.active.lock().unwrap() = Some(Running {
            owner: access,
            control: control.clone(),
            function: matches!(program, Program::Function { .. }),
        });
        let active = Active(self);
        let (send, mut requests) = mpsc::channel(1);
        let inner_control = control.clone();
        let lua_keys = keys.clone();
        // The blocking worker owns the VM. It can only request evaluation from
        // this transaction and cannot hold an engine or storage handle.
        let worker = tokio::task::spawn_blocking(move || {
            let vm = match Runtime::new(inner_control) {
                Ok(vm) => vm,
                Err(err) => return (false, lua_error(&err)),
            };
            match program {
                Program::Script { source, .. } => {
                    let (body, _) = script_source(&source).expect("source checked before spawning");
                    let function = match vm.compile("@user_script", body) {
                        Ok(function) => function,
                        Err(err) => return (false, compile_error(&err)),
                    };
                    let result = (|| {
                        vm.lua.globals().raw_set("KEYS", vm.arguments(&lua_keys)?)?;
                        vm.lua.globals().raw_set("ARGV", vm.arguments(&args)?)?;
                        vm.install_bridge(send)?;
                        vm.run(function, ())
                    })();
                    (true, result.unwrap_or_else(|err| lua_error(&err)))
                }
                Program::Function { library, name, .. } => {
                    let result = (|| {
                        let callback = functions::callback(&vm, &library, &name)?;
                        vm.install_bridge(send)?;
                        vm.run(callback, (vm.arguments(&lua_keys)?, vm.arguments(&args)?))
                    })();
                    (false, result.unwrap_or_else(|err| lua_error(&err)))
                }
            }
        });
        let evaluator = Evaluator {
            txn,
            scope,
            now,
            control: &control,
        };
        while let Some(runtime::Call { args, reply }) = requests.recv().await {
            let response = match budget.charge(&args) {
                Ok(()) => Ok(evaluator.call(args, &keys, read_only).await?),
                Err(limit) => Err(limit),
            };
            #[cfg(test)]
            self.test_pause_after_call().await;
            let _ = reply.send(response);
        }
        let (compiled, result) = match worker.await {
            Ok(result) => result,
            Err(error) => {
                tracing::error!(%error, "script worker stopped");
                return Ok(Reply::error("ERR Kvslate script worker stopped"));
            }
        };
        drop(active);
        if compiled && let Some(source) = to_cache {
            self.remember(txn, access, digest(&source), source).await?;
        }
        Ok(if control.killed() {
            Reply::error("ERR Script killed by user")
        } else {
            result
        })
    }
}

fn compile_error(error: &mlua::Error) -> Reply {
    Reply::error(format!(
        "ERR Error compiling script (new function): {}",
        lua_message(error)
    ))
}
