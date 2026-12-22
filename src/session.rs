use std::collections::BTreeMap;
use std::fmt::Write;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, atomic::Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::command::connection::{self, ClientCommand, ConnectionCommand, KillFilter, ReplyMode};
use crate::command::keys::{KeyCommand, NamespaceCommand, database};
use crate::command::scans::ScanCommand;
use crate::command::{self, Command};
use crate::engine::{ClientWrite, Engine, Job, Pipeline, WritePosition};
use crate::keyspace::Access;
use crate::pubsub::{Inbox, Registry};
use crate::resp::{MAX_FRAME, Protocol, Reply};
use crate::telemetry::{ClientCounts, Diagnostics, Traffic};
use crate::transaction::{Batch, Queued, WatchedKey};

const MAX_QUEUED: usize = 128;
const MAX_WATCHED: usize = 256;
const MAX_CLIENT_METADATA: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq)]
enum User {
    Default,
    Operator,
    Namespace(Access),
}

impl User {
    fn name(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Operator => "operator",
            Self::Namespace(_) => "namespace",
        }
    }
}

struct ClientEntry {
    address: SocketAddr,
    local_address: SocketAddr,
    started: Instant,
    active: Instant,
    properties: ClientProperties,
    kill: watch::Sender<()>,
}

#[derive(Clone, Default)]
struct ClientProperties {
    name: Option<Bytes>,
    library_name: Bytes,
    library_version: Bytes,
    user: Option<User>,
    protocol: Protocol,
    queued: Option<usize>,
    selected_db: u64,
    command: &'static str,
}

impl ClientEntry {
    fn line(&self, target: &mut String, id: i64) {
        let p = &self.properties;
        let name = p.name.as_deref().unwrap_or_default();
        fn visible(value: &[u8]) -> &str {
            std::str::from_utf8(value).expect("validated client metadata")
        }
        let _ = writeln!(
            target,
            "id={id} addr={} laddr={} name={} age={} idle={} flags={} db={} multi={} cmd={} user={} resp={} lib-name={} lib-ver={}",
            self.address,
            self.local_address,
            visible(name),
            self.started.elapsed().as_secs(),
            self.active.elapsed().as_secs(),
            if p.queued.is_some() { "x" } else { "N" },
            p.selected_db,
            p.queued.map_or(-1, |count| count as i64),
            p.command,
            p.user.map_or("", User::name),
            if p.protocol == Protocol::Resp3 { 3 } else { 2 },
            visible(&p.library_name),
            visible(&p.library_version),
        );
    }
}

#[derive(Clone, Copy, Default)]
struct Pause {
    all: Option<Instant>,
    writes: Option<Instant>,
}

impl Pause {
    fn deadline(self, writes: bool) -> Option<Instant> {
        if writes {
            self.all.max(self.writes)
        } else {
            self.all
        }
    }
}

pub(crate) struct Connections {
    clients: Mutex<BTreeMap<i64, ClientEntry>>,
    pause: watch::Sender<Pause>,
    operator_password: Option<Bytes>,
    pub(crate) traffic: Traffic,
    diagnostics: Diagnostics,
}

impl Connections {
    pub(crate) fn new(
        password: Option<&Bytes>,
        port: u16,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let operator_password = match std::env::var("KVSLATE_OPERATOR_PASSWORD") {
            Ok(secret)
                if !secret.is_empty()
                    && password.is_none_or(|other| other.as_ref() != secret.as_bytes()) =>
            {
                Some(Bytes::from(secret))
            }
            Ok(_) => {
                return Err(
                    "KVSLATE_OPERATOR_PASSWORD must be nonempty and differ from KVSLATE_PASSWORD"
                        .into(),
                );
            }
            Err(std::env::VarError::NotPresent) => None,
            Err(_) => return Err("KVSLATE_OPERATOR_PASSWORD must be valid UTF-8".into()),
        };
        Ok(Self {
            clients: Mutex::default(),
            pause: watch::Sender::new(Pause::default()),
            operator_password,
            traffic: Traffic::new(port),
            diagnostics: Diagnostics::new()?,
        })
    }

    async fn wait_to_admit(&self, writes: bool) {
        if self
            .pause
            .borrow()
            .deadline(writes)
            .is_none_or(|deadline| deadline <= Instant::now())
        {
            return;
        }
        let mut updates = self.pause.subscribe();
        loop {
            let deadline = updates.borrow_and_update().deadline(writes);
            let Some(deadline) = deadline.filter(|deadline| *deadline > Instant::now()) else {
                return;
            };
            tokio::select! {
                _ = updates.changed() => {}
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
    }

    fn list(&self, caller: User, id: Option<i64>, normal: bool, ids: &[i64]) -> Reply {
        let mut result = String::new();
        if normal {
            for (&entry_id, client) in self.clients.lock().unwrap().iter() {
                if (caller == User::Operator || client.properties.user == Some(caller))
                    && id.is_none_or(|id| id == entry_id)
                    && (ids.is_empty() || ids.contains(&entry_id))
                {
                    client.line(&mut result, entry_id);
                }
            }
        }
        Reply::Text(result.into())
    }

    fn kill(&self, issuer: i64, filter: &KillFilter) -> (i64, bool) {
        let mut count = 0;
        let mut self_kill = false;
        self.clients.lock().unwrap().retain(|&id, entry| {
            let matches = !(filter.other_type || filter.skip_self && id == issuer)
                && filter.id.is_none_or(|expected| expected == id)
                && filter
                    .address
                    .as_ref()
                    .is_none_or(|address| address.as_ref() == entry.address.to_string().as_bytes())
                && filter.local_address.as_ref().is_none_or(|address| {
                    address.as_ref() == entry.local_address.to_string().as_bytes()
                })
                && filter.user.as_ref().is_none_or(|name| {
                    entry
                        .properties
                        .user
                        .is_some_and(|user| user.name().as_bytes() == name)
                });
            if matches {
                count += 1;
                if id == issuer {
                    self_kill = true;
                } else {
                    entry.kill.send_replace(());
                }
            }
            !matches
        });
        (count, self_kill)
    }
}

pub(crate) fn operator_required() -> Reply {
    Reply::error("NOPERM Kvslate operator capability required")
}

#[derive(Default)]
struct Transaction {
    commands: Vec<Queued>,
    bytes: usize,
    dirty: bool,
    writes: bool,
    slot: Option<u16>,
    slot_writes: bool,
    cross_slot: bool,
}

impl Transaction {
    fn queue(&mut self, command: Queued, size: usize) -> Reply {
        if self.commands.len() == MAX_QUEUED || self.bytes + size > MAX_FRAME {
            self.dirty = true;
            return Reply::error("ERR Kvslate transaction queue limit");
        }
        if !self.dirty {
            self.commands.push(command);
            self.bytes += size;
        }
        Reply::Simple("QUEUED")
    }
}

pub(crate) struct Session {
    id: i64,
    pub(crate) protocol: Protocol,
    pubsub: Arc<Registry>,
    user: Option<User>,
    selected_db: u64,
    connections: Arc<Connections>,
    properties: ClientProperties,
    reply_mode: ReplyMode,
    pub(crate) suppress_reply: bool,
    pub(crate) monitoring: bool,
    close_after_reply: bool,
    password: Option<Bytes>,
    transaction: Option<Transaction>,
    watched: Vec<WatchedKey>,
    write_position: Option<WritePosition>,
    cluster_readonly: bool,
    cluster_route: Option<crate::engine::ClusterRoute>,
}

impl Session {
    pub(crate) fn new(
        id: i64,
        password: Option<Bytes>,
        connections: Arc<Connections>,
        address: SocketAddr,
        local_address: SocketAddr,
        pubsub: Arc<Registry>,
    ) -> (Self, watch::Receiver<()>, Inbox) {
        let user = password.is_none().then_some(User::Default);
        let properties = ClientProperties {
            user,
            command: "none",
            ..ClientProperties::default()
        };
        let (kill, killed) = watch::channel(());
        let inbox = pubsub.attach(id, kill.clone());
        let now = Instant::now();
        connections.clients.lock().unwrap().insert(
            id,
            ClientEntry {
                address,
                local_address,
                started: now,
                active: now,
                properties: properties.clone(),
                kill,
            },
        );
        (
            Self {
                id,
                protocol: Protocol::default(),
                pubsub,
                user,
                selected_db: 0,
                password,
                connections,
                properties,
                reply_mode: ReplyMode::On,
                suppress_reply: false,
                monitoring: false,
                close_after_reply: false,
                transaction: None,
                watched: Vec::new(),
                write_position: None,
                cluster_readonly: false,
                cluster_route: None,
            },
            killed,
            inbox,
        )
    }

    pub(crate) async fn wait_to_admit(&self, args: &[Bytes]) {
        let (name, mut writes) = connection::metadata(&args[0]);
        if self.user.is_none()
            || matches!(name, "quit" | "reset" | "auth" | "hello")
            || name == "client" && self.is_operator()
        {
            return;
        }
        if let Some(transaction) = &self.transaction {
            writes = name == "exec" && transaction.writes;
        }
        self.connections.wait_to_admit(writes).await;
    }

    pub(crate) fn can_pipeline(&self) -> bool {
        self.user.is_some()
            && self.transaction.is_none()
            && matches!(self.reply_mode, ReplyMode::On)
            && !self.monitoring
            && !self.pubsub.subscribed(self.id)
            && self
                .connections
                .pause
                .borrow()
                .deadline(true)
                .is_none_or(|deadline| deadline <= Instant::now())
    }

    pub(crate) fn may_block(&self, name: &[u8]) -> bool {
        self.transaction.is_none() && command::may_block(name)
    }

    pub(crate) fn replication_ip(&self) -> Option<std::net::IpAddr> {
        if !self.is_operator() || self.transaction.is_some() || self.pubsub.subscribed(self.id) {
            return None;
        }
        self.connections
            .clients
            .lock()
            .unwrap()
            .get(&self.id)
            .map(|entry| entry.address.ip())
    }

    fn client_write(&self, writes: bool) -> ClientWrite {
        ClientWrite {
            writes,
            position: self.write_position.clone(),
            cluster_route: self.cluster_route,
            protocol: self.protocol,
        }
    }

    async fn replication_command(
        &mut self,
        request: Result<command::replication::Request, Reply>,
        engine: &Engine,
        size: usize,
    ) -> Option<Reply> {
        use crate::replication::Job as ReplicationJob;
        use command::replication::Request::*;
        let replication = engine.replication.as_ref().unwrap();
        if matches!(request, Ok(Capability)) {
            return Some(Reply::Simple(crate::replication::CAPABILITY));
        }
        if self.user.is_none() {
            return Some(Reply::error("NOAUTH Authentication required."));
        }
        if self.protocol == Protocol::Resp2 && self.pubsub.subscribed(self.id) {
            return Some(Reply::error(
                "ERR replication command is unavailable while subscribed",
            ));
        }
        if let Some(transaction) = &mut self.transaction {
            if matches!(request, Ok(Wait { .. })) {
                return Some(transaction.queue(Queued::Immediate(Reply::Integer(0)), size));
            }
            transaction.dirty = true;
            return Some(Reply::error(
                "ERR replication control is unavailable inside MULTI",
            ));
        }
        let reply = match request {
            Err(reply) => reply,
            Ok(Role) if matches!(self.user, Some(User::Namespace(_))) => operator_required(),
            Ok(Role) => replication.role().await,
            Ok(Wait {
                replicas,
                timeout_ms,
            }) => {
                let position = self
                    .write_position
                    .as_ref()
                    .and_then(|p| *p.lock().unwrap());
                replication.wait(position, replicas, timeout_ms).await
            }
            Ok(UnsupportedSync) => {
                Reply::error("ERR PSYNC requires the Kvslate replication v1 protocol")
            }
            Ok(_) if !self.is_operator() => operator_required(),
            Ok(Identity(binding)) => {
                let matches_shard = match (&engine.cluster, binding) {
                    (None, None) => true,
                    (Some(cluster), Some(binding)) => cluster.accepts_replica(&binding),
                    _ => false,
                };
                if replication.source() && matches_shard {
                    Reply::ScriptStatus(replication.id().to_string().into())
                } else if engine.cluster.is_none() && matches_shard {
                    Reply::error("ERR this replica cannot serve PSYNC")
                } else {
                    Reply::error("ERR replication source or shard identity unavailable")
                }
            }
            Ok(Replconf) => Reply::Simple("OK"),
            Ok(Fence(candidate)) => {
                engine
                    .execute(Job::Replication(ReplicationJob::Fence(candidate)), size)
                    .await?
            }
            Ok(Promote) => {
                engine
                    .execute(Job::Replication(ReplicationJob::Promote), size)
                    .await?
            }
            Ok(Follow(endpoint)) if replication.following(&endpoint) => Reply::Simple("OK"),
            Ok(Follow(endpoint)) => {
                let binding = match &engine.cluster {
                    Some(cluster) => match cluster.follow_binding(&endpoint) {
                        Some(binding) => Some(binding),
                        None => {
                            return Some(Reply::error(
                                "ERR REPLICAOF must name the topology primary of this replica",
                            ));
                        }
                    },
                    None => None,
                };
                match replication.probe(&endpoint, binding.as_ref()).await {
                    Ok(id) => {
                        engine
                            .execute(Job::Replication(ReplicationJob::Follow(endpoint, id)), size)
                            .await?
                    }
                    Err(error) => Reply::error(format!("ERR {error}")),
                }
            }
            Ok(Capability) => unreachable!(),
        };
        Some(reply)
    }

    pub(crate) fn traffic(&self) -> &Traffic {
        &self.connections.traffic
    }

    pub(crate) fn command_name(&self) -> &'static str {
        self.properties.command
    }

    pub(crate) fn complete_command(&self, command: &'static str, elapsed: Duration) {
        self.diagnostics().record(command, self.id, elapsed);
    }

    pub(crate) fn diagnostics(&self) -> &Diagnostics {
        &self.connections.diagnostics
    }

    fn is_operator(&self) -> bool {
        self.user == Some(User::Operator)
    }

    fn access(&self) -> Access {
        match self.user {
            Some(User::Namespace(access)) => access,
            _ => Access {
                namespace: self.selected_db,
                ..Access::default()
            },
        }
    }

    fn set_user(&mut self, user: User) {
        if self.user != Some(user) {
            self.pubsub.clear(self.id);
            self.watched.clear();
            self.write_position = None;
            self.selected_db = 0;
        }
        self.user = Some(user);
    }

    fn publish_client(&mut self) {
        self.monitoring &= self.is_operator();
        self.properties.user = self.user;
        self.properties.selected_db = self.selected_db;
        self.properties.protocol = self.protocol;
        self.properties.queued = self
            .transaction
            .as_ref()
            .map(|transaction| transaction.commands.len());
        if let Some(entry) = self.connections.clients.lock().unwrap().get_mut(&self.id) {
            entry.active = Instant::now();
            entry.properties = self.properties.clone();
        }
    }

    pub(crate) async fn handle(
        &mut self,
        args: Vec<Bytes>,
        size: usize,
        engine: &Engine,
        pipeline: Option<&mut Pipeline>,
    ) -> Option<(Reply, bool)> {
        if engine
            .cluster
            .as_ref()
            .is_some_and(|cluster| !cluster.admitted())
        {
            return None;
        }
        self.cluster_route = None;
        self.traffic().commands.fetch_add(1, Relaxed);
        self.suppress_reply = !matches!(self.reply_mode, ReplyMode::On);
        if matches!(self.reply_mode, ReplyMode::Skip) {
            self.reply_mode = ReplyMode::On;
        }
        use connection::RegistryMode;
        let registry_mode = if engine.cluster.is_some() {
            RegistryMode::Cluster {
                replication: engine.replication.is_some(),
            }
        } else if engine.replication.is_some() {
            RegistryMode::Replication
        } else {
            RegistryMode::Standalone
        };
        let standalone = matches!(registry_mode, RegistryMode::Standalone);
        let (name, writes) = if standalone {
            registry_mode.metadata(&args[0])
        } else {
            connection::metadata(&args[0])
        };
        self.properties.command = match registry_mode {
            RegistryMode::Cluster { replication } => command::cluster::metadata(&args[0])
                .or_else(|| {
                    replication
                        .then(|| command::replication::metadata(&args[0]))
                        .flatten()
                })
                .unwrap_or(name),
            RegistryMode::Replication => command::replication::metadata(&args[0]).unwrap_or(name),
            RegistryMode::Standalone => name,
        };
        self.publish_client();
        if engine.capture_enabled && args[0].eq_ignore_ascii_case(b"kvslate.changes") {
            if !self.is_operator() {
                return Some((operator_required(), false));
            }
            if let Some(transaction) = &mut self.transaction {
                transaction.dirty = true;
                return Some((
                    Reply::error("ERR change diagnostics outside MULTI only"),
                    false,
                ));
            }
            let reply = match crate::changes::Request::parse(&args[1..]) {
                Ok(request) => engine.execute(Job::Changes(request), size).await?,
                Err(reply) => reply,
            };
            return Some((reply, false));
        }
        if engine.replication.is_some() {
            if let Some(request) = command::replication::parse(&args) {
                let reply = self.replication_command(request, engine, size).await?;
                return Some((reply, false));
            }
            self.write_position.get_or_insert_with(Default::default);
        }
        if matches!(name, "shutdown" | "bgsave" | "lastsave") {
            if self.user.is_none() {
                return Some((Reply::error("NOAUTH Authentication required."), false));
            }
            if !self.is_operator() {
                if let Some(transaction) = &mut self.transaction {
                    transaction.dirty = true;
                }
                return Some((operator_required(), false));
            }
            if name == "shutdown"
                && let Some(transaction) = &mut self.transaction
            {
                transaction.dirty = true;
                return Some((
                    Reply::error("ERR Command not allowed inside a transaction"),
                    false,
                ));
            }
        }
        let cluster_args = engine.cluster.as_ref().map(|_| args.clone());
        if engine.cluster.is_some() {
            if let Some(request) = command::cluster::parse(&args) {
                let reply = self.cluster_command(request, size, engine).await?;
                return Some((reply, false));
            }
            if let Some(reply) = command::cluster::disabled_in_cluster(&args[0]) {
                if let Some(transaction) = &mut self.transaction {
                    transaction.dirty = true;
                }
                return Some((reply, false));
            }
        }
        if let Some(name) = command::search::ddl(&args[0])
            && let Some(transaction) = &mut self.transaction
        {
            transaction.dirty = true;
            return Some((
                Reply::error(format!("ERR {name} inside MULTI is not allowed")),
                false,
            ));
        }
        let parsed = if let Some(args) = &cluster_args
            && let Some(parsed) = command::cluster::shard_publish(args)
        {
            parsed.map_err(|reply| (reply, false))
        } else {
            command::parse_request(args, registry_mode)
        };
        let cmd = match parsed {
            Ok(cmd) => cmd,
            Err((reply, queueable)) => {
                if let Some(transaction) = &mut self.transaction {
                    if queueable {
                        return Some((transaction.queue(Queued::Immediate(reply), size), false));
                    }
                    transaction.dirty = true;
                }
                return Some((reply, false));
            }
        };
        use Command::*;
        use ConnectionCommand::*;
        if self.user.is_none() && !matches!(cmd, Connection(Auth(_) | Hello(_) | Quit | Reset)) {
            return Some((Reply::error("NOAUTH Authentication required."), false));
        }
        let subscribed_resp2 = self.protocol == Protocol::Resp2 && self.pubsub.subscribed(self.id);
        if subscribed_resp2 && !matches!(cmd, Subscription(_) | Connection(Ping(_) | Quit | Reset))
        {
            let name = match &cmd {
                PubSub(action) => action.subcommand().unwrap_or(name),
                _ => name,
            };
            return Some((
                Reply::error(format!(
                    "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
                )),
                false,
            ));
        }
        let access = self.access();
        let effective_writes = match &cmd {
            Script(command::scripting::Request::Function(function)) => !matches!(
                function,
                command::scripting::Function::List { .. }
                    | command::scripting::Function::Dump
                    | command::scripting::Function::Stats
            ),
            Script(command::scripting::Request::Invoke(invocation)) => !invocation.read_only,
            Script(_) => false,
            Data(command::DataCommand::Key(KeyCommand::Namespace { request, .. })) => {
                matches!(
                    request,
                    NamespaceCommand::Delete(_) | NamespaceCommand::Write { .. }
                )
            }
            _ => writes,
        };
        let writes = if engine.replication.is_some() || engine.cluster.is_some() {
            effective_writes
        } else {
            writes
        };
        if let Some((cluster, args)) = engine.cluster.as_ref().zip(cluster_args.as_ref()) {
            let slot = command::cluster::slot_for(&cmd, args);
            let result = slot.and_then(|slot| {
                cluster
                    .route(
                        slot,
                        writes || slot.is_some() && matches!(cmd, PubSub(_) | Subscription(_)),
                        self.cluster_readonly,
                        engine.replication.as_deref(),
                    )
                    .map(|()| slot)
            });
            match result {
                Ok(Some(slot)) => {
                    let slot_writes = writes || matches!(cmd, PubSub(_) | Subscription(_));
                    self.cluster_route = Some(crate::engine::ClusterRoute {
                        slot,
                        writes: slot_writes,
                        readonly: self.cluster_readonly,
                    });
                    if let Some(transaction) = &mut self.transaction {
                        transaction.cross_slot |=
                            transaction.slot.is_some_and(|current| current != slot);
                        transaction.slot = Some(slot);
                        transaction.slot_writes |= slot_writes;
                    }
                }
                Ok(None) => {}
                Err(reply) => {
                    if let Some(transaction) = &mut self.transaction {
                        transaction.dirty = true;
                    }
                    return Some((reply, false));
                }
            }
        }

        if writes
            && let Some(replication) = &engine.replication
            && !replication.writable()
        {
            if let Some(transaction) = &mut self.transaction {
                transaction.dirty = true;
            }
            return Some((replication.readonly(), false));
        }
        let cmd = match cmd {
            Data(command::DataCommand::Key(KeyCommand::Namespace { request, .. })) => {
                if !matches!(request, NamespaceCommand::Current) && !self.is_operator() {
                    return Some((self.operator_denial(size), false));
                }
                Data(command::DataCommand::Key(KeyCommand::Namespace {
                    request,
                    reserved: [
                        self.password.clone(),
                        self.connections.operator_password.clone(),
                    ],
                }))
            }
            Data(command::DataCommand::Key(KeyCommand::MoveX { key, token, .. })) => {
                Data(command::DataCommand::Key(KeyCommand::MoveX {
                    key,
                    token,
                    default_password: self.password.clone(),
                }))
            }
            Data(command::DataCommand::Key(KeyCommand::Flush { all }))
                if !self.is_operator() && (all || access.revision.is_none()) =>
            {
                return Some((self.operator_denial(size), false));
            }
            cmd => cmd,
        };
        let reply = match cmd {
            Connection(Multi) => {
                if self.transaction.is_some() {
                    Reply::error("ERR MULTI calls can not be nested")
                } else {
                    self.transaction = Some(Transaction::default());
                    Reply::Simple("OK")
                }
            }
            Connection(Exec) => {
                let Some(transaction) = self.transaction.take() else {
                    return Some((Reply::error("ERR EXEC without MULTI"), false));
                };
                let watched = std::mem::take(&mut self.watched);
                if transaction.dirty {
                    Reply::error("EXECABORT Transaction discarded because of previous errors.")
                } else if transaction.cross_slot {
                    crate::cluster::cross_slot()
                } else {
                    let (selected, mut selection) = if transaction
                        .commands
                        .iter()
                        .any(|command| matches!(command, Queued::Select(_)))
                    {
                        let (send, receive) = tokio::sync::oneshot::channel();
                        (Some(send), Some(receive))
                    } else {
                        (None, None)
                    };
                    self.cluster_route = transaction.slot.map(|slot| crate::engine::ClusterRoute {
                        slot,
                        writes: transaction.writes || transaction.slot_writes,
                        readonly: self.cluster_readonly,
                    });
                    let reply = engine
                        .execute_client(
                            Job::Exec(Batch {
                                commands: transaction.commands,
                                watched,
                                selected,
                            }),
                            transaction.bytes.max(size),
                            access,
                            self.client_write(transaction.writes),
                        )
                        .await?;
                    if let Some(selection) = &mut selection
                        && let Ok(database) = selection.try_recv()
                    {
                        self.selected_db = database;
                    }
                    reply
                }
            }
            Connection(Discard) => {
                if self.transaction.take().is_some() {
                    self.watched.clear();
                    Reply::Simple("OK")
                } else {
                    Reply::error("ERR DISCARD without MULTI")
                }
            }
            Connection(Watch(keys)) => self.watch(keys, size, engine).await?,
            Connection(Quit) => {
                self.pubsub.clear(self.id);
                return Some((Reply::Simple("OK"), true));
            }
            Connection(Reset) => self.reset(),
            Connection(DisabledPsync) => {
                if let Some(transaction) = &mut self.transaction {
                    transaction.dirty = true;
                    Reply::error("ERR Command not allowed inside a transaction")
                } else {
                    command::replication::disabled("PSYNC")
                }
            }
            cmd => match &mut self.transaction {
                Some(transaction) => {
                    let queued = match cmd {
                        Data(command) => Queued::Data(command),
                        PubSub(action) => Queued::PubSub(action),
                        Script(request) => Queued::Script(request),
                        Subscription(command) => {
                            transaction.dirty = true;
                            let name = command.name().to_ascii_uppercase();
                            return Some((
                                Reply::error(format!("ERR {name} inside MULTI is not allowed")),
                                false,
                            ));
                        }
                        Connection(Time) => Queued::Time,
                        Connection(Compatibility(reply)) => Queued::Immediate(reply),
                        Connection(Info(sections))
                            if standalone
                                && !sections.is_empty()
                                && sections
                                    .iter()
                                    .all(|s| s.eq_ignore_ascii_case(b"replication")) =>
                        {
                            let info = if access.revision.is_some() {
                                ""
                            } else {
                                command::replication::STANDALONE_INFO
                            };
                            Queued::Immediate(Reply::Text(info.into()))
                        }
                        Connection(Admin(crate::admin::Command::BgSave)) => Queued::BgSave,
                        Connection(Admin(crate::admin::Command::LastSave)) => Queued::LastSave,
                        Connection(Registry(query)) => Queued::Command(query, registry_mode),
                        Scan(ScanCommand::Scan(scan)) if scan.supports_exec() => Queued::Scan(scan),
                        Connection(Ping(message)) => Queued::Immediate(ping(message)),
                        Connection(Echo(value)) => Queued::Immediate(Reply::bulk(value)),
                        Connection(Select(db)) if engine.cluster.is_some() => {
                            Queued::Immediate(cluster_select(&db))
                        }
                        Connection(Select(db)) => match database(&db) {
                            Ok(index) if access.revision.is_none() => Queued::Select(index),
                            Ok(0) => Queued::Immediate(Reply::Simple("OK")),
                            Ok(_) => {
                                Queued::Immediate(Reply::error("ERR DB index is out of range"))
                            }
                            Err(reply) => Queued::Immediate(reply),
                        },
                        Connection(Unwatch) => Queued::Immediate(Reply::Simple("OK")),
                        _ => {
                            transaction.dirty = true;
                            return Some((
                                Reply::error("ERR command is unavailable inside Kvslate MULTI"),
                                false,
                            ));
                        }
                    };
                    transaction.writes |= writes;
                    transaction.queue(queued, size)
                }
                None => match cmd {
                    Connection(Diagnostic(command)) => {
                        if access.revision.is_some() {
                            operator_required()
                        } else {
                            self.diagnostics()
                                .reply(command, self.traffic(), self.is_operator())
                        }
                    }
                    Connection(Monitor) => self.monitor(),
                    Connection(Config(command)) => {
                        if !self.is_operator() {
                            operator_required()
                        } else {
                            self.diagnostics().configure(command).await
                        }
                    }
                    Connection(Auth(args)) => self.auth(&args, size, engine).await,
                    Connection(Hello(args)) => self.hello(&args, size, engine).await,
                    Connection(Ping(message)) if subscribed_resp2 => Reply::Array(vec![
                        Reply::bulk("pong"),
                        Reply::bulk(message.unwrap_or_default()),
                    ]),
                    Connection(Ping(message)) => ping(message),
                    Connection(Time) => connection::time(),
                    Connection(Compatibility(reply)) => reply,
                    Connection(Admin(command)) => engine.execute(Job::Admin(command), size).await?,
                    Connection(Info(sections)) => {
                        let enabled_info;
                        let replication = if access.revision.is_some()
                            || !crate::telemetry::info_includes(&sections, b"replication")
                        {
                            None
                        } else if let Some(replication) = &engine.replication {
                            enabled_info = replication.info().await;
                            Some(enabled_info.as_str())
                        } else {
                            standalone.then_some(command::replication::STANDALONE_INFO)
                        };
                        let keyspace;
                        let keyspace = if crate::telemetry::info_includes(&sections, b"keyspace") {
                            match engine.execute_in(Job::KeyspaceInfo, size, access).await? {
                                Reply::Text(text) => {
                                    keyspace = text;
                                    Some(keyspace.as_ref())
                                }
                                Reply::Error(ref error) if error.starts_with("LOADING ") => None,
                                reply => return Some((reply, false)),
                            }
                        } else {
                            None
                        };
                        self.traffic().info(
                            &sections,
                            (access.revision.is_none()).then(|| ClientCounts {
                                connected: self.connections.clients.lock().unwrap().len(),
                                monitors: self.diagnostics().monitor_count(),
                                pubsub_slow_disconnects: self.pubsub.slow_disconnects.load(Relaxed),
                            }),
                            (replication, keyspace),
                            engine.cluster.is_some(),
                            engine.admin.persistence(),
                        )
                    }
                    Connection(Echo(value)) => Reply::bulk(value),
                    Connection(Select(db)) if engine.cluster.is_some() => cluster_select(&db),
                    Connection(Select(db)) => self.select(&db),
                    Connection(Client(ClientCommand::Unblock { client, as_error })) => {
                        if self.is_operator() {
                            engine.execute(Job::Unblock(client, as_error), size).await?
                        } else {
                            operator_required()
                        }
                    }
                    Connection(Client(command @ ClientCommand::List { .. }))
                        if access.revision.is_some() =>
                    {
                        let reply = engine.execute_in(Job::ValidateAccess, size, access).await?;
                        if reply == Reply::Simple("OK") {
                            self.client(command)
                        } else {
                            reply
                        }
                    }
                    Connection(Client(command)) => self.client(command),
                    Connection(Registry(query)) => query.reply(registry_mode),
                    Data(command::DataCommand::Blocking(command)) if command.may_park() => {
                        engine
                            .execute_client(
                                Job::Wait {
                                    client: self.id,
                                    command,
                                    ticket: None,
                                    deadline: None,
                                },
                                size,
                                access,
                                self.client_write(writes),
                            )
                            .await?
                    }
                    Data(command) => {
                        let client_write = self.client_write(writes);
                        if let Some(pipeline) = pipeline {
                            pipeline.push(command, size, access, client_write)
                        } else {
                            engine
                                .execute_client(command, size, access, client_write)
                                .await?
                        }
                    }
                    PubSub(action) => {
                        engine
                            .execute_client(
                                Job::PubSub(action),
                                size,
                                access,
                                self.client_write(false),
                            )
                            .await?
                    }
                    Script(command::scripting::Request::Kill { function }) => engine
                        .scripting
                        .kill(crate::pubsub::scope(access), function),
                    Script(request) => {
                        engine
                            .execute_client(
                                Job::Script(request),
                                size,
                                access,
                                self.client_write(writes),
                            )
                            .await?
                    }
                    Subscription(command) => {
                        engine
                            .execute_client(
                                Job::Subscription(self.id, command),
                                size,
                                access,
                                self.client_write(false),
                            )
                            .await?
                    }
                    Scan(ScanCommand::Scan(scan)) => {
                        engine.execute_in(Job::Scan(scan), size, access).await?
                    }
                    Scan(ScanCommand::Keys(pattern)) => {
                        engine.execute_in(Job::Keys(pattern), size, access).await?
                    }
                    Connection(Unwatch) => {
                        self.watched.clear();
                        Reply::Simple("OK")
                    }
                    Replication(_)
                    | Connection(
                        Multi | Exec | Discard | Watch(_) | Quit | Reset | DisabledPsync,
                    ) => {
                        unreachable!()
                    }
                },
            },
        };
        self.publish_client();
        Some((reply, self.close_after_reply))
    }

    async fn cluster_command(
        &mut self,
        request: Result<command::cluster::CommandMode, Reply>,
        size: usize,
        engine: &Engine,
    ) -> Option<Reply> {
        use command::cluster::CommandMode;
        if self.user.is_none() {
            return Some(Reply::error("NOAUTH Authentication required."));
        }
        if self.protocol == Protocol::Resp2 && self.pubsub.subscribed(self.id) {
            return Some(Reply::error(
                "ERR cluster control is unavailable in RESP2 subscribed mode",
            ));
        }
        if let Some(transaction) = &mut self.transaction {
            transaction.dirty = true;
            return Some(Reply::error(
                "ERR cluster control is unavailable inside MULTI",
            ));
        }
        if self.is_operator()
            && engine.cluster.as_ref().is_some_and(|cluster| {
                cluster.fixed_topology() && !cluster.allows_supervised_transfers()
            })
            && matches!(
                request,
                Ok(CommandMode::Import { .. }
                    | CommandMode::Release { .. }
                    | CommandMode::FetchChunk(_)
                    | CommandMode::LiveRead(_)
                    | CommandMode::LiveImport { .. })
            )
        {
            return Some(crate::cluster::fixed_topology_error());
        }
        match request {
            Ok(CommandMode::Inspect(request)) => engine.execute(Job::Cluster(request), size).await,
            Ok(CommandMode::Manage(request)) if self.is_operator() => {
                engine.execute(Job::Cluster(request), size).await
            }
            Ok(CommandMode::Import { slot, source, mode }) if self.is_operator() => {
                let cluster = engine.cluster.as_ref()?;
                if cluster.allows_supervised_transfers()
                    && mode == crate::cluster::transfer::ImportMode::Abort
                {
                    return cluster
                        .abort_supervised_import(engine, slot, &source, false)
                        .await;
                }
                let reply = cluster.import(engine, slot, source, mode).await;
                cluster.publish_import(slot, reply).await
            }
            Ok(CommandMode::FetchChunk(request)) if self.is_operator() => {
                engine.cluster.as_ref()?.fetch_chunk(engine, request).await
            }
            Ok(CommandMode::LiveRead(request)) if self.is_operator() => {
                Some(engine.cluster.as_ref()?.live_read(request).await)
            }
            Ok(CommandMode::LiveImport { slot, source, mode }) if self.is_operator() => {
                let cluster = engine.cluster.as_ref()?;
                if cluster.allows_supervised_transfers()
                    && mode == crate::cluster::transfer::ImportMode::Abort
                {
                    return cluster
                        .abort_supervised_import(engine, slot, &source, true)
                        .await;
                }
                let reply = cluster.live_import(engine, slot, source, mode).await;
                cluster.publish_import(slot, reply).await
            }
            Ok(CommandMode::Release { slot, id }) if self.is_operator() => {
                engine
                    .cluster
                    .as_ref()?
                    .release(engine, slot, id, size)
                    .await
            }
            Ok(
                CommandMode::Manage(_)
                | CommandMode::Import { .. }
                | CommandMode::Release { .. }
                | CommandMode::FetchChunk(_)
                | CommandMode::LiveRead(_)
                | CommandMode::LiveImport { .. },
            ) => Some(operator_required()),
            Ok(CommandMode::Connection(readonly)) => {
                if let Some(readonly) = readonly {
                    self.cluster_readonly = readonly;
                }
                Some(Reply::Simple("OK"))
            }
            Err(reply) => Some(reply),
        }
    }

    fn select(&mut self, db: &[u8]) -> Reply {
        match database(db) {
            Ok(index) if index == 0 || !matches!(self.user, Some(User::Namespace(_))) => {
                self.selected_db = index;
                Reply::Simple("OK")
            }
            Ok(_) => Reply::error("ERR DB index is out of range"),
            Err(reply) => reply,
        }
    }

    fn operator_denial(&mut self, size: usize) -> Reply {
        let reply = operator_required();
        match &mut self.transaction {
            Some(transaction) => transaction.queue(Queued::Immediate(reply), size),
            None => reply,
        }
    }

    fn monitor(&mut self) -> Reply {
        if !self.is_operator() {
            return operator_required();
        }
        if self.monitoring {
            return Reply::error("ERR MONITOR is already active");
        }
        self.monitoring = true;
        Reply::Simple("OK")
    }

    fn reset(&mut self) -> Reply {
        self.write_position = None;
        self.cluster_readonly = false;
        self.pubsub.clear(self.id);
        self.protocol = Protocol::default();
        self.selected_db = 0;
        self.user = self.password.is_none().then_some(User::Default);
        self.properties = ClientProperties {
            command: "reset",
            ..ClientProperties::default()
        };
        self.reply_mode = ReplyMode::On;
        self.suppress_reply = false;
        self.monitoring = false;
        self.transaction = None;
        self.watched.clear();
        Reply::Simple("RESET")
    }

    async fn watch(&mut self, mut keys: Vec<Bytes>, size: usize, engine: &Engine) -> Option<Reply> {
        if self.transaction.is_some() {
            return Some(Reply::error("ERR WATCH inside MULTI is not allowed"));
        }
        keys.sort_unstable();
        keys.dedup();
        let access = self.access();
        keys.retain(|key| {
            !self
                .watched
                .iter()
                .any(|watch| watch.namespace == access.namespace && watch.key == *key)
        });
        let bytes = keys.iter().map(Bytes::len).sum::<usize>()
            + self
                .watched
                .iter()
                .map(|watch| watch.key.len())
                .sum::<usize>();
        if keys.len() + self.watched.len() > MAX_WATCHED || bytes > MAX_FRAME {
            return Some(Reply::error("ERR Kvslate watch limit"));
        }
        if keys.is_empty() {
            return Some(Reply::Simple("OK"));
        }
        let owned = keys.iter().map(|key| Bytes::copy_from_slice(key)).collect();
        let (send, receive) = tokio::sync::oneshot::channel();
        let reply = engine
            .execute_client(
                Job::Watch(owned, send),
                size,
                access,
                self.client_write(false),
            )
            .await?;
        if reply == Reply::Simple("OK") {
            self.watched.extend(receive.await.ok()?);
        }
        Some(reply)
    }

    async fn auth(&mut self, args: &[Bytes], size: usize, engine: &Engine) -> Reply {
        if args.len() == 1 && self.password.is_none() {
            return Reply::error(
                "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
            );
        }
        let (user, pass) = match args {
            [pass] => (b"default".as_slice(), pass),
            [user, pass] => (user.as_ref(), pass),
            _ => return command::arity("auth"),
        };
        let Some(user) = self.authenticate(user, pass, size, engine).await else {
            return wrong_pass();
        };
        self.set_user(user);
        Reply::Simple("OK")
    }

    async fn authenticate(
        &self,
        user: &[u8],
        pass: &Bytes,
        size: usize,
        engine: &Engine,
    ) -> Option<User> {
        use subtle::ConstantTimeEq;
        match user {
            b"default"
                if self
                    .password
                    .as_ref()
                    .is_none_or(|secret| bool::from(secret.as_ref().ct_eq(pass))) =>
            {
                Some(User::Default)
            }
            b"operator"
                if self
                    .connections
                    .operator_password
                    .as_ref()
                    .is_some_and(|secret| bool::from(secret.as_ref().ct_eq(pass))) =>
            {
                Some(User::Operator)
            }
            b"default" => engine
                .authenticate_namespace(pass.clone(), size)
                .await
                .map(User::Namespace),
            _ => None,
        }
    }

    async fn hello(&mut self, args: &[Bytes], size: usize, engine: &Engine) -> Reply {
        let mut negotiated = self.protocol;
        let mut name = None;
        let mut authenticated = self.user;
        if let Some(protocol) = args.first() {
            match command::integer(protocol) {
                Ok(2) => negotiated = Protocol::Resp2,
                Ok(3) => negotiated = Protocol::Resp3,
                Ok(_) => return Reply::error("NOPROTO unsupported protocol version"),
                Err(_) => {
                    return Reply::error("ERR Protocol version is not an integer or out of range");
                }
            }
            let mut options = args[1..].iter();
            while let Some(option) = options.next() {
                if option.eq_ignore_ascii_case(b"AUTH") {
                    let (Some(user), Some(pass)) = (options.next(), options.next()) else {
                        return command::syntax();
                    };
                    let Some(user) = self.authenticate(user, pass, size, engine).await else {
                        return wrong_pass();
                    };
                    authenticated = Some(user);
                } else if option.eq_ignore_ascii_case(b"SETNAME") {
                    let Some(value) = options.next() else {
                        return command::syntax();
                    };
                    if !valid_name(value) {
                        return invalid_name();
                    }
                    name =
                        Some(Some(Bytes::copy_from_slice(value)).filter(|value| !value.is_empty()));
                } else {
                    return command::syntax();
                }
            }
        }
        let Some(authenticated) = authenticated else {
            return Reply::error(
                "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time",
            );
        };
        self.set_user(authenticated);
        if let Some(value) = name {
            self.properties.name = value;
        }
        self.protocol = negotiated;
        let role = if engine
            .replication
            .as_ref()
            .is_some_and(|repl| !repl.source())
        {
            "replica"
        } else {
            "master"
        };
        Reply::Map(vec![
            (Reply::bulk("server"), Reply::bulk("kvslate")),
            (
                Reply::bulk("version"),
                Reply::bulk(env!("CARGO_PKG_VERSION")),
            ),
            (
                Reply::bulk("proto"),
                Reply::Integer(if negotiated == Protocol::Resp3 { 3 } else { 2 }),
            ),
            (Reply::bulk("id"), Reply::Integer(self.id)),
            (
                Reply::bulk("mode"),
                Reply::bulk(if engine.cluster.is_some() {
                    "cluster"
                } else {
                    "standalone"
                }),
            ),
            (Reply::bulk("role"), Reply::bulk(role)),
            (Reply::bulk("modules"), Reply::Array(vec![])),
        ])
    }

    fn client(&mut self, command: ClientCommand) -> Reply {
        use ClientCommand::{
            GetName, Info, Kill, List, Pause, Reply as SetReplyMode, SetInfo, SetName, Unpause,
        };
        if matches!(command, Kill(_) | Pause { .. } | Unpause) && !self.is_operator() {
            return operator_required();
        }
        match command {
            GetName => Reply::Bulk(self.properties.name.clone()),
            SetName(name) => {
                if !valid_name(&name) {
                    return invalid_name();
                }
                self.properties.name =
                    Some(Bytes::copy_from_slice(&name)).filter(|name| !name.is_empty());
                Reply::Simple("OK")
            }
            SetInfo {
                library_name,
                value,
            } => {
                if !valid_name(&value) {
                    return Reply::error("ERR invalid client library metadata");
                }
                if library_name {
                    self.properties.library_name = Bytes::copy_from_slice(&value);
                } else {
                    self.properties.library_version = Bytes::copy_from_slice(&value);
                }
                Reply::Simple("OK")
            }
            Info => self
                .connections
                .list(self.user.unwrap(), Some(self.id), true, &[]),
            List { normal, ids } => self
                .connections
                .list(self.user.unwrap(), None, normal, &ids),
            Kill(filter) => {
                if filter.user.as_ref().is_some_and(|user| {
                    user.as_ref() != b"default"
                        && !(user.as_ref() == b"operator"
                            && self.connections.operator_password.is_some())
                }) {
                    return Reply::error("ERR No such user");
                }
                let (count, close) = self.connections.kill(self.id, &filter);
                self.close_after_reply = close;
                if !filter.legacy {
                    Reply::Integer(count)
                } else if count == 0 {
                    Reply::error("ERR No such client")
                } else {
                    Reply::Simple("OK")
                }
            }
            SetReplyMode(mode) => {
                if !matches!(mode, ReplyMode::Skip) || !matches!(self.reply_mode, ReplyMode::Off) {
                    self.reply_mode = mode;
                }
                self.suppress_reply = !matches!(mode, ReplyMode::On);
                Reply::Simple("OK")
            }
            Pause {
                milliseconds,
                writes_only,
            } => {
                let Some(until) = Instant::now().checked_add(Duration::from_millis(milliseconds))
                else {
                    return command::invalid_int();
                };
                self.connections.pause.send_modify(|pause| {
                    let deadline = if writes_only {
                        &mut pause.writes
                    } else {
                        &mut pause.all
                    };
                    *deadline = (*deadline).max(Some(until));
                });
                Reply::Simple("OK")
            }
            ClientCommand::Unblock { .. } => unreachable!(),
            Unpause => {
                self.connections
                    .pause
                    .send_replace(crate::session::Pause::default());
                Reply::Simple("OK")
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.pubsub.detach(self.id);
        self.connections.clients.lock().unwrap().remove(&self.id);
    }
}

fn cluster_select(db: &[u8]) -> Reply {
    match command::integer(db) {
        Ok(0) => Reply::Simple("OK"),
        Ok(_) => Reply::error("ERR SELECT is not allowed in cluster mode"),
        Err(reply) => reply,
    }
}

fn valid_name(name: &[u8]) -> bool {
    name.len() <= MAX_CLIENT_METADATA && name.iter().all(|byte| (b'!'..=b'~').contains(byte))
}

fn invalid_name() -> Reply {
    Reply::error("ERR Client names cannot contain spaces, newlines or special characters.")
}

fn wrong_pass() -> Reply {
    Reply::error("WRONGPASS invalid username-password pair or user is disabled.")
}

fn ping(message: Option<Bytes>) -> Reply {
    message.map_or(Reply::Simple("PONG"), Reply::bulk)
}
