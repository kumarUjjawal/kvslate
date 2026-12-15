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
use crate::engine::{Engine, Job};
use crate::keyspace::Access;
use crate::pubsub::{Inbox, Registry};
use crate::resp::{MAX_FRAME, Protocol, Reply};
use crate::telemetry::{Diagnostics, Traffic};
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

    fn list(&self, id: Option<i64>, normal: bool, ids: &[i64]) -> Reply {
        let mut result = String::new();
        if normal {
            for (&entry_id, client) in self.clients.lock().unwrap().iter() {
                if id.is_none_or(|id| id == entry_id) && (ids.is_empty() || ids.contains(&entry_id))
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

    pub(crate) fn may_block(&self, name: &[u8]) -> bool {
        self.transaction.is_none() && command::may_block(name)
    }

    pub(crate) fn traffic(&self) -> &Traffic {
        &self.connections.traffic
    }

    pub(crate) fn complete_command(&self, elapsed: Duration) {
        self.diagnostics()
            .record(self.properties.command, self.id, elapsed);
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
                revision: None,
            },
        }
    }

    fn set_user(&mut self, user: User) {
        if self.user != Some(user) {
            self.pubsub.clear(self.id);
            self.watched.clear();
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
    ) -> Option<(Reply, bool)> {
        self.traffic().commands.fetch_add(1, Relaxed);
        self.suppress_reply = !matches!(self.reply_mode, ReplyMode::On);
        if matches!(self.reply_mode, ReplyMode::Skip) {
            self.reply_mode = ReplyMode::On;
        }
        let (name, writes) = connection::metadata(&args[0]);
        self.properties.command = name;
        self.publish_client();
        let cmd = match command::parse_request(args) {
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
                    let reply = engine
                        .execute_in(
                            Job::Exec(Batch {
                                commands: transaction.commands,
                                watched,
                                selected,
                            }),
                            transaction.bytes.max(size),
                            access,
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
                        Connection(Registry(query)) => Queued::Command(query),
                        Scan(ScanCommand::Scan(scan)) if scan.supports_exec() => Queued::Scan(scan),
                        Connection(Ping(message)) => Queued::Immediate(ping(message)),
                        Connection(Echo(value)) => Queued::Immediate(Reply::bulk(value)),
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
                        self.diagnostics()
                            .reply(command, self.traffic(), self.is_operator())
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
                    Connection(Info(sections)) => self.traffic().info(
                        &sections,
                        self.connections.clients.lock().unwrap().len(),
                        crate::server::MAX_CONNECTIONS,
                        self.diagnostics().monitor_count(),
                        self.pubsub.slow_disconnects.load(Relaxed),
                    ),
                    Connection(Echo(value)) => Reply::bulk(value),
                    Connection(Select(db)) => self.select(&db),
                    Connection(Client(ClientCommand::Unblock { client, as_error })) => {
                        if self.is_operator() {
                            engine.execute(Job::Unblock(client, as_error), size).await?
                        } else {
                            operator_required()
                        }
                    }
                    Connection(Client(command)) => self.client(command),
                    Connection(Registry(query)) => query.reply(),
                    Data(command::DataCommand::Blocking(command)) if command.may_park() => {
                        engine
                            .execute_in(
                                Job::Wait {
                                    client: self.id,
                                    command,
                                    ticket: None,
                                    deadline: None,
                                },
                                size,
                                access,
                            )
                            .await?
                    }
                    Data(command) => engine.execute_in(command, size, access).await?,
                    PubSub(action) => engine.execute_in(Job::PubSub(action), size, access).await?,
                    Script(command::scripting::Request::Kill) => {
                        engine.scripting.kill(crate::pubsub::scope(access))
                    }
                    Script(request) => {
                        engine
                            .execute_in(Job::Script(request), size, access)
                            .await?
                    }
                    Subscription(command) => {
                        engine
                            .execute_in(Job::Subscription(self.id, command), size, access)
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
                    Connection(Multi | Exec | Discard | Watch(_) | Quit | Reset) => unreachable!(),
                },
            },
        };
        self.publish_client();
        Some((reply, self.close_after_reply))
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
            .execute_in(Job::Watch(owned, send), size, access)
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
            (Reply::bulk("mode"), Reply::bulk("standalone")),
            (Reply::bulk("role"), Reply::bulk("master")),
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
            Info => self.connections.list(Some(self.id), true, &[]),
            List { normal, ids } => self.connections.list(None, normal, &ids),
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
