use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use mlua::{Function, MultiValue, Value};

use crate::command::scripting::{Function as Request, RestorePolicy};
use crate::keyspace::portable::{Input, bad_data, checksum, write_length, write_string};
use crate::resp::Reply;
use crate::scan::Glob;
use crate::storage::{StorageError, Txn};

use super::lua_message;
use super::runtime::{MAX_SOURCE, Runtime, error};

const MAX_LIBRARIES: usize = 16;
const MAX_FUNCTIONS: usize = 64;
const MAX_CATALOG_SOURCE: usize = 512 * 1024;
const MAX_NAME: usize = 64;
const MAX_DESCRIPTION: usize = 256;
const RDB_FUNCTION: u8 = 245;
const RDB_VERSION: u16 = 11;
const CATALOG_VERSION: u8 = 1;

type Checked<T> = Result<T, Reply>;

#[derive(Default)]
struct Catalog(BTreeMap<Bytes, Library>);

pub(super) struct Library {
    pub(super) source: Bytes,
    functions: BTreeMap<Bytes, Metadata>,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Metadata {
    name: Bytes,
    description: Option<Bytes>,
    pub(super) no_writes: bool,
}

fn valid_name(name: &[u8]) -> bool {
    (1..=MAX_NAME).contains(&name.len())
        && name.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

fn header(source: &[u8]) -> Checked<(Bytes, &[u8])> {
    if source.len() > MAX_SOURCE {
        return Err(Reply::error("ERR Kvslate script source limit exceeded"));
    }
    let header = source
        .strip_prefix(b"#!")
        .ok_or_else(|| Reply::error("ERR Missing library metadata"))?;
    let end = header
        .iter()
        .position(|&b| b == b'\n')
        .unwrap_or(header.len());
    let mut parts = header[..end]
        .split(|b| b.is_ascii_whitespace())
        .filter(|part| !part.is_empty());
    if !parts
        .next()
        .is_some_and(|engine| engine.eq_ignore_ascii_case(b"lua"))
    {
        return Err(Reply::error("ERR Unknown function engine"));
    }
    let name = parts.next().and_then(|name| name.strip_prefix(b"name="));
    if parts.next().is_some() || name.is_none() {
        return Err(Reply::error("ERR Invalid library metadata"));
    }
    let name = name.unwrap();
    if !valid_name(name) {
        return Err(Reply::error(
            "ERR Library names can only contain letters, numbers, or underscores(_) and must be at least one character long (at most 64 in Kvslate)",
        ));
    }
    Ok((
        Bytes::copy_from_slice(name),
        &header[(end + 1).min(header.len())..],
    ))
}

fn argument_string(value: Value, message: &'static str) -> mlua::Result<Bytes> {
    let Value::String(value) = value else {
        return Err(error(message));
    };
    Ok(Bytes::copy_from_slice(&value.as_bytes()))
}

fn registration(args: MultiValue) -> mlua::Result<(Metadata, Function)> {
    let wrong_args = || error("wrong number of arguments to redis.register_function");
    let mut args = args.into_iter();
    let first = args.next().ok_or_else(wrong_args)?;
    let mut no_writes = false;
    let mut description = None;
    let (name, callback) = if let Value::Table(named) = first {
        if args.len() != 0 {
            return Err(wrong_args());
        }
        for pair in named.pairs::<Value, Value>() {
            let key = argument_string(pair?.0, "invalid redis.register_function option")?;
            if !matches!(
                &key[..],
                b"function_name" | b"callback" | b"description" | b"flags"
            ) {
                return Err(error("unknown redis.register_function option"));
            }
        }
        if let Some(text) = named.raw_get::<Option<mlua::String>>("description")? {
            if text.as_bytes().len() > MAX_DESCRIPTION {
                return Err(error("Kvslate function description limit exceeded"));
            }
            description = Some(Bytes::copy_from_slice(&text.as_bytes()));
        }
        if let Some(flags) = named.raw_get::<Option<mlua::Table>>("flags")? {
            for value in flags.sequence_values::<mlua::String>() {
                if value?.as_bytes().as_ref() != b"no-writes" {
                    return Err(error("unsupported library function flag"));
                }
                no_writes = true;
            }
        }
        (
            named.raw_get::<Value>("function_name")?,
            named.raw_get::<Function>("callback")?,
        )
    } else {
        let Some(Value::Function(callback)) = args.next() else {
            return Err(error("redis.register_function expects a Lua callback"));
        };
        if args.len() != 0 {
            return Err(wrong_args());
        }
        (first, callback)
    };
    let name = argument_string(name, "redis.register_function expects a function name")?;
    if !valid_name(&name) {
        return Err(error(
            "Function names must be 1 to 64 letters, digits or underscores",
        ));
    }
    Ok((
        Metadata {
            name,
            description,
            no_writes,
        },
        callback,
    ))
}

type Registered = BTreeMap<Bytes, (Metadata, Function)>;

fn prepare(vm: &Runtime, body: &[u8]) -> mlua::Result<Registered> {
    let entries = RefCell::new(BTreeMap::new());
    let redis: mlua::Table = vm.lua.globals().raw_get("redis")?;
    let chunk = vm.compile("@user_function", body)?;
    vm.lua.scope(|scope| {
        let register = scope.create_function(|_, args: MultiValue| {
            let (metadata, callback) = registration(args)?;
            let mut entries = entries.borrow_mut();
            if entries.len() == MAX_FUNCTIONS {
                return Err(error("Kvslate function count limit exceeded"));
            }
            let key = Bytes::from(metadata.name.to_ascii_lowercase());
            if entries.contains_key(&key) {
                return Err(error("Function already registered"));
            }
            entries.insert(key, (metadata, callback));
            Ok(())
        })?;
        redis.raw_set("register_function", register)?;
        let result = chunk.call::<()>(());
        redis.raw_set("register_function", Value::Nil)?;
        vm.check()?;
        result
    })?;
    Ok(entries.into_inner())
}

pub(super) fn callback(vm: &Runtime, library: &Library, name: &[u8]) -> mlua::Result<Function> {
    let (_, body) = header(&library.source).map_err(|reply| error(format!("{reply:?}")))?;
    let mut functions = prepare(vm, body)?;
    let (meta, callback) = functions
        .remove(name)
        .ok_or_else(|| error("Function not registered by stored library"))?;
    if Some(&meta) != library.functions.get(name) {
        return Err(error(
            "stored library registered different function metadata",
        ));
    }
    Ok(callback)
}

fn validate(source: Bytes) -> Checked<(Bytes, Library)> {
    let (name, body) = header(&source)?;
    let functions = Runtime::new(Arc::default())
        .and_then(|vm| prepare(&vm, body))
        .map_err(|err| {
            Reply::error(format!(
                "ERR Error registering functions: {}",
                lua_message(&err).chars().take(4096).collect::<String>()
            ))
        })?;
    if functions.is_empty() {
        return Err(Reply::error("ERR No functions registered"));
    }
    let functions = functions
        .into_iter()
        .map(|(key, (meta, _))| (key, meta))
        .collect();
    Ok((name, Library { source, functions }))
}

fn catalog_limit() -> Reply {
    Reply::error("ERR Kvslate function catalog limit exceeded")
}

impl Catalog {
    async fn load(txn: &Txn, tenant: u64) -> Result<Self, StorageError> {
        let Some(data) = txn.function_catalog(tenant).await? else {
            return Ok(Self::default());
        };
        Self::decode(data).map_err(|_| StorageError::Format)
    }

    fn verify(&self) -> Checked<()> {
        let mut names = HashSet::new();
        let mut bytes = 0;
        if self.0.len() > MAX_LIBRARIES {
            return Err(catalog_limit());
        }
        for library in self.0.values() {
            bytes += library.source.len();
            for function in library.functions.keys() {
                if !names.insert(function) {
                    return Err(Reply::error(format!(
                        "ERR Function {} already exists",
                        String::from_utf8_lossy(function)
                    )));
                }
            }
        }
        if names.len() > MAX_FUNCTIONS || bytes > MAX_CATALOG_SOURCE {
            return Err(catalog_limit());
        }
        Ok(())
    }

    fn encode(&self) -> Bytes {
        let mut output = vec![CATALOG_VERSION];
        write_length(&mut output, self.0.len());
        for library in self.0.values() {
            write_string(&mut output, &library.source);
            write_length(&mut output, library.functions.len());
            for metadata in library.functions.values() {
                write_string(&mut output, &metadata.name);
                output.push(u8::from(metadata.no_writes));
                output.push(u8::from(metadata.description.is_some()));
                if let Some(description) = &metadata.description {
                    write_string(&mut output, description);
                }
            }
        }
        output.into()
    }

    fn decode(data: Bytes) -> Checked<Self> {
        let mut input = Input::new(
            data,
            MAX_CATALOG_SOURCE + MAX_FUNCTIONS * (MAX_NAME + MAX_DESCRIPTION),
        );
        if input.byte()? != CATALOG_VERSION {
            return Err(bad_data());
        }
        let mut libraries = BTreeMap::new();
        for _ in 0..input.count(MAX_LIBRARIES)? {
            let source = input.string()?;
            let (name, _) = header(&source)?;
            let mut functions = BTreeMap::new();
            let count = input.count(MAX_FUNCTIONS)?;
            if count == 0 {
                return Err(bad_data());
            }
            for _ in 0..count {
                let name = input.string()?;
                let no_writes = flag(input.byte()?)?;
                let description = flag(input.byte()?)?.then(|| input.string()).transpose()?;
                if !valid_name(&name)
                    || description
                        .as_ref()
                        .is_some_and(|d| d.len() > MAX_DESCRIPTION)
                {
                    return Err(bad_data());
                }
                let key = Bytes::from(name.to_ascii_lowercase());
                if functions
                    .insert(
                        key,
                        Metadata {
                            name,
                            description,
                            no_writes,
                        },
                    )
                    .is_some()
                {
                    return Err(bad_data());
                }
            }
            if libraries
                .insert(name, Library { source, functions })
                .is_some()
            {
                return Err(bad_data());
            }
        }
        input.finish()?;
        let catalog = Self(libraries);
        catalog.verify()?;
        Ok(catalog)
    }

    fn merge(&mut self, incoming: Self, policy: RestorePolicy) -> Checked<()> {
        if policy == RestorePolicy::Flush {
            *self = incoming;
        } else {
            for (name, library) in incoming.0 {
                if policy == RestorePolicy::Append && self.0.contains_key(&name) {
                    return Err(Reply::error(format!(
                        "ERR Library '{}' already exists",
                        String::from_utf8_lossy(&name)
                    )));
                }
                self.0.insert(name, library);
            }
        }
        self.verify()
    }

    fn save(&self, txn: &Txn, tenant: u64) -> Result<(), StorageError> {
        txn.put_function_catalog(tenant, (!self.0.is_empty()).then(|| self.encode()))
    }

    fn list(&self, pattern: Option<Glob>, with_code: bool) -> Reply {
        Reply::Array(
            self.0
                .iter()
                .filter(|(name, _)| {
                    pattern
                        .as_ref()
                        .is_none_or(|pattern| pattern.matches(&name.to_ascii_lowercase()))
                })
                .map(|(name, library)| {
                    let mut fields = vec![
                        field("library_name", Reply::bulk(name.clone())),
                        field("engine", Reply::bulk("LUA")),
                        field(
                            "functions",
                            Reply::Array(
                                library
                                    .functions
                                    .values()
                                    .map(|meta| {
                                        Reply::Map(vec![
                                            field("name", Reply::bulk(meta.name.clone())),
                                            field(
                                                "description",
                                                Reply::Bulk(meta.description.clone()),
                                            ),
                                            field(
                                                "flags",
                                                Reply::Set(if meta.no_writes {
                                                    vec![Reply::Simple("no-writes")]
                                                } else {
                                                    Vec::new()
                                                }),
                                            ),
                                        ])
                                    })
                                    .collect(),
                            ),
                        ),
                    ];
                    if with_code {
                        fields.push(field("library_code", Reply::bulk(library.source.clone())));
                    }
                    Reply::Map(fields)
                })
                .collect(),
        )
    }

    fn stats(&self) -> Reply {
        let functions = self
            .0
            .values()
            .map(|lib| lib.functions.len())
            .sum::<usize>();
        Reply::Map(vec![
            field("running_script", Reply::Bulk(None)),
            field(
                "engines",
                Reply::Map(vec![field(
                    "LUA",
                    Reply::Map(vec![
                        field("libraries_count", Reply::Integer(self.0.len() as i64)),
                        field("functions_count", Reply::Integer(functions as i64)),
                    ]),
                )]),
            ),
        ])
    }

    fn dump(&self) -> Reply {
        let mut output = Vec::new();
        for lib in self.0.values() {
            output.push(RDB_FUNCTION);
            write_string(&mut output, &lib.source);
        }
        output.extend_from_slice(&RDB_VERSION.to_le_bytes());
        output.extend_from_slice(&checksum(&output).to_le_bytes());
        Reply::bulk(output)
    }
}

fn field(key: &'static str, value: Reply) -> (Reply, Reply) {
    (Reply::bulk(key), value)
}

fn flag(value: u8) -> Checked<bool> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(bad_data()),
    }
}

fn restore(data: Bytes) -> Checked<Catalog> {
    let checksum_error = || Reply::error("ERR DUMP payload version or checksum are wrong");
    let footer = data.len().checked_sub(10).ok_or_else(checksum_error)?;
    let version = u16::from_le_bytes(data[footer..footer + 2].try_into().unwrap());
    let crc = u64::from_le_bytes(data[footer + 2..].try_into().unwrap());
    if !matches!(version, 10..=RDB_VERSION) || checksum(&data[..footer + 2]) != crc {
        return Err(checksum_error());
    }
    let mut input = Input::new(data.slice(..footer), MAX_CATALOG_SOURCE);
    let mut libraries = BTreeMap::new();
    while !input.is_empty() {
        if libraries.len() == MAX_LIBRARIES {
            return Err(catalog_limit());
        }
        if input.byte()? != RDB_FUNCTION {
            return Err(bad_data());
        }
        let (name, library) = validate(input.string()?)?;
        if libraries.insert(name, library).is_some() {
            return Err(Reply::error("ERR Duplicate library in function payload"));
        }
    }
    let result = Catalog(libraries);
    result.verify()?;
    Ok(result)
}

async fn background<T: Send + 'static>(
    f: impl FnOnce() -> Checked<T> + Send + 'static,
) -> Checked<T> {
    match tokio::task::spawn_blocking(f).await {
        Ok(result) => result,
        Err(err) => {
            tracing::error!(%err, "function library worker stopped");
            Err(Reply::error("ERR Kvslate function library worker stopped"))
        }
    }
}

pub(super) async fn evaluate(
    txn: &Txn,
    tenant: u64,
    request: Request,
) -> Result<Reply, StorageError> {
    let mut catalog = Catalog::load(txn, tenant).await?;
    let reply = match request {
        Request::Load { source, replace } => {
            let (name, library) = match background(move || validate(source)).await {
                Ok(pair) => pair,
                Err(reply) => return Ok(reply),
            };
            let policy = if replace {
                RestorePolicy::Replace
            } else {
                RestorePolicy::Append
            };
            if let Err(reply) =
                catalog.merge(Catalog(BTreeMap::from([(name.clone(), library)])), policy)
            {
                return Ok(reply);
            }
            catalog.save(txn, tenant)?;
            Reply::bulk(name)
        }
        Request::Delete(name) => {
            if catalog.0.remove(&name).is_none() {
                return Ok(Reply::error("ERR Library not found"));
            }
            catalog.save(txn, tenant)?;
            Reply::Simple("OK")
        }
        Request::Flush => {
            if !catalog.0.is_empty() {
                Catalog::default().save(txn, tenant)?;
            }
            Reply::Simple("OK")
        }
        Request::List { pattern, with_code } => catalog.list(pattern, with_code),
        Request::Dump => catalog.dump(),
        Request::Restore { data, policy } => {
            let incoming = match background(move || restore(data)).await {
                Ok(incoming) => incoming,
                Err(reply) => return Ok(reply),
            };
            if incoming.0.is_empty() && (policy != RestorePolicy::Flush || catalog.0.is_empty()) {
                return Ok(Reply::Simple("OK"));
            }
            if let Err(reply) = catalog.merge(incoming, policy) {
                return Ok(reply);
            }
            catalog.save(txn, tenant)?;
            Reply::Simple("OK")
        }
        Request::Stats => catalog.stats(),
    };
    Ok(reply)
}

pub(super) async fn lookup(
    txn: &Txn,
    tenant: u64,
    name: &[u8],
) -> Result<Option<(Library, Metadata)>, StorageError> {
    let name = name.to_ascii_lowercase();
    if !valid_name(&name) {
        return Ok(None);
    }
    Ok(Catalog::load(txn, tenant)
        .await?
        .0
        .into_values()
        .find_map(|lib| {
            let meta = lib.functions.get(name.as_slice())?.clone();
            Some((lib, meta))
        }))
}
