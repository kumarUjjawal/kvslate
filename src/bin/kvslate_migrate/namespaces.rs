use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use super::{
    Connection, Inventory, KEY_BUDGET, Result, connect, copy, ensure_empty, inventory, verify,
};

pub(super) const SOURCE_PASSWORD: &str = "KVSLATE_MIGRATE_SOURCE_PASSWORD";
pub(super) const TARGET_PASSWORD: &str = "KVSLATE_MIGRATE_TARGET_PASSWORD";
const SOURCE_OPERATOR_PASSWORD: &str = "KVSLATE_MIGRATE_SOURCE_OPERATOR_PASSWORD";
const TARGET_OPERATOR_PASSWORD: &str = "KVSLATE_MIGRATE_TARGET_OPERATOR_PASSWORD";
const DEFAULT_NAME: &[u8] = b"__namespace";

type Catalog = BTreeMap<Vec<u8>, Vec<u8>>;

pub(super) fn command_supported(conn: &mut Connection, name: &str) -> Result<bool> {
    let info: Vec<Option<redis::Value>> =
        redis::cmd("COMMAND").arg("INFO").arg(name).query(conn)?;
    let [command] = info.as_slice() else {
        return Err("invalid COMMAND INFO reply".into());
    };
    Ok(command.is_some())
}

fn read_catalog(conn: &mut Connection) -> Result<Catalog> {
    let flat: Vec<Vec<u8>> = redis::cmd("NAMESPACE")
        .arg("GET")
        .arg("*")
        .query(conn)
        .map_err(|_| "cannot read namespace catalog with the supplied administrator credentials")?;
    if flat.len() > 2 * 129 || !flat.len().is_multiple_of(2) {
        return Err(
            "namespace catalog exceeds the destination limit or has an invalid format".into(),
        );
    }
    let mut catalog = Catalog::new();
    let mut pairs = flat.into_iter();
    let mut default_seen = false;
    while let (Some(name), Some(token)) = (pairs.next(), pairs.next()) {
        if name == DEFAULT_NAME && !default_seen {
            default_seen = true;
            continue;
        }
        if name == DEFAULT_NAME
            || name == b"*"
            || !(1..=128).contains(&name.len())
            || !(1..=256).contains(&token.len())
            || catalog.insert(name, token).is_some()
        {
            return Err("namespace name or credential is outside the destination contract".into());
        }
    }
    if !default_seen || catalog.values().collect::<BTreeSet<_>>().len() != catalog.len() {
        return Err("invalid namespace catalog or repeated credentials".into());
    }
    Ok(catalog)
}

fn require_scope(conn: &mut Connection, name: &[u8]) -> Result<()> {
    let current: Vec<u8> = redis::cmd("NAMESPACE")
        .arg("CURRENT")
        .query(conn)
        .map_err(|_| "namespace identity could not be checked")?;
    if current != name {
        return Err("credentials selected a different namespace from the requested one".into());
    }
    Ok(())
}

fn operator(address: SocketAddr, password_env: &str) -> Result<Option<Connection>> {
    let Some(password) = std::env::var_os(password_env) else {
        return Ok(None);
    };
    let password = password
        .into_string()
        .map_err(|_| "invalid operator credential encoding")?;
    let conn = Connection::open(address, Some((Some("operator"), password.as_bytes())))?;
    Ok(Some(conn))
}

fn source_catalog(from: SocketAddr, source: &mut Connection) -> Result<Catalog> {
    if !command_supported(source, "NAMESPACE")? {
        return Ok(Catalog::new());
    }
    require_scope(source, DEFAULT_NAME)?;
    if let Some(mut admin) = operator(from, SOURCE_OPERATOR_PASSWORD)? {
        return read_catalog(&mut admin);
    }
    read_catalog(source).map_err(|_| format!(
        "source namespace catalog is unavailable or outside the destination contract. Use default administrator credentials or {SOURCE_OPERATOR_PASSWORD} for a Kvslate source"
    ).into())
}

fn scoped(address: SocketAddr, name: &[u8], token: &[u8]) -> Result<Connection> {
    let mut conn = Connection::open(address, Some((None, token)))?;
    require_scope(&mut conn, name)?;
    Ok(conn)
}

fn label(name: &[u8]) {
    println!("namespace b\"{}\"", name.escape_ascii());
}

pub(super) fn inspect(from: SocketAddr) -> Result<()> {
    let mut source = connect(from, SOURCE_PASSWORD)?;
    let namespaces = source_catalog(from, &mut source)?;
    super::functions::require_empty(&mut source)?;
    let (_, stats) = inventory(&mut source, KEY_BUDGET, |_, _, _| Ok(()))?;
    println!("{stats:?}");
    stats.require_copyable()?;
    for (name, token) in namespaces {
        label(&name);
        let mut source = scoped(from, &name, &token)?;
        super::functions::require_empty(&mut source)?;
        let (_, stats) = inventory(&mut source, KEY_BUDGET, |_, _, _| Ok(()))?;
        println!("{stats:?}");
        stats.require_copyable()?;
    }
    Ok(())
}

fn preflight(source: &mut Connection, remaining: &mut usize) -> Result<(Inventory, Duration)> {
    super::functions::require_empty(source)?;
    let started = Instant::now();
    let (baseline, stats) = inventory(source, *remaining, |_, _, _| Ok(()))?;
    let elapsed = started.elapsed();
    println!("source preflight {stats:?}");
    stats.require_copyable()?;
    *remaining -= baseline.keys().map(|key| 128 + key.len()).sum::<usize>();
    Ok((baseline, elapsed))
}

fn target_pool(
    to: SocketAddr,
    workers: usize,
    scope: Option<(&[u8], &[u8])>,
) -> Result<Vec<Connection>> {
    (0..workers)
        .map(|_| match scope {
            Some((name, token)) => scoped(to, name, token),
            None => connect(to, TARGET_PASSWORD),
        })
        .collect()
}

fn target_admin(to: SocketAddr, namespaces: &Catalog) -> Result<Option<Connection>> {
    let admin = operator(to, TARGET_OPERATOR_PASSWORD)?;
    if admin.is_none() && !namespaces.is_empty() {
        return Err(format!("source contains named namespaces and needs {TARGET_OPERATOR_PASSWORD} to read and create destination namespaces").into());
    }
    Ok(admin)
}

fn validate_target_tokens(namespaces: &Catalog) -> Result<()> {
    let default = std::env::var(TARGET_PASSWORD)
        .map_err(|_| "destination default password is required to create named namespaces")?;
    let operator = std::env::var(TARGET_OPERATOR_PASSWORD)
        .map_err(|_| "destination operator password is required to create named namespaces")?;
    if namespaces
        .values()
        .any(|token| token == default.as_bytes() || token == operator.as_bytes())
    {
        return Err(
            "a source namespace credential conflicts with a reserved destination credential".into(),
        );
    }
    Ok(())
}

pub(super) fn copy_all(from: SocketAddr, to: SocketAddr, workers: usize) -> Result<()> {
    let mut source = connect(from, SOURCE_PASSWORD)?;
    let mut remaining = KEY_BUDGET;
    let (default, preflight_time) = preflight(&mut source, &mut remaining)?;
    let namespaces = source_catalog(from, &mut source)?;
    let mut baselines = Vec::with_capacity(namespaces.len());
    for (name, token) in &namespaces {
        label(name);
        let (baseline, time) = preflight(&mut scoped(from, name, token)?, &mut remaining)?;
        baselines.push((baseline, time));
    }
    let mut admin = target_admin(to, &namespaces)?;
    let existing = match &mut admin {
        Some(admin) => read_catalog(admin)?,
        None => Catalog::new(),
    };
    if !existing
        .iter()
        .all(|(name, token)| namespaces.get(name) == Some(token))
    {
        return Err("destination namespace catalog contains a different name or credential".into());
    }
    let mut targets = target_pool(to, workers, None)?;
    ensure_empty(&mut targets[0])?;
    for (name, token) in &existing {
        ensure_empty(&mut scoped(to, name, token)?)?;
    }
    if !namespaces.is_empty() {
        validate_target_tokens(&namespaces)?;
    }
    if source_catalog(from, &mut source)? != namespaces {
        return Err("source namespace catalog changed after preflight".into());
    }
    if let Some(admin) = &mut admin {
        for (name, token) in namespaces
            .iter()
            .filter(|(name, _)| !existing.contains_key(*name))
        {
            let reply: redis::Value = redis::cmd("NAMESPACE")
                .arg("ADD")
                .arg(name)
                .arg(token)
                .query(admin)
                .map_err(|_| "destination refused to create a namespace")?;
            if reply != redis::Value::Okay {
                return Err("destination did not acknowledge creation of a namespace".into());
            }
        }
    }

    if !namespaces.is_empty() {
        label(DEFAULT_NAME);
    }
    copy(&mut source, &mut targets, &default, preflight_time)?;
    drop(targets);
    for ((name, token), (baseline, time)) in namespaces.iter().zip(baselines) {
        label(name);
        copy(
            &mut scoped(from, name, token)?,
            &mut target_pool(to, workers, Some((name, token)))?,
            &baseline,
            time,
        )?;
    }

    if source_catalog(from, &mut source)? != namespaces {
        return Err("source namespace catalog changed during copy".into());
    }
    if let Some(admin) = &mut admin
        && read_catalog(admin)? != namespaces
    {
        return Err("destination namespace catalog differs after copy".into());
    }
    Ok(())
}

pub(super) fn verify_all(from: SocketAddr, to: SocketAddr) -> Result<()> {
    let mut source = connect(from, SOURCE_PASSWORD)?;
    let mut target = connect(to, TARGET_PASSWORD)?;
    let namespaces = source_catalog(from, &mut source)?;
    let mut admin = target_admin(to, &namespaces)?;
    if let Some(admin) = &mut admin
        && read_catalog(admin)? != namespaces
    {
        return Err("source and destination namespace catalogs differ".into());
    }
    if !namespaces.is_empty() {
        label(DEFAULT_NAME);
    }
    verify(&mut source, &mut target)?;
    for (name, token) in &namespaces {
        label(name);
        verify(
            &mut scoped(from, name, token)?,
            &mut scoped(to, name, token)?,
        )?;
    }
    if !namespaces.is_empty() && source_catalog(from, &mut source)? != namespaces {
        return Err("source namespace catalog changed during verification".into());
    }
    if let Some(admin) = &mut admin
        && read_catalog(admin)? != namespaces
    {
        return Err("destination namespace catalog changed during verification".into());
    }
    Ok(())
}
