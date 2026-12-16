use redis::Value;

use super::namespaces::command_supported;
use super::value_hooks::{info_field, info_map};
use super::{Connection, Result};

pub(super) fn require_empty(conn: &mut Connection) -> Result<()> {
    if !command_supported(conn, "FUNCTION")? {
        return Ok(());
    }
    let libraries: Vec<Vec<Value>> = redis::cmd("FUNCTION")
        .arg("LIST")
        .query(conn)
        .map_err(|_| "FUNCTION LIST failed, so the function catalog cannot be checked")?;
    if libraries.is_empty() {
        return Ok(());
    }
    let names = libraries
        .into_iter()
        .map(|entry| {
            let name: Vec<u8> = info_field(&info_map(entry)?, "library_name")?;
            Ok(format!("b\"{}\"", name.escape_ascii()))
        })
        .collect::<Result<Vec<_>>>()?;
    Err(format!(
        "function libraries are not copied: {}. The source catalog cannot prove exact registrations and runtime behavior at the destination",
        names.join(", ")
    )
    .into())
}
