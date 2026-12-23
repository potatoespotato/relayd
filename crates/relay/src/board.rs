//! Доска из адреса → её конфиг и сокет `kanband`. Поиск досок от cwd делает `kanban`.

use std::process::Command;

use relay_core::api::BoardRef;
use serde_json::Value;

/// `None` — от cwd такой доски не видно: демон возьмёт известную ему или откажет.
pub fn find(name: &str) -> Result<Option<BoardRef>, String> {
    let kanban = std::env::var_os("RELAY_KANBAN").unwrap_or_else(|| "kanban".into());
    let shown = kanban.to_string_lossy().into_owned();
    let out = Command::new(&kanban)
        .args(["boards", "--json"])
        .output()
        .map_err(|e| format!("{shown}: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "{shown} boards: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let boards: Vec<Value> =
        serde_json::from_slice(&out.stdout).map_err(|e| format!("{shown} boards --json: {e}"))?;
    boards
        .into_iter()
        .find(|b| b["board_id"] == name || b["title"] == name)
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| format!("{shown} boards --json: {e}"))
}
