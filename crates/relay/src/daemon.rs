//! Автозапуск демона, как `kanban/src/daemon.rs`: `relayd` рядом с этим бинарником, иначе из `PATH`.

use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use relay_core::client::Client;

/// С запасом на прежний демон, который ещё останавливается и держит базу.
const START_TIMEOUT: Duration = Duration::from_secs(5);

fn relayd_binary() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("relayd")))
        .filter(|p| p.is_file())
        .unwrap_or_else(|| PathBuf::from("relayd"))
}

fn log_path() -> Result<PathBuf, String> {
    let state = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")))
        .ok_or("нет HOME и XDG_STATE_HOME")?;
    Ok(state.join("relayd").join("relayd.log"))
}

/// Демон отвечает на `/health`; если нет — запустить и ждать ответа. Запустили сразу двое —
/// лишний `relayd` выйдет сам (замок базы), отвечать будет один.
pub fn ensure(client: &Client) -> Result<(), String> {
    if client.is_up() {
        return Ok(());
    }
    let binary = relayd_binary();
    let log = log_path()?;
    let shown = log.display();
    if let Some(dir) = log.parent() {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let stderr = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log)
        .map_err(|e| format!("{shown}: {e}"))?;
    let mut command = Command::new(&binary);
    // Запросы идут через пул `spawn_blocking`: без лимита glibc держит по арене на поток.
    // Явное значение пользователя не трогаем.
    if std::env::var_os("MALLOC_ARENA_MAX").is_none() {
        command.env("MALLOC_ARENA_MAX", "2");
    }
    let mut child = command
        .arg("--socket")
        .arg(client.socket())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr)
        // Своя группа: остановка фоновой команды агента демон не задевает.
        .process_group(0)
        .spawn()
        .map_err(|e| format!("не запустился {}: {e}", binary.display()))?;
    let started = Instant::now();
    while started.elapsed() < START_TIMEOUT {
        if client.is_up() {
            return Ok(());
        }
        let exited = child
            .try_wait()
            .map_err(|e| format!("{}: {e}", binary.display()))?;
        if let Some(status) = exited.filter(|s| !s.success()) {
            return Err(format!("{}: {status}; лог: {shown}", binary.display()));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Err(format!(
        "{} не ответил за {START_TIMEOUT:?}; лог: {shown}",
        binary.display()
    ))
}
