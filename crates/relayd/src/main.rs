//! `relayd` — слушает Unix socket; второй экземпляр на том же сокете выходит с 0.

use std::fs::{File, TryLockError};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use relay_core::client::{Client, default_socket};
use relay_core::duration;
use relayd::{App, Clock, Config, Limits, router};
use tokio::net::UnixListener;

/// Сколько ждать, пока прежний демон закончит остановку.
const LOCK_TIMEOUT: Duration = Duration::from_secs(3);

/// Шина сообщений оркестраторов, агентов и merge-train: демон.
#[derive(Parser)]
#[command(name = "relayd")]
struct Args {
    /// Сокет; по умолчанию RELAY_SOCKET или $XDG_RUNTIME_DIR/relayd/relay.sock.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// База; по умолчанию ~/.local/state/relayd/relay.db.
    #[arg(long)]
    db: Option<PathBuf>,
    /// T: участник без wait и команд дольше — отсутствует.
    #[arg(long, value_parser = duration::parse, default_value = "30m")]
    absent_after: Duration,
    /// W: blocking без ответа дольше — уведомление.
    #[arg(long, value_parser = duration::parse, default_value = "30m")]
    answer_after: Duration,
    /// A: шаг старения ранга.
    #[arg(long, value_parser = duration::parse, default_value = "10m")]
    aging_step: Duration,
    /// Lease блокировки без --lease.
    #[arg(long, value_parser = duration::parse, default_value = "30m")]
    lock_lease: Duration,
    /// Срок хранения событий.
    #[arg(long, value_parser = duration::parse, default_value = "14d")]
    retention: Duration,
    /// Как часто проверять lease, отсутствие и сроки.
    #[arg(long, value_parser = duration::parse, default_value = "5s")]
    sweep_every: Duration,
    /// Команда уведомления; получает заголовок и текст.
    #[arg(long, default_value = "notify-send")]
    notify_command: String,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run(Args::parse()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("relayd: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn default_db() -> Result<PathBuf, String> {
    let state = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")))
        .ok_or("нет HOME и XDG_STATE_HOME: укажи --db")?;
    Ok(state.join("relayd").join("relay.db"))
}

fn private_dir(file: &Path) -> Result<(), String> {
    let Some(dir) = file.parent().filter(|d| !d.as_os_str().is_empty()) else {
        return Ok(());
    };
    // Права — только у папки, которую создал сам: чужую (`--db ./relay.db`) не трогать.
    if dir.is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dir)
        .and_then(|()| std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)))
        .map_err(|e| format!("{}: {e}", dir.display()))
}

/// Один демон на базу: два процесса `relay` запускают демон одновременно, а у разных окружений
/// бывает разный сокет. Замок держит процесс до выхода. `None` — на нашем сокете уже отвечает
/// другой демон; прежнему, который останавливается, даётся время выйти.
fn lock_db(db: &Path, client: &Client) -> Result<Option<File>, String> {
    let path = db.with_added_extension("lock");
    let failed = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    let file = File::create(&path).map_err(|e| failed(&e))?;
    let started = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(Some(file)),
            Err(TryLockError::Error(e)) => return Err(failed(&e)),
            Err(TryLockError::WouldBlock) if client.is_up() => return Ok(None),
            Err(TryLockError::WouldBlock) if started.elapsed() >= LOCK_TIMEOUT => {
                return Err(failed(&"базу держит другой relayd на другом сокете"));
            }
            Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(20)),
        }
    }
}

/// SIGINT или SIGTERM.
async fn shutdown() {
    use tokio::signal::unix::{SignalKind, signal};
    let interrupt = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            eprintln!("relayd: SIGINT не перехвачен: {e}");
            std::future::pending::<()>().await;
        }
    };
    match signal(SignalKind::terminate()) {
        Ok(mut term) => {
            tokio::select! {
                () = interrupt => {}
                _ = term.recv() => {}
            }
        }
        Err(e) => {
            eprintln!("relayd: SIGTERM не перехвачен ({e}), жду только SIGINT");
            interrupt.await;
        }
    }
}

async fn sweeper(app: Arc<App>, every: Duration) {
    let mut ticks = tokio::time::interval(every.max(Duration::from_millis(10)));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let app = app.clone();
        match tokio::task::spawn_blocking(move || app.sweep()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => eprintln!("relayd: проход по времени: {e}"),
            Err(e) => eprintln!("relayd: проход по времени: {e}"),
        }
    }
}

async fn run(args: Args) -> Result<(), String> {
    let socket = args.socket.unwrap_or_else(default_socket);
    let client = Client::new(&socket);
    if client.is_up() {
        eprintln!("relayd: уже работает на {}", socket.display());
        return Ok(());
    }
    let db = match args.db {
        Some(path) => path,
        None => default_db()?,
    };
    private_dir(&socket)?;
    private_dir(&db)?;
    let Some(_db_lock) = lock_db(&db, &client)? else {
        eprintln!("relayd: уже работает на {}", socket.display());
        return Ok(());
    };
    // Замок базы наш, на сокете никто не ответил: он остался от упавшего демона.
    if socket.exists() {
        std::fs::remove_file(&socket).map_err(|e| format!("{}: {e}", socket.display()))?;
    }
    let config = Config {
        limits: Limits {
            absent_after: args.absent_after,
            answer_after: args.answer_after,
            aging_step: args.aging_step,
            lock_lease: args.lock_lease,
            retention: args.retention,
        },
        notify_command: args.notify_command,
    };
    let app =
        App::open(&db, config, Clock::default()).map_err(|e| format!("{}: {e}", db.display()))?;
    let listener = UnixListener::bind(&socket).map_err(|e| format!("{}: {e}", socket.display()))?;
    let ours = socket_id(&socket);
    eprintln!("relayd: слушаю {}, база {}", socket.display(), db.display());
    tokio::spawn(sweeper(app.clone(), args.sweep_every));
    axum::serve(listener, router(app.clone()))
        .with_graceful_shutdown(async move {
            shutdown().await;
            app.close();
        })
        .await
        .map_err(|e| e.to_string())?;
    // Пока шла остановка, путь мог занять новый демон: его сокет не трогать.
    if ours.is_some() && socket_id(&socket) == ours {
        std::fs::remove_file(&socket).map_err(|e| format!("{}: {e}", socket.display()))?;
    }
    Ok(())
}

fn socket_id(path: &Path) -> Option<(u64, u64)> {
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}
