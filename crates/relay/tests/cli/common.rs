//! Шина целиком: бинарник `relay` против демона в этом процессе, с управляемыми часами.

#[path = "../../../relayd/tests/common/mod.rs"]
mod stubs;

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use relayd::{App, Clock, Config, Limits, router};
use serde_json::Value;
use tokio::runtime::Runtime;

use stubs::{Kanband, notices};
pub use stubs::{TITLE, until};

pub const MIN: Duration = Duration::from_secs(60);
pub const DAY: Duration = Duration::from_secs(86_400);

pub const ORCH: &str = "orch:1/X";
pub const A1: &str = "agent:1/c-1";
pub const A2: &str = "agent:1/c-2";

struct Daemon {
    app: Arc<App>,
    runtime: Runtime,
}

pub struct World {
    pub dir: tempfile::TempDir,
    pub kanband: Kanband,
    daemon: Option<Daemon>,
    /// Переменные окружения сверх обычных.
    env: Vec<(String, String)>,
}

/// Фоновая команда `relay …`, как под `run_in_background`; с концом теста завершается.
pub struct Background(Child);

impl Background {
    pub fn is_running(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }

    /// Дождаться выхода: код и stdout.
    pub fn finish(mut self) -> (i32, String) {
        until("фоновая команда вышла", || {
            !self.is_running()
        });
        let code = self.0.wait().unwrap().code().unwrap();
        let mut out = String::new();
        let stdout = self.0.stdout.as_mut().unwrap();
        stdout.read_to_string(&mut out).unwrap();
        (code, out)
    }

    pub fn kill(self) {
        drop(self);
    }
}

impl Drop for Background {
    fn drop(&mut self) {
        // Завершённому процессу kill ничего не делает.
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl World {
    /// Доска `b`: карточки c-1, c-2 эпика X, d-1 эпика Y, free без эпика.
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let cards = [
            ("c-1", Some("X")),
            ("c-2", Some("X")),
            ("d-1", Some("Y")),
            ("free", None),
        ];
        let kanband = Kanband::start(dir.path(), &cards);
        let mut world = Self {
            dir,
            kanband,
            daemon: None,
            env: Vec::new(),
        };
        world.start_daemon(Duration::ZERO);
        world
    }

    /// Без демона: команды запускают настоящий `relayd`. База — в `state`, `notify-send` — заглушка.
    pub fn without_daemon() -> Self {
        build_relayd();
        let mut world = Self::new();
        world.stop_daemon(true);
        world
    }

    /// Процессы `relayd`, которые запустили команды этого теста.
    pub fn spawned_daemons(&self) -> Vec<u32> {
        let socket = self.path("relay.sock").display().to_string();
        let mut pids = Vec::new();
        for entry in std::fs::read_dir("/proc").unwrap() {
            let entry = entry.unwrap();
            let Ok(pid) = entry.file_name().to_string_lossy().parse() else {
                continue;
            };
            // Процесс мог завершиться между чтением /proc и cmdline.
            let cmdline = std::fs::read(entry.path().join("cmdline")).unwrap_or_default();
            let args: Vec<&str> = cmdline
                .split(|b| *b == 0)
                .filter_map(|arg| std::str::from_utf8(arg).ok())
                .collect();
            if args[0].ends_with("relayd") && args.contains(&socket.as_str()) {
                pids.push(pid);
            }
        }
        pids
    }

    pub fn kill_spawned(&self) {
        for pid in self.spawned_daemons() {
            Command::new("kill").arg(pid.to_string()).status().unwrap();
        }
        until("запущенный relayd вышел", || {
            self.spawned_daemons().is_empty()
        });
    }

    /// Эпик X открыт, вошли оркестратор и агенты c-1, c-2.
    pub fn epic_x() -> Self {
        let world = Self::new();
        world.open_x();
        world
    }

    pub fn open_x(&self) {
        self.ok(&["channel", "open", "epic:b/X"]);
        self.ok(&["join", ORCH, "--role", "orch"]);
        self.ok(&["join", A1, "--role", "agent"]);
        self.ok(&["join", A2, "--role", "agent"]);
    }

    pub fn set_env(&mut self, key: &str, value: &str) {
        self.env.push((key.into(), value.into()));
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// `offset` — сдвиг часов нового процесса демона.
    pub fn start_daemon(&mut self, offset: Duration) {
        let clock = Clock::default();
        clock.advance(offset);
        let config = Config {
            limits: Limits::default(),
            notify_command: self.path("notify").to_str().unwrap().into(),
        };
        let app = App::open(&self.path("relay.db"), config, clock).unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let socket = self.path("relay.sock");
        let served = app.clone();
        let listener = std::os::unix::net::UnixListener::bind(socket).unwrap();
        listener.set_nonblocking(true).unwrap();
        runtime.spawn(async move {
            let listener = tokio::net::UnixListener::from_std(listener).unwrap();
            axum::serve(listener, router(served)).await.unwrap();
        });
        self.daemon = Some(Daemon { app, runtime });
    }

    /// `graceful` — ожидающие получают `closing`, иначе соединения просто рвутся.
    pub fn stop_daemon(&mut self, graceful: bool) {
        let Daemon { app, runtime } = self.daemon.take().unwrap();
        std::fs::remove_file(self.path("relay.sock")).unwrap();
        if graceful {
            app.close();
            std::thread::sleep(Duration::from_millis(50));
        }
        runtime.shutdown_timeout(Duration::from_secs(5));
        app.close();
    }

    pub fn app(&self) -> &App {
        &self.daemon.as_ref().unwrap().app
    }

    /// Прошло `by`, демон сделал проход по времени.
    pub fn pass(&self, by: Duration) {
        self.app().clock.advance(by);
        for shown in self.app().sweep().unwrap() {
            shown.join().unwrap();
        }
    }

    pub fn notices(&self) -> Vec<String> {
        notices(self.dir.path())
    }

    fn command(&self, args: &[&str]) -> Command {
        let path = std::env::var("PATH").unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_relay"));
        cmd.args(args)
            .current_dir(self.dir.path())
            .env("RELAY_SOCKET", self.path("relay.sock"))
            .env("RELAY_KANBAN", self.path("kanban"))
            .env("HOME", self.path("home"))
            .env("XDG_STATE_HOME", self.path("state"))
            .env("XDG_RUNTIME_DIR", self.path("run"))
            // Папка заглушек впереди: запущенный командой relayd найдёт там notify-send.
            .env("PATH", format!("{}:{path}", self.dir.path().display()))
            .env_remove("HC_TERMINAL_ID")
            .envs(self.env.iter().map(|(k, v)| (k, v)));
        cmd
    }

    pub fn relay(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    pub fn ok(&self, args: &[&str]) -> String {
        let out = self.relay(args);
        assert!(
            out.status.success(),
            "relay {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    pub fn json(&self, args: &[&str]) -> Value {
        let mut all = vec!["--json"];
        all.extend(args);
        serde_json::from_str(&self.ok(&all)).unwrap()
    }

    /// Код выхода и JSON ошибки из stderr.
    pub fn fails(&self, args: &[&str]) -> (i32, Value) {
        let mut all = vec!["--json"];
        all.extend(args);
        let out = self.relay(&all);
        let error = serde_json::from_slice(&out.stderr)
            .unwrap_or_else(|e| panic!("{args:?}: {e}: {}", String::from_utf8_lossy(&out.stderr)));
        (out.status.code().unwrap(), error)
    }

    /// Только код: в stderr есть ещё и предупреждение.
    pub fn fails_code(&self, args: &[&str]) -> i32 {
        self.relay(args).status.code().unwrap()
    }

    pub fn background(&self, args: &[&str]) -> Background {
        let mut cmd = self.command(args);
        cmd.stdout(Stdio::piped()).stderr(Stdio::null());
        Background(cmd.spawn().unwrap())
    }

    /// `relay wait` в фоне; вернуться, когда демон видит соединение.
    pub fn wait(&self, addrs: &[&str]) -> Background {
        let mut args = vec!["wait"];
        args.extend(addrs);
        let child = self.background(&args);
        self.until_waiting(addrs);
        child
    }

    pub fn until_waiting(&self, addrs: &[&str]) {
        until("wait открыт", || {
            addrs.iter().all(|a| self.app().is_waiting(a))
        });
    }

    /// Событие в канал эпика X; ответ — id.
    pub fn send(&self, from: &str, kind: &str, subject: &str, extra: &[&str]) -> i64 {
        let mut args = vec!["send", "--from", from, "--kind", kind, "--subject", subject];
        if !extra.contains(&"--channel") {
            args.extend(["--channel", "epic:1/X"]);
        }
        args.extend(extra);
        self.json(&args)["id"].as_i64().unwrap()
    }

    pub fn next(&self, addr: &str) -> Value {
        self.json(&["next", addr])
    }

    /// id события, которое отдал `next`.
    pub fn next_id(&self, addr: &str) -> i64 {
        self.next(addr)["id"].as_i64().unwrap()
    }

    /// Очередь адреса: (id, состояние) по возрастанию id.
    pub fn queue(&self, addr: &str) -> Vec<(i64, String)> {
        let feed = self.json(&["feed", "--addr", addr]);
        let rows = feed.as_array().unwrap().iter();
        rows.map(|e| {
            (
                e["id"].as_i64().unwrap(),
                e["state"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
    }

    /// Состояние события у получателя по `show`.
    pub fn state(&self, id: i64, addr: &str) -> String {
        let shown = self.json(&["show", &id.to_string()]);
        let deliveries = shown["deliveries"].as_array().unwrap();
        let own = deliveries.iter().find(|d| d["recipient"] == addr).unwrap();
        own["state"].as_str().unwrap().to_owned()
    }
}

impl Drop for World {
    fn drop(&mut self) {
        if let Some(daemon) = self.daemon.take() {
            daemon.app.close();
            daemon.runtime.shutdown_background();
        }
        self.kill_spawned();
    }
}

/// `relay` ищет `relayd` рядом с собой, а `cargo test -p relay` этот бинарник не собирает.
fn build_relayd() {
    static BUILT: std::sync::Once = std::sync::Once::new();
    BUILT.call_once(|| {
        let bins = Path::new(env!("CARGO_BIN_EXE_relay")).parent().unwrap();
        let mut cargo = Command::new(env!("CARGO"));
        cargo
            .args(["build", "--quiet", "--package", "relayd", "--target-dir"])
            .arg(bins.parent().unwrap())
            .current_dir(env!("CARGO_MANIFEST_DIR"));
        if bins.ends_with("release") {
            cargo.arg("--release");
        }
        assert!(cargo.status().unwrap().success());
        assert!(bins.join("relayd").is_file());
    });
}

/// Исполняемая заглушка по имени `name` в `dir` — симлинк на `notify`.
pub fn link_stub(dir: &Path, name: &str) {
    let stub = Path::new(env!("CARGO_MANIFEST_DIR")).join("../relayd/tests/bin/notify");
    std::os::unix::fs::symlink(stub, dir.join(name)).unwrap();
}
