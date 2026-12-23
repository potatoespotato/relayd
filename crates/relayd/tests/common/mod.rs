//! Заглушка `kanband` на временном сокете и заглушки команд. Формат ответов — как у настоящего
//! (kanban: `kanban-core/src/api.rs`, `kanband/src/lib.rs`, `store::EventRow`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};

pub const BOARD_ID: &str = "b";
#[allow(dead_code)] // нужен не каждому тестовому бинарнику
pub const TITLE: &str = "Demo";

#[derive(Default)]
struct Board {
    /// id → эпик.
    cards: BTreeMap<String, Option<String>>,
    events: Vec<Value>,
}

#[allow(dead_code)] // поля нужны не каждому тестовому бинарнику
pub struct Kanband {
    board: Arc<Mutex<Board>>,
    pub socket: PathBuf,
    pub config: PathBuf,
    dir: PathBuf,
}

type Shared = State<Arc<Mutex<Board>>>;

fn not_found(id: &Value) -> Response {
    let error = json!({ "kind": "not_found", "message": format!("карточка {id} не найдена") });
    (StatusCode::NOT_FOUND, Json(error)).into_response()
}

async fn task(State(board): Shared, Json(req): Json<Value>) -> Response {
    let board = board.lock().unwrap();
    match board.cards.get(req["id"].as_str().unwrap()) {
        Some(epic) => {
            Json(json!({ "id": req["id"], "status": "todo", "epic": epic })).into_response()
        }
        None => not_found(&req["id"]),
    }
}

async fn tasks(State(board): Shared, Json(req): Json<Value>) -> Json<Value> {
    let wanted = req["fields"][0][1].as_str();
    let board = board.lock().unwrap();
    let found = board.cards.iter().filter(|(_, e)| e.as_deref() == wanted);
    Json(found.map(|(id, _)| json!({ "id": id })).collect())
}

async fn dump(State(board): Shared) -> Json<Value> {
    Json(json!({ "seq": board.lock().unwrap().events.len(), "dump": {}, "times": {} }))
}

async fn events(State(board): Shared, Json(req): Json<Value>) -> Json<Value> {
    let since = req["since"].as_u64().unwrap() as usize;
    let deadline = Instant::now() + Duration::from_millis(req["timeout_ms"].as_u64().unwrap());
    loop {
        let page: Vec<Value> = board.lock().unwrap().events[since..].to_vec();
        if !page.is_empty() || Instant::now() >= deadline {
            return Json(json!({ "last_seq": since + page.len(), "events": page }));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

impl Kanband {
    /// Доска `b` в папке `dir`; там же — симлинки `notify` и `kanban` на заглушки команд.
    pub fn start(dir: &Path, cards: &[(&str, Option<&str>)]) -> Self {
        let socket = dir.join("kanband.sock");
        let config = dir.join(".kanban");
        let board = Arc::new(Mutex::new(Board {
            cards: cards
                .iter()
                .map(|(id, epic)| ((*id).to_owned(), epic.map(str::to_owned)))
                .collect(),
            events: Vec::new(),
        }));
        let app = Router::new()
            .route("/task", post(task))
            .route("/tasks", post(tasks))
            .route("/board", post(dump))
            .route("/events", post(events))
            .with_state(board.clone());
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::UnixListener::from_std(listener).unwrap();
                axum::serve(listener, app).await.unwrap();
            });
        });
        let stubs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../relayd/tests/bin");
        for (name, stub) in [
            ("notify", "notify"),
            ("notify-send", "notify"),
            ("kanban", "kanban"),
        ] {
            std::os::unix::fs::symlink(stubs.join(stub), dir.join(name)).unwrap();
        }
        let kanband = Self {
            board,
            socket,
            config,
            dir: dir.to_owned(),
        };
        kanband.show_boards(&[(BOARD_ID, TITLE)]);
        kanband
    }

    /// Что `kanban boards --json` видит от cwd: (board_id, title). Карточки у всех досок одни.
    pub fn show_boards(&self, boards: &[(&str, &str)]) {
        let boards: Vec<Value> = boards
            .iter()
            .map(|(id, title)| {
                json!({
                    "board_id": id, "title": title, "folder": self.dir, "config": self.config,
                    "socket": self.socket, "repos": {}, "fields": []
                })
            })
            .collect();
        std::fs::write(self.dir.join("boards.json"), json!(boards).to_string()).unwrap();
    }

    #[allow(dead_code)] // нужен не каждому тестовому бинарнику
    pub fn move_card(&self, card: &str, epic: &str) {
        let mut board = self.board.lock().unwrap();
        board.cards.insert(card.into(), Some(epic.into()));
    }

    /// `kanban done` или `kanban diverge`: событие смены статуса, время — сейчас.
    #[allow(dead_code)] // нужен не каждому тестовому бинарнику
    pub fn close_card(&self, card: &str, status: &str) {
        let now = std::process::Command::new("date")
            .args(["-u", "+%Y-%m-%dT%H:%M:%S.%3NZ"])
            .output()
            .unwrap();
        let at = String::from_utf8(now.stdout).unwrap();
        let mut board = self.board.lock().unwrap();
        let seq = board.events.len() + 1;
        board.events.push(json!({
            "seq": seq, "board_id": BOARD_ID, "task_id": card, "at": at.trim(), "actor": "t",
            "op": "done", "field": "status", "old": "to_merge", "new": status
        }));
    }
}

/// Строки, которые получила заглушка notify-send.
pub fn notices(dir: &Path) -> Vec<String> {
    match std::fs::read_to_string(dir.join("notify.log")) {
        Ok(text) => text.lines().map(str::to_owned).collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("notify.log: {e}"),
    }
}

/// Ждать условия не дольше 10 с.
pub fn until(what: &str, mut ready: impl FnMut() -> bool) {
    let started = Instant::now();
    while !ready() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "не дождался: {what}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}
