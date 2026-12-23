//! Запросы к `kanband`. Протокол — `kanban_core::api`: маршруты `/task`, `/tasks`, `/board`,
//! `/events` (long-poll до 30 с); доска в теле — `config` и `board_id`.

use std::time::Duration;

use relay_core::api::{ApiError, BoardRef, ErrorKind};
use relay_core::http;
use serde_json::{Value, json};

use crate::store::Card;

const TIMEOUT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_secs(25);

enum Failure {
    /// `kanband` ответил `not_found`.
    NotFound,
    Other(String),
}

fn call(board: &BoardRef, route: &str, extra: Value, timeout: Duration) -> Result<Value, Failure> {
    let other = |e: &dyn std::fmt::Display| Failure::Other(format!("kanband {route}: {e}"));
    let mut body = json!({ "config": board.config, "board_id": board.board_id });
    if let (Value::Object(body), Value::Object(extra)) = (&mut body, extra) {
        body.extend(extra);
    }
    let body = serde_json::to_vec(&body).map_err(|e| other(&e))?;
    let (status, payload) =
        http::post(&board.socket, route, &body, Some(timeout)).map_err(|e| other(&e))?;
    let reply: Value = serde_json::from_slice(&payload).map_err(|e| other(&e))?;
    match (status, reply["kind"].as_str()) {
        (200, _) => Ok(reply),
        (_, Some("not_found")) => Err(Failure::NotFound),
        _ => Err(other(&format!("HTTP {status}: {}", reply["message"]))),
    }
}

fn unavailable(message: String) -> ApiError {
    ApiError::new(
        ErrorKind::Kanban,
        format!("{message}; запустить kanband: kanban daemon ensure"),
    )
}

/// Карточка есть на доске; её эпик — поле `epic`.
pub fn card(board: &BoardRef, id: &str) -> Result<Card, ApiError> {
    match call(board, "/task", json!({ "id": id }), TIMEOUT) {
        Ok(task) => Ok(Card {
            id: id.to_owned(),
            epic: task["epic"]
                .as_str()
                .filter(|e| !e.is_empty())
                .map(str::to_owned),
        }),
        Err(Failure::NotFound) => Err(ApiError::rejected(format!("карточки {id} нет в kanband"))),
        Err(Failure::Other(e)) => Err(unavailable(e)),
    }
}

/// Эпик есть, если его несёт хотя бы одна карточка: отдельного списка эпиков у карточек нет.
pub fn require_epic(board: &BoardRef, epic: &str) -> Result<(), ApiError> {
    let filter = json!({ "fields": [["epic", epic]] });
    match call(board, "/tasks", filter, TIMEOUT) {
        Ok(tasks) if tasks.as_array().is_some_and(|t| !t.is_empty()) => Ok(()),
        Ok(_) | Err(Failure::NotFound) => Err(ApiError::rejected(format!(
            "в kanband нет карточек эпика {epic}"
        ))),
        Err(Failure::Other(e)) => Err(unavailable(e)),
    }
}

/// Курсор событий доски на сейчас.
pub fn cursor(board: &BoardRef) -> Result<i64, ApiError> {
    match call(board, "/board", json!({}), TIMEOUT) {
        Ok(dump) => dump["seq"]
            .as_i64()
            .ok_or_else(|| unavailable("kanband /board: нет seq".into())),
        Err(Failure::NotFound) => Err(ApiError::rejected(format!(
            "доски {} нет в kanband",
            board.board_id
        ))),
        Err(Failure::Other(e)) => Err(unavailable(e)),
    }
}

pub struct Page {
    /// Закрытые карточки и время закрытия.
    pub closed: Vec<(String, String)>,
    pub seq: i64,
}

/// Ждёт событий после `since`. Закрытие — `status` → `done` или `divergence`.
pub fn events(board: &BoardRef, since: i64) -> Result<Page, String> {
    let request = json!({ "since": since, "timeout_ms": POLL.as_millis() as u64 });
    let reply = match call(board, "/events", request, POLL + TIMEOUT) {
        Ok(reply) => reply,
        Err(Failure::NotFound) => return Err(format!("kanband: доски {} нет", board.board_id)),
        Err(Failure::Other(e)) => return Err(e),
    };
    let (Some(events), Some(seq)) = (reply["events"].as_array(), reply["last_seq"].as_i64()) else {
        return Err("kanband /events: ответ без events или last_seq".into());
    };
    let closed = events
        .iter()
        .filter(|e| e["field"] == "status" && (e["new"] == "done" || e["new"] == "divergence"))
        .filter_map(|e| {
            Some((
                e["task_id"].as_str()?.to_owned(),
                e["at"].as_str()?.to_owned(),
            ))
        })
        .collect();
    Ok(Page { closed, seq })
}
