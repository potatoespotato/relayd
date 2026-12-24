//! Протокол демона: HTTP/1.1 на Unix socket, POST + JSON на каждом маршруте.
//!
//! | Маршрут | Тело | Ответ |
//! |---|---|---|
//! | `/health` | — | `{"ok": true}` |
//! | `/channel` | `ChannelRequest` | `Done` |
//! | `/join` | `JoinRequest` | `Joined` |
//! | `/leave` | `AddrRequest` | `Done` |
//! | `/wait` | `WaitRequest` | `Waited` (держит соединение) |
//! | `/next` | `AddrRequest` | `Next` |
//! | `/ack` | `AckRequest` | `Closed` |
//! | `/hold` | `AckRequest` | `OnHold` |
//! | `/answer` | `AnswerRequest` | `Closed` |
//! | `/send` | `SendRequest` | `Published` |
//! | `/decision` | `DecisionRequest` | `Published` |
//! | `/cancel` | `IdRequest` | `Done` |
//! | `/show` | `IdRequest` | `EventView` |
//! | `/feed` | `FeedRequest` | `Vec<FeedItem>` |
//! | `/log` | `LogRequest` | `Vec<EventView>` |
//! | `/who` | `WhoRequest` | `Vec<Participant>` |
//! | `/lock/acquire` | `AcquireRequest` | `Acquired` (с `wait` держит соединение) |
//! | `/lock/renew`, `/lock/release` | `LockRequest` | `LockStatus` |
//! | `/lock/status` | `ResourceRequest` | `LockStatus` |
//!
//! `<board>` в адресах и каналах запроса — `id`, `title` или `board_id`; в ответах — `id`.
//!
//! Ошибка — статус ≠ 200 и `ApiError`.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// N из SPEC § 10, байты UTF-8.
pub const BODY_LIMIT: usize = 2048;

/// Перечисление, у которого один текст в JSON, в SQLite и в аргументах CLI.
macro_rules! text_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident = $text:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name { $(#[serde(rename = $text)] $variant),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.pad(self.as_str())
            }
        }

        impl std::str::FromStr for $name {
            type Err = String;

            fn from_str(s: &str) -> Result<Self, String> {
                match s {
                    $($text => Ok(Self::$variant),)+
                    _ => Err(format!("'{s}': ожидается {}", [$($text),+].join(", "))),
                }
            }
        }
    };
}

text_enum!(Kind {
    Assessment = "assessment",
    Question = "question",
    Answer = "answer",
    Report = "report",
    Notice = "notice",
    Decision = "decision",
    Lock = "lock",
    Presence = "presence",
});

impl Kind {
    /// Закрывается только через `answer` (SPEC § 4.2).
    pub fn needs_answer(self) -> bool {
        matches!(self, Self::Question | Self::Assessment | Self::Report)
    }
}

text_enum!(DeliveryState {
    New = "new",
    Taken = "taken",
    Done = "done",
    Cancelled = "cancelled",
});

text_enum!(
    /// Что стало с файлом `ref` после отправки.
    RefState {
        Changed = "changed",
        Missing = "missing",
    }
);

text_enum!(Scope {
    Card = "card",
    Epic = "epic",
    Board = "board",
});

/// Доска, как её отдаёт `kanban boards --json`: по ней демон ходит в `kanband`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardRef {
    pub board_id: String,
    pub title: Option<String>,
    pub folder: PathBuf,
    pub config: PathBuf,
    pub socket: PathBuf,
}

/// Доска, известная демону. `id` выдаёт демон: он стоит в адресах и каналах.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Board {
    pub id: i64,
    pub board_id: String,
    pub title: Option<String>,
    pub folder: PathBuf,
}

/// Число на месте доски — всегда `id`, даже если такой `title` есть.
pub fn is_board_number(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_digit())
}

/// Отказ, когда `title` носят несколько досок. `field` — чем их различить: CLI знает `board_id`,
/// демон — `id`.
pub fn ambiguous_title(title: &str, field: &str, found: &[String]) -> String {
    format!(
        "досок с title '{title}' несколько, укажи {field}: {}",
        found.join(", ")
    )
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ChannelRequest {
    pub channel: String,
    pub open: bool,
    pub board: Option<BoardRef>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JoinRequest {
    pub addr: String,
    pub role: String,
    pub channels: Vec<String>,
    pub card: Option<String>,
    pub session: Option<String>,
    pub board: Option<BoardRef>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Joined {
    pub addr: String,
    pub channels: Vec<String>,
    /// Входящие, которые ждут вошедшего.
    #[serde(default)]
    pub new: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AddrRequest {
    pub addr: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IdRequest {
    pub id: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CancelRequest {
    pub id: i64,
    pub from: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BoardsRequest {}

#[derive(Debug, Serialize, Deserialize)]
pub struct Done {
    pub message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WaitRequest {
    pub addrs: Vec<String>,
    /// Время запуска процесса, мкс. После перезапуска демона два `wait` одного адреса
    /// подключаются в любом порядке: остаётся запущенный позже.
    pub started_us: i64,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "result")]
pub enum Waited {
    Ready {
        new: i64,
        top: Kind,
        /// Адреса с непустой очередью.
        addrs: Vec<String>,
    },
    Replaced,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Queue {
    pub new: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Holds {
    /// Незакрытые входящие.
    pub inbox: Vec<i64>,
    pub locks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stale {
    pub addr: String,
    pub last_seen: String,
    pub holds: Holds,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub id: i64,
    pub created_at: String,
    pub channel: String,
    pub kind: Kind,
    pub from: String,
    pub to: Option<String>,
    pub board: i64,
    pub epic: Option<String>,
    pub card: Option<String>,
    /// Только у `decision`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cards: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<Scope>,
    pub subject: String,
    pub body: String,
    #[serde(rename = "ref")]
    pub reference: Option<String>,
    /// SHA-256 файла `ref` при отправке.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_hash: Option<String>,
    /// Заполняет CLI в `next` и `show`: демон чужие файлы не читает.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_state: Option<RefState>,
    pub reply_to: Option<i64>,
    pub blocking: bool,
    /// Отозвано отправителем.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_at: Option<String>,
}

/// Событие из очереди; `waited` — секунды с публикации.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Item {
    #[serde(flatten)]
    pub event: Event,
    pub waited: i64,
    /// Только у `report`: решения, которые автор получил после отправки.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions_after: Vec<i64>,
}

/// Ответ `next`: событие либо `empty: true`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Next {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub empty: bool,
    #[serde(flatten)]
    pub item: Option<Item>,
    pub queue: Queue,
    pub stale: Vec<Stale>,
    /// Отложенные командой `hold`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held: Vec<i64>,
    /// Агенты, вышедшие после предыдущего `next` оркестратора.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AckRequest {
    pub addr: String,
    pub id: i64,
    pub next: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AnswerRequest {
    pub id: i64,
    pub from: String,
    pub body: String,
    #[serde(rename = "ref")]
    pub reference: Option<String>,
    pub ref_hash: Option<String>,
    pub next: bool,
}

/// Итог `ack` и `answer`.
#[derive(Debug, Serialize, Deserialize)]
pub struct Closed {
    pub closed: i64,
    /// Опубликованный ответ (`answer`).
    pub answer: Option<i64>,
    /// Заполнено при `--next`.
    pub next: Option<Next>,
}

/// Итог `hold`.
#[derive(Debug, Serialize, Deserialize)]
pub struct OnHold {
    pub held: i64,
    /// Заполнено при `--next`.
    pub next: Option<Next>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SendRequest {
    pub from: String,
    pub channel: String,
    /// Пусто — получателей задаёт правило канала.
    #[serde(default)]
    pub to: Vec<String>,
    pub kind: Kind,
    pub subject: String,
    pub body: String,
    #[serde(rename = "ref")]
    pub reference: Option<String>,
    pub ref_hash: Option<String>,
    pub card: Option<String>,
    pub reply_to: Option<i64>,
    pub blocking: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DecisionRequest {
    pub from: String,
    pub channel: String,
    pub cards: Vec<String>,
    pub scope: Scope,
    pub body: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Published {
    pub id: i64,
    pub recipients: Vec<String>,
    /// Незакрытые события от этих получателей в очереди отправителя.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crossed: Vec<Crossed>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Crossed {
    pub id: i64,
    pub kind: Kind,
    pub from: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Delivery {
    pub recipient: String,
    pub state: DeliveryState,
    pub taken_at: Option<String>,
    pub closed_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventView {
    #[serde(flatten)]
    pub event: Event,
    pub deliveries: Vec<Delivery>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeedItem {
    #[serde(flatten)]
    pub event: Event,
    #[serde(flatten)]
    pub delivery: Delivery,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct FeedRequest {
    pub addr: Option<String>,
    pub from: Option<String>,
    pub state: Option<DeliveryState>,
    pub channel: Option<String>,
    /// Имя карточки либо `<board>/<имя>`.
    pub card: Option<String>,
}

/// `card` и `epic` — имя либо `<board>/<имя>`.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct LogRequest {
    pub card: Option<String>,
    pub epic: Option<String>,
    pub resource: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WhoRequest {
    pub channel: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Participant {
    pub addr: String,
    /// `joined` или `left`.
    pub state: String,
    pub session: Option<String>,
    pub last_seen: String,
    /// Открыт ли `relay wait`.
    pub waiting: bool,
    pub absent: bool,
    /// Отложенные командой `hold`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held: Vec<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AcquireRequest {
    pub resource: String,
    pub holder: String,
    pub wait: bool,
    pub lease_ms: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LockRequest {
    pub resource: String,
    pub holder: String,
    /// Только для `renew`; без него — срок, с которым блокировка взята.
    pub lease_ms: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResourceRequest {
    pub resource: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LockStatus {
    pub resource: String,
    pub holder: Option<String>,
    pub acquired_at: Option<String>,
    pub lease_until: Option<String>,
    pub queue: Vec<String>,
}

/// Итог `lock acquire`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Acquired {
    pub granted: bool,
    /// Адрес держал блокировку и до этого вызова.
    pub already: bool,
    /// Блокировку этого адреса взяла другая сессия: она и названа.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub other_session: Option<String>,
    /// Место в очереди с 1, если не выдана.
    pub place: Option<usize>,
    #[serde(flatten)]
    pub status: LockStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// Запрос понятен, но правила шины его не допускают: exit 2.
    Rejected,
    NotFound,
    BadRequest,
    /// `kanband` не ответил: карточку проверить нечем.
    Kanban,
    /// Демон останавливается: блокирующий вызов надо повторить.
    Closing,
    Internal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[error("{message}")]
pub struct ApiError {
    pub kind: ErrorKind,
    pub message: String,
    /// Открытый элемент, из-за которого отказал `next`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open: Option<i64>,
}

impl ApiError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            open: None,
        }
    }

    pub fn rejected(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Rejected, message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_next_has_the_shape_of_the_spec() {
        let next = Next {
            empty: true,
            item: None,
            queue: Queue { new: 0 },
            stale: vec![],
            held: vec![],
            left: vec![],
        };
        let text = serde_json::to_string(&next).unwrap();
        assert_eq!(text, r#"{"empty":true,"queue":{"new":0},"stale":[]}"#);
        assert_eq!(serde_json::from_str::<Next>(&text).unwrap(), next);
    }
}
