//! Хранилище SQLite. Каждая команда — одна транзакция; пишет только демон (SPEC § 7).

mod inbox;
mod locks;
mod query;
mod schema;
mod sweep;

use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use relay_core::api::{ApiError, BoardRef, ErrorKind, Kind, Scope, ambiguous_title};
use relay_core::{Addr, Channel, Role};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

pub use locks::acquired;
use schema::MIGRATIONS;
pub use sweep::Notice;

/// `from` событий, которые пишет сам демон (`lock`).
pub const DAEMON: &str = "relayd";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("схема хранилища v{found} новее этой сборки (v{known})")]
    TooNew { found: i64, known: i64 },
    #[error(transparent)]
    Api(#[from] ApiError),
}

impl From<StoreError> for ApiError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::Api(api) => api,
            other => Self::new(ErrorKind::Internal, other.to_string()),
        }
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;

fn reject<T>(message: impl Into<String>) -> Result<T> {
    Err(ApiError::rejected(message).into())
}

fn not_found<T>(message: impl Into<String>) -> Result<T> {
    Err(ApiError::new(ErrorKind::NotFound, message).into())
}

fn bad_request<T>(message: impl Into<String>) -> Result<T> {
    Err(ApiError::new(ErrorKind::BadRequest, message).into())
}

/// Пороги SPEC § 10.
#[derive(Debug, Clone)]
pub struct Limits {
    /// T — после него участник без `wait` и команд считается отсутствующим.
    pub absent_after: Duration,
    /// W — `blocking` без ответа дольше → уведомление.
    pub answer_after: Duration,
    /// A — шаг старения ранга.
    pub aging_step: Duration,
    pub lock_lease: Duration,
    pub retention: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        let minutes = |m: u64| Duration::from_secs(m * 60);
        Self {
            absent_after: minutes(30),
            answer_after: minutes(30),
            aging_step: minutes(10),
            lock_lease: minutes(30),
            retention: minutes(14 * 24 * 60),
        }
    }
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX / 4)
}

/// Что операция знает о мире вне БД.
pub struct Env<'a> {
    pub now: i64,
    /// Запуск демона: до переподключения `wait` отсутствие от более ранней отметки не считать.
    pub started: i64,
    pub limits: &'a Limits,
    /// Адреса с открытым соединением `wait` или `lock acquire --wait`.
    pub present: &'a HashSet<String>,
    /// Открытые `lock acquire --wait`: (ресурс, адрес).
    pub lock_waits: &'a HashSet<(String, String)>,
}

impl Env<'_> {
    fn is_absent(&self, addr: &str, last_seen: i64) -> bool {
        !self.present.contains(addr)
            && self.now - last_seen.max(self.started) > ms(self.limits.absent_after)
    }
}

/// Карточка, проверенная в `kanband`.
#[derive(Debug, Clone)]
pub struct Card {
    pub id: String,
    pub epic: Option<String>,
}

pub struct Board {
    pub reference: BoardRef,
    pub seq: i64,
}

struct NewEvent<'a> {
    channel: &'a str,
    board: &'a str,
    epic: Option<&'a str>,
    card: Option<&'a str>,
    cards: &'a [Card],
    from: &'a str,
    to: Option<&'a str>,
    kind: Kind,
    scope: Option<Scope>,
    subject: &'a str,
    body: &'a str,
    reference: Option<&'a str>,
    reply_to: Option<i64>,
    blocking: bool,
    /// Только у `lock`.
    resource: Option<&'a str>,
}

/// Строка `participants`, нужная операциям.
struct Member {
    addr: String,
    board: String,
    epic: Option<String>,
    card: Option<String>,
    joined: bool,
    absent: bool,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        let mut store = Self { conn };
        store.migrate()?;
        Ok(store)
    }

    fn migrate(&mut self) -> Result<()> {
        let found: i64 = self
            .conn
            .pragma_query_value(None, "user_version", |r| r.get(0))?;
        let known = MIGRATIONS.len() as i64;
        let pending = usize::try_from(found)
            .ok()
            .and_then(|applied| MIGRATIONS.get(applied..))
            .ok_or(StoreError::TooNew { found, known })?;
        let tx = self.conn.transaction()?;
        for sql in pending {
            tx.execute_batch(sql)?;
        }
        tx.pragma_update(None, "user_version", known)?;
        tx.commit()?;
        Ok(())
    }

    /// Запомнить доску и открыть её канал: `board:` существует с первого обращения.
    /// Курсор прежнего `kanband` остаётся: закрытия карточек, ещё не прочитанные потоком доски,
    /// не теряются при смене `title`.
    pub fn register_board(&mut self, r: &BoardRef, seq: i64) -> Result<()> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO boards (board_id, title, config, socket, seq) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (board_id) DO UPDATE SET
               title = excluded.title, config = excluded.config, socket = excluded.socket,
               seq = CASE WHEN config = excluded.config AND socket = excluded.socket
                 THEN seq ELSE excluded.seq END",
            params![
                r.board_id,
                r.title,
                r.config.to_string_lossy(),
                r.socket.to_string_lossy(),
                seq
            ],
        )?;
        tx.execute(
            "INSERT INTO channels (name, board, state) VALUES (?1, ?2, 'open')
             ON CONFLICT (name) DO NOTHING",
            [&format!("board:{}", r.board_id), &r.board_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn board(&self, board_id: &str) -> Result<Option<Board>> {
        Ok(self
            .conn
            .query_row(
                "SELECT board_id, title, config, socket, seq FROM boards WHERE board_id = ?1",
                [board_id],
                |r| {
                    Ok(Board {
                        reference: BoardRef {
                            board_id: r.get(0)?,
                            title: r.get(1)?,
                            config: r.get::<_, String>(2)?.into(),
                            socket: r.get::<_, String>(3)?.into(),
                        },
                        seq: r.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    /// `board_id` доски, названной по `board_id` или `title`.
    pub fn board_id(&self, name: &str) -> Result<String> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT board_id FROM boards WHERE board_id = ?1 OR title = ?1
             ORDER BY board_id <> ?1, board_id",
        )?;
        let mut found: Vec<String> = stmt
            .query_map([name], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        match found.len() {
            0 => reject(format!(
                "доска '{name}' неизвестна: первый join или channel open — из папки проекта"
            )),
            n if n == 1 || found[0] == name => Ok(found.swap_remove(0)),
            _ => reject(ambiguous_title(name, &found)),
        }
    }

    pub fn board_ids(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare("SELECT board_id FROM boards")?;
        let ids = stmt.query_map([], |r| r.get(0))?;
        Ok(ids.collect::<rusqlite::Result<_>>()?)
    }

    /// События `kanband` до `seq` обработаны; `closed` — карточки и время их закрытия.
    ///
    /// Закрываются входящие по карточке и вся очередь её агента. Решения пользователя у
    /// прочих получателей остаются: они о нескольких карточках. Событие, опубликованное
    /// после закрытия (итог трейна), не отменяется.
    pub fn cards_closed(
        &mut self,
        board: &str,
        closed: &[(String, String)],
        seq: i64,
        now: i64,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        for (card, at) in closed {
            let agent = Addr {
                role: Role::Agent,
                board: board.to_owned(),
                name: card.clone(),
            };
            tx.execute(
                "UPDATE deliveries SET state = 'cancelled', closed_at = ?1
                 WHERE state IN ('new', 'taken')
                   AND event_id IN (
                     SELECT e.id FROM events e
                     WHERE e.created_at <= CAST(round(unixepoch(?2, 'subsec') * 1000) AS INTEGER)
                       AND e.board = ?3
                       AND (recipient = ?4 OR (e.card = ?5 AND e.kind <> 'decision')))",
                params![now, at, board, agent.to_string(), card],
            )?;
        }
        tx.execute(
            "UPDATE boards SET seq = ?1 WHERE board_id = ?2",
            params![seq, board],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn set_channel(&mut self, channel: &Channel, open: bool) -> Result<()> {
        let name = channel.to_string();
        if open {
            self.conn.execute(
                "INSERT INTO channels (name, board, epic, state) VALUES (?1, ?2, ?3, 'open')
                 ON CONFLICT (name) DO UPDATE SET state = 'open'",
                params![name, channel.board(), channel.epic()],
            )?;
            return Ok(());
        }
        let known = self.conn.execute(
            "UPDATE channels SET state = 'closed' WHERE name = ?1",
            [&name],
        )?;
        if known == 0 {
            return not_found(format!("канала {name} нет"));
        }
        Ok(())
    }

    pub fn join(
        &mut self,
        addr: &Addr,
        epic: Option<&str>,
        session: Option<&str>,
        channels: &[Channel],
        now: i64,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        let name = addr.to_string();
        let card = (addr.role == Role::Agent).then_some(addr.name.as_str());
        tx.execute(
            "INSERT INTO participants (addr, role, board, epic, card, session, state, last_seen)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'joined', ?7)
             ON CONFLICT (addr) DO UPDATE SET
               epic = excluded.epic, session = excluded.session, state = 'joined',
               last_seen = excluded.last_seen, absent_since = NULL, absence_notified = 0",
            params![
                name,
                addr.role.as_str(),
                addr.board,
                epic,
                card,
                session,
                now
            ],
        )?;
        for channel in channels {
            require_open(&tx, channel)?;
            tx.execute(
                "INSERT INTO members (channel, addr) VALUES (?1, ?2) ON CONFLICT DO NOTHING",
                [&channel.to_string(), &name],
            )?;
        }
        let subject = match session {
            Some(s) => format!("вошёл, сессия {s}"),
            None => "вошёл".to_owned(),
        };
        presence(&tx, &member(&tx, &name)?, &subject, now)?;
        tx.commit()?;
        Ok(())
    }

    /// Уход добровольный: блокировки участника отдаются сразу, очередь входящих остаётся.
    pub fn leave(&mut self, addr: &str, env: &Env<'_>) -> Result<()> {
        let tx = self.conn.transaction()?;
        let who = member(&tx, addr)?;
        locks::drop_all(&tx, &who, env)?;
        tx.execute(
            "UPDATE participants SET state = 'left', absent_since = NULL, absence_notified = 0
             WHERE addr = ?1",
            [addr],
        )?;
        presence(&tx, &who, "вышел", env.now)?;
        tx.commit()?;
        Ok(())
    }

    /// Отметка о команде участника; возвращение из отсутствия — в журнал.
    pub fn touch(&mut self, addr: &str, now: i64) -> Result<()> {
        let tx = self.conn.transaction()?;
        touch(&tx, addr, now)?;
        tx.commit()?;
        Ok(())
    }

    /// Адрес вошёл в шину и не вышел.
    pub fn require_joined(&self, addr: &str) -> Result<()> {
        joined(&self.conn, addr).map(|_| ())
    }
}

fn touch(tx: &Transaction<'_>, addr: &str, now: i64) -> Result<()> {
    let who = member(tx, addr)?;
    tx.execute(
        "UPDATE participants SET last_seen = max(last_seen, ?1), absent_since = NULL,
           absence_notified = 0 WHERE addr = ?2",
        params![now, addr],
    )?;
    if who.absent {
        presence(tx, &who, "вернулся", now)?;
    }
    Ok(())
}

fn member(conn: &Connection, addr: &str) -> Result<Member> {
    let found = conn
        .prepare_cached(
            "SELECT addr, board, epic, card, state = 'joined', absent_since IS NOT NULL
             FROM participants WHERE addr = ?1",
        )?
        .query_row([addr], |r| {
            Ok(Member {
                addr: r.get(0)?,
                board: r.get(1)?,
                epic: r.get(2)?,
                card: r.get(3)?,
                joined: r.get(4)?,
                absent: r.get(5)?,
            })
        })
        .optional()?;
    match found {
        Some(m) => Ok(m),
        None => not_found(format!("участника {addr} нет: сначала relay join")),
    }
}

fn joined(conn: &Connection, addr: &str) -> Result<Member> {
    let who = member(conn, addr)?;
    if !who.joined {
        return reject(format!("{addr} вышел из шины: сначала relay join"));
    }
    Ok(who)
}

fn require_open(conn: &Connection, channel: &Channel) -> Result<()> {
    // direct: существует неявно.
    if matches!(channel, Channel::Direct(_)) {
        return Ok(());
    }
    let state: Option<String> = conn
        .query_row(
            "SELECT state FROM channels WHERE name = ?1",
            [channel.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    match state.as_deref() {
        Some("open") => Ok(()),
        Some(_) => reject(format!("канал {channel} закрыт")),
        None => not_found(format!(
            "канала {channel} нет: relay channel open {channel}"
        )),
    }
}

/// Событие и записи очередей всех получателей; транзакция — вызывающего.
fn publish(tx: &Transaction<'_>, now: i64, e: &NewEvent<'_>, recipients: &[String]) -> Result<i64> {
    tx.execute(
        "INSERT INTO events (created_at, channel, board, epic, card, from_addr, to_addr, kind,
           scope, subject, body, ref, reply_to, blocking, resource)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![
            now,
            e.channel,
            e.board,
            e.epic,
            e.card,
            e.from,
            e.to,
            e.kind.as_str(),
            e.scope.map(Scope::as_str),
            e.subject,
            e.body,
            e.reference,
            e.reply_to,
            e.blocking,
            e.resource
        ],
    )?;
    let id = tx.last_insert_rowid();
    for card in e.cards {
        tx.execute(
            "INSERT INTO event_cards (event_id, card, epic) VALUES (?1, ?2, ?3)
             ON CONFLICT DO NOTHING",
            params![id, card.id, card.epic],
        )?;
    }
    for recipient in recipients {
        tx.execute(
            "INSERT INTO deliveries (event_id, recipient, state) VALUES (?1, ?2, 'new')",
            params![id, recipient],
        )?;
    }
    Ok(id)
}

/// Запись журнала о присутствии участника; в очереди не попадает.
fn presence(tx: &Transaction<'_>, who: &Member, subject: &str, now: i64) -> Result<()> {
    about(tx, who, Kind::Presence, subject, None, now, &[])
}

/// Событие демона об участнике: `presence` — от него, `lock` — ему.
fn about(
    tx: &Transaction<'_>,
    who: &Member,
    kind: Kind,
    subject: &str,
    resource: Option<&str>,
    now: i64,
    recipients: &[String],
) -> Result<()> {
    let cards: Vec<Card> = who
        .card
        .iter()
        .map(|id| Card {
            id: id.clone(),
            epic: who.epic.clone(),
        })
        .collect();
    let (from, to) = match kind {
        Kind::Presence => (who.addr.as_str(), None),
        _ => (DAEMON, Some(who.addr.as_str())),
    };
    let event = NewEvent {
        channel: &format!("direct:{}", who.addr),
        board: &who.board,
        epic: who.epic.as_deref(),
        card: who.card.as_deref(),
        cards: &cards,
        from,
        to,
        kind,
        scope: None,
        subject,
        body: "",
        reference: None,
        reply_to: None,
        blocking: false,
        resource,
    };
    publish(tx, now, &event, recipients)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seeded() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("r.db")).unwrap();
        store
            .conn
            .execute_batch(
                "INSERT INTO boards VALUES ('b', NULL, '/c', '/s', 0);
                 INSERT INTO participants (addr, role, board, state, last_seen)
                   VALUES ('orch:b/X', 'orch', 'b', 'joined', 0);
                 INSERT INTO events (created_at, channel, board, from_addr, kind, subject, body, blocking)
                   VALUES (0, 'epic:b/X', 'b', 'agent:b/c', 'report', 's', '', 0),
                          (0, 'epic:b/X', 'b', 'agent:b/c', 'report', 's', '', 0);
                 INSERT INTO deliveries (event_id, recipient, state, taken_at)
                   VALUES (1, 'orch:b/X', 'taken', 1), (2, 'orch:b/X', 'new', NULL);",
            )
            .unwrap();
        (dir, store)
    }

    #[test]
    fn schema_holds_one_taken_item_per_address() {
        let (_dir, store) = seeded();
        let err = store
            .conn
            .execute(
                "UPDATE deliveries SET state = 'taken', taken_at = 1 WHERE event_id = 2",
                [],
            )
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "UNIQUE constraint failed: deliveries.recipient"
        );
    }

    #[test]
    fn next_reads_through_the_inbox_index() {
        let (_dir, store) = seeded();
        let plan: String = store
            .conn
            .query_row(
                "EXPLAIN QUERY PLAN SELECT e.id FROM deliveries d JOIN events e ON e.id = d.event_id
                 WHERE d.recipient = 'orch:b/X' AND d.state = 'new'",
                [],
                |r| r.get(3),
            )
            .unwrap();
        assert!(
            plan.contains("INDEX deliveries_inbox (recipient=? AND state=?)"),
            "{plan}"
        );
    }

    #[test]
    fn database_of_a_newer_build_is_refused() {
        let (dir, store) = seeded();
        store.conn.pragma_update(None, "user_version", 99).unwrap();
        drop(store);
        let err = Store::open(&dir.path().join("r.db")).err().unwrap();
        assert!(matches!(
            err,
            StoreError::TooNew {
                found: 99,
                known: 1
            }
        ));
    }
}
