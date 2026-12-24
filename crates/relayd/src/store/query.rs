//! Выборки: `show`, `feed`, `log`, `who`.

use relay_core::api::{
    Delivery, DeliveryState, Event, EventView, FeedItem, FeedRequest, LogRequest, Participant,
};
use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, params};

use super::{Env, Result, Store, inbox, not_found};

/// Время наружу — RFC 3339, UTC.
pub(super) fn iso(column: &str) -> String {
    format!("strftime('%Y-%m-%dT%H:%M:%fZ', {column} / 1000.0, 'unixepoch')")
}

const EVENT_COLUMNS: usize = 18;

/// Колонки для `event_row`; таблица `events` — под именем `e`.
pub(super) fn event_columns() -> String {
    format!(
        "e.id, {}, e.channel, e.kind, e.from_addr, e.to_addr, e.board, e.epic, e.card,
         CASE e.kind WHEN 'decision' THEN
           (SELECT group_concat(card, char(10)) FROM event_cards WHERE event_id = e.id) END,
         e.scope, e.subject, e.body, e.ref, e.reply_to, e.blocking, e.ref_hash, {}",
        iso("e.created_at"),
        iso("e.cancelled_at")
    )
}

/// Текст колонки с CHECK в схеме → перечисление.
pub(super) fn parsed<T: std::str::FromStr<Err = String>>(
    row: &Row<'_>,
    index: usize,
) -> rusqlite::Result<T> {
    row.get::<_, String>(index)?
        .parse()
        .map_err(|e: String| rusqlite::Error::FromSqlConversionFailure(index, Type::Text, e.into()))
}

pub(super) fn event_row(row: &Row<'_>) -> rusqlite::Result<Event> {
    let cards: Option<String> = row.get(9)?;
    let scope: Option<String> = row.get(10)?;
    Ok(Event {
        id: row.get(0)?,
        created_at: row.get(1)?,
        channel: row.get(2)?,
        kind: parsed(row, 3)?,
        from: row.get(4)?,
        to: row.get(5)?,
        board: row.get(6)?,
        epic: row.get(7)?,
        card: row.get(8)?,
        cards: cards
            .map(|text| text.lines().map(str::to_owned).collect())
            .unwrap_or_default(),
        scope: scope.map(|_| parsed(row, 10)).transpose()?,
        subject: row.get(11)?,
        body: row.get(12)?,
        reference: row.get(13)?,
        ref_hash: row.get(16)?,
        ref_state: None,
        reply_to: row.get(14)?,
        blocking: row.get(15)?,
        cancelled_at: row.get(17)?,
    })
}

fn delivery_columns() -> String {
    format!(
        "d.recipient, d.state, {}, {}",
        iso("d.taken_at"),
        iso("d.closed_at")
    )
}

fn delivery_row(row: &Row<'_>, from: usize) -> rusqlite::Result<Delivery> {
    Ok(Delivery {
        recipient: row.get(from)?,
        state: parsed(row, from + 1)?,
        taken_at: row.get(from + 2)?,
        closed_at: row.get(from + 3)?,
    })
}

fn deliveries(conn: &Connection, event_id: i64) -> Result<Vec<Delivery>> {
    let sql = format!(
        "SELECT {} FROM deliveries d WHERE d.event_id = ?1 ORDER BY d.recipient",
        delivery_columns()
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let rows = stmt.query_map([event_id], |r| delivery_row(r, 0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// `<board>/<имя>` либо просто имя.
fn scoped(text: &str) -> (Option<&str>, &str) {
    match text.split_once('/') {
        Some((board, name)) => (Some(board), name),
        None => (None, text),
    }
}

impl Store {
    pub fn show(&self, id: i64) -> Result<EventView> {
        let sql = format!("SELECT {} FROM events e WHERE e.id = ?1", event_columns());
        let event = self.conn.query_row(&sql, [id], event_row).optional()?;
        match event {
            Some(event) => Ok(EventView {
                event,
                deliveries: deliveries(&self.conn, id)?,
            }),
            None => not_found(format!("события #{id} нет")),
        }
    }

    pub fn feed(&self, f: &FeedRequest) -> Result<Vec<FeedItem>> {
        let (board, card) = f.card.as_deref().map(scoped).unzip();
        let sql = format!(
            "SELECT {}, {} FROM events e JOIN deliveries d ON d.event_id = e.id
             WHERE (?1 IS NULL OR d.recipient = ?1)
               AND (?2 IS NULL OR e.from_addr = ?2)
               AND (?3 IS NULL OR d.state = ?3)
               AND (?4 IS NULL OR e.channel = ?4)
               AND (?5 IS NULL OR e.board = ?5)
               AND (?6 IS NULL OR EXISTS (
                 SELECT 1 FROM event_cards c WHERE c.event_id = e.id AND c.card = ?6))
             ORDER BY e.id, d.recipient",
            event_columns(),
            delivery_columns()
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(
            params![
                f.addr,
                f.from,
                f.state.map(DeliveryState::as_str),
                f.channel,
                board.flatten(),
                card
            ],
            |r| {
                Ok(FeedItem {
                    event: event_row(r)?,
                    delivery: delivery_row(r, EVENT_COLUMNS)?,
                })
            },
        )?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Хронология. К эпику относятся события его канала и карточек, решения о его карточках,
    /// присутствие его оркестратора и агентов. Блокировки эпику и карточке не принадлежат:
    /// их история — по ресурсу.
    pub fn log(&self, f: &LogRequest) -> Result<Vec<EventView>> {
        let (card_board, card) = f.card.as_deref().map(scoped).unzip();
        let (epic_board, epic) = f.epic.as_deref().map(scoped).unzip();
        let sql = format!(
            "SELECT {} FROM events e
             WHERE (?5 IS NULL OR e.resource = ?5)
               AND (e.kind <> 'lock' OR (?2 IS NULL AND ?4 IS NULL))
               AND (?1 IS NULL OR e.board = ?1)
               AND (?2 IS NULL OR EXISTS (
                 SELECT 1 FROM event_cards c WHERE c.event_id = e.id AND c.card = ?2))
               AND (?3 IS NULL OR e.board = ?3)
               AND (?4 IS NULL OR e.epic = ?4
                 OR e.channel IN (SELECT name FROM channels WHERE epic = ?4)
                 OR EXISTS (
                   SELECT 1 FROM event_cards c WHERE c.event_id = e.id AND c.epic = ?4))
             ORDER BY e.id",
            event_columns()
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let events = stmt.query_map(
            params![
                card_board.flatten(),
                card,
                epic_board.flatten(),
                epic,
                f.resource
            ],
            event_row,
        )?;
        events
            .map(|event| {
                let event = event?;
                let deliveries = deliveries(&self.conn, event.id)?;
                Ok(EventView { event, deliveries })
            })
            .collect()
    }

    pub fn who(
        &self,
        channel: Option<&str>,
        waiting: &dyn Fn(&str) -> bool,
        env: &Env<'_>,
    ) -> Result<Vec<Participant>> {
        let sql = format!(
            "SELECT addr, state, session, {}, last_seen FROM participants
             WHERE ?1 IS NULL OR addr IN (SELECT addr FROM members WHERE channel = ?1)
             ORDER BY addr",
            iso("last_seen")
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map([channel], |r| {
            let addr: String = r.get(0)?;
            let state: String = r.get(1)?;
            Ok(Participant {
                waiting: waiting(&addr),
                absent: state == "joined" && env.is_absent(&addr, r.get(4)?),
                addr,
                state,
                session: r.get(2)?,
                last_seen: r.get(3)?,
                held: Vec::new(),
            })
        })?;
        rows.map(|participant| {
            let mut participant = participant?;
            participant.held = inbox::held(&self.conn, &participant.addr)?;
            Ok(participant)
        })
        .collect()
    }
}
