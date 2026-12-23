//! Публикация и очередь входящих (SPEC § 3.2, § 4.2).

use relay_core::api::{
    ApiError, BODY_LIMIT, Closed, DecisionRequest, ErrorKind, Holds, Item, Kind, Next, Published,
    Queue, Scope, SendRequest, Stale, Waited,
};
use relay_core::{Addr, Channel, Role};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::query::{event_columns, event_row, iso, parsed};
use super::{
    Card, Env, NewEvent, Result, Store, bad_request, joined, locks, member, ms, not_found, publish,
    reject, require_open,
};

/// Длина `subject`, который демон берёт из первой строки решения.
const SUBJECT_CHARS: usize = 100;

/// Ранг: класс, поднятый на шаг за каждые A мс ожидания (`?2` — сейчас, `?3` — A).
const RANK: &str = "max(1,
  CASE WHEN e.kind = 'lock' THEN 1 WHEN e.blocking THEN 2
       WHEN e.kind = 'assessment' THEN 4 WHEN e.kind = 'notice' THEN 5 ELSE 3 END
  - max(0, ?2 - e.created_at) / ?3)";

fn check_text(subject: &str, body: &str) -> Result<()> {
    if subject.trim().is_empty() || subject.contains('\n') {
        return bad_request("subject: нужна одна непустая строка");
    }
    if body.len() > BODY_LIMIT {
        return reject(format!(
            "body: {} байт, предел {BODY_LIMIT}; текст — в файл и --ref",
            body.len()
        ));
    }
    Ok(())
}

/// Получатели события без `to`: участники канала, кроме отправителя, по правилу роли.
fn audience(
    tx: &Transaction<'_>,
    channel: &Channel,
    from: &str,
    kind: Kind,
    cards: &[Card],
) -> Result<Vec<String>> {
    // Решение уровня доски получают и агенты названных карточек: в канал доски они не входят.
    let whole_board = kind == Kind::Decision && matches!(channel, Channel::Board { .. });
    let mut stmt = tx.prepare(
        "SELECT p.addr, p.role, p.card FROM participants p
         WHERE p.state = 'joined' AND p.addr <> ?1
           AND (EXISTS (SELECT 1 FROM members m WHERE m.channel = ?2 AND m.addr = p.addr)
             OR (?3 AND p.role = 'agent' AND p.board = ?4))
         ORDER BY p.addr",
    )?;
    let rows = stmt.query_map(
        params![from, channel.to_string(), whole_board, channel.board()],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        },
    )?;
    let mut addrs = Vec::new();
    for row in rows {
        let (addr, role, own_card) = row?;
        let receives = match role.as_str() {
            "orch" => true,
            "agent" => {
                kind == Kind::Decision && cards.iter().any(|c| Some(&c.id) == own_card.as_ref())
            }
            _ => false,
        };
        if receives {
            addrs.push(addr);
        }
    }
    Ok(addrs)
}

/// Событие, которое закрывает получатель.
struct Open {
    kind: Kind,
    channel: String,
    board: String,
    epic: Option<String>,
    card: Option<String>,
    from: String,
    subject: String,
}

/// Элемент `id` адреса, если он открыт (`taken`); иначе — отказ с причиной.
fn open_item(tx: &Transaction<'_>, addr: &str, id: i64) -> Result<Open> {
    let found = tx
        .query_row(
            "SELECT e.kind, e.channel, CAST(e.board AS TEXT), e.epic, e.card, e.from_addr, e.subject, d.state
             FROM deliveries d JOIN events e ON e.id = d.event_id
             WHERE d.event_id = ?1 AND d.recipient = ?2",
            params![id, addr],
            |r| {
                Ok((
                    Open {
                        kind: parsed(r, 0)?,
                        channel: r.get(1)?,
                        board: r.get(2)?,
                        epic: r.get(3)?,
                        card: r.get(4)?,
                        from: r.get(5)?,
                        subject: r.get(6)?,
                    },
                    r.get::<_, String>(7)?,
                ))
            },
        )
        .optional()?;
    match found {
        None => not_found(format!("события #{id} нет в очереди {addr}")),
        Some((item, state)) => match state.as_str() {
            "taken" => Ok(item),
            "new" => reject(format!("#{id} ещё не взято: relay next {addr}")),
            _ => reject(format!("#{id} у {addr} уже закрыто ({state})")),
        },
    }
}

impl Store {
    pub fn send(
        &mut self,
        req: &SendRequest,
        channel: &Channel,
        card: Option<&Card>,
        now: i64,
    ) -> Result<Published> {
        if !req.kind.needs_answer() && req.kind != Kind::Notice {
            return bad_request(format!(
                "send --kind {}: можно assessment, question, report, notice",
                req.kind
            ));
        }
        if req.blocking && !req.kind.needs_answer() {
            return bad_request(format!("--blocking: на {} не отвечают", req.kind));
        }
        check_text(&req.subject, &req.body)?;
        let to = match (channel, &req.to) {
            (Channel::Direct(addr), None) => Some(addr.to_string()),
            (Channel::Direct(addr), Some(to)) if *to != addr.to_string() => {
                return bad_request(format!("--to {to} не совпадает с каналом {channel}"));
            }
            (_, to) => to.clone(),
        };
        let tx = self.conn.transaction()?;
        joined(&tx, &req.from)?;
        require_open(&tx, channel)?;
        if let Some(id) = req.reply_to {
            let known: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM events WHERE id = ?1)",
                [id],
                |r| r.get(0),
            )?;
            if !known {
                return not_found(format!("--reply-to: события #{id} нет"));
            }
        }
        let recipients = match &to {
            Some(to) => vec![member(&tx, to)?.addr],
            None => audience(&tx, channel, &req.from, req.kind, &[])?,
        };
        // Без получателя ответа не будет никогда: отправитель должен узнать об этом сейчас.
        if recipients.is_empty() && req.kind.needs_answer() {
            return reject(format!("в {channel} нет получателя для {}", req.kind));
        }
        let event = NewEvent {
            channel: &channel.to_string(),
            board: channel.board(),
            epic: card.and_then(|c| c.epic.as_deref()).or(channel.epic()),
            card: card.map(|c| c.id.as_str()),
            cards: card.map(std::slice::from_ref).unwrap_or_default(),
            from: &req.from,
            to: to.as_deref(),
            kind: req.kind,
            scope: None,
            subject: &req.subject,
            body: &req.body,
            reference: req.reference.as_deref(),
            reply_to: req.reply_to,
            blocking: req.blocking,
            resource: None,
        };
        let id = publish(&tx, now, &event, &recipients)?;
        tx.commit()?;
        Ok(Published { id, recipients })
    }

    pub fn decision(
        &mut self,
        req: &DecisionRequest,
        channel: &Channel,
        cards: &[Card],
        now: i64,
    ) -> Result<Published> {
        let fits = match req.scope {
            Scope::Card | Scope::Epic => matches!(channel, Channel::Epic { .. }),
            Scope::Board => matches!(channel, Channel::Board { .. }),
        };
        if !fits {
            return bad_request(format!(
                "--scope {}: канал {channel} не того уровня (card, epic → epic:…, board → board:…)",
                req.scope
            ));
        }
        let line = req.body.trim().lines().next().unwrap_or_default();
        let subject = match line.char_indices().nth(SUBJECT_CHARS) {
            Some((end, _)) => format!("{}…", &line[..end]),
            None => line.to_owned(),
        };
        check_text(&subject, &req.body)?;
        let tx = self.conn.transaction()?;
        joined(&tx, &req.from)?;
        require_open(&tx, channel)?;
        let recipients = audience(&tx, channel, &req.from, Kind::Decision, cards)?;
        let event = NewEvent {
            channel: &channel.to_string(),
            board: channel.board(),
            epic: channel.epic(),
            card: None,
            cards,
            from: &req.from,
            to: None,
            kind: Kind::Decision,
            scope: Some(req.scope),
            subject: &subject,
            body: &req.body,
            reference: None,
            reply_to: None,
            blocking: false,
            resource: None,
        };
        let id = publish(&tx, now, &event, &recipients)?;
        tx.commit()?;
        Ok(Published { id, recipients })
    }

    pub fn next(&mut self, addr: &Addr, env: &Env<'_>) -> Result<Next> {
        let tx = self.conn.transaction()?;
        let next = take_next(&tx, addr, env)?;
        tx.commit()?;
        Ok(next)
    }

    pub fn ack(&mut self, addr: &Addr, id: i64, and_next: bool, env: &Env<'_>) -> Result<Closed> {
        let tx = self.conn.transaction()?;
        let item = open_item(&tx, &addr.to_string(), id)?;
        if item.kind.needs_answer() {
            return reject(format!(
                "#{id} ({}) закрывается ответом: relay answer",
                item.kind
            ));
        }
        tx.execute(
            "UPDATE deliveries SET state = 'done', closed_at = ?1
             WHERE event_id = ?2 AND recipient = ?3",
            params![env.now, id, addr.to_string()],
        )?;
        let next = and_next.then(|| take_next(&tx, addr, env)).transpose()?;
        tx.commit()?;
        Ok(Closed {
            closed: id,
            answer: None,
            next,
        })
    }

    /// Ответ уходит автору и в закрытый канал: иначе открытый элемент нечем закрыть.
    pub fn answer(
        &mut self,
        addr: &Addr,
        id: i64,
        body: &str,
        reference: Option<&str>,
        and_next: bool,
        env: &Env<'_>,
    ) -> Result<Closed> {
        let from = addr.to_string();
        let tx = self.conn.transaction()?;
        let item = open_item(&tx, &from, id)?;
        if !item.kind.needs_answer() {
            return reject(format!("#{id} ({}) ответа не ждёт: relay ack", item.kind));
        }
        let subject = format!("re: {}", item.subject);
        check_text(&subject, body)?;
        // Ответил один — у остальных получателей событие закрыто.
        tx.execute(
            "UPDATE deliveries SET state = 'done', closed_at = ?1
             WHERE event_id = ?2 AND state IN ('new', 'taken')",
            params![env.now, id],
        )?;
        let cards: Vec<Card> = item
            .card
            .iter()
            .map(|card| Card {
                id: card.clone(),
                epic: item.epic.clone(),
            })
            .collect();
        let event = NewEvent {
            channel: &item.channel,
            board: &item.board,
            epic: item.epic.as_deref(),
            card: item.card.as_deref(),
            cards: &cards,
            from: &from,
            to: Some(&item.from),
            kind: Kind::Answer,
            scope: None,
            subject: &subject,
            body,
            reference,
            reply_to: Some(id),
            blocking: false,
            resource: None,
        };
        let answer = publish(&tx, env.now, &event, std::slice::from_ref(&item.from))?;
        let next = and_next.then(|| take_next(&tx, addr, env)).transpose()?;
        tx.commit()?;
        Ok(Closed {
            closed: id,
            answer: Some(answer),
            next,
        })
    }

    /// Отправитель отзывает событие; число получателей, у которых оно было не закрыто.
    pub fn cancel(&mut self, id: i64, from: &str, now: i64) -> Result<usize> {
        let tx = self.conn.transaction()?;
        let author: Option<String> = tx
            .query_row("SELECT from_addr FROM events WHERE id = ?1", [id], |r| {
                r.get(0)
            })
            .optional()?;
        let Some(author) = author else {
            return not_found(format!("события #{id} нет"));
        };
        if author != from {
            return reject(format!("#{id} отправил {author}: отозвать может только он"));
        }
        let cancelled = tx.execute(
            "UPDATE deliveries SET state = 'cancelled', closed_at = ?1
             WHERE event_id = ?2 AND state IN ('new', 'taken')",
            params![now, id],
        )?;
        if cancelled == 0 {
            return reject(format!("#{id}: незакрытых входящих нет, отзывать нечего"));
        }
        tx.commit()?;
        Ok(cancelled)
    }

    /// Есть ли что забрать адресам: сумма `new`, верхнее по рангу, непустые адреса.
    pub fn pending(&self, addrs: &[String], env: &Env<'_>) -> Result<Option<Waited>> {
        let mut total = 0;
        let mut ready = Vec::new();
        let mut best: Option<((i64, i64, i64), Kind)> = None;
        for addr in addrs {
            let new = count_new(&self.conn, addr)?;
            let Some((id, rank, created_at, kind)) = top(&self.conn, addr, env)? else {
                continue;
            };
            total += new;
            ready.push(addr.clone());
            let key = (rank, created_at, id);
            if best.is_none_or(|(current, _)| key < current) {
                best = Some((key, kind));
            }
        }
        Ok(best.map(|(_, top)| Waited::Ready {
            new: total,
            top,
            addrs: ready,
        }))
    }
}

fn count_new(conn: &Connection, addr: &str) -> Result<i64> {
    Ok(conn
        .prepare_cached("SELECT count(*) FROM deliveries WHERE recipient = ?1 AND state = 'new'")?
        .query_row([addr], |r| r.get(0))?)
}

/// Верхнее по рангу в `new`: (id, ранг, время, вид).
fn top(conn: &Connection, addr: &str, env: &Env<'_>) -> Result<Option<(i64, i64, i64, Kind)>> {
    let sql = format!(
        "SELECT e.id, {RANK} AS rank, e.created_at, e.kind
         FROM deliveries d JOIN events e ON e.id = d.event_id
         WHERE d.recipient = ?1 AND d.state = 'new'
         ORDER BY rank, e.created_at, e.id LIMIT 1"
    );
    let step = ms(env.limits.aging_step).max(1);
    Ok(conn
        .prepare_cached(&sql)?
        .query_row(params![addr, env.now, step], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, parsed(r, 3)?))
        })
        .optional()?)
}

fn take_next(tx: &Transaction<'_>, addr: &Addr, env: &Env<'_>) -> Result<Next> {
    let name = addr.to_string();
    let open: Option<i64> = tx
        .query_row(
            "SELECT event_id FROM deliveries WHERE recipient = ?1 AND state = 'taken'",
            [&name],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = open {
        return Err(ApiError {
            kind: ErrorKind::Rejected,
            message: format!("открыт элемент #{id}: сначала answer или ack (relay show {id})"),
            open: Some(id),
        }
        .into());
    }
    let item = match top(tx, &name, env)? {
        None => None,
        Some((id, _, created_at, _)) => {
            tx.execute(
                "UPDATE deliveries SET state = 'taken', taken_at = ?1
                 WHERE event_id = ?2 AND recipient = ?3",
                params![env.now, id, name],
            )?;
            let sql = format!("SELECT {} FROM events e WHERE e.id = ?1", event_columns());
            Some(Item {
                event: tx.query_row(&sql, [id], event_row)?,
                waited: (env.now - created_at).max(0) / 1000,
            })
        }
    };
    Ok(Next {
        empty: item.is_none(),
        item,
        queue: Queue {
            new: count_new(tx, &name)?,
        },
        stale: stale(tx, addr, env)?,
    })
}

/// Отсутствующие агенты и трейны каналов оркестратора, за которыми что-то числится (§ 4.5).
fn stale(tx: &Transaction<'_>, addr: &Addr, env: &Env<'_>) -> Result<Vec<Stale>> {
    if addr.role != Role::Orch {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT p.addr, p.last_seen, {} FROM participants p
         WHERE p.role IN ('agent', 'train') AND p.state = 'joined' AND p.addr IN (
           SELECT m.addr FROM members mine JOIN members m ON m.channel = mine.channel
           WHERE mine.addr = ?1)
         ORDER BY p.addr",
        iso("p.last_seen")
    );
    let seen: Vec<(String, i64, String)> = tx
        .prepare_cached(&sql)?
        .query_map([addr.to_string()], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut out = Vec::new();
    for (addr, last_seen_ms, last_seen) in seen {
        if !env.is_absent(&addr, last_seen_ms) {
            continue;
        }
        let inbox: Vec<i64> = tx
            .prepare_cached(
                "SELECT event_id FROM deliveries
                 WHERE recipient = ?1 AND state IN ('new', 'taken') ORDER BY event_id",
            )?
            .query_map([&addr], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let locks = locks::held_by(tx, &addr)?;
        if !inbox.is_empty() || !locks.is_empty() {
            out.push(Stale {
                addr,
                last_seen,
                holds: Holds { inbox, locks },
            });
        }
    }
    Ok(out)
}
