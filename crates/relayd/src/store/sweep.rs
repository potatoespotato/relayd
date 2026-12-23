//! Работа по времени: lease, отсутствие, долгое ожидание ответа, срок хранения.

use relay_core::duration::human;
use rusqlite::{Transaction, params};

use super::{Env, Result, Store, locks, member, ms, presence};

/// Системное уведомление пользователю.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    pub summary: String,
    pub body: String,
}

impl Store {
    /// Уведомление помечается отправленным в этой же транзакции: повтора не будет и после
    /// перезапуска демона.
    pub fn sweep(&mut self, env: &Env<'_>) -> Result<Vec<Notice>> {
        let tx = self.conn.transaction()?;
        locks::expire(&tx, env)?;
        mark_absent(&tx, env)?;
        let mut notices = missing_recipients(&tx, env)?;
        notices.extend(overdue_answers(&tx, env)?);
        tx.execute(
            "DELETE FROM events WHERE created_at < ?1 AND NOT EXISTS (
               SELECT 1 FROM deliveries d
               WHERE d.event_id = events.id AND d.state IN ('new', 'taken'))",
            [env.now - ms(env.limits.retention)],
        )?;
        tx.commit()?;
        Ok(notices)
    }
}

fn mark_absent(tx: &Transaction<'_>, env: &Env<'_>) -> Result<()> {
    let candidates: Vec<(String, i64)> = tx
        .prepare_cached(
            "SELECT addr, last_seen FROM participants
             WHERE state = 'joined' AND absent_since IS NULL",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (addr, last_seen) in candidates {
        if !env.is_absent(&addr, last_seen) {
            continue;
        }
        tx.execute(
            "UPDATE participants SET absent_since = ?1 WHERE addr = ?2",
            params![env.now, addr],
        )?;
        let silent = human((env.now - last_seen) / 1000);
        presence(
            tx,
            &member(tx, &addr)?,
            &format!("отсутствует: без wait и команд {silent}"),
            env.now,
        )?;
    }
    Ok(())
}

/// Участник пропал, а входящие ждут: умер или забыл `wait`. Разбудить его может только пользователь.
fn missing_recipients(tx: &Transaction<'_>, env: &Env<'_>) -> Result<Vec<Notice>> {
    let missing: Vec<(String, i64, i64, i64)> = tx
        .prepare_cached(
            "SELECT p.addr, p.last_seen, count(*), sum(e.blocking)
             FROM participants p
             JOIN deliveries d ON d.recipient = p.addr AND d.state = 'new'
             JOIN events e ON e.id = d.event_id
             WHERE p.state = 'joined' AND p.absent_since IS NOT NULL AND p.absence_notified = 0
             GROUP BY p.addr",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut notices = Vec::new();
    for (addr, last_seen, new, blocking) in missing {
        tx.execute(
            "UPDATE participants SET absence_notified = 1 WHERE addr = ?1",
            [&addr],
        )?;
        let silent = human((env.now - last_seen) / 1000);
        notices.push(Notice {
            summary: format!("{addr} отсутствует"),
            body: format!("входящих: {new}, из них blocking: {blocking}; молчит {silent}"),
        });
    }
    Ok(notices)
}

fn overdue_answers(tx: &Transaction<'_>, env: &Env<'_>) -> Result<Vec<Notice>> {
    let overdue: Vec<(i64, String, String, i64, String)> = tx
        .prepare_cached(
            "SELECT e.id, e.from_addr, e.subject, e.created_at, group_concat(d.recipient, ', ')
             FROM events e
             JOIN deliveries d ON d.event_id = e.id AND d.state IN ('new', 'taken')
             WHERE e.blocking = 1 AND e.created_at < ?1
               AND NOT EXISTS (SELECT 1 FROM overdue_notified n WHERE n.event_id = e.id)
             GROUP BY e.id",
        )?
        .query_map([env.now - ms(env.limits.answer_after)], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut notices = Vec::new();
    for (id, from, subject, created_at, recipients) in overdue {
        tx.execute("INSERT INTO overdue_notified (event_id) VALUES (?1)", [id])?;
        let waited = human((env.now - created_at) / 1000);
        notices.push(Notice {
            summary: format!("{from} ждёт ответа {waited}"),
            body: format!("#{id} «{subject}», отвечает {recipients}"),
        });
    }
    Ok(notices)
}
