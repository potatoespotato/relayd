//! Блокировки ресурсов (SPEC § 4.6).

use relay_core::api::{Acquired, Kind, LockStatus};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::query::iso;
use super::{Env, Member, Result, Store, about, joined, member, ms, reject};

impl Store {
    /// Взять или встать в очередь. Повтор с тем же сроком ничего не меняет: `--wait` повторяет
    /// вызов после переподключения. Другой явный срок применяется: держателю — от сейчас.
    pub fn acquire(
        &mut self,
        resource: &str,
        addr: &str,
        lease_ms: Option<i64>,
        env: &Env<'_>,
    ) -> Result<Acquired> {
        let tx = self.conn.transaction()?;
        let who = joined(&tx, addr)?;
        expire(&tx, env)?;
        let lease = lease_ms.unwrap_or(ms(env.limits.lock_lease));
        let current = holder(&tx, resource)?;
        let already = current.as_deref() == Some(addr);
        let other_session = if already {
            other_session(&tx, resource)?
        } else {
            None
        };
        match current {
            None => {
                grant(&tx, resource, addr, lease, env)?;
                lock_event(&tx, &who, "взята", resource, env, false)?;
            }
            Some(_) if already => {
                tx.execute(
                    "UPDATE locks SET lease_ms = ?1, lease_until = ?2 + ?1
                     WHERE resource = ?3 AND lease_ms <> ?1",
                    params![lease_ms, env.now, resource],
                )?;
            }
            Some(_) => {
                tx.execute(
                    "INSERT INTO lock_queue (resource, addr, lease_ms) VALUES (?1, ?2, ?3)
                     ON CONFLICT (resource, addr) DO UPDATE SET lease_ms = coalesce(?4, lease_ms)",
                    params![resource, addr, lease, lease_ms],
                )?;
            }
        }
        let status = status(&tx, resource)?;
        tx.commit()?;
        Ok(Acquired {
            already,
            other_session,
            ..acquired(status, addr)
        })
    }

    pub fn renew(
        &mut self,
        resource: &str,
        addr: &str,
        lease_ms: Option<i64>,
        env: &Env<'_>,
    ) -> Result<LockStatus> {
        let tx = self.conn.transaction()?;
        expire(&tx, env)?;
        let renewed = tx.execute(
            "UPDATE locks SET lease_ms = coalesce(?1, lease_ms),
               lease_until = ?2 + coalesce(?1, lease_ms)
             WHERE resource = ?3 AND holder = ?4",
            params![lease_ms, env.now, resource, addr],
        )?;
        let status = status(&tx, resource)?;
        // Commit до отказа: истёкшие lease уже перешли следующим.
        tx.commit()?;
        if renewed == 0 {
            return reject(not_holder(&status, addr));
        }
        Ok(status)
    }

    /// Держатель освобождает блокировку, ожидающий выходит из очереди.
    pub fn release(&mut self, resource: &str, addr: &str, env: &Env<'_>) -> Result<LockStatus> {
        let tx = self.conn.transaction()?;
        let who = member(&tx, addr)?;
        expire(&tx, env)?;
        let released = if holder(&tx, resource)?.as_deref() == Some(addr) {
            give_up(&tx, resource, &who, env)?;
            true
        } else {
            tx.execute(
                "DELETE FROM lock_queue WHERE resource = ?1 AND addr = ?2",
                [resource, addr],
            )? > 0
        };
        let status = status(&tx, resource)?;
        tx.commit()?;
        if !released {
            return reject(not_holder(&status, addr));
        }
        Ok(status)
    }

    pub fn lock_status(&self, resource: &str) -> Result<LockStatus> {
        status(&self.conn, resource)
    }
}

pub fn acquired(status: LockStatus, addr: &str) -> Acquired {
    Acquired {
        granted: status.holder.as_deref() == Some(addr),
        already: false,
        other_session: None,
        place: status.queue.iter().position(|a| a == addr).map(|i| i + 1),
        status,
    }
}

/// Строка истории ресурса; `deliver` — ещё и во входящие участника.
fn lock_event(
    tx: &Transaction<'_>,
    who: &Member,
    what: &str,
    resource: &str,
    env: &Env<'_>,
    deliver: bool,
) -> Result<()> {
    let recipients = if deliver {
        std::slice::from_ref(&who.addr)
    } else {
        &[]
    };
    let subject = format!("{what}: {resource}");
    about(
        tx,
        who,
        Kind::Lock,
        &subject,
        Some(resource),
        env.now,
        recipients,
    )
}

fn not_holder(status: &LockStatus, addr: &str) -> String {
    match &status.holder {
        Some(holder) => format!("{}: держит {holder}, не {addr}", status.resource),
        None => format!("{}: блокировка свободна", status.resource),
    }
}

fn holder(conn: &Connection, resource: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT holder FROM locks WHERE resource = ?1",
            [resource],
            |r| r.get(0),
        )
        .optional()?)
}

/// Сессия, взявшая блокировку, если под адресом держателя теперь другая: это перезапуск либо
/// второй участник с тем же адресом. Отличить их демон не может, поэтому только сообщает.
fn other_session(conn: &Connection, resource: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT l.session FROM locks l JOIN participants p ON p.addr = l.holder
             WHERE l.resource = ?1 AND l.session <> p.session",
            [resource],
            |r| r.get(0),
        )
        .optional()?)
}

fn status(conn: &Connection, resource: &str) -> Result<LockStatus> {
    let held = conn
        .query_row(
            &format!(
                "SELECT holder, {}, {} FROM locks WHERE resource = ?1",
                iso("acquired_at"),
                iso("lease_until")
            ),
            [resource],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (holder, acquired_at, lease_until) = held.unwrap_or_default();
    let mut stmt = conn.prepare("SELECT addr FROM lock_queue WHERE resource = ?1 ORDER BY id")?;
    let queue = stmt
        .query_map([resource], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(LockStatus {
        resource: resource.to_owned(),
        holder,
        acquired_at,
        lease_until,
        queue,
    })
}

fn grant(
    tx: &Transaction<'_>,
    resource: &str,
    addr: &str,
    lease_ms: i64,
    env: &Env<'_>,
) -> Result<()> {
    tx.execute(
        "INSERT INTO locks (resource, holder, acquired_at, lease_until, lease_ms, session)
         VALUES (?1, ?2, ?3, ?3 + ?4, ?4, (SELECT session FROM participants WHERE addr = ?2))",
        params![resource, addr, env.now, lease_ms],
    )?;
    Ok(())
}

/// Снять блокировку с держателя и выдать первому в очереди.
fn pass_on(tx: &Transaction<'_>, resource: &str, env: &Env<'_>) -> Result<()> {
    tx.execute("DELETE FROM locks WHERE resource = ?1", [resource])?;
    let next: Option<(i64, String, i64)> = tx
        .query_row(
            "SELECT id, addr, lease_ms FROM lock_queue WHERE resource = ?1 ORDER BY id LIMIT 1",
            [resource],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((id, addr, lease)) = next else {
        return Ok(());
    };
    tx.execute("DELETE FROM lock_queue WHERE id = ?1", [id])?;
    grant(tx, resource, &addr, lease, env)?;
    // Ожидающему в `--wait` сигнал — выход его команды.
    let waiting = env
        .lock_waits
        .contains(&(resource.to_owned(), addr.clone()));
    lock_event(tx, &member(tx, &addr)?, "выдана", resource, env, !waiting)?;
    Ok(())
}

fn give_up(tx: &Transaction<'_>, resource: &str, who: &Member, env: &Env<'_>) -> Result<()> {
    lock_event(tx, who, "освобождена", resource, env, false)?;
    pass_on(tx, resource, env)
}

pub(super) fn held_by(conn: &Connection, addr: &str) -> Result<Vec<String>> {
    let mut stmt =
        conn.prepare_cached("SELECT resource FROM locks WHERE holder = ?1 ORDER BY resource")?;
    let rows = stmt.query_map([addr], |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn drop_all(tx: &Transaction<'_>, who: &Member, env: &Env<'_>) -> Result<()> {
    tx.execute("DELETE FROM lock_queue WHERE addr = ?1", [&who.addr])?;
    for resource in held_by(tx, &who.addr)? {
        give_up(tx, &resource, who, env)?;
    }
    Ok(())
}

/// Истёкшие lease: держателю — «утрачена», блокировка — следующему.
pub(super) fn expire(tx: &Transaction<'_>, env: &Env<'_>) -> Result<usize> {
    let expired: Vec<(String, String)> = tx
        .prepare_cached(
            "SELECT resource, holder FROM locks WHERE lease_until <= ?1 ORDER BY lease_until",
        )?
        .query_map([env.now], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (resource, holder) in &expired {
        lock_event(
            tx,
            &member(tx, holder)?,
            "утрачена по lease",
            resource,
            env,
            true,
        )?;
        pass_on(tx, resource, env)?;
    }
    Ok(expired.len())
}
