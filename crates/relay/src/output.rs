//! Вывод для человека и агента; `--json` печатает ответ демона как есть.

use relay_core::api::{
    Acquired, Board, Closed, Delivery, Event, EventView, FeedItem, Joined, Kind, LockStatus, Next,
    Participant, Published, RefState, Stale, Waited,
};
use relay_core::duration::human;

pub fn lines<T>(items: &[T], line: impl Fn(&T) -> String) -> String {
    items.iter().map(line).collect::<Vec<_>>().join("\n")
}

/// Строка-сигнал `wait`; адреса — только если ждали несколько.
pub fn waited(w: &Waited, several: bool) -> String {
    match w {
        Waited::Ready { new, top, addrs } if several => {
            format!("inbox: {new} new, top={top} ({})", addrs.join(", "))
        }
        Waited::Ready { new, top, .. } => format!("inbox: {new} new, top={top}"),
        Waited::Replaced => "replaced".into(),
    }
}

fn head(e: &Event) -> String {
    let mut out = format!("#{} {}", e.id, e.kind);
    if e.blocking {
        out += " blocking";
    }
    if e.cancelled_at.is_some() {
        out += " отозвано";
    }
    out += &format!(" · {}", e.from);
    if let Some(to) = &e.to {
        out += &format!(" → {to}");
    }
    out += &format!(" · {}", e.channel);
    if let Some(card) = &e.card {
        out += &format!(" · card {card}");
    }
    if !e.cards.is_empty() {
        out += &format!(" · cards {}", e.cards.join(", "));
    }
    out
}

/// Тема, текст, `ref` и `reply_to`.
fn content(e: &Event) -> String {
    // Тема решения — начало его текста.
    let mut out = match e.kind {
        Kind::Decision => e.body.clone(),
        _ if e.body.is_empty() || e.body == e.subject => e.subject.clone(),
        _ => format!("{}\n\n{}", e.subject, e.body),
    };
    if let Some(reference) = &e.reference {
        out += &format!("\n\nref: {reference}");
        out += match e.ref_state {
            Some(RefState::Changed) => " (⚠ файл изменён после отправки)",
            Some(RefState::Missing) => " (⚠ файла нет)",
            None => "",
        };
    }
    if let Some(id) = e.reply_to {
        out += &format!("\nreply_to: #{id}");
    }
    out
}

fn ids(all: &[i64]) -> String {
    let all: Vec<String> = all.iter().map(|id| format!("#{id}")).collect();
    all.join(", ")
}

pub fn joined(j: &Joined) -> String {
    let mut out = format!("{} вошёл: {}", j.addr, j.channels.join(", "));
    if j.new > 0 {
        out += &format!("; входящих: {}", j.new);
    }
    out
}

fn stale(s: &Stale) -> String {
    let mut holds = Vec::new();
    if !s.holds.inbox.is_empty() {
        holds.push(format!("входящие {}", ids(&s.holds.inbox)));
    }
    if !s.holds.locks.is_empty() {
        holds.push(format!("блокировки {}", s.holds.locks.join(", ")));
    }
    format!(
        "stale: {} last_seen {}; за ним {}",
        s.addr,
        s.last_seen,
        holds.join("; ")
    )
}

pub fn next(n: &Next) -> String {
    let mut out = match &n.item {
        Some(item) => format!(
            "{} · ждёт {}\n{}\n",
            head(&item.event),
            human(item.waited),
            content(&item.event)
        ),
        None => "пусто".to_owned(),
    };
    if let Some(item) = n.item.as_ref().filter(|i| !i.decisions_after.is_empty()) {
        out += &format!(
            "\n⚠ после отправки автор получил решения {}: отчёт их не учитывает\n",
            ids(&item.decisions_after)
        );
    }
    out += &format!("\nqueue: {} new", n.queue.new);
    if !n.held.is_empty() {
        out += &format!("\nотложено: {}", ids(&n.held));
    }
    if !n.left.is_empty() {
        out += &format!("\nвышли: {}", n.left.join(", "));
    }
    for s in &n.stale {
        out += &format!("\n{}", stale(s));
    }
    out
}

pub fn closed(c: &Closed) -> String {
    match c.answer {
        Some(answer) => format!("#{} закрыто ответом #{answer}", c.closed),
        None => format!("#{} закрыто", c.closed),
    }
}

pub fn published(p: &Published) -> String {
    if p.recipients.is_empty() {
        return format!("#{} → получателей нет, только журнал", p.id);
    }
    let mut out = format!("#{} → {}", p.id, p.recipients.join(", "));
    for c in &p.crossed {
        out += &format!("\n⚠ в твоей очереди {} #{} от {}", c.kind, c.id, c.from);
    }
    out
}

fn delivery(d: &Delivery) -> String {
    let at = match (&d.closed_at, &d.taken_at) {
        (Some(at), _) | (None, Some(at)) => format!(" {at}"),
        (None, None) => String::new(),
    };
    format!("  {}: {}{at}", d.recipient, d.state)
}

pub fn view(v: &EventView) -> String {
    let mut out = format!("{} {}\n", v.event.created_at, head(&v.event));
    for line in content(&v.event).lines() {
        out += &format!("    {line}\n");
    }
    for d in &v.deliveries {
        out += &format!("{}\n", delivery(d));
    }
    out.truncate(out.trim_end().len());
    out
}

pub fn feed_line(f: &FeedItem) -> String {
    format!(
        "{} {:<9} {} · {}: {}",
        f.event.created_at,
        f.delivery.state,
        f.delivery.recipient,
        head(&f.event),
        f.event.subject
    )
}

pub fn participant(p: &Participant) -> String {
    let mut out = format!("{} {} last_seen {}", p.addr, p.state, p.last_seen);
    if p.waiting {
        out += " wait";
    }
    if p.absent {
        out += " отсутствует";
    }
    if let Some(session) = &p.session {
        out += &format!(" session {session}");
    }
    if !p.held.is_empty() {
        out += &format!(" отложено {}", ids(&p.held));
    }
    out
}

pub fn acquired(a: &Acquired) -> String {
    match a.place {
        Some(place) => format!("НЕ выдана, в очереди {place}-й: {}", lock(&a.status)),
        None if a.already => {
            let mut out = format!("уже выдана тебе: {}", lock(&a.status));
            if let Some(session) = &a.other_session {
                out += &format!(
                    "\n⚠ её взяла другая сессия, {session}: если это не твой перезапуск, под твоим \
                     адресом работает второй участник"
                );
            }
            out
        }
        None => format!("выдана: {}", lock(&a.status)),
    }
}

pub fn released(s: &LockStatus) -> String {
    format!("отпущено; сейчас: {}", lock(s))
}

pub fn boards(all: &[Board]) -> String {
    if all.is_empty() {
        return "досок нет: первый join или channel open — из папки проекта".into();
    }
    lines(all, |b| {
        let title = b.title.as_deref().unwrap_or("—");
        format!("{} {title} · {} · {}", b.id, b.board_id, b.folder.display())
    })
}

pub fn lock(s: &LockStatus) -> String {
    let mut out = match (&s.holder, &s.lease_until) {
        (Some(holder), Some(until)) => format!("{} держит {holder} до {until}", s.resource),
        _ => format!("{} свободна", s.resource),
    };
    if !s.queue.is_empty() {
        out += &format!("; очередь: {}", s.queue.join(", "));
    }
    out
}
