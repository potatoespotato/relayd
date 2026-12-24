//! Схема хранилища. Время — миллисекунды с эпохи: ранг и пороги считаются в SQL.

/// Миграции по порядку; `PRAGMA user_version` = число применённых.
pub const MIGRATIONS: &[&str] = &[
    r#"
-- Во всех таблицах доска — id, в том числе внутри адресов и имён каналов. board_id — ключ доски
-- в kanband, title — псевдоним на входе, может повторяться. seq — курсор kanband /events.
-- AUTOINCREMENT: id удалённой доски не достаётся новой.
CREATE TABLE boards (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  board_id TEXT NOT NULL UNIQUE,
  title TEXT,
  folder TEXT NOT NULL,
  config TEXT NOT NULL,
  socket TEXT NOT NULL,
  seq INTEGER NOT NULL
);

-- Доска приходит текстом из адреса; к числу её приводит affinity колонок board.
CREATE TABLE channels (
  name TEXT PRIMARY KEY,
  board INTEGER NOT NULL REFERENCES boards(id),
  epic TEXT,
  state TEXT NOT NULL CHECK (state IN ('open', 'closed'))
);

CREATE TABLE participants (
  addr TEXT PRIMARY KEY,
  role TEXT NOT NULL CHECK (role IN ('orch', 'agent', 'train')),
  board INTEGER NOT NULL REFERENCES boards(id),
  epic TEXT,
  card TEXT,
  session TEXT,
  state TEXT NOT NULL CHECK (state IN ('joined', 'left')),
  last_seen INTEGER NOT NULL,
  -- Начало отсутствия, записанное в журнал; NULL — участник на месте.
  absent_since INTEGER,
  -- Уведомление об этом отсутствии уже ушло.
  absence_notified INTEGER NOT NULL DEFAULT 0 CHECK (absence_notified IN (0, 1))
);

-- leave строку не удаляет: доставку отсекает participants.state, повторный join каналы возвращает.
CREATE TABLE members (
  channel TEXT NOT NULL REFERENCES channels(name),
  addr TEXT NOT NULL REFERENCES participants(addr),
  PRIMARY KEY (channel, addr)
) WITHOUT ROWID;
-- stale: каналы оркестратора.
CREATE INDEX members_addr ON members(addr);

-- AUTOINCREMENT: id монотонный и после удаления старых событий.
-- reply_to без FK: исходное событие может уйти по сроку раньше ответа.
CREATE TABLE events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  created_at INTEGER NOT NULL,
  channel TEXT NOT NULL,
  board INTEGER NOT NULL,
  epic TEXT,
  card TEXT,
  from_addr TEXT NOT NULL,
  to_addr TEXT,
  kind TEXT NOT NULL CHECK (kind IN
    ('assessment', 'question', 'answer', 'report', 'notice', 'decision', 'lock', 'presence')),
  scope TEXT CHECK (scope IN ('card', 'epic', 'board')),
  subject TEXT NOT NULL,
  body TEXT NOT NULL CHECK (length(CAST(body AS BLOB)) <= 2048),
  ref TEXT,
  reply_to INTEGER,
  blocking INTEGER NOT NULL CHECK (blocking IN (0, 1)),
  -- Ресурс блокировки: log --resource.
  resource TEXT,
  CHECK ((kind = 'decision') = (scope IS NOT NULL)),
  CHECK ((kind = 'lock') = (resource IS NOT NULL))
);
-- Удаление по сроку.
CREATE INDEX events_created ON events(created_at);
-- Долгое ожидание ответа.
CREATE INDEX events_blocking ON events(created_at) WHERE blocking = 1;

CREATE INDEX events_resource ON events(resource) WHERE resource IS NOT NULL;

-- Карточки события: одна у обычного, несколько у decision.
CREATE TABLE event_cards (
  event_id INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  card TEXT NOT NULL,
  epic TEXT,
  PRIMARY KEY (event_id, card)
) WITHOUT ROWID;
-- log --card и закрытие карточки.
CREATE INDEX event_cards_card ON event_cards(card);

CREATE TABLE deliveries (
  event_id INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  recipient TEXT NOT NULL REFERENCES participants(addr),
  state TEXT NOT NULL CHECK (state IN ('new', 'taken', 'done', 'cancelled')),
  taken_at INTEGER,
  closed_at INTEGER,
  PRIMARY KEY (event_id, recipient),
  CHECK (state <> 'taken' OR taken_at IS NOT NULL),
  CHECK ((state IN ('done', 'cancelled')) = (closed_at IS NOT NULL))
) WITHOUT ROWID;
-- Один открытый элемент на адрес.
CREATE UNIQUE INDEX deliveries_one_taken ON deliveries(recipient) WHERE state = 'taken';
-- next, wait, stale: элементы адреса в данном состоянии.
CREATE INDEX deliveries_inbox ON deliveries(recipient, state);

-- blocking-события, о долгом ожидании которых пользователь уже уведомлён.
CREATE TABLE overdue_notified (
  event_id INTEGER PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE
);

CREATE TABLE locks (
  resource TEXT PRIMARY KEY,
  holder TEXT NOT NULL REFERENCES participants(addr),
  acquired_at INTEGER NOT NULL,
  lease_until INTEGER NOT NULL,
  lease_ms INTEGER NOT NULL
);

-- Порядок очереди — id.
CREATE TABLE lock_queue (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  resource TEXT NOT NULL REFERENCES locks(resource) DEFERRABLE INITIALLY DEFERRED,
  addr TEXT NOT NULL REFERENCES participants(addr),
  lease_ms INTEGER NOT NULL,
  UNIQUE (resource, addr)
);
"#,
    r#"
-- Хеш файла ref при отправке: получатель видит, что файл с тех пор изменён.
ALTER TABLE events ADD COLUMN ref_hash TEXT;
-- Отозвано отправителем: вошедшему позже не выдаётся.
ALTER TABLE events ADD COLUMN cancelled_at INTEGER;
-- Отложено командой hold: состояние остаётся taken, но next не держит.
ALTER TABLE deliveries ADD COLUMN held_at INTEGER;
DROP INDEX deliveries_one_taken;
CREATE UNIQUE INDEX deliveries_one_taken ON deliveries(recipient)
  WHERE state = 'taken' AND held_at IS NULL;
-- Кто вышел после предыдущего next оркестратора.
ALTER TABLE participants ADD COLUMN left_at INTEGER;
ALTER TABLE participants ADD COLUMN next_at INTEGER;
-- Сессия, которой выдана блокировка: другая сессия того же адреса получает предупреждение.
ALTER TABLE locks ADD COLUMN session TEXT;
UPDATE locks SET session = (SELECT session FROM participants WHERE addr = holder);
"#,
];
