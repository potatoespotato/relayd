//! Состояние демона: хранилище, часы, открытые ожидания, сигналы.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use relay_core::api::{ApiError, BoardRef, ErrorKind};
use relay_core::{Addr, Channel};
use tokio::sync::{Notify, watch};

use crate::kanband;
use crate::store::{Board, Card, Env, Limits, Notice, Store, StoreError};

/// Пауза перед повтором, если `kanband` не отвечает.
const KANBAND_RETRY: Duration = Duration::from_secs(1);

/// Системное время плюс сдвиг: тест проходит 30 минут и 14 дней без ожидания.
#[derive(Default)]
pub struct Clock {
    offset_ms: AtomicI64,
}

impl Clock {
    pub fn now(&self) -> i64 {
        let since_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        since_epoch.as_millis() as i64 + self.offset_ms.load(Ordering::SeqCst)
    }

    pub fn advance(&self, by: Duration) {
        self.offset_ms
            .fetch_add(by.as_millis() as i64, Ordering::SeqCst);
    }
}

pub struct Config {
    pub limits: Limits,
    /// Команда уведомления; аргументы — заголовок и текст.
    pub notify_command: String,
}

/// Процесс `relay wait`: одно соединение на все его адреса.
struct Slot {
    id: u64,
    started_us: i64,
    replaced: Arc<Notify>,
}

pub struct App {
    store: Mutex<Store>,
    config: Config,
    pub clock: Clock,
    started: i64,
    /// Меняется после каждой записи: ожидающие перечитывают своё.
    changed: watch::Sender<u64>,
    closing: watch::Sender<bool>,
    waits: Mutex<HashMap<String, Slot>>,
    /// Открытые `lock acquire --wait`: (ресурс, адрес) → соединения.
    lock_waits: Mutex<HashMap<(String, String), usize>>,
    next_wait: AtomicU64,
    /// Доски, за событиями которых следит поток.
    watched: Mutex<HashSet<String>>,
}

/// Паника под замком откатывает транзакцию (`Transaction::drop`), данные целы: работать дальше.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl App {
    pub fn open(db: &Path, config: Config, clock: Clock) -> Result<Arc<Self>, StoreError> {
        let store = Store::open(db)?;
        let boards = store.board_ids()?;
        let app = Arc::new(Self {
            store: Mutex::new(store),
            config,
            started: clock.now(),
            clock,
            changed: watch::channel(0).0,
            closing: watch::channel(false).0,
            waits: Mutex::default(),
            lock_waits: Mutex::default(),
            next_wait: AtomicU64::new(0),
            watched: Mutex::default(),
        });
        for board in boards {
            app.watch_board(&board);
        }
        Ok(app)
    }

    /// Демон останавливается: ожидающие получают `closing` и переподключаются к новому.
    pub fn close(&self) {
        self.closing.send_replace(true);
    }

    pub fn closing(&self) -> watch::Receiver<bool> {
        self.closing.subscribe()
    }

    pub fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn with_env<T>(&self, f: impl FnOnce(&mut Store, &Env<'_>) -> T) -> T {
        // Порядок замков: store, затем waits и lock_waits. Снимок ожиданий берётся под замком
        // хранилища: иначе блокировку можно выдать тому, кто только что закрыл ожидание.
        let mut store = lock(&self.store);
        let lock_waits: HashSet<(String, String)> =
            lock(&self.lock_waits).keys().cloned().collect();
        let mut present: HashSet<String> = lock(&self.waits).keys().cloned().collect();
        present.extend(lock_waits.iter().map(|(_, addr)| addr.clone()));
        let env = Env {
            now: self.clock.now(),
            started: self.started,
            limits: &self.config.limits,
            present: &present,
            lock_waits: &lock_waits,
        };
        f(&mut store, &env)
    }

    pub fn read<T>(
        &self,
        f: impl FnOnce(&Store, &Env<'_>) -> Result<T, StoreError>,
    ) -> Result<T, ApiError> {
        Ok(self.with_env(|store, env| f(store, env))?)
    }

    /// Отказ тоже будит ожидающих: до него операция могла снять истёкшие блокировки.
    pub fn write<T>(
        &self,
        f: impl FnOnce(&mut Store, &Env<'_>) -> Result<T, StoreError>,
    ) -> Result<T, ApiError> {
        let out = self.with_env(f);
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
        Ok(out?)
    }

    /// Команда участника: отметка пишется отдельно и остаётся, даже если команда отказала.
    pub fn touch(&self, addr: &str) -> Result<(), ApiError> {
        Ok(self.with_env(|store, env| store.touch(addr, env.now))?)
    }

    pub fn is_waiting(&self, addr: &str) -> bool {
        lock(&self.waits).contains_key(addr)
    }

    /// Занять адреса ожиданием. Прежний `wait` на любом из них заменяется целиком;
    /// `None` — заменён сам: адрес уже ждёт процесс, запущенный позже.
    pub fn open_wait(
        self: &Arc<Self>,
        addrs: &[String],
        started_us: i64,
    ) -> Option<(WaitGuard, Arc<Notify>)> {
        let mut waits = lock(&self.waits);
        let newer = |slot: &Slot| slot.started_us > started_us;
        if addrs.iter().any(|a| waits.get(a).is_some_and(newer)) {
            return None;
        }
        for addr in addrs {
            if let Some(old) = waits.remove(addr) {
                waits.retain(|_, slot| slot.id != old.id);
                old.replaced.notify_one();
            }
        }
        let id = self.next_wait.fetch_add(1, Ordering::Relaxed);
        let replaced = Arc::new(Notify::new());
        for addr in addrs {
            let slot = Slot {
                id,
                started_us,
                replaced: replaced.clone(),
            };
            waits.insert(addr.clone(), slot);
        }
        let guard = WaitGuard {
            app: self.clone(),
            id,
            addrs: addrs.to_vec(),
        };
        Some((guard, replaced))
    }

    pub fn open_lock_wait(self: &Arc<Self>, resource: &str, addr: &str) -> LockWaitGuard {
        let key = (resource.to_owned(), addr.to_owned());
        *lock(&self.lock_waits).entry(key.clone()).or_default() += 1;
        LockWaitGuard {
            app: self.clone(),
            key,
        }
    }

    /// Ожидание кончилось: `last_seen` — этот момент, а не запуск команды. Отметка до снятия
    /// ожидания: иначе между ними участник выглядел бы отсутствующим.
    fn wait_ended(&self, addr: &str) {
        if let Err(e) = self.touch(addr) {
            eprintln!("relayd: last_seen {addr}: {e}");
        }
    }

    /// Доска по `board_id` или `title`. `given` — как её видит `kanban` от папки вызова:
    /// новую проверить в `kanband`, запомнить, следить за её событиями.
    pub fn board(
        self: &Arc<Self>,
        name: &str,
        given: Option<&BoardRef>,
    ) -> Result<Board, ApiError> {
        let id = match given {
            Some(r) if r.board_id == name || r.title.as_deref() == Some(name) => r.board_id.clone(),
            Some(r) => {
                let message = format!("доска запроса — {}, в адресе — '{name}'", r.board_id);
                return Err(bad_request(message));
            }
            None => self.read(|store, _| store.board_id(name))?,
        };
        let known = self.read(|store, _| store.board(&id))?;
        let reference = match (known, given) {
            (Some(board), None) => return Ok(board),
            (Some(board), Some(r)) if board.reference == *r => return Ok(board),
            (_, Some(r)) => r,
            (None, None) => return Err(ApiError::rejected(format!("доска {id} неизвестна"))),
        };
        let seq = kanband::cursor(reference)?;
        self.write(|store, _| store.register_board(reference, seq))?;
        self.watch_board(&id);
        Ok(Board {
            reference: reference.clone(),
            seq,
        })
    }

    /// Адрес из запроса; доска — `board_id`, как бы её ни назвали.
    pub fn addr(&self, text: &str) -> Result<Addr, ApiError> {
        let addr: Addr = text.parse().map_err(bad_request)?;
        let board = self.read(|store, _| store.board_id(&addr.board))?;
        Ok(Addr { board, ..addr })
    }

    pub fn channel(&self, text: &str) -> Result<Channel, ApiError> {
        let channel: Channel = text.parse().map_err(bad_request)?;
        let board = self.read(|store, _| store.board_id(channel.board()))?;
        Ok(channel.with_board(board))
    }

    /// Фильтр `<board>/<имя>`; без доски — как есть.
    pub fn scoped(&self, text: &str) -> Result<String, ApiError> {
        match text.split_once('/') {
            Some((board, name)) => {
                let board = self.read(|store, _| store.board_id(board))?;
                Ok(format!("{board}/{name}"))
            }
            None => Ok(text.to_owned()),
        }
    }

    pub fn card(self: &Arc<Self>, board: &str, id: &str) -> Result<Card, ApiError> {
        kanband::card(&self.board(board, None)?.reference, id)
    }

    /// Поток доски: long-poll событий `kanband`, карточка закрыта → её входящие отменены.
    fn watch_board(self: &Arc<Self>, name: &str) {
        if !lock(&self.watched).insert(name.to_owned()) {
            return;
        }
        let (app, name) = (self.clone(), name.to_owned());
        std::thread::spawn(move || {
            let mut failing = false;
            while !*app.closing.borrow() {
                match app.poll_board(&name) {
                    Ok(()) => failing = false,
                    Err(e) => {
                        if !failing {
                            eprintln!("relayd: события доски {name}: {e}; повторяю");
                        }
                        failing = true;
                        std::thread::sleep(KANBAND_RETRY);
                    }
                }
            }
        });
    }

    fn poll_board(&self, name: &str) -> Result<(), String> {
        let board = self
            .read(|store, _| store.board(name))
            .map_err(|e| e.to_string())?
            .ok_or("доски нет в хранилище")?;
        let page = kanband::events(&board.reference, board.seq)?;
        if page.seq == board.seq {
            return Ok(());
        }
        self.write(|store, env| store.cards_closed(name, &page.closed, page.seq, env.now))
            .map_err(|e| e.to_string())
    }

    /// Проход по времени: lease, отсутствие, долгие ожидания, срок хранения.
    pub fn sweep(&self) -> Result<(), ApiError> {
        for notice in self.write(|store, env| store.sweep(env))? {
            self.notify(&notice);
        }
        Ok(())
    }

    /// Сбой уведомления — в лог: повтор нарушил бы «одно уведомление».
    fn notify(&self, notice: &Notice) {
        let command = &self.config.notify_command;
        let failure = match std::process::Command::new(command)
            .args([&notice.summary, &notice.body])
            .status()
        {
            Ok(status) if status.success() => return,
            Ok(status) => status.to_string(),
            Err(e) => e.to_string(),
        };
        eprintln!(
            "relayd: {command}: {failure}; не показано: {} — {}",
            notice.summary, notice.body
        );
    }
}

pub fn bad_request(message: String) -> ApiError {
    ApiError::new(ErrorKind::BadRequest, message)
}

/// Соединение `wait` открыто, пока жив этот объект: обрыв клиента роняет future обработчика.
pub struct WaitGuard {
    app: Arc<App>,
    id: u64,
    addrs: Vec<String>,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        for addr in &self.addrs {
            self.app.wait_ended(addr);
        }
        lock(&self.app.waits).retain(|_, slot| slot.id != self.id);
    }
}

pub struct LockWaitGuard {
    app: Arc<App>,
    key: (String, String),
}

impl Drop for LockWaitGuard {
    fn drop(&mut self) {
        self.app.wait_ended(&self.key.1);
        let mut waits = lock(&self.app.lock_waits);
        if let Some(open) = waits.get_mut(&self.key) {
            *open -= 1;
            if *open == 0 {
                waits.remove(&self.key);
            }
        }
    }
}
