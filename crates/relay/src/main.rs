//! `relay` — CLI шины. Всё делает демон `relayd`; контракт — SPEC § 6.

mod board;
mod daemon;
mod output;
mod reference;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use board::Boards;
use clap::{Args, Parser, Subcommand};
use relay_core::api::{
    AckRequest, AcquireRequest, Acquired, AddrRequest, AnswerRequest, Board, BoardsRequest,
    CancelRequest, ChannelRequest, Closed, DecisionRequest, DeliveryState, Done, ErrorKind,
    EventView, FeedItem, FeedRequest, IdRequest, JoinRequest, Joined, Kind, LockRequest,
    LockStatus, LogRequest, Next, OnHold, Participant, Published, ResourceRequest, Scope,
    SendRequest, WaitRequest, Waited, WhoRequest,
};
use relay_core::client::{Client, ClientError, default_socket};
use relay_core::{Addr, Channel, duration};
use serde::Serialize;
use serde_json::json;

const REJECTED: u8 = 2;
const REPLACED: u8 = 3;

/// Шина сообщений оркестраторов, агентов и merge-train: CLI демона relayd.
///
/// <board> в адресах и каналах — id, title или board_id доски; вывод всегда с id (relay boards).
#[derive(Parser)]
#[command(name = "relay")]
struct Cli {
    /// Вывод JSON; ошибка — JSON в stderr.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Доски, известные демону: id, title, board_id, папка.
    Boards,
    /// Канал эпика: открыть при старте, закрыть в конце.
    Channel {
        #[command(subcommand)]
        action: ChannelAction,
    },
    /// Войти в шину; повторный вход той же сессией или новой сохраняет очередь.
    Join {
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        addr: String,
        /// orch, agent или train.
        #[arg(long)]
        role: String,
        /// Каналы сверх каналов роли.
        #[arg(long = "channel")]
        channels: Vec<String>,
        /// Карточка агента; должна совпадать с адресом.
        #[arg(long)]
        card: Option<String>,
        /// Метка сессии для who: id сессии или терминала.
        #[arg(long)]
        session: Option<String>,
    },
    /// Выйти из шины; блокировки освобождаются, очередь остаётся.
    Leave {
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        addr: String,
    },
    /// Ждать непустой очереди (под run_in_background). Exit 3 — заменён другим wait.
    Wait {
        /// Свои адреса: у агента группы — по одному на карточку.
        #[arg(required = true)]
        addrs: Vec<String>,
        /// Сколько переподключаться к недоступному демону.
        #[arg(long, env = "RELAY_RECONNECT_FOR", value_parser = duration::parse, default_value = "10m", hide = true)]
        reconnect_for: Duration,
    },
    /// Взять верхнее по рангу событие.
    Next {
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        addr: String,
    },
    /// Закрыть notice, answer, decision, lock.
    Ack {
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        addr: String,
        /// Событие, взятое через next.
        id: i64,
        /// Сразу взять следующее.
        #[arg(long)]
        next: bool,
    },
    /// Отложить question, assessment, report до ответа пользователя; закрыть потом через answer.
    Hold {
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        addr: String,
        /// Событие, взятое через next.
        id: i64,
        /// Сразу взять следующее.
        #[arg(long)]
        next: bool,
    },
    /// Ответить на question, assessment, report и закрыть его.
    Answer {
        /// Событие, взятое через next.
        id: i64,
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        #[arg(long)]
        from: String,
        /// Текст до 2 КБ; длиннее — в файл и --ref.
        #[arg(long)]
        body: String,
        /// Файл с подробностями.
        #[arg(long = "ref")]
        reference: Option<PathBuf>,
        /// Сразу взять следующее.
        #[arg(long)]
        next: bool,
    },
    /// Опубликовать assessment, question, report или notice.
    Send {
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        #[arg(long)]
        from: String,
        /// epic:<board>/<epic>, board:<board> или direct:<адрес>.
        #[arg(long)]
        channel: String,
        /// Адресаты, в том числе другие агенты; без них — оркестраторы канала. Ответ одного
        /// закрывает вопрос у всех.
        #[arg(long, num_args = 1..)]
        to: Vec<String>,
        /// assessment, question, report или notice.
        #[arg(long)]
        kind: Kind,
        /// Тема, одна строка.
        #[arg(long)]
        subject: String,
        /// Текст до 2 КБ; длиннее — в файл и --ref.
        #[arg(long, default_value = "")]
        body: String,
        /// Файл с подробностями.
        #[arg(long = "ref")]
        reference: Option<PathBuf>,
        /// Карточка, о которой событие.
        #[arg(long)]
        card: Option<String>,
        /// id события, к которому это относится.
        #[arg(long)]
        reply_to: Option<i64>,
        /// Отправитель ждёт ответа и не работает.
        #[arg(long)]
        blocking: bool,
    },
    /// Отозвать своё событие; чужое — отказ.
    Cancel {
        id: i64,
        /// Свой адрес: orch:<board>/<epic>, agent:<board>/<card>, train:<board>/<n>.
        #[arg(long)]
        from: String,
    },
    /// Опубликовать решение пользователя; --from — оркестратор, который его получил.
    Decision {
        /// Адрес оркестратора.
        #[arg(long)]
        from: String,
        /// epic:<board>/<epic>; при --scope board — board:<board>.
        #[arg(long)]
        channel: String,
        /// Карточки, агенты которых получат решение.
        #[arg(long, num_args = 1.., required = true)]
        cards: Vec<String>,
        /// card, epic или board.
        #[arg(long)]
        scope: Scope,
        /// Текст решения до 2 КБ.
        #[arg(long)]
        body: String,
    },
    /// Событие и состояние у каждого получателя.
    Show { id: i64 },
    /// Очереди получателей, только чтение.
    Feed {
        /// Получатель.
        #[arg(long)]
        addr: Option<String>,
        /// Отправитель.
        #[arg(long)]
        from: Option<String>,
        /// new, taken, done или cancelled.
        #[arg(long)]
        state: Option<DeliveryState>,
        /// epic:<board>/<epic>, board:<board> или direct:<адрес>.
        #[arg(long)]
        channel: Option<String>,
        /// Карточка: <имя> или <board>/<имя>.
        #[arg(long)]
        card: Option<String>,
    },
    /// Блокировки ресурсов.
    Lock {
        #[command(subcommand)]
        action: LockAction,
    },
    /// Участники, last_seen, открыт ли wait.
    Who {
        /// Только участники канала.
        #[arg(long)]
        channel: Option<String>,
    },
    /// Хронология; имя карточки или эпика можно уточнить: <board>/<имя>.
    Log {
        /// События карточки.
        #[arg(long)]
        card: Option<String>,
        /// События эпика.
        #[arg(long)]
        epic: Option<String>,
        /// История блокировок ресурса; в --card и --epic блокировок нет.
        #[arg(long)]
        resource: Option<String>,
    },
}

#[derive(Subcommand)]
enum ChannelAction {
    /// Открыть epic:<board>/<epic>.
    Open { channel: String },
    /// Закрыть: новых событий не будет, ответы на открытые проходят.
    Close { channel: String },
}

#[derive(Args)]
struct Held {
    /// Имя ресурса: repo:relayd/main; ресурс доски — board:<board>/merge-train.
    resource: String,
    /// Свой адрес.
    #[arg(long)]
    holder: String,
}

#[derive(Subcommand)]
enum LockAction {
    /// Взять или встать в очередь; exit 2 — не выдана, адрес в очереди.
    Acquire {
        #[command(flatten)]
        held: Held,
        /// Ждать выдачи (под run_in_background).
        #[arg(long)]
        wait: bool,
        /// Срок, например 10m; по умолчанию — срок демона (30m).
        #[arg(long, value_parser = duration::parse)]
        lease: Option<Duration>,
        #[arg(long, env = "RELAY_RECONNECT_FOR", value_parser = duration::parse, default_value = "10m", hide = true)]
        reconnect_for: Duration,
    },
    /// Освободить или выйти из очереди.
    Release {
        #[command(flatten)]
        held: Held,
    },
    /// Продлить lease.
    Renew {
        #[command(flatten)]
        held: Held,
        /// Новый срок от сейчас; без него — прежний.
        #[arg(long, value_parser = duration::parse)]
        lease: Option<Duration>,
    },
    /// Держатель и очередь.
    Status { resource: String },
}

/// Ошибка до демона (доска, путь) или от него.
enum Failure {
    Local(String),
    Client(ClientError),
}

impl From<ClientError> for Failure {
    fn from(e: ClientError) -> Self {
        Self::Client(e)
    }
}

impl From<String> for Failure {
    fn from(e: String) -> Self {
        Self::Local(e)
    }
}

type Outcome = Result<ExitCode, Failure>;

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(e) => {
            // Код 2 у clap занят отказом шины (SPEC § 6): ошибка в аргументах — 1.
            let code = if e.use_stderr() { 1 } else { 0 };
            if code != 0 && std::env::args_os().any(|arg| arg == "--json") {
                let text = e.render().to_string();
                let text = text.trim().trim_start_matches("error: ");
                eprintln!("{}", json!({ "error": text, "open": null }));
            } else if let Err(io) = e.print() {
                eprintln!("error: {io}");
            }
            return ExitCode::from(code);
        }
    };
    let json = cli.json;
    match run(cli) {
        Ok(code) => code,
        Err(failure) => report(&failure, json),
    }
}

fn report(failure: &Failure, as_json: bool) -> ExitCode {
    let (message, open, rejected) = match failure {
        Failure::Local(message) => (message.clone(), None, false),
        Failure::Client(ClientError::Api(api)) => (
            api.message.clone(),
            api.open,
            api.kind == ErrorKind::Rejected,
        ),
        Failure::Client(other) => (other.to_string(), None, false),
    };
    if as_json {
        eprintln!("{}", json!({ "error": message, "open": open }));
    } else {
        eprintln!("error: {message}");
    }
    ExitCode::from(if rejected { REJECTED } else { 1 })
}

struct Ctx {
    client: Client,
    boards: Boards,
    json: bool,
}

impl Ctx {
    /// Необязательный аргумент с доской внутри.
    fn named(
        &self,
        text: Option<String>,
        translate: impl Fn(&Boards, &str) -> Result<String, Failure>,
    ) -> Result<Option<String>, Failure> {
        text.map(|t| translate(&self.boards, &t)).transpose()
    }

    fn print<T: Serialize>(&self, value: &T, human: impl FnOnce(&T) -> String) -> Outcome {
        let text = if self.json {
            serde_json::to_string(value).map_err(|e| e.to_string())?
        } else {
            human(value)
        };
        if !text.is_empty() {
            println!("{text}");
        }
        Ok(ExitCode::SUCCESS)
    }

    fn call<Req: Serialize, Resp: Serialize + serde::de::DeserializeOwned>(
        &self,
        route: &str,
        request: &Req,
        human: impl FnOnce(&Resp) -> String,
    ) -> Outcome {
        self.print(&self.client.call(route, request)?, human)
    }

    /// `ack` и `answer`: с `--next` вывод — как у `next`.
    fn close<Req: Serialize>(&self, route: &str, request: &Req) -> Outcome {
        let closed: Closed = self.client.call(route, request)?;
        match closed.next {
            Some(next) => self.print_next(next),
            None => self.print(&closed, output::closed),
        }
    }

    fn print_next(&self, mut next: Next) -> Outcome {
        if let Some(item) = &mut next.item {
            reference::check(&mut item.event);
        }
        self.print(&next, output::next)
    }
}

/// Получатель читает `ref` из своей папки: путь нужен абсолютный.
fn absolute(path: Option<PathBuf>) -> Result<Option<String>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    let full = std::path::absolute(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    match full.into_os_string().into_string() {
        Ok(text) => Ok(Some(text)),
        Err(raw) => Err(format!("--ref: путь не UTF-8: {}", raw.to_string_lossy())),
    }
}

fn millis(d: Option<Duration>) -> Option<u64> {
    // duration::parse не пропускает больше i64::MAX / 4 миллисекунд.
    d.map(|d| d.as_millis() as u64)
}

fn started_us() -> Result<i64, String> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| format!("часы: {e}"))?;
    i64::try_from(now.as_micros()).map_err(|e| format!("часы: {e}"))
}

fn run(cli: Cli) -> Outcome {
    let ctx = Ctx {
        client: Client::new(default_socket()),
        boards: Boards::default(),
        json: cli.json,
    };
    // Только в начале команды: `wait`, потерявший демон, ждёт его возвращения, а не запускает
    // сам — остановка может быть намеренной (обновление, systemd).
    daemon::ensure(&ctx.client)?;
    match cli.cmd {
        Cmd::Boards => ctx.call("/boards", &BoardsRequest {}, |all: &Vec<Board>| {
            output::boards(all)
        }),
        Cmd::Channel { action } => {
            let (channel, open) = match action {
                ChannelAction::Open { channel } => (channel, true),
                ChannelAction::Close { channel } => (channel, false),
            };
            let parsed: Channel = channel.parse()?;
            let board = if open {
                ctx.boards.find(parsed.board())?
            } else {
                None
            };
            let request = ChannelRequest {
                channel: ctx.boards.channel(&channel)?,
                open,
                board,
            };
            ctx.call("/channel", &request, |d: &Done| d.message.clone())
        }
        Cmd::Join {
            addr,
            role,
            channels,
            card,
            session,
        } => {
            let parsed: Addr = addr.parse()?;
            let translated = channels.iter().map(|c| ctx.boards.channel(c));
            let request = JoinRequest {
                board: ctx.boards.find(&parsed.board)?,
                addr: ctx.boards.addr(&addr)?,
                role,
                channels: translated.collect::<Result<_, _>>()?,
                card,
                session,
            };
            ctx.call("/join", &request, |j: &Joined| output::joined(j))
        }
        Cmd::Leave { addr } => {
            let addr = ctx.boards.addr(&addr)?;
            ctx.call("/leave", &AddrRequest { addr }, |d: &Done| {
                d.message.clone()
            })
        }
        Cmd::Wait {
            addrs,
            reconnect_for,
        } => {
            let translated = addrs.iter().map(|a| ctx.boards.addr(a));
            let request = WaitRequest {
                addrs: translated.collect::<Result<_, _>>()?,
                started_us: started_us()?,
            };
            let waited: Waited = ctx.client.call_blocking("/wait", &request, reconnect_for)?;
            if waited == Waited::Replaced {
                eprintln!("wait заменён другим wait на том же адресе");
                return Ok(ExitCode::from(REPLACED));
            }
            let several = request.addrs.len() > 1;
            ctx.print(&waited, |w| output::waited(w, several))
        }
        Cmd::Next { addr } => {
            let addr = ctx.boards.addr(&addr)?;
            ctx.print_next(ctx.client.call("/next", &AddrRequest { addr })?)
        }
        Cmd::Ack { addr, id, next } => {
            let addr = ctx.boards.addr(&addr)?;
            ctx.close("/ack", &AckRequest { addr, id, next })
        }
        Cmd::Hold { addr, id, next } => {
            let addr = ctx.boards.addr(&addr)?;
            let held: OnHold = ctx.client.call("/hold", &AckRequest { addr, id, next })?;
            match held.next {
                Some(next) => ctx.print_next(next),
                None => ctx.print(&held, |h| format!("#{} отложено", h.held)),
            }
        }
        Cmd::Answer {
            id,
            from,
            body,
            reference,
            next,
        } => {
            let reference = absolute(reference)?;
            let request = AnswerRequest {
                id,
                from: ctx.boards.addr(&from)?,
                body,
                ref_hash: reference.as_deref().and_then(reference::hash),
                reference,
                next,
            };
            ctx.close("/answer", &request)
        }
        Cmd::Send {
            from,
            channel,
            to,
            kind,
            subject,
            body,
            reference,
            card,
            reply_to,
            blocking,
        } => {
            let reference = absolute(reference)?;
            let request = SendRequest {
                from: ctx.boards.addr(&from)?,
                channel: ctx.boards.channel(&channel)?,
                to: to
                    .iter()
                    .map(|addr| ctx.boards.addr(addr))
                    .collect::<Result<_, _>>()?,
                kind,
                subject,
                body,
                ref_hash: reference.as_deref().and_then(reference::hash),
                reference,
                card,
                reply_to,
                blocking,
            };
            ctx.call("/send", &request, |p: &Published| output::published(p))
        }
        Cmd::Cancel { id, from } => {
            let from = ctx.boards.addr(&from)?;
            ctx.call("/cancel", &CancelRequest { id, from }, |d: &Done| {
                d.message.clone()
            })
        }
        Cmd::Decision {
            from,
            channel,
            cards,
            scope,
            body,
        } => {
            let request = DecisionRequest {
                from: ctx.boards.addr(&from)?,
                channel: ctx.boards.channel(&channel)?,
                cards,
                scope,
                body,
            };
            ctx.call("/decision", &request, |p: &Published| output::published(p))
        }
        Cmd::Show { id } => {
            let mut view: EventView = ctx.client.call("/show", &IdRequest { id })?;
            reference::check(&mut view.event);
            ctx.print(&view, output::view)
        }
        Cmd::Feed {
            addr,
            from,
            state,
            channel,
            card,
        } => {
            // relayd — отправитель событий lock, не адрес.
            let sender = |boards: &Boards, from: &str| match from {
                "relayd" => Ok(from.to_owned()),
                _ => boards.addr(from),
            };
            let request = FeedRequest {
                addr: ctx.named(addr, Boards::addr)?,
                from: ctx.named(from, sender)?,
                state,
                channel: ctx.named(channel, Boards::channel)?,
                card: ctx.named(card, Boards::scoped)?,
            };
            ctx.call("/feed", &request, |items: &Vec<FeedItem>| {
                output::lines(items, output::feed_line)
            })
        }
        Cmd::Lock { action } => lock(&ctx, action),
        Cmd::Who { channel } => {
            let channel = ctx.named(channel, Boards::channel)?;
            ctx.call("/who", &WhoRequest { channel }, |all: &Vec<Participant>| {
                output::lines(all, output::participant)
            })
        }
        Cmd::Log {
            card,
            epic,
            resource,
        } => {
            let request = LogRequest {
                card: ctx.named(card, Boards::scoped)?,
                epic: ctx.named(epic, Boards::scoped)?,
                resource: ctx.named(resource, Boards::resource)?,
            };
            ctx.call("/log", &request, |all: &Vec<EventView>| {
                output::lines(all, output::view)
            })
        }
    }
}

fn lock(ctx: &Ctx, action: LockAction) -> Outcome {
    let (held, lease, release) = match action {
        LockAction::Acquire {
            held,
            wait,
            lease,
            reconnect_for,
        } => {
            let request = AcquireRequest {
                resource: ctx.boards.resource(&held.resource)?,
                holder: ctx.boards.addr(&held.holder)?,
                wait,
                lease_ms: millis(lease),
            };
            let state: Acquired = if wait {
                ctx.client
                    .call_blocking("/lock/acquire", &request, reconnect_for)?
            } else {
                ctx.client.call("/lock/acquire", &request)?
            };
            ctx.print(&state, output::acquired)?;
            // Код успеха без блокировки прошёл бы в `relay lock acquire … && работа`.
            return Ok(ExitCode::from(if state.granted { 0 } else { REJECTED }));
        }
        LockAction::Status { resource } => {
            let resource = ctx.boards.resource(&resource)?;
            let request = ResourceRequest { resource };
            return ctx.call("/lock/status", &request, |s: &LockStatus| output::lock(s));
        }
        LockAction::Release { held } => (held, None, true),
        LockAction::Renew { held, lease } => (held, lease, false),
    };
    let request = LockRequest {
        resource: ctx.boards.resource(&held.resource)?,
        holder: ctx.boards.addr(&held.holder)?,
        lease_ms: millis(lease),
    };
    if release {
        return ctx.call("/lock/release", &request, |s: &LockStatus| {
            output::released(s)
        });
    }
    ctx.call("/lock/renew", &request, |s: &LockStatus| output::lock(s))
}
