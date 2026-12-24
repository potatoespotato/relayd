//! `relayd` — единственный писатель и маршрутизатор шины. Протокол — `relay_core::api`.

mod kanband;
pub mod state;
pub mod store;

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use relay_core::api::{
    AckRequest, AcquireRequest, Acquired, AddrRequest, AnswerRequest, ApiError, Board,
    BoardsRequest, CancelRequest, ChannelRequest, Closed, DecisionRequest, Done, ErrorKind,
    EventView, FeedItem, FeedRequest, IdRequest, JoinRequest, Joined, LockRequest, LockStatus,
    LogRequest, Next, OnHold, Participant, Published, ResourceRequest, SendRequest, WaitRequest,
    Waited, WhoRequest,
};
use relay_core::{Addr, Channel, Role};
use serde_json::json;

use state::bad_request;
pub use state::{App, Clock, Config};
pub use store::Limits;

struct Failure(ApiError);

impl From<ApiError> for Failure {
    fn from(e: ApiError) -> Self {
        Self(e)
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status = match self.0.kind {
            ErrorKind::NotFound => StatusCode::NOT_FOUND,
            ErrorKind::Rejected => StatusCode::UNPROCESSABLE_ENTITY,
            ErrorKind::BadRequest => StatusCode::BAD_REQUEST,
            ErrorKind::Kanban => StatusCode::BAD_GATEWAY,
            ErrorKind::Closing => StatusCode::SERVICE_UNAVAILABLE,
            ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(self.0)).into_response()
    }
}

type Reply<T> = Result<Json<T>, Failure>;

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/health", post(|| async { Json(json!({ "ok": true })) }))
        .route("/boards", post(boards))
        .route("/channel", post(channel))
        .route("/join", post(join))
        .route("/leave", post(leave))
        .route("/wait", post(wait))
        .route("/next", post(next))
        .route("/ack", post(ack))
        .route("/hold", post(hold))
        .route("/answer", post(answer))
        .route("/send", post(send))
        .route("/decision", post(decision))
        .route("/cancel", post(cancel))
        .route("/show", post(show))
        .route("/feed", post(feed))
        .route("/log", post(log))
        .route("/who", post(who))
        .route("/lock/acquire", post(acquire))
        .route("/lock/renew", post(renew))
        .route("/lock/release", post(release))
        .route("/lock/status", post(lock_status))
        .with_state(app)
}

/// SQLite и `kanband` блокируют поток: вне async.
async fn blocking<T: Send + 'static>(
    app: &Arc<App>,
    f: impl FnOnce(&Arc<App>) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    let app = app.clone();
    tokio::task::spawn_blocking(move || f(&app))
        .await
        .map_err(|e| ApiError::new(ErrorKind::Internal, e.to_string()))?
}

async fn reply<T: Send + 'static>(
    app: &Arc<App>,
    f: impl FnOnce(&Arc<App>) -> Result<T, ApiError> + Send + 'static,
) -> Reply<T> {
    Ok(Json(blocking(app, f).await?))
}

fn lease(ms: Option<u64>) -> Result<Option<i64>, ApiError> {
    match ms {
        Some(0) => Err(bad_request("--lease: нужен срок больше нуля".into())),
        Some(ms) => i64::try_from(ms)
            .ok()
            .filter(|ms| *ms <= i64::MAX / 4)
            .map(Some)
            .ok_or_else(|| bad_request("--lease слишком велик".into())),
        None => Ok(None),
    }
}

async fn channel(State(app): State<Arc<App>>, Json(req): Json<ChannelRequest>) -> Reply<Done> {
    reply(&app, move |app| {
        let channel: Channel = req.channel.parse().map_err(bad_request)?;
        if let Channel::Direct(_) = channel {
            return Err(bad_request(format!("{channel} существует неявно")));
        }
        let board = app.board(channel.board(), req.board.as_ref())?;
        if let (true, Channel::Epic { epic, .. }) = (req.open, &channel) {
            kanband::require_epic(&board.reference, epic)?;
        }
        let channel = channel.with_board(board.id);
        app.write(|store, _| store.set_channel(&channel, req.open))?;
        let state = if req.open {
            "открыт"
        } else {
            "закрыт"
        };
        Ok(Done {
            message: format!("{channel} {state}"),
        })
    })
    .await
}

/// Каналы роли — всегда, `--channel` добавляет к ним: оркестратор слушает свой эпик и доску,
/// агент — эпик карточки, трейн — доску.
async fn join(State(app): State<Arc<App>>, Json(req): Json<JoinRequest>) -> Reply<Joined> {
    reply(&app, move |app| {
        let given: Addr = req.addr.parse().map_err(bad_request)?;
        let role: Role = req.role.parse().map_err(bad_request)?;
        if role != given.role {
            return Err(bad_request(format!("--role {}: адрес {given}", req.role)));
        }
        if let Some(card) = &req.card
            && (role != Role::Agent || *card != given.name)
        {
            return Err(bad_request(format!("--card {card}: адрес {given}")));
        }
        let board = app.board(&given.board, req.board.as_ref())?;
        let epic = match role {
            Role::Agent => kanband::card(&board.reference, &given.name)?.epic,
            Role::Orch => Some(given.name.clone()),
            Role::Train => None,
        };
        let board = board.id;
        let mut channels: Vec<Channel> = epic
            .iter()
            .map(|epic| Channel::Epic {
                board: board.clone(),
                epic: epic.clone(),
            })
            .collect();
        if role != Role::Agent {
            channels.push(Channel::Board {
                board: board.clone(),
            });
        }
        for name in &req.channels {
            let channel = app.channel(name)?;
            if let Channel::Direct(_) = channel {
                return Err(bad_request(format!("{channel}: войти в него нельзя")));
            }
            if !channels.contains(&channel) {
                channels.push(channel);
            }
        }
        let addr = Addr { board, ..given };
        let new = app.write(|store, env| {
            let session = req.session.as_deref();
            store.join(&addr, epic.as_deref(), session, &channels, env.now)
        })?;
        Ok(Joined {
            addr: addr.to_string(),
            channels: channels.iter().map(Channel::to_string).collect(),
            new,
        })
    })
    .await
}

async fn leave(State(app): State<Arc<App>>, Json(req): Json<AddrRequest>) -> Reply<Done> {
    reply(&app, move |app| {
        let addr = app.addr(&req.addr)?.to_string();
        app.touch(&addr)?;
        app.write(|store, env| store.leave(&addr, env))?;
        Ok(Done {
            message: format!("{addr} вышел"),
        })
    })
    .await
}

/// Держит соединение, пока у адресов нет `new`. Предела нет; демон закрывается →
/// `closing`, клиент переподключается.
async fn wait(State(app): State<Arc<App>>, Json(req): Json<WaitRequest>) -> Reply<Waited> {
    if req.addrs.is_empty() {
        return Err(bad_request("wait: нужен адрес".into()).into());
    }
    let addrs = blocking(&app, move |app| {
        let mut addrs = Vec::new();
        for text in &req.addrs {
            addrs.push(app.addr(text)?.to_string());
        }
        addrs.sort();
        addrs.dedup();
        for addr in &addrs {
            app.read(|store, _| store.require_joined(addr))?;
            app.touch(addr)?;
        }
        Ok(addrs)
    })
    .await?;
    let Some((_guard, replaced)) = app.open_wait(&addrs, req.started_us) else {
        return Ok(Json(Waited::Replaced));
    };
    // Подписка раньше проверки: событие между ними разбудит цикл.
    let mut changes = app.changes();
    let mut closing = app.closing();
    loop {
        let addrs = addrs.clone();
        let pending = blocking(&app, move |app| {
            app.read(|store, env| store.pending(&addrs, env))
        });
        if let Some(ready) = pending.await? {
            return Ok(Json(ready));
        }
        tokio::select! {
            _ = changes.changed() => {}
            () = replaced.notified() => return Ok(Json(Waited::Replaced)),
            _ = closing.wait_for(|c| *c) => return Err(closed_down().into()),
        }
    }
}

fn closed_down() -> ApiError {
    ApiError::new(ErrorKind::Closing, "relayd останавливается")
}

async fn next(State(app): State<Arc<App>>, Json(req): Json<AddrRequest>) -> Reply<Next> {
    reply(&app, move |app| {
        let addr = app.addr(&req.addr)?;
        app.touch(&addr.to_string())?;
        app.write(|store, env| store.next(&addr, env))
    })
    .await
}

async fn ack(State(app): State<Arc<App>>, Json(req): Json<AckRequest>) -> Reply<Closed> {
    reply(&app, move |app| {
        let addr = app.addr(&req.addr)?;
        app.touch(&addr.to_string())?;
        app.write(|store, env| store.ack(&addr, req.id, req.next, env))
    })
    .await
}

async fn hold(State(app): State<Arc<App>>, Json(req): Json<AckRequest>) -> Reply<OnHold> {
    reply(&app, move |app| {
        let addr = app.addr(&req.addr)?;
        app.touch(&addr.to_string())?;
        app.write(|store, env| store.hold(&addr, req.id, req.next, env))
    })
    .await
}

async fn answer(State(app): State<Arc<App>>, Json(req): Json<AnswerRequest>) -> Reply<Closed> {
    reply(&app, move |app| {
        let from = app.addr(&req.from)?;
        app.touch(&from.to_string())?;
        app.write(|store, env| store.answer(&from, &req, env))
    })
    .await
}

async fn send(State(app): State<Arc<App>>, Json(mut req): Json<SendRequest>) -> Reply<Published> {
    reply(&app, move |app| {
        let channel = app.channel(&req.channel)?;
        req.from = app.addr(&req.from)?.to_string();
        for to in &mut req.to {
            *to = app.addr(to)?.to_string();
        }
        app.touch(&req.from)?;
        let card = match &req.card {
            Some(id) => Some(app.card(channel.board(), id)?),
            None => None,
        };
        app.write(|store, env| store.send(&req, &channel, card.as_ref(), env.now))
    })
    .await
}

async fn decision(
    State(app): State<Arc<App>>,
    Json(mut req): Json<DecisionRequest>,
) -> Reply<Published> {
    reply(&app, move |app| {
        let channel = app.channel(&req.channel)?;
        let from = app.addr(&req.from)?;
        // Решение говорит от лица пользователя, а с ним говорит только оркестратор.
        if from.role != Role::Orch {
            return Err(bad_request(format!(
                "decision --from {from}: решения публикует оркестратор"
            )));
        }
        req.from = from.to_string();
        app.touch(&req.from)?;
        let cards = req
            .cards
            .iter()
            .map(|id| app.card(channel.board(), id))
            .collect::<Result<Vec<_>, _>>()?;
        app.write(|store, env| store.decision(&req, &channel, &cards, env.now))
    })
    .await
}

async fn boards(State(app): State<Arc<App>>, Json(_): Json<BoardsRequest>) -> Reply<Vec<Board>> {
    reply(&app, |app| app.read(|store, _| store.boards())).await
}

async fn cancel(State(app): State<Arc<App>>, Json(req): Json<CancelRequest>) -> Reply<Done> {
    reply(&app, move |app| {
        let from = app.addr(&req.from)?.to_string();
        app.touch(&from)?;
        let count = app.write(|store, env| store.cancel(req.id, &from, env.now))?;
        Ok(Done {
            message: format!("#{} отозвано, получателей: {count}", req.id),
        })
    })
    .await
}

async fn show(State(app): State<Arc<App>>, Json(req): Json<IdRequest>) -> Reply<EventView> {
    reply(&app, move |app| app.read(|store, _| store.show(req.id))).await
}

async fn feed(
    State(app): State<Arc<App>>,
    Json(mut req): Json<FeedRequest>,
) -> Reply<Vec<FeedItem>> {
    reply(&app, move |app| {
        if let Some(addr) = &mut req.addr {
            *addr = app.addr(addr)?.to_string();
        }
        // relayd — отправитель событий lock, не адрес.
        if let Some(from) = req.from.as_mut().filter(|f| *f != store::DAEMON) {
            *from = app.addr(from)?.to_string();
        }
        if let Some(channel) = &mut req.channel {
            *channel = app.channel(channel)?.to_string();
        }
        if let Some(card) = &mut req.card {
            *card = app.scoped(card)?;
        }
        app.read(|store, _| store.feed(&req))
    })
    .await
}

async fn log(
    State(app): State<Arc<App>>,
    Json(mut req): Json<LogRequest>,
) -> Reply<Vec<EventView>> {
    reply(&app, move |app| {
        for name in [&mut req.card, &mut req.epic].into_iter().flatten() {
            *name = app.scoped(name)?;
        }
        if let Some(resource) = &mut req.resource {
            *resource = app.resource(resource)?;
        }
        app.read(|store, _| store.log(&req))
    })
    .await
}

async fn who(State(app): State<Arc<App>>, Json(req): Json<WhoRequest>) -> Reply<Vec<Participant>> {
    reply(&app, move |app| {
        let channel = req.channel.map(|c| app.channel(&c)).transpose()?;
        let channel = channel.map(|c| c.to_string());
        let waiting = |addr: &str| app.is_waiting(addr);
        app.read(|store, env| store.who(channel.as_deref(), &waiting, env))
    })
    .await
}

/// С `wait` держит соединение до выдачи: ответ — сигнал, что блокировка у `holder`.
async fn acquire(State(app): State<Arc<App>>, Json(req): Json<AcquireRequest>) -> Reply<Acquired> {
    let lease = lease(req.lease_ms)?;
    let AcquireRequest {
        resource,
        holder,
        wait,
        ..
    } = req;
    let (resource, holder) = blocking(&app, move |app| {
        let holder = app.addr(&holder)?.to_string();
        app.touch(&holder)?;
        Ok((app.resource(&resource)?, holder))
    })
    .await?;
    // Ожидание открыто раньше постановки в очередь: выдача между ними не уйдёт во входящие.
    let _guard = wait.then(|| app.open_lock_wait(&resource, &holder));
    let mut changes = app.changes();
    let mut closing = app.closing();
    let (r, h) = (resource.clone(), holder.clone());
    let mut state = blocking(&app, move |app| {
        app.write(|store, env| store.acquire(&r, &h, lease, env))
    })
    .await?;
    loop {
        if !wait || state.granted {
            return Ok(Json(state));
        }
        if state.place.is_none() {
            let gone = format!("{holder} больше не в очереди на {resource}");
            return Err(ApiError::rejected(gone).into());
        }
        tokio::select! {
            _ = changes.changed() => {}
            _ = closing.wait_for(|c| *c) => return Err(closed_down().into()),
        }
        let r = resource.clone();
        let status = blocking(&app, move |app| app.read(|store, _| store.lock_status(&r))).await?;
        state = store::acquired(status, &holder);
    }
}

async fn renew(State(app): State<Arc<App>>, Json(req): Json<LockRequest>) -> Reply<LockStatus> {
    reply(&app, move |app| {
        let lease = lease(req.lease_ms)?;
        let resource = app.resource(&req.resource)?;
        let holder = app.addr(&req.holder)?.to_string();
        app.touch(&holder)?;
        app.write(|store, env| store.renew(&resource, &holder, lease, env))
    })
    .await
}

async fn release(State(app): State<Arc<App>>, Json(req): Json<LockRequest>) -> Reply<LockStatus> {
    reply(&app, move |app| {
        let resource = app.resource(&req.resource)?;
        let holder = app.addr(&req.holder)?.to_string();
        app.touch(&holder)?;
        app.write(|store, env| store.release(&resource, &holder, env))
    })
    .await
}

async fn lock_status(
    State(app): State<Arc<App>>,
    Json(req): Json<ResourceRequest>,
) -> Reply<LockStatus> {
    reply(&app, move |app| {
        let resource = app.resource(&req.resource)?;
        app.read(|store, _| store.lock_status(&resource))
    })
    .await
}
