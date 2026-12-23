//! Клиент демона `relayd`.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::api::{ApiError, ErrorKind};
use crate::http::{self, HttpError};

const TIMEOUT: Duration = Duration::from_secs(60);
const RETRY_EVERY: Duration = Duration::from_millis(200);

/// `RELAY_SOCKET`, иначе `$XDG_RUNTIME_DIR/relayd/relay.sock`, иначе `/tmp/relayd-$USER/relay.sock`.
pub fn default_socket() -> PathBuf {
    if let Some(path) = std::env::var_os("RELAY_SOCKET") {
        return path.into();
    }
    let dir = match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(runtime) => PathBuf::from(runtime).join("relayd"),
        None => {
            let user = std::env::var("USER").unwrap_or_else(|_| "user".into());
            PathBuf::from(format!("/tmp/relayd-{user}"))
        }
    };
    dir.join("relay.sock")
}

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("relayd ({path}): {source}")]
    Http { path: PathBuf, source: HttpError },
    #[error("ответ relayd не разобран: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Api(#[from] ApiError),
}

pub struct Client {
    socket: PathBuf,
}

impl Client {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    pub fn is_up(&self) -> bool {
        self.call::<_, serde_json::Value>("/health", &serde_json::json!({}))
            .is_ok()
    }

    pub fn call<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        route: &str,
        body: &Req,
    ) -> Result<Resp, ClientError> {
        self.exchange(route, body, Some(TIMEOUT))
    }

    /// Блокирующий вызов без предела ожидания. Переживает перезапуск демона: соединение
    /// оборвано → переподключение; ошибка — только если демон недоступен дольше `window`.
    pub fn call_blocking<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        route: &str,
        body: &Req,
        window: Duration,
    ) -> Result<Resp, ClientError> {
        let mut down_since: Option<Instant> = None;
        loop {
            let error = match self.exchange(route, body, None) {
                Ok(reply) => return Ok(reply),
                Err(e) => e,
            };
            let since = match &error {
                ClientError::Http {
                    source: HttpError::Connect(_),
                    ..
                } => *down_since.get_or_insert_with(Instant::now),
                // Соединение было: демон жил до этой минуты, отсчёт заново.
                ClientError::Http {
                    source: HttpError::Broken(_),
                    ..
                } => *down_since.insert(Instant::now()),
                ClientError::Api(api) if api.kind == ErrorKind::Closing => {
                    *down_since.insert(Instant::now())
                }
                _ => return Err(error),
            };
            if since.elapsed() >= window {
                return Err(error);
            }
            std::thread::sleep(RETRY_EVERY.min(window));
        }
    }

    fn exchange<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        route: &str,
        body: &Req,
        timeout: Option<Duration>,
    ) -> Result<Resp, ClientError> {
        let body = serde_json::to_vec(body)?;
        let (status, payload) =
            http::post(&self.socket, route, &body, timeout).map_err(|source| {
                ClientError::Http {
                    path: self.socket.clone(),
                    source,
                }
            })?;
        if status == 200 {
            return Ok(serde_json::from_slice(&payload)?);
        }
        // Без ApiError отвечает сам axum (битый JSON, нет маршрута): показать его текст.
        Err(serde_json::from_slice::<ApiError>(&payload)
            .unwrap_or_else(|_| {
                ApiError::new(
                    ErrorKind::Internal,
                    format!("HTTP {status}: {}", String::from_utf8_lossy(&payload)),
                )
            })
            .into())
    }
}
