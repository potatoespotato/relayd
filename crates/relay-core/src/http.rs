//! HTTP/1.1 поверх `std::os::unix::net::UnixStream`, как в `kanban_core::client`.
//! Этим же обменом демон ходит в `kanband`: протокол у него тот же (POST + JSON).

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    /// Соединения не было: запрос точно не выполнен.
    #[error("нет соединения: {0}")]
    Connect(io::Error),
    /// Соединение оборвалось: выполнен ли запрос — неизвестно.
    #[error("обмен оборван: {0}")]
    Broken(io::Error),
    #[error("ответ не разобран: {0}")]
    Protocol(String),
}

/// Один запрос — одно соединение. `timeout: None` — ждать ответа без предела.
pub fn post(
    socket: &Path,
    route: &str,
    body: &[u8],
    timeout: Option<Duration>,
) -> Result<(u16, Vec<u8>), HttpError> {
    let mut stream = UnixStream::connect(socket).map_err(HttpError::Connect)?;
    let mut request = format!(
        "POST {route} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    let mut raw = Vec::new();
    let exchanged = stream
        .set_read_timeout(timeout)
        // Одной записью: сервер вправе ответить и закрыть сокет, не дочитав тело.
        .and_then(|()| stream.write_all(&request))
        .and_then(|()| stream.read_to_end(&mut raw));
    match exchanged {
        // Обрыв после ответа (сервер закрыл сокет с непрочитанным телом) ответа не отменяет.
        Err(e) if raw.is_empty() => Err(HttpError::Broken(e)),
        _ => parse_response(&raw),
    }
}

fn cut() -> HttpError {
    HttpError::Broken(io::ErrorKind::UnexpectedEof.into())
}

fn parse_response(raw: &[u8]) -> Result<(u16, Vec<u8>), HttpError> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(cut)?;
    let head = String::from_utf8_lossy(&raw[..split]).to_ascii_lowercase();
    let body = &raw[split + 4..];
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| HttpError::Protocol(format!("статус: {head}")))?;
    let header = |name: &str| {
        head.lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.trim())
    };
    if header("transfer-encoding").is_some_and(|v| v.contains("chunked")) {
        return Ok((status, dechunk(body)?));
    }
    if let Some(length) = header("content-length") {
        let length: usize = length
            .parse()
            .map_err(|_| HttpError::Protocol(format!("content-length: {length}")))?;
        return Ok((status, body.get(..length).ok_or_else(cut)?.to_vec()));
    }
    Ok((status, body.to_vec()))
}

fn dechunk(mut body: &[u8]) -> Result<Vec<u8>, HttpError> {
    let mut out = Vec::new();
    loop {
        let line_end = body.windows(2).position(|w| w == b"\r\n").ok_or_else(cut)?;
        let size_text = String::from_utf8_lossy(&body[..line_end]);
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| HttpError::Protocol(format!("размер chunk: {size_text}")))?;
        body = &body[line_end + 2..];
        if size == 0 {
            return Ok(out);
        }
        out.extend_from_slice(body.get(..size).ok_or_else(cut)?);
        body = body.get(size.saturating_add(2)..).ok_or_else(cut)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_length_and_chunked_bodies() {
        let plain = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        assert_eq!(parse_response(plain).unwrap(), (200, b"{}".to_vec()));
        let chunked = b"HTTP/1.1 422 X\r\ntransfer-encoding: chunked\r\n\r\n3\r\n{\"a\r\n4\r\n\":1}\r\n0\r\n\r\n";
        assert_eq!(
            parse_response(chunked).unwrap(),
            (422, b"{\"a\":1}".to_vec())
        );
    }

    #[test]
    fn cut_response_is_a_broken_exchange() {
        for raw in [
            &b""[..],
            b"HTTP/1.1 200 OK\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n{}",
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n9\r\n{}",
        ] {
            assert!(matches!(parse_response(raw), Err(HttpError::Broken(_))));
        }
    }
}
