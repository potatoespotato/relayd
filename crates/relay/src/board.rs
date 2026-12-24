//! `title` доски в адресах → `board_id`; в `id` его переводит демон. Поиск досок от cwd делает
//! `kanban`; чего он не видит, демон ищет среди известных ему досок.

use std::cell::{Cell, OnceCell};
use std::process::Command;

use relay_core::api::{ApiError, BoardRef, ambiguous_title, is_board_number};
use relay_core::client::ClientError;
use relay_core::{Addr, Channel};

use crate::Failure;

/// Доски, видимые от cwd; `kanban` вызывается один раз и только если в команде есть доска.
#[derive(Default)]
pub struct Boards {
    seen: OnceCell<Result<Vec<BoardRef>, String>>,
    warned: Cell<bool>,
}

fn load() -> Result<Vec<BoardRef>, String> {
    let kanban = std::env::var_os("RELAY_KANBAN").unwrap_or_else(|| "kanban".into());
    let shown = kanban.to_string_lossy().into_owned();
    let out = Command::new(&kanban)
        .args(["boards", "--json"])
        .output()
        .map_err(|e| format!("{shown}: {e}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!("{shown} boards: {}", stderr.trim()));
    }
    serde_json::from_slice(&out.stdout).map_err(|e| format!("{shown} boards --json: {e}"))
}

impl Boards {
    /// Доска по `board_id` или `title`; `None` — от cwd её не видно либо это `id`: его знает демон.
    /// Сбой `kanban` команду не срывает: доску может знать демон.
    pub fn find(&self, name: &str) -> Result<Option<BoardRef>, Failure> {
        if is_board_number(name) {
            return Ok(None);
        }
        let boards = match self.seen.get_or_init(load) {
            Ok(boards) => boards,
            Err(e) => {
                if !self.warned.replace(true) {
                    eprintln!("warning: {e}; доску '{name}' ищет демон");
                }
                return Ok(None);
            }
        };
        if let Some(exact) = boards.iter().find(|b| b.board_id == name) {
            return Ok(Some(exact.clone()));
        }
        let titled: Vec<&BoardRef> = boards
            .iter()
            .filter(|b| b.title.as_deref() == Some(name))
            .collect();
        match titled[..] {
            [] => Ok(None),
            [one] => Ok(Some(one.clone())),
            _ => {
                let ids: Vec<String> = titled.iter().map(|b| b.board_id.clone()).collect();
                let refusal = ApiError::rejected(ambiguous_title(name, "board_id", &ids));
                Err(ClientError::Api(refusal).into())
            }
        }
    }

    fn id(&self, name: &str) -> Result<String, Failure> {
        Ok(match self.find(name)? {
            Some(board) => board.board_id,
            None => name.to_owned(),
        })
    }

    pub fn addr(&self, text: &str) -> Result<String, Failure> {
        let addr: Addr = text.parse()?;
        let board = self.id(&addr.board)?;
        Ok(Addr { board, ..addr }.to_string())
    }

    pub fn channel(&self, text: &str) -> Result<String, Failure> {
        let channel: Channel = text.parse()?;
        let board = self.id(channel.board())?;
        Ok(channel.with_board(board).to_string())
    }

    /// `<board>/<имя>`; без доски — как есть.
    pub fn scoped(&self, text: &str) -> Result<String, Failure> {
        match text.split_once('/') {
            Some((board, name)) => Ok(format!("{}/{name}", self.id(board)?)),
            None => Ok(text.to_owned()),
        }
    }

    /// `board:<board>/<ресурс>`; прочие имена — как есть.
    pub fn resource(&self, text: &str) -> Result<String, Failure> {
        match text.strip_prefix("board:") {
            Some(rest) => Ok(format!("board:{}", self.scoped(rest)?)),
            None => Ok(text.to_owned()),
        }
    }
}
