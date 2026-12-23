//! Адреса участников и имена каналов (SPEC § 3).

use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Orch,
    Agent,
    Train,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Orch => "orch",
            Self::Agent => "agent",
            Self::Train => "train",
        }
    }
}

impl FromStr for Role {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "orch" => Ok(Self::Orch),
            "agent" => Ok(Self::Agent),
            "train" => Ok(Self::Train),
            _ => Err(format!("роль '{s}': ожидается orch, agent или train")),
        }
    }
}

/// `orch:<board>/<epic>`, `agent:<board>/<card>`, `train:<board>/<n>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Addr {
    pub role: Role,
    pub board: String,
    /// Эпик, карточка или номер — по роли.
    pub name: String,
}

fn part(text: &str) -> bool {
    !text.is_empty() && !text.contains(|c: char| c.is_whitespace() || c.is_control())
}

fn board_and_name(rest: &str) -> Option<(String, String)> {
    rest.split_once('/')
        .filter(|(board, name)| part(board) && part(name))
        .map(|(board, name)| (board.to_owned(), name.to_owned()))
}

impl FromStr for Addr {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let bad = || {
            format!(
                "адрес '{s}': ожидается orch:<board>/<epic>, agent:<board>/<card> или train:<board>/<n>"
            )
        };
        let (role, rest) = s.split_once(':').ok_or_else(bad)?;
        let role = role.parse().map_err(|_| bad())?;
        let (board, name) = board_and_name(rest).ok_or_else(bad)?;
        Ok(Self { role, board, name })
    }
}

impl fmt::Display for Addr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}/{}", self.role.as_str(), self.board, self.name)
    }
}

/// `epic:<board>/<epic>`, `board:<board>`, `direct:<addr>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Channel {
    Epic { board: String, epic: String },
    Board { board: String },
    Direct(Addr),
}

impl Channel {
    /// Тот же канал под другим именем доски.
    pub fn with_board(self, board: String) -> Self {
        match self {
            Self::Epic { epic, .. } => Self::Epic { board, epic },
            Self::Board { .. } => Self::Board { board },
            Self::Direct(addr) => Self::Direct(Addr { board, ..addr }),
        }
    }

    pub fn board(&self) -> &str {
        match self {
            Self::Epic { board, .. } | Self::Board { board } => board,
            Self::Direct(addr) => &addr.board,
        }
    }

    /// Эпик, к которому канал относится сам по себе.
    pub fn epic(&self) -> Option<&str> {
        match self {
            Self::Epic { epic, .. } => Some(epic),
            Self::Direct(addr) if addr.role == Role::Orch => Some(&addr.name),
            Self::Board { .. } | Self::Direct(_) => None,
        }
    }
}

impl FromStr for Channel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let bad = || {
            format!("канал '{s}': ожидается epic:<board>/<epic>, board:<board> или direct:<адрес>")
        };
        let (kind, rest) = s.split_once(':').ok_or_else(bad)?;
        match kind {
            "epic" => board_and_name(rest)
                .map(|(board, epic)| Self::Epic { board, epic })
                .ok_or_else(bad),
            "board" if part(rest) && !rest.contains('/') => Ok(Self::Board {
                board: rest.to_owned(),
            }),
            "direct" => rest.parse().map(Self::Direct),
            _ => Err(bad()),
        }
    }
}

impl fmt::Display for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Epic { board, epic } => write!(f, "epic:{board}/{epic}"),
            Self::Board { board } => write!(f, "board:{board}"),
            Self::Direct(addr) => write!(f, "direct:{addr}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_and_channels_round_trip() {
        for text in ["orch:b/docs", "agent:b/boards-64", "train:b/3"] {
            assert_eq!(text.parse::<Addr>().unwrap().to_string(), text);
        }
        for text in ["epic:b/docs", "board:b", "direct:orch:b/docs"] {
            assert_eq!(text.parse::<Channel>().unwrap().to_string(), text);
        }
    }

    #[test]
    fn malformed_names_are_errors() {
        for text in [
            "",
            "orch",
            "orch:b",
            "orch:/x",
            "orch:b/",
            "user:b/x",
            "orch:b/a b",
        ] {
            assert!(text.parse::<Addr>().is_err(), "{text}");
        }
        for text in ["", "epic:b", "board:", "board:b/x", "direct:b", "dm:b/x"] {
            assert!(text.parse::<Channel>().is_err(), "{text}");
        }
    }
}
