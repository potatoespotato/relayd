//! Файл `ref`: хеш при отправке и сверка при чтении. Читает CLI, а не демон: он работает от имени
//! участника и в его окружении.

use std::io::ErrorKind;
use std::path::Path;

use relay_core::api::{Event, RefState};
use sha2::{Digest, Sha256};

/// Файл не читается (папка, нет прав, нет файла) → без хеша и с предупреждением: событие уходит,
/// сверять его будет не с чем.
pub fn hash(path: &str) -> Option<String> {
    match digest(Path::new(path)) {
        Ok(hash) => Some(hash),
        Err(e) => {
            eprintln!("warning: --ref {path}: {e}; изменение файла не отследить");
            None
        }
    }
}

fn digest(path: &Path) -> std::io::Result<String> {
    let bytes = Sha256::digest(std::fs::read(path)?);
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Отметить в событии, что файл не тот, что при отправке.
pub fn check(event: &mut Event) {
    let (Some(path), Some(sent)) = (&event.reference, &event.ref_hash) else {
        return;
    };
    event.ref_state = match digest(Path::new(path)) {
        Ok(now) if now == *sent => None,
        Ok(_) => Some(RefState::Changed),
        Err(e) if e.kind() == ErrorKind::NotFound => Some(RefState::Missing),
        Err(e) => {
            eprintln!("warning: ref {path}: {e}; не сверен");
            None
        }
    };
}
