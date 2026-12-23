//! Длительность в аргументах: `500ms`, `10s`, `30m`, `2h`, `14d`.

use std::time::Duration;

pub fn parse(text: &str) -> Result<Duration, String> {
    let bad = || format!("длительность '{text}': ожидается число и ms, s, m, h или d");
    let split = text.find(|c: char| !c.is_ascii_digit()).ok_or_else(bad)?;
    let (number, unit) = text.split_at(split);
    let number: u64 = number.parse().map_err(|_| bad())?;
    let unit_ms: u64 = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return Err(bad()),
    };
    // Предел с запасом: демон складывает времена в i64 миллисекунд.
    number
        .checked_mul(unit_ms)
        .filter(|ms| *ms <= i64::MAX as u64 / 4)
        .map(Duration::from_millis)
        .ok_or_else(|| format!("длительность '{text}' слишком велика"))
}

/// Для человека: `45s`, `12m`, `3h05m`, `2d04h`.
pub fn human(seconds: i64) -> String {
    let s = seconds.max(0);
    match s {
        0..60 => format!("{s}s"),
        60..3_600 => format!("{}m", s / 60),
        3_600..86_400 => format!("{}h{:02}m", s / 3_600, s % 3_600 / 60),
        _ => format!("{}d{:02}h", s / 86_400, s % 86_400 / 3_600),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_units_and_rejects_the_rest() {
        assert_eq!(parse("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse("30m"), Ok(Duration::from_secs(1_800)));
        assert_eq!(parse("14d"), Ok(Duration::from_secs(1_209_600)));
        for bad in ["", "10", "m", "-5m", "1w", "1.5h", "99999999999999999d"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn prints_for_humans() {
        assert_eq!(human(45), "45s");
        assert_eq!(human(1_860), "31m");
        assert_eq!(human(11_100), "3h05m");
        assert_eq!(human(187_200), "2d04h");
    }
}
