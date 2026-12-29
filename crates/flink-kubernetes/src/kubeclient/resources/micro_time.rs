//! UTC Kubernetes MicroTime conversion for a Unix-millisecond election clock.

use crate::state_error;
use rh_common_error::Result;

const DAY: u64 = 86_400_000;

fn year_start(year: u64) -> u64 {
    let y = year - 1;
    365 * y + y / 4 - y / 100 + y / 400 - 719_162
}

fn month_days(year: u64, month: u64) -> u64 {
    match month {
        2 if year_start(year + 1) - year_start(year) == 366 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

pub(super) fn format(ms: u64) -> Result<String> {
    let days = ms / DAY;
    if days >= year_start(10_000) {
        return Err(state_error("Lease timestamp out of range"));
    }
    let (mut year, mut end) = (1970, 10_000);
    while end - year > 1 {
        let mid = (year + end) / 2;
        if year_start(mid) <= days {
            year = mid;
        } else {
            end = mid;
        }
    }
    let mut day = days - year_start(year) + 1;
    let mut month = 1;
    while day > month_days(year, month) {
        day -= month_days(year, month);
        month += 1;
    }
    Ok(format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}000Z",
        ms / 3_600_000 % 24,
        ms / 60_000 % 60,
        ms / 1000 % 60,
        ms % 1000
    ))
}

pub(super) fn parse(text: &str) -> Option<u64> {
    if !text.is_ascii() || text.len() < 20 {
        return None;
    }
    let number = |s: &str| -> Option<u64> {
        if !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse().ok()
    };
    let year = number(&text[..4])?;
    let month = number(&text[5..7])?;
    let day = number(&text[8..10])?;
    let hour = number(&text[11..13])?;
    let minute = number(&text[14..16])?;
    let second = number(&text[17..19])?;
    if &text[4..5] != "-"
        || &text[7..8] != "-"
        || &text[10..11] != "T"
        || &text[13..14] != ":"
        || &text[16..17] != ":"
        || year < 1970
        || !(1..=12).contains(&month)
        || !(1..=month_days(year, month)).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let days = year_start(year) + (1..month).map(|m| month_days(year, m)).sum::<u64>() + day - 1;
    let mut ms = days * DAY + ((hour * 60 + minute) * 60 + second) * 1000;
    let suffix = &text[19..];
    let zone = if let Some(rest) = suffix.strip_prefix('.') {
        let n = rest.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=9).contains(&n) {
            return None;
        }
        // Round up to avoid taking over during another holder's last microsecond.
        ms += (number(&rest[..n])? * 10u64.pow(9 - n as u32)).div_ceil(1_000_000);
        &rest[n..]
    } else {
        suffix
    };
    if zone == "Z" {
        return Some(ms);
    }
    if zone.len() != 6 || &zone[3..4] != ":" {
        return None;
    }
    let h = number(&zone[1..3])?;
    let m = number(&zone[4..])?;
    if h > 23 || m > 59 {
        return None;
    }
    let offset = (h * 60 + m) * 60_000;
    match &zone[..1] {
        "+" => ms.checked_sub(offset),
        "-" => ms.checked_add(offset),
        _ => None,
    }
}
