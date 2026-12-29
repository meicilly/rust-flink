//! Zone-free SQL dates and timestamps. The common row type counts milliseconds
//! from 1970-01-01, including negative values before that date.
const DAY: i64 = 86_400_000;

fn digits(text: &str, width: usize) -> Option<i64> {
    if text.len() != width || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

pub(crate) fn date_days(date: &str) -> Option<i64> {
    let (year_month, day) = date.rsplit_once('-')?;
    let (year, month) = year_month.rsplit_once('-')?;
    let year = year.parse::<i32>().ok().map(i64::from)?;
    let month = digits(month, 2)?;
    let day = digits(day, 2)?;
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let last = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        _ => return None,
    };
    if !(1..=last).contains(&day) {
        return None;
    }
    // March-based years put the extra leap day at the end of a year.
    let y = year - i64::from(month <= 2);
    let m = (month + 9) % 12;
    Some(
        365 * y + y.div_euclid(4) - y.div_euclid(100) + y.div_euclid(400) + (153 * m + 2) / 5 + day
            - 1
            - 719_468,
    )
}

pub(crate) fn time_millis(time: &str) -> Option<i64> {
    let (clock, fraction) = match time.split_once('.') {
        Some((clock, fraction)) if (1..=9).contains(&fraction.len()) => (clock, fraction),
        Some(_) => return None,
        None => (time, ""),
    };
    let (hour, rest) = clock.split_once(':')?;
    let (minute, second) = rest.split_once(':')?;
    let (h, m, s) = (digits(hour, 2)?, digits(minute, 2)?, digits(second, 2)?);
    if h >= 24 || m >= 60 || s >= 60 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let ms = fraction
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(3)
        .fold(0i64, |n, b| 10 * n + i64::from(b - b'0'));
    Some(((h * 60 + m) * 60 + s) * 1000 + ms)
}

pub(crate) fn timestamp_millis(text: &str) -> Option<i64> {
    let (date, time) = text.split_once(['T', ' '])?;
    let millis = i128::from(date_days(date)?) * i128::from(DAY) + i128::from(time_millis(time)?);
    millis.try_into().ok()
}

pub(crate) fn format_timestamp(millis: i64) -> String {
    let days = millis.div_euclid(DAY) + 719_468;
    let era = days.div_euclid(146_097);
    let day = days.rem_euclid(146_097);
    let year = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let ordinal = day - (year * 365 + year / 4 - year / 100);
    let month = (5 * ordinal + 2) / 153;
    let day = ordinal - (153 * month + 2) / 5 + 1;
    let year = year + era * 400 + i64::from(month >= 10);
    let month = (month + 2) % 12 + 1;
    let seconds = millis.rem_euclid(DAY) / 1000;
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{:03}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        millis.rem_euclid(1000)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zone_free_round_trips_and_validation() {
        for ms in [i64::MIN, -DAY, -1, 0, 1234, 951_782_400_012, i64::MAX] {
            assert_eq!(timestamp_millis(&format_timestamp(ms)), Some(ms));
        }
        assert_eq!(
            timestamp_millis("2000-02-29T00:00:00.012300"),
            Some(951_782_400_012)
        );
        assert_eq!(timestamp_millis("1900-02-29 00:00:00"), None);
        assert_eq!(time_millis("01:60:00"), None);
    }
}
