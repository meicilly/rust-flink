//! UTC timestamps used by HTTP, object listings and request signatures.
use std::time::{SystemTime, UNIX_EPOCH};

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const WEEKDAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];

fn year_start(year: i64) -> i64 {
    let y = year - 1;
    365 * y + y / 4 - y / 100 + y / 400 - 719_162
}

fn month_lengths(year: i64) -> [i64; 12] {
    let feb = if year_start(year + 1) - year_start(year) == 366 {
        29
    } else {
        28
    };
    [31, feb, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
}

pub(crate) struct Timestamp(i64);

impl Timestamp {
    pub fn now() -> Self {
        Self(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64,
        )
    }

    fn date(&self) -> (i64, usize, i64) {
        let days = self.0 / 86400;
        let mut year = 1970 + days / 365;
        while year_start(year) > days {
            year -= 1;
        }
        let mut day = days - year_start(year);
        let lengths = month_lengths(year);
        let mut month = 0;
        while day >= lengths[month] {
            day -= lengths[month];
            month += 1;
        }
        (year, month + 1, day + 1)
    }

    pub fn iso8601(&self) -> String {
        let (y, m, d) = self.date();
        format!(
            "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
            self.0 / 3600 % 24,
            self.0 / 60 % 60,
            self.0 % 60
        )
    }

    pub fn http_date(&self) -> String {
        let (y, m, d) = self.date();
        let weekday = WEEKDAYS[(self.0 / 86400 % 7) as usize];
        format!(
            "{weekday}, {d:02} {} {y:04} {:02}:{:02}:{:02} GMT",
            MONTHS[m - 1],
            self.0 / 3600 % 24,
            self.0 / 60 % 60,
            self.0 % 60
        )
    }
}

/// Parse IMF-fixdate or an ISO 8601 UTC object timestamp to Unix milliseconds.
pub(crate) fn parse_timestamp(text: &str) -> Option<i64> {
    let (year, month, day, time) = if let Some(iso) = text.strip_suffix('Z') {
        let (date, time) = iso.split_once('T')?;
        let mut fields = date.split('-');
        let year = fields.next()?.parse::<i64>().ok()?;
        let month = fields.next()?.parse::<usize>().ok()?;
        let day = fields.next()?.parse::<i64>().ok()?;
        if fields.next().is_some() {
            return None;
        }
        (year, month, day, time)
    } else {
        let fields = text.split_ascii_whitespace().collect::<Vec<_>>();
        let [_, day, month, year, time, "GMT"] = fields.as_slice() else {
            return None;
        };
        (
            year.parse().ok()?,
            MONTHS.iter().position(|m| m == month)? + 1,
            day.parse().ok()?,
            *time,
        )
    };
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) {
        return None;
    }
    let lengths = month_lengths(year);
    if !(1..=lengths[month - 1]).contains(&day) {
        return None;
    }
    let days = year_start(year) + lengths[..month - 1].iter().sum::<i64>() + day - 1;
    let (time, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut fields = time.split(':');
    let h: i64 = fields.next()?.parse().ok()?;
    let m: i64 = fields.next()?.parse().ok()?;
    let s: i64 = fields.next()?.parse().ok()?;
    if fields.next().is_some()
        || !(0..24).contains(&h)
        || !(0..60).contains(&m)
        || !(0..60).contains(&s)
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut ms = 0;
    for digit in fraction.bytes().chain(std::iter::repeat(b'0')).take(3) {
        ms = ms * 10 + i64::from(digit - b'0');
    }
    Some(((days * 24 + h) * 3600 + m * 60 + s) * 1000 + ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_formats_and_leap_days() {
        let timestamp = Timestamp(1_369_353_600);
        assert_eq!(timestamp.iso8601(), "20130524T000000Z");
        assert_eq!(timestamp.http_date(), "Fri, 24 May 2013 00:00:00 GMT");
        assert_eq!(
            parse_timestamp(&timestamp.http_date()),
            Some(timestamp.0 * 1000)
        );
        assert_eq!(
            parse_timestamp("2000-02-29T00:00:00.12345Z"),
            Some(951782400123)
        );
        assert_eq!(parse_timestamp("2100-02-29T00:00:00Z"), None);
        assert_eq!(parse_timestamp("1970-01-01T00:00:00.2Z"), Some(200));
    }
}
