//! SQL and ISO local timestamps. RowData stores milliseconds since the epoch,
//! so sub-millisecond digits must be zero for a lossless conversion.

const DAY: i64 = 86_400_000;

const fn year_start(year: i64) -> i64 {
    let y = year - 1;
    365 * y + y / 4 - y / 100 + y / 400
}

fn month_lengths(year: i64) -> [i64; 12] {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    [
        31,
        28 + i64::from(leap),
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ]
}

pub(super) fn format(millis: i64, precision: u8, separator: char) -> Option<String> {
    let days = millis.div_euclid(DAY) + year_start(1970);
    if precision > 9 || !(0..year_start(10000)).contains(&days) {
        return None;
    }
    let (mut year, mut end) = (1, 10000);
    while year + 1 < end {
        let mid = (year + end) / 2;
        if year_start(mid) <= days {
            year = mid;
        } else {
            end = mid;
        }
    }
    let mut day = days - year_start(year) + 1;
    let mut month = 1;
    for length in month_lengths(year) {
        if day <= length {
            break;
        }
        day -= length;
        month += 1;
    }
    let time = millis.rem_euclid(DAY);
    let hour = time / 3_600_000;
    let minute = time / 60_000 % 60;
    let second = time / 1000 % 60;
    let mut result =
        format!("{year:04}-{month:02}-{day:02}{separator}{hour:02}:{minute:02}:{second:02}");
    let fraction = format!("{:03}000000", time % 1000);
    let (digits, rest) = fraction.split_at(usize::from(precision));
    if !rest.bytes().all(|b| b == b'0') {
        return None;
    }
    if !digits.is_empty() {
        result.push('.');
        result.push_str(digits);
    }
    Some(result)
}

pub(super) fn parse(text: &str, precision: u8, separator: char) -> Option<i64> {
    let (date, time) = text.split_once(separator)?;
    let (time, fraction) = match time.split_once('.') {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (time, ""),
    };
    if precision > 9
        || fraction.len() > usize::from(precision)
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().skip(3).all(|b| b == b'0')
    {
        return None;
    }
    let digits = |s: &str, len| {
        if s.len() != len || !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse::<i64>().ok()
    };
    let (y, md) = date.split_once('-')?;
    let (m, d) = md.split_once('-')?;
    let (h, ms) = time.split_once(':')?;
    let (min, sec) = ms.split_once(':')?;
    let year = digits(y, 4)?;
    let month = digits(m, 2)? as usize;
    let day = digits(d, 2)?;
    let hour = digits(h, 2)?;
    let minute = digits(min, 2)?;
    let second = digits(sec, 2)?;
    let months = month_lengths(year);
    if year == 0
        || !(1..=12).contains(&month)
        || !(1..=months[month - 1]).contains(&day)
        || hour >= 24
        || minute >= 60
        || second >= 60
    {
        return None;
    }
    let days =
        year_start(year) - year_start(1970) + months[..month - 1].iter().sum::<i64>() + day - 1;
    let millis = format!("{fraction:0<3}")[..3].parse::<i64>().ok()?;
    Some(days * DAY + ((hour * 60 + minute) * 60 + second) * 1000 + millis)
}
