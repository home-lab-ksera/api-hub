//! shiguredo_s3 の SystemTime と、API の JSON に出す日時文字列の変換。

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::errors::api_error::ApiError;

const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    (year as i32, month, day)
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let y = if month <= 2 {
        year as i64 - 1
    } else {
        year as i64
    };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe as i64 - 719468
}

/// HTTP ヘッダーと同じ IMF-fixdate（`Wed, 21 Oct 2026 07:28:00 GMT`）。
pub(crate) fn format_imf_fixdate(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let days = (secs / 86400) as i64;
    let tod = (secs % 86400) as u32;
    let (year, month, day) = civil_from_days(days);
    let weekday = ((days % 7 + 4 + 7) % 7) as usize;
    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        WEEKDAYS[weekday],
        day,
        MONTHS[(month - 1) as usize],
        year,
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60
    )
}

/// S3 の XML と同じ ISO 8601（ミリ秒付き、UTC）。
pub(crate) fn format_iso8601(time: SystemTime) -> String {
    let dur = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = dur.as_secs();
    let days = (secs / 86400) as i64;
    let tod = (secs % 86400) as u32;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        year,
        month,
        day,
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60,
        dur.subsec_millis()
    )
}

pub(crate) fn format_imf_fixdate_opt(time: Option<SystemTime>) -> Option<String> {
    time.map(format_imf_fixdate)
}

pub(crate) fn format_iso8601_opt(time: Option<SystemTime>) -> Option<String> {
    time.map(format_iso8601)
}

/// IMF-fixdate 文字列を SystemTime に戻す。If-Modified-Since などの転送用。
pub(crate) fn parse_imf_fixdate(value: &str) -> Result<SystemTime, ApiError> {
    shiguredo_s3::types::validate_imf_fixdate(value)
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let invalid = || ApiError::BadRequest("invalid HTTP date".to_string());
    let (_, rest) = value.split_once(", ").ok_or_else(invalid)?;
    let mut parts = rest.split(' ');
    let day: u32 = parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(invalid)?;
    let month_name = parts.next().ok_or_else(invalid)?;
    let month = MONTHS
        .iter()
        .position(|name| *name == month_name)
        .map(|index| index as u32 + 1)
        .ok_or_else(invalid)?;
    let year: i32 = parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(invalid)?;
    let clock = parts.next().ok_or_else(invalid)?;
    let mut clock_parts = clock.split(':');
    let hour: u32 = clock_parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(invalid)?;
    let minute: u32 = clock_parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(invalid)?;
    let second: u32 = clock_parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(invalid)?;
    if parts.next() != Some("GMT") || parts.next().is_some() {
        return Err(invalid());
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return Err(invalid());
    }
    let secs = days as u64 * 86400 + hour as u64 * 3600 + minute as u64 * 60 + second as u64;
    Ok(UNIX_EPOCH + Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn imf_fixdate_roundtrip() {
        let time = parse_imf_fixdate("Wed, 21 Oct 2026 07:28:00 GMT").unwrap();
        assert_eq!(format_imf_fixdate(time), "Wed, 21 Oct 2026 07:28:00 GMT");
    }

    #[test]
    fn invalid_imf_fixdate_is_rejected() {
        assert!(parse_imf_fixdate("not a date").is_err());
    }
}
