use std::sync::LazyLock;

use chrono::NaiveDate;
use regex::Regex;

static EMAIL_RE: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$").ok());

/// Checks whether a trimmed, ASCII-lowercased string is a valid email address.
#[inline]
pub fn is_valid_email(email: &str) -> bool {
    if email.len() < 5 || email.len() > 254 {
        return false;
    }
    match EMAIL_RE.as_ref() {
        Some(re) => re.is_match(email),
        None => false,
    }
}

/// Validates strict `YYYY-MM-DD` calendar dates (rejecting e.g. `2024-02-30` or `2024-1-5`).
#[inline]
pub fn is_valid_iso_date(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    if !bytes[..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..10].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    NaiveDate::parse_from_str(raw, "%Y-%m-%d").is_ok()
}

/// Parses a non-negative finite monetary amount and returns integer cents rounded half-away.
/// Avoids floating-point key drift during deduplication (`12.30` == `12.3`).
#[inline]
pub fn parse_amount_cents(raw: &str) -> Option<(f64, i64)> {
    let val: f64 = raw.parse().ok()?;
    if !val.is_finite() || val < 0.0 {
        return None;
    }
    let scaled = (val * 100.0).round();
    if !scaled.is_finite() || scaled > (i64::MAX as f64) {
        return None;
    }
    let cents = scaled as i64;
    let normalized = (cents as f64) / 100.0;
    Some((normalized, cents))
}

/// Returns `true` if the uppercased currency code is in the supported allowlist.
#[inline]
pub fn is_valid_currency(upper: &str) -> bool {
    matches!(upper, "USD" | "EUR" | "GBP" | "INR" | "JPY")
}

/// Strips `<...>` HTML tags into `out` without regex overhead or per-row allocation.
#[inline]
pub fn strip_html_into(input: &str, out: &mut String) {
    out.clear();
    let mut in_tag = false;
    for ch in input.chars() {
        match ch {
            '<' => in_tag = true,
            '>' if in_tag => in_tag = false,
            _ if !in_tag => out.push(ch),
            _ => {}
        }
    }
    let start = out.len() - out.trim_start().len();
    let end = out.trim_end().len();
    if end <= start {
        out.clear();
    } else {
        if end < out.len() {
            out.truncate(end);
        }
        if start > 0 {
            out.drain(..start);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_emails() {
        assert!(is_valid_email("alice.smith+1@acme.co.in"));
        assert!(!is_valid_email("not-an-email"));
        assert!(!is_valid_email("missing@tld"));
        assert!(!is_valid_email("a@b.c"));
    }

    #[test]
    fn validates_strict_iso_dates() {
        assert!(is_valid_iso_date("2024-02-29"));
        assert!(!is_valid_iso_date("2023-02-29"));
        assert!(!is_valid_iso_date("2024-02-30"));
        assert!(!is_valid_iso_date("2024-1-5"));
        assert!(!is_valid_iso_date("2024/01/05"));
    }

    #[test]
    fn parses_amounts_and_currencies() {
        assert_eq!(parse_amount_cents("42.50"), Some((42.5, 4250)));
        assert_eq!(parse_amount_cents("0"), Some((0.0, 0)));
        assert_eq!(parse_amount_cents("-1.00"), None);
        assert_eq!(parse_amount_cents("NaN"), None);
        assert_eq!(parse_amount_cents("inf"), None);
        assert_eq!(parse_amount_cents("abc"), None);

        assert!(is_valid_currency("USD"));
        assert!(is_valid_currency("INR"));
        assert!(!is_valid_currency("BTC"));
    }

    #[test]
    fn strips_html_tags() {
        let mut buf = String::new();
        strip_html_into("  <p>Hello <b>world</b>!</p>  ", &mut buf);
        assert_eq!(buf, "Hello world!");
        strip_html_into("plain text", &mut buf);
        assert_eq!(buf, "plain text");
    }
}
