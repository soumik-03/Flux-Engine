use std::borrow::Cow;
use std::sync::LazyLock;

use chrono::NaiveDate;
use regex::Regex;

use crate::engine::validate::strip_html_into;

static EMAIL_PII_RE: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"(?i)\b[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}\b").ok());
static PAN_RE: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"\b[A-Z]{5}[0-9]{4}[A-Z]\b").ok());
static AADHAAR_RE: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"\b[2-9][0-9]{3}[\s\-]?[0-9]{4}[\s\-]?[0-9]{4}\b").ok());
static CARD_RE: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"\b(?:[0-9][\s\-]?){13,18}[0-9]\b").ok());
static PHONE_RE: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(r"(?:\+?[0-9]{1,3}[\s\-]?)?(?:\(?[0-9]{3}\)?[\s\-]?)[0-9]{3}[\s\-]?[0-9]{4}\b").ok()
});

/// Returns `true` if the digits embedded in `candidate` pass the Luhn checksum.
fn passes_luhn(candidate: &str) -> bool {
    let mut sum = 0u32;
    let mut alt = false;
    let mut digits = 0usize;

    for b in candidate.bytes().rev() {
        if !b.is_ascii_digit() {
            continue;
        }
        let mut d = (b - b'0') as u32;
        if alt {
            d *= 2;
            if d > 9 {
                d -= 9;
            }
        }
        sum += d;
        alt = !alt;
        digits += 1;
    }

    (13..=19).contains(&digits) && sum % 10 == 0
}

/// Redacts common PII patterns (emails, Luhn-valid credit cards, Indian PAN/Aadhaar, phone numbers).
pub fn redact_pii(input: &str) -> Cow<'_, str> {
    let mut text = Cow::Borrowed(input);

    if let Some(re) = EMAIL_PII_RE.as_ref() {
        if re.is_match(&text) {
            text = Cow::Owned(re.replace_all(&text, "[REDACTED_EMAIL]").into_owned());
        }
    }

    if let Some(re) = CARD_RE.as_ref() {
        let has_valid_card = re.find_iter(&text).any(|m| passes_luhn(m.as_str()));
        if has_valid_card {
            let replaced = re.replace_all(&text, |caps: &regex::Captures<'_>| {
                let matched = &caps[0];
                if passes_luhn(matched) {
                    "[REDACTED_CARD]".to_string()
                } else {
                    matched.to_string()
                }
            });
            text = Cow::Owned(replaced.into_owned());
        }
    }

    if let Some(re) = PAN_RE.as_ref() {
        if re.is_match(&text) {
            text = Cow::Owned(re.replace_all(&text, "[REDACTED_PAN]").into_owned());
        }
    }

    if let Some(re) = AADHAAR_RE.as_ref() {
        if re.is_match(&text) {
            text = Cow::Owned(re.replace_all(&text, "[REDACTED_AADHAAR]").into_owned());
        }
    }

    if let Some(re) = PHONE_RE.as_ref() {
        if re.is_match(&text) {
            text = Cow::Owned(re.replace_all(&text, "[REDACTED_PHONE]").into_owned());
        }
    }

    text
}

/// Normalizes common date formats (`YYYY-MM-DD`, `YYYY/MM/DD`, RFC3339 prefix,
/// `DD-MM-YYYY`, `DD/MM/YYYY`, `MM/DD/YYYY`) to canonical `YYYY-MM-DD`.
pub fn normalize_iso_date(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }

    // Handle RFC3339 / ISO timestamp prefixes like 2025-01-15T10:30:00Z.
    let candidate = if trimmed.len() >= 10
        && trimmed.as_bytes()[4] == b'-'
        && trimmed.as_bytes()[7] == b'-'
        && (trimmed.len() == 10 || trimmed.as_bytes()[10] == b'T' || trimmed.as_bytes()[10] == b' ')
    {
        &trimmed[..10]
    } else {
        trimmed
    };

    for fmt in ["%Y-%m-%d", "%Y/%m/%d", "%d-%m-%Y", "%d/%m/%Y", "%m/%d/%Y"] {
        if let Ok(dt) = NaiveDate::parse_from_str(candidate, fmt) {
            return Some(dt.format("%Y-%m-%d").to_string());
        }
    }
    None
}

/// Strips HTML tags using the shared zero-regex byte scanner.
pub fn strip_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    strip_html_into(input, &mut out);
    out
}

/// Splits `text` into overlapping Unicode character chunks for RAG ingestion.
/// Caller guarantees `chunk_size > 0 && overlap < chunk_size`.
pub fn chunk_text(text: &str, chunk_size: usize, overlap: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    if chars.is_empty() {
        return vec![String::new()];
    }
    if chars.len() <= chunk_size {
        return vec![text.to_string()];
    }

    let step = chunk_size - overlap;
    let mut chunks = Vec::new();
    let mut start = 0usize;
    while start < chars.len() {
        let end = (start + chunk_size).min(chars.len());
        chunks.push(chars[start..end].iter().collect());
        if end == chars.len() {
            break;
        }
        start += step;
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_all_pii_patterns_without_false_positive_non_luhn_number() {
        let sample = "Email bob@acme.io, PAN ABCDE1234F, Aadhaar 2345 6789 0123, phone +91-9876543210, card 4111-1111-1111-1111";
        let out = redact_pii(sample);
        assert!(out.contains("[REDACTED_EMAIL]"));
        assert!(out.contains("[REDACTED_PAN]"));
        assert!(out.contains("[REDACTED_AADHAAR]"));
        assert!(out.contains("[REDACTED_PHONE]"));
        assert!(out.contains("[REDACTED_CARD]"));

        // Non-Luhn 16-digit order ID should NOT be redacted as a card (Luhn sum = 61).
        let order = "order_ref=1111222233334445";
        assert!(!redact_pii(order).contains("[REDACTED_CARD]"));
    }

    #[test]
    fn normalizes_common_dates() {
        assert_eq!(
            normalize_iso_date("2025-01-15").as_deref(),
            Some("2025-01-15")
        );
        assert_eq!(
            normalize_iso_date("2025-01-15T14:30:00Z").as_deref(),
            Some("2025-01-15")
        );
        assert_eq!(
            normalize_iso_date("15/01/2025").as_deref(),
            Some("2025-01-15")
        );
        assert_eq!(
            normalize_iso_date("01/25/2025").as_deref(),
            Some("2025-01-25")
        );
        assert_eq!(
            normalize_iso_date("2025/03/09").as_deref(),
            Some("2025-03-09")
        );
        assert_eq!(normalize_iso_date("not-a-date"), None);
    }

    #[test]
    fn chunks_text_with_overlap() {
        let chunks = chunk_text("abcdefghij", 4, 1);
        assert_eq!(chunks, vec!["abcd", "defg", "ghij"]);
    }
}
