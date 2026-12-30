pub mod bloom;
pub mod dedup;
pub mod dynamic;
pub mod spec;
pub mod transforms;
pub mod validate;

use std::fs::File;
use std::io::{BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::time::Instant;

use csv::{ByteRecord, ReaderBuilder, WriterBuilder};
use serde::Serialize;

use crate::error::AppError;

use self::dedup::Xxh3Deduper;
use self::validate::{
    is_valid_currency, is_valid_email, is_valid_iso_date, parse_amount_cents, strip_html_into,
};

pub const EXPECTED_COLUMNS: usize = 8;
pub const EXPECTED_HEADER: &str = "id,name,email,company,amount,currency,created_at,notes_html";
const IO_BUF_CAPACITY: usize = 256 * 1024;

#[derive(Debug, Clone)]
pub struct RunConfig {
    pub input: PathBuf,
    pub clean_out: PathBuf,
    pub errors_out: PathBuf,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunStats {
    pub engine: &'static str,
    pub total: u64,
    pub clean: u64,
    pub duplicates: u64,
    pub invalid: u64,
    pub wall_ms: f64,
    pub rows_per_sec: f64,
}

#[derive(Serialize)]
struct CleanRecord<'a> {
    id: &'a str,
    name: &'a str,
    email: &'a str,
    company: &'a str,
    amount: f64,
    currency: &'a str,
    created_at: &'a str,
    notes: &'a str,
}

struct RowScratch {
    email_lower: String,
    currency_upper: String,
    notes_clean: String,
    raw_row: String,
    json_buf: Vec<u8>,
}

impl RowScratch {
    fn new() -> Self {
        Self {
            email_lower: String::with_capacity(64),
            currency_upper: String::with_capacity(8),
            notes_clean: String::with_capacity(128),
            raw_row: String::with_capacity(256),
            json_buf: Vec::with_capacity(512),
        }
    }
}

fn validate_header(header: &ByteRecord) -> Result<(), AppError> {
    let expected: [&[u8]; EXPECTED_COLUMNS] = [
        b"id",
        b"name",
        b"email",
        b"company",
        b"amount",
        b"currency",
        b"created_at",
        b"notes_html",
    ];
    let matches = header.len() == EXPECTED_COLUMNS
        && expected
            .iter()
            .zip(header.iter())
            .all(|(exp, got)| got.trim_ascii() == *exp);

    if !matches {
        let actual = header
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect::<Vec<_>>()
            .join(",");
        return Err(AppError::InvalidHeader {
            expected: EXPECTED_HEADER,
            actual,
        });
    }
    Ok(())
}

fn format_raw_row(record: &ByteRecord, out: &mut String) {
    out.clear();
    for (idx, field) in record.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&String::from_utf8_lossy(field));
    }
}

/// Streams `config.input` row-by-row using a reusable `csv::ByteRecord`,
/// writes valid deduplicated rows to `config.clean_out` (JSONL), and quarantines
/// invalid rows into `config.errors_out` (dead-letter CSV).
pub fn process_csv(config: &RunConfig) -> Result<RunStats, AppError> {
    let start = Instant::now();

    let in_file = File::open(&config.input).map_err(|e| AppError::io(&config.input, e))?;
    let buf_reader = BufReader::with_capacity(IO_BUF_CAPACITY, in_file);
    let mut reader = ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(buf_reader);

    let header = reader
        .byte_headers()
        .map_err(|e| AppError::Csv { row: 1, source: e })?;
    if header.is_empty() {
        return Err(AppError::EmptyInput);
    }
    validate_header(header)?;

    let clean_file =
        File::create(&config.clean_out).map_err(|e| AppError::io(&config.clean_out, e))?;
    let mut clean_writer = BufWriter::with_capacity(IO_BUF_CAPACITY, clean_file);

    let errors_file =
        File::create(&config.errors_out).map_err(|e| AppError::io(&config.errors_out, e))?;
    let errors_buf = BufWriter::with_capacity(IO_BUF_CAPACITY, errors_file);
    let mut errors_writer = WriterBuilder::new().from_writer(errors_buf);
    errors_writer
        .write_record(["row_number", "error_reason", "raw_row"])
        .map_err(|e| AppError::Csv { row: 1, source: e })?;

    let mut record = ByteRecord::new();
    let mut dedup = Xxh3Deduper::new();
    let mut scratch = RowScratch::new();

    let mut total: u64 = 0;
    let mut clean: u64 = 0;
    let mut duplicates: u64 = 0;
    let mut invalid: u64 = 0;

    // CSV file line number (row 1 is the header).
    let mut row_number: u64 = 1;

    while reader
        .read_byte_record(&mut record)
        .map_err(|e| AppError::Csv {
            row: row_number + 1,
            source: e,
        })?
    {
        row_number += 1;
        total += 1;

        let err_reason = process_single_row(
            &record,
            &mut dedup,
            &mut scratch,
            &mut clean_writer,
            &config.clean_out,
        )?;

        match err_reason {
            RowOutcome::Clean => clean += 1,
            RowOutcome::Duplicate => duplicates += 1,
            RowOutcome::Invalid(reason) => {
                invalid += 1;
                format_raw_row(&record, &mut scratch.raw_row);
                let row_str = row_number.to_string();
                errors_writer
                    .write_record([row_str.as_str(), reason, scratch.raw_row.as_str()])
                    .map_err(|e| AppError::Csv {
                        row: row_number,
                        source: e,
                    })?;
            }
        }
    }

    clean_writer
        .flush()
        .map_err(|e| AppError::io(&config.clean_out, e))?;
    errors_writer
        .flush()
        .map_err(|e| AppError::io(&config.errors_out, e))?;

    let wall_ms = start.elapsed().as_secs_f64() * 1000.0;
    let rows_per_sec = if wall_ms > 0.0 {
        (total as f64) / (wall_ms / 1000.0)
    } else {
        0.0
    };

    Ok(RunStats {
        engine: "rust",
        total,
        clean,
        duplicates,
        invalid,
        wall_ms,
        rows_per_sec,
    })
}

enum RowOutcome {
    Clean,
    Duplicate,
    Invalid(&'static str),
}

fn process_single_row(
    record: &ByteRecord,
    dedup: &mut Xxh3Deduper,
    scratch: &mut RowScratch,
    clean_writer: &mut BufWriter<File>,
    clean_out: &std::path::Path,
) -> Result<RowOutcome, AppError> {
    if record.len() != EXPECTED_COLUMNS {
        return Ok(RowOutcome::Invalid("wrong_column_count"));
    }

    let (
        Some(id_b),
        Some(name_b),
        Some(email_b),
        Some(company_b),
        Some(amount_b),
        Some(curr_b),
        Some(date_b),
        Some(notes_b),
    ) = (
        record.get(0),
        record.get(1),
        record.get(2),
        record.get(3),
        record.get(4),
        record.get(5),
        record.get(6),
        record.get(7),
    )
    else {
        return Ok(RowOutcome::Invalid("wrong_column_count"));
    };

    let (
        Ok(id_raw),
        Ok(name_raw),
        Ok(email_raw),
        Ok(company_raw),
        Ok(amount_raw),
        Ok(curr_raw),
        Ok(date_raw),
        Ok(notes_raw),
    ) = (
        std::str::from_utf8(id_b),
        std::str::from_utf8(name_b),
        std::str::from_utf8(email_b),
        std::str::from_utf8(company_b),
        std::str::from_utf8(amount_b),
        std::str::from_utf8(curr_b),
        std::str::from_utf8(date_b),
        std::str::from_utf8(notes_b),
    )
    else {
        return Ok(RowOutcome::Invalid("invalid_utf8"));
    };

    let id = id_raw.trim();
    if id.is_empty() {
        return Ok(RowOutcome::Invalid("missing_id"));
    }

    let name = name_raw.trim();
    if name.is_empty() {
        return Ok(RowOutcome::Invalid("missing_name"));
    }

    scratch.email_lower.clear();
    scratch
        .email_lower
        .extend(email_raw.trim().chars().map(|c| c.to_ascii_lowercase()));
    if !is_valid_email(&scratch.email_lower) {
        return Ok(RowOutcome::Invalid("invalid_email"));
    }

    let Some((amount, amount_cents)) = parse_amount_cents(amount_raw.trim()) else {
        return Ok(RowOutcome::Invalid("invalid_amount"));
    };

    scratch.currency_upper.clear();
    scratch
        .currency_upper
        .extend(curr_raw.trim().chars().map(|c| c.to_ascii_uppercase()));
    if !is_valid_currency(&scratch.currency_upper) {
        return Ok(RowOutcome::Invalid("invalid_currency"));
    }

    let created_at = date_raw.trim();
    if !is_valid_iso_date(created_at) {
        return Ok(RowOutcome::Invalid("invalid_date"));
    }

    if !dedup.insert_key(
        &scratch.email_lower,
        created_at,
        amount_cents,
        &scratch.currency_upper,
    ) {
        return Ok(RowOutcome::Duplicate);
    }

    strip_html_into(notes_raw, &mut scratch.notes_clean);

    let out_row = CleanRecord {
        id,
        name,
        email: &scratch.email_lower,
        company: company_raw.trim(),
        amount,
        currency: &scratch.currency_upper,
        created_at,
        notes: &scratch.notes_clean,
    };

    scratch.json_buf.clear();
    serde_json::to_writer(&mut scratch.json_buf, &out_row)?;
    scratch.json_buf.push(b'\n');
    clean_writer
        .write_all(&scratch.json_buf)
        .map_err(|e| AppError::io(clean_out, e))?;

    Ok(RowOutcome::Clean)
}
