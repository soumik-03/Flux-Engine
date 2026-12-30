use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::hash::BuildHasherDefault;
use std::io::{BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::time::Instant;

use csv::{ByteRecord, ReaderBuilder, WriterBuilder};
use regex::Regex;
use serde::Serialize;
use serde_json::{Map, Value};
use xxhash_rust::xxh3::xxh3_64;

use crate::engine::bloom::BloomFilter;
use crate::engine::dedup::IdentityHasher;
use crate::engine::spec::{
    ColumnSpec, ColumnType, DedupMode, OutputFormat, PipelineSpec, Transform,
};
use crate::engine::transforms::{chunk_text, normalize_iso_date, redact_pii, strip_html};
use crate::engine::validate::{is_valid_email, is_valid_iso_date};
use crate::error::AppError;

const IO_BUF_CAPACITY: usize = 256 * 1024;

#[derive(Debug, Clone)]
pub struct PipelineRunConfig {
    pub input: PathBuf,
    pub clean_out: PathBuf,
    pub errors_out: PathBuf,
    pub spec: PipelineSpec,
}

#[derive(Debug, Clone, Serialize)]
pub struct JobProgress {
    pub total: u64,
    pub clean: u64,
    pub duplicates: u64,
    pub invalid: u64,
    pub rows_per_sec: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PipelineStats {
    pub engine: &'static str,
    pub pipeline: String,
    pub dedup_mode: DedupMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bloom_memory_bytes: Option<usize>,
    pub total: u64,
    pub clean: u64,
    pub chunks_emitted: u64,
    pub duplicates: u64,
    pub invalid: u64,
    pub wall_ms: f64,
    pub rows_per_sec: f64,
}

const MAX_FUZZY_BUCKET_SIZE: usize = 512;

struct BlockedFuzzyDeduper {
    buckets: HashMap<String, Vec<String>>,
    threshold: f64,
    prefix_len: usize,
}

impl BlockedFuzzyDeduper {
    fn new(threshold: f64, prefix_len: usize) -> Self {
        Self {
            buckets: HashMap::new(),
            threshold,
            prefix_len: prefix_len.max(1),
        }
    }

    fn check_and_insert(&mut self, key: &[u8]) -> bool {
        let normalized = String::from_utf8_lossy(key).to_ascii_lowercase();
        let prefix: String = normalized.chars().take(self.prefix_len).collect();
        let bucket = self.buckets.entry(prefix).or_default();

        for existing in bucket.iter() {
            if strsim::jaro_winkler(existing, &normalized) >= self.threshold {
                return false;
            }
        }
        if bucket.len() < MAX_FUZZY_BUCKET_SIZE {
            bucket.push(normalized);
        }
        true
    }
}

enum DynamicDeduper {
    None,
    Exact(HashSet<u64, BuildHasherDefault<IdentityHasher>>),
    Bloom(BloomFilter),
    Fuzzy(BlockedFuzzyDeduper),
}

impl DynamicDeduper {
    fn from_spec(spec: &PipelineSpec) -> Result<Self, AppError> {
        if spec.dedup.keys.is_empty() {
            return Ok(Self::None);
        }
        match spec.dedup.mode {
            DedupMode::Exact => Ok(Self::Exact(HashSet::default())),
            DedupMode::Bloom => Ok(Self::Bloom(BloomFilter::with_capacity(
                spec.dedup.bloom_expected_items,
                spec.dedup.bloom_fpr,
            )?)),
            DedupMode::FuzzyBlocked => Ok(Self::Fuzzy(BlockedFuzzyDeduper::new(
                spec.dedup.fuzzy_threshold,
                spec.dedup.fuzzy_prefix_len,
            ))),
        }
    }

    fn bloom_memory_bytes(&self) -> Option<usize> {
        match self {
            Self::Bloom(bf) => Some(bf.memory_bytes()),
            _ => None,
        }
    }

    #[inline]
    fn check_and_insert(&mut self, key: &[u8]) -> bool {
        match self {
            Self::None => true,
            Self::Exact(set) => set.insert(xxh3_64(key)),
            Self::Bloom(bf) => bf.check_and_insert(key),
            Self::Fuzzy(fz) => fz.check_and_insert(key),
        }
    }
}

struct CompiledColumn {
    spec: ColumnSpec,
    csv_index: usize,
    regex: Option<Regex>,
}

fn is_valid_url(raw: &str) -> bool {
    let rest = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"));
    match rest {
        Some(after) => {
            !after.is_empty() && !after.contains(char::is_whitespace) && after.contains('.')
        }
        None => false,
    }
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

fn apply_transforms(value: String, transforms: &[Transform]) -> (String, bool) {
    let mut cur = value;
    for t in transforms {
        cur = match t {
            Transform::Trim => cur.trim().to_string(),
            Transform::Lowercase => cur.to_ascii_lowercase(),
            Transform::Uppercase => cur.to_ascii_uppercase(),
            Transform::StripHtml => strip_html(&cur),
            Transform::PiiRedact => redact_pii(&cur).into_owned(),
            Transform::IsoDate => match normalize_iso_date(&cur) {
                Some(norm) => norm,
                None => return (cur, false),
            },
        };
    }
    (cur, true)
}

fn validate_column(col: &CompiledColumn, raw: &str) -> Result<Value, String> {
    let (transformed, transform_ok) = apply_transforms(raw.to_string(), &col.spec.transforms);
    if !transform_ok {
        return Err(format!("invalid_date_{}", col.spec.name));
    }

    if transformed.is_empty() {
        if col.spec.required {
            return Err(format!("missing_{}", col.spec.name));
        }
        return Ok(Value::String(String::new()));
    }

    if let Some(allowed) = &col.spec.allowed_values {
        if !allowed.iter().any(|a| a == &transformed) {
            return Err(format!("disallowed_value_{}", col.spec.name));
        }
    }

    if let Some(re) = &col.regex {
        if !re.is_match(&transformed) {
            return Err(format!("regex_mismatch_{}", col.spec.name));
        }
    }

    match col.spec.col_type {
        ColumnType::String | ColumnType::Currency => Ok(Value::String(transformed)),
        ColumnType::Email => {
            if is_valid_email(&transformed) {
                Ok(Value::String(transformed))
            } else {
                Err(format!("invalid_email_{}", col.spec.name))
            }
        }
        ColumnType::IsoDate => {
            if is_valid_iso_date(&transformed) {
                Ok(Value::String(transformed))
            } else {
                Err(format!("invalid_date_{}", col.spec.name))
            }
        }
        ColumnType::Url => {
            if is_valid_url(&transformed) {
                Ok(Value::String(transformed))
            } else {
                Err(format!("invalid_url_{}", col.spec.name))
            }
        }
        ColumnType::Number => {
            let num: f64 = transformed
                .parse()
                .map_err(|_| format!("invalid_number_{}", col.spec.name))?;
            if !num.is_finite() {
                return Err(format!("invalid_number_{}", col.spec.name));
            }
            if let Some(min) = col.spec.min {
                if num < min {
                    return Err(format!("below_min_{}", col.spec.name));
                }
            }
            if let Some(max) = col.spec.max {
                if num > max {
                    return Err(format!("above_max_{}", col.spec.name));
                }
            }
            match serde_json::Number::from_f64(num) {
                Some(n) => Ok(Value::Number(n)),
                None => Err(format!("invalid_number_{}", col.spec.name)),
            }
        }
    }
}

fn value_to_csv_cell(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Streams `config.input` using a declarative `PipelineSpec`, writing clean records
/// as JSONL or CSV (with optional RAG chunk expansion) and quarantining invalid rows.
pub fn process_with_spec(config: &PipelineRunConfig) -> Result<PipelineStats, AppError> {
    process_with_spec_with_progress(config, 0, |_| {})
}

/// Same as `process_with_spec`, additionally invoking `on_progress` every `emit_every` rows
/// (when `emit_every > 0`) for live SSE monitoring.
pub fn process_with_spec_with_progress<F>(
    config: &PipelineRunConfig,
    emit_every: u64,
    mut on_progress: F,
) -> Result<PipelineStats, AppError>
where
    F: FnMut(JobProgress),
{
    let start = Instant::now();
    config.spec.validate()?;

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

    let mut header_map: HashMap<String, usize> = HashMap::with_capacity(header.len());
    for (idx, field) in header.iter().enumerate() {
        let name = String::from_utf8_lossy(field).trim().to_string();
        header_map.insert(name, idx);
    }

    let mut compiled = Vec::with_capacity(config.spec.columns.len());
    let mut col_pos_by_name: HashMap<&str, usize> =
        HashMap::with_capacity(config.spec.columns.len());
    for (pos, col) in config.spec.columns.iter().enumerate() {
        let Some(&csv_index) = header_map.get(&col.name) else {
            return Err(AppError::MissingColumn {
                column: col.name.clone(),
            });
        };
        let regex = match &col.regex {
            Some(pat) => Some(Regex::new(pat).map_err(|source| AppError::InvalidRegex {
                column: col.name.clone(),
                source,
            })?),
            None => None,
        };
        col_pos_by_name.insert(col.name.as_str(), pos);
        compiled.push(CompiledColumn {
            spec: col.clone(),
            csv_index,
            regex,
        });
    }

    let dedup_positions: Vec<usize> = config
        .spec
        .dedup
        .keys
        .iter()
        .filter_map(|k| col_pos_by_name.get(k.as_str()).copied())
        .collect();

    let chunk_target = config.spec.chunking.as_ref().and_then(|ch| {
        compiled
            .iter()
            .position(|c| c.spec.name == ch.source_column || c.spec.out_key() == ch.source_column)
            .map(|pos| (pos, ch.chunk_size, ch.overlap))
    });

    let (mut jsonl_writer, mut csv_writer) = match config.spec.output_format {
        OutputFormat::Jsonl => {
            let clean_file =
                File::create(&config.clean_out).map_err(|e| AppError::io(&config.clean_out, e))?;
            let clean_buf = BufWriter::with_capacity(IO_BUF_CAPACITY, clean_file);
            (Some(clean_buf), None)
        }
        OutputFormat::Csv => {
            let clean_file =
                File::create(&config.clean_out).map_err(|e| AppError::io(&config.clean_out, e))?;
            let buf = BufWriter::with_capacity(IO_BUF_CAPACITY, clean_file);
            let mut w = WriterBuilder::new().from_writer(buf);
            let mut out_headers: Vec<&str> = compiled.iter().map(|c| c.spec.out_key()).collect();
            if chunk_target.is_some() {
                out_headers.push("chunk_index");
                out_headers.push("chunk_total");
            }
            w.write_record(out_headers)
                .map_err(|e| AppError::Csv { row: 1, source: e })?;
            (None, Some(w))
        }
    };

    let errors_file =
        File::create(&config.errors_out).map_err(|e| AppError::io(&config.errors_out, e))?;
    let errors_buf = BufWriter::with_capacity(IO_BUF_CAPACITY, errors_file);
    let mut errors_writer = WriterBuilder::new().from_writer(errors_buf);
    errors_writer
        .write_record(["row_number", "error_reason", "raw_row"])
        .map_err(|e| AppError::Csv { row: 1, source: e })?;

    let mut deduper = DynamicDeduper::from_spec(&config.spec)?;
    let bloom_memory_bytes = deduper.bloom_memory_bytes();

    let mut record = ByteRecord::new();
    let mut key_buf = Vec::with_capacity(128);
    let mut raw_row = String::with_capacity(256);
    let mut json_buf = Vec::with_capacity(512);
    let mut values: Vec<Value> = Vec::with_capacity(compiled.len());

    let mut total: u64 = 0;
    let mut clean: u64 = 0;
    let mut chunks_emitted: u64 = 0;
    let mut duplicates: u64 = 0;
    let mut invalid: u64 = 0;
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
        values.clear();

        let mut row_err: Option<String> = None;
        for col in &compiled {
            let Some(bytes) = record.get(col.csv_index) else {
                row_err = Some(format!("missing_column_{}", col.spec.name));
                break;
            };
            let Ok(raw_str) = std::str::from_utf8(bytes) else {
                row_err = Some("invalid_utf8".to_string());
                break;
            };
            match validate_column(col, raw_str) {
                Ok(val) => values.push(val),
                Err(reason) => {
                    row_err = Some(reason);
                    break;
                }
            }
        }

        if let Some(reason) = row_err {
            invalid += 1;
            format_raw_row(&record, &mut raw_row);
            let row_str = row_number.to_string();
            errors_writer
                .write_record([row_str.as_str(), reason.as_str(), raw_row.as_str()])
                .map_err(|e| AppError::Csv {
                    row: row_number,
                    source: e,
                })?;
            continue;
        }

        if !dedup_positions.is_empty() {
            key_buf.clear();
            for (idx, &pos) in dedup_positions.iter().enumerate() {
                if idx > 0 {
                    key_buf.push(b'|');
                }
                let cell = value_to_csv_cell(&values[pos]);
                key_buf.extend_from_slice(cell.as_bytes());
            }
            if !deduper.check_and_insert(&key_buf) {
                duplicates += 1;
                continue;
            }
        }

        clean += 1;

        if let Some((pos, chunk_size, overlap)) = chunk_target {
            let src_text = value_to_csv_cell(&values[pos]);
            let chunks = chunk_text(&src_text, chunk_size, overlap);
            let chunk_total = chunks.len();
            for (chunk_idx, chunk) in chunks.into_iter().enumerate() {
                write_output_record(
                    &compiled,
                    &values,
                    Some((pos, chunk, chunk_idx, chunk_total)),
                    &mut jsonl_writer,
                    &mut csv_writer,
                    &mut json_buf,
                    &config.clean_out,
                    row_number,
                )?;
                chunks_emitted += 1;
            }
        } else {
            write_output_record(
                &compiled,
                &values,
                None,
                &mut jsonl_writer,
                &mut csv_writer,
                &mut json_buf,
                &config.clean_out,
                row_number,
            )?;
            chunks_emitted += 1;
        }
        if emit_every > 0 && total.is_multiple_of(emit_every) {
            let elapsed = start.elapsed().as_secs_f64();
            let rps = if elapsed > 0.0 {
                (total as f64) / elapsed
            } else {
                0.0
            };
            on_progress(JobProgress {
                total,
                clean,
                duplicates,
                invalid,
                rows_per_sec: rps,
            });
        }
    }

    if let Some(w) = &mut jsonl_writer {
        w.flush().map_err(|e| AppError::io(&config.clean_out, e))?;
    }
    if let Some(w) = &mut csv_writer {
        w.flush().map_err(|e| AppError::io(&config.clean_out, e))?;
    }
    errors_writer
        .flush()
        .map_err(|e| AppError::io(&config.errors_out, e))?;

    let wall_ms = start.elapsed().as_secs_f64() * 1000.0;
    let rows_per_sec = if wall_ms > 0.0 {
        (total as f64) / (wall_ms / 1000.0)
    } else {
        0.0
    };

    Ok(PipelineStats {
        engine: "rust-pipeline",
        pipeline: config.spec.name.clone(),
        dedup_mode: config.spec.dedup.mode,
        bloom_memory_bytes,
        total,
        clean,
        chunks_emitted,
        duplicates,
        invalid,
        wall_ms,
        rows_per_sec,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct PreviewError {
    pub row_number: u64,
    pub error_reason: String,
    pub raw_row: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PreviewResult {
    pub pipeline: String,
    pub sampled_rows: u64,
    pub clean_count: u64,
    pub duplicate_count: u64,
    pub invalid_count: u64,
    pub sample_clean: Vec<Value>,
    pub sample_errors: Vec<PreviewError>,
}

/// Synchronously validates at most `max_rows` rows from `input` without writing output artifacts.
/// Designed for `POST /v1/jobs/preview` dry-run validation.
pub fn preview_csv(
    input: &std::path::Path,
    spec: &PipelineSpec,
    max_rows: u64,
) -> Result<PreviewResult, AppError> {
    spec.validate()?;

    let in_file = File::open(input).map_err(|e| AppError::io(input, e))?;
    let buf_reader = BufReader::with_capacity(64 * 1024, in_file);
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

    let mut header_map: HashMap<String, usize> = HashMap::with_capacity(header.len());
    for (idx, field) in header.iter().enumerate() {
        let name = String::from_utf8_lossy(field).trim().to_string();
        header_map.insert(name, idx);
    }

    let mut compiled = Vec::with_capacity(spec.columns.len());
    let mut col_pos_by_name: HashMap<&str, usize> = HashMap::with_capacity(spec.columns.len());
    for (pos, col) in spec.columns.iter().enumerate() {
        let Some(&csv_index) = header_map.get(&col.name) else {
            return Err(AppError::MissingColumn {
                column: col.name.clone(),
            });
        };
        let regex = match &col.regex {
            Some(pat) => Some(Regex::new(pat).map_err(|source| AppError::InvalidRegex {
                column: col.name.clone(),
                source,
            })?),
            None => None,
        };
        col_pos_by_name.insert(col.name.as_str(), pos);
        compiled.push(CompiledColumn {
            spec: col.clone(),
            csv_index,
            regex,
        });
    }

    let dedup_positions: Vec<usize> = spec
        .dedup
        .keys
        .iter()
        .filter_map(|k| col_pos_by_name.get(k.as_str()).copied())
        .collect();

    let mut deduper = DynamicDeduper::from_spec(spec)?;
    let mut record = ByteRecord::new();
    let mut key_buf = Vec::with_capacity(128);
    let mut raw_row = String::with_capacity(256);
    let mut values: Vec<Value> = Vec::with_capacity(compiled.len());

    let mut sampled_rows = 0u64;
    let mut clean_count = 0u64;
    let mut duplicate_count = 0u64;
    let mut invalid_count = 0u64;
    let mut sample_clean = Vec::new();
    let mut sample_errors = Vec::new();
    let mut row_number = 1u64;

    while sampled_rows < max_rows
        && reader
            .read_byte_record(&mut record)
            .map_err(|e| AppError::Csv {
                row: row_number + 1,
                source: e,
            })?
    {
        row_number += 1;
        sampled_rows += 1;
        values.clear();

        let mut row_err: Option<String> = None;
        for col in &compiled {
            let Some(bytes) = record.get(col.csv_index) else {
                row_err = Some(format!("missing_column_{}", col.spec.name));
                break;
            };
            let Ok(raw_str) = std::str::from_utf8(bytes) else {
                row_err = Some("invalid_utf8".to_string());
                break;
            };
            match validate_column(col, raw_str) {
                Ok(val) => values.push(val),
                Err(reason) => {
                    row_err = Some(reason);
                    break;
                }
            }
        }

        if let Some(reason) = row_err {
            invalid_count += 1;
            if sample_errors.len() < 10 {
                format_raw_row(&record, &mut raw_row);
                sample_errors.push(PreviewError {
                    row_number,
                    error_reason: reason,
                    raw_row: raw_row.clone(),
                });
            }
            continue;
        }

        if !dedup_positions.is_empty() {
            key_buf.clear();
            for (idx, &pos) in dedup_positions.iter().enumerate() {
                if idx > 0 {
                    key_buf.push(b'|');
                }
                let cell = value_to_csv_cell(&values[pos]);
                key_buf.extend_from_slice(cell.as_bytes());
            }
            if !deduper.check_and_insert(&key_buf) {
                duplicate_count += 1;
                continue;
            }
        }

        clean_count += 1;
        if sample_clean.len() < 5 {
            let mut obj = Map::with_capacity(compiled.len());
            for (idx, col) in compiled.iter().enumerate() {
                obj.insert(col.spec.out_key().to_string(), values[idx].clone());
            }
            sample_clean.push(Value::Object(obj));
        }
    }

    Ok(PreviewResult {
        pipeline: spec.name.clone(),
        sampled_rows,
        clean_count,
        duplicate_count,
        invalid_count,
        sample_clean,
        sample_errors,
    })
}

#[allow(clippy::too_many_arguments)]
fn write_output_record(
    compiled: &[CompiledColumn],
    values: &[Value],
    chunk_override: Option<(usize, String, usize, usize)>,
    jsonl_writer: &mut Option<BufWriter<File>>,
    csv_writer: &mut Option<csv::Writer<BufWriter<File>>>,
    json_buf: &mut Vec<u8>,
    clean_out: &std::path::Path,
    row_number: u64,
) -> Result<(), AppError> {
    if let Some(w) = jsonl_writer.as_mut() {
        let mut obj = Map::with_capacity(compiled.len() + 2);
        for (idx, col) in compiled.iter().enumerate() {
            let val = match &chunk_override {
                Some((target_idx, chunk, _, _)) if *target_idx == idx => {
                    Value::String(chunk.clone())
                }
                _ => values[idx].clone(),
            };
            obj.insert(col.spec.out_key().to_string(), val);
        }
        if let Some((_, _, chunk_idx, chunk_total)) = &chunk_override {
            obj.insert("chunk_index".to_string(), Value::from(*chunk_idx as u64));
            obj.insert("chunk_total".to_string(), Value::from(*chunk_total as u64));
        }
        json_buf.clear();
        serde_json::to_writer(&mut *json_buf, &Value::Object(obj))?;
        json_buf.push(b'\n');
        w.write_all(json_buf)
            .map_err(|e| AppError::io(clean_out, e))?;
    } else if let Some(w) = csv_writer.as_mut() {
        let mut row: Vec<String> = Vec::with_capacity(compiled.len() + 2);
        for (idx, _col) in compiled.iter().enumerate() {
            let cell = match &chunk_override {
                Some((target_idx, chunk, _, _)) if *target_idx == idx => chunk.clone(),
                _ => value_to_csv_cell(&values[idx]),
            };
            row.push(cell);
        }
        if let Some((_, _, chunk_idx, chunk_total)) = &chunk_override {
            row.push(chunk_idx.to_string());
            row.push(chunk_total.to_string());
        }
        w.write_record(row).map_err(|e| AppError::Csv {
            row: row_number,
            source: e,
        })?;
    }
    Ok(())
}
