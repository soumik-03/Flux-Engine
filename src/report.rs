use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufRead, BufReader};

use serde::Serialize;

use crate::engine::spec::OutputFormat;
use crate::error::AppError;
use crate::store::JobRecord;

const PAGE_W: f64 = 595.0;
const PAGE_H: f64 = 842.0;
const MARGIN: f64 = 40.0;
const CONTENT_W: f64 = PAGE_W - 2.0 * MARGIN;

/// Escapes text for PDF literal strings `( ... )` and converts non-printable/non-ASCII bytes safely.
fn pdf_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        let safe = if ch.is_ascii() && (ch as u8) >= 0x20 && (ch as u8) <= 0x7e {
            ch
        } else {
            '?'
        };
        match safe {
            '(' => out.push_str("\\("),
            ')' => out.push_str("\\)"),
            '\\' => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out
}

fn truncate_chars(s: &str, max_len: usize) -> String {
    let mut out: String = s.chars().take(max_len).collect();
    if s.chars().count() > max_len && max_len >= 3 {
        out.truncate(out.chars().take(max_len - 3).map(char::len_utf8).sum());
        out.push_str("...");
    }
    out
}

fn fmt_num(n: u64) -> String {
    let s = n.to_string();
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, &b) in bytes.iter().enumerate() {
        if i > 0 && (bytes.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(b as char);
    }
    out
}

struct PdfDraw(String);

impl PdfDraw {
    fn new() -> Self {
        Self(String::with_capacity(4096))
    }

    fn fill_rgb(&mut self, r: f64, g: f64, b: f64) {
        let _ = writeln!(self.0, "{r:.3} {g:.3} {b:.3} rg");
    }

    fn stroke_rgb(&mut self, r: f64, g: f64, b: f64) {
        let _ = writeln!(self.0, "{r:.3} {g:.3} {b:.3} RG");
    }

    fn rect_fill(&mut self, x: f64, y: f64, w: f64, h: f64) {
        let _ = writeln!(self.0, "{x:.1} {y:.1} {w:.1} {h:.1} re f");
    }

    fn rect_stroke(&mut self, x: f64, y: f64, w: f64, h: f64, line_w: f64) {
        let _ = writeln!(self.0, "{line_w:.2} w {x:.1} {y:.1} {w:.1} {h:.1} re S");
    }

    fn text(&mut self, font: &str, size: f64, x: f64, y: f64, msg: &str) {
        let escaped = pdf_escape(msg);
        let _ = writeln!(
            self.0,
            "BT /{font} {size:.1} Tf {x:.1} {y:.1} Td ({escaped}) Tj ET"
        );
    }
}

struct ReportSamples {
    error_counts: Vec<(String, u64)>,
    sample_errors: Vec<(String, String, String)>,
    sample_clean: Vec<String>,
}

fn collect_samples(job: &JobRecord) -> ReportSamples {
    let mut counts: HashMap<String, u64> = HashMap::new();
    let mut sample_errors = Vec::new();

    if let Ok(file) = File::open(&job.errors_path) {
        let mut rdr = csv::ReaderBuilder::new()
            .has_headers(true)
            .flexible(true)
            .from_reader(BufReader::with_capacity(64 * 1024, file));
        let mut rec = csv::StringRecord::new();
        while let Ok(true) = rdr.read_record(&mut rec) {
            let row_no = rec.get(0).unwrap_or("?").to_string();
            let reason = rec.get(1).unwrap_or("unknown").to_string();
            let raw = rec.get(2).unwrap_or("").to_string();
            *counts.entry(reason.clone()).or_insert(0) += 1;
            if sample_errors.len() < 6 {
                sample_errors.push((row_no, reason, raw));
            }
        }
    }

    let mut error_counts: Vec<(String, u64)> = counts.into_iter().collect();
    error_counts.sort_by_key(|(_, c)| std::cmp::Reverse(*c));
    error_counts.truncate(6);

    let mut sample_clean = Vec::new();
    if let Ok(file) = File::open(&job.clean_path) {
        let reader = BufReader::with_capacity(32 * 1024, file);
        for line in reader.lines().take(5).map_while(Result::ok) {
            sample_clean.push(line);
        }
    }

    ReportSamples {
        error_counts,
        sample_errors,
        sample_clean,
    }
}

/// Generates a clean, self-contained single-page PDF 1.4 summary report for a completed job.
/// Streams input artifacts with bounded buffers so memory stays small even for huge jobs.
pub fn generate_job_pdf(job: &JobRecord) -> Result<Vec<u8>, AppError> {
    let samples = collect_samples(job);
    let stats = job
        .stats
        .as_ref()
        .ok_or_else(|| AppError::ArtifactNotReady {
            id: job.id.to_string(),
            kind: "report.pdf",
        })?;

    let mut d = PdfDraw::new();

    // Soft warm paper background strip header accent
    d.fill_rgb(0.043, 0.051, 0.067); // Obsidian header #0B0D11
    d.rect_fill(0.0, PAGE_H - 112.0, PAGE_W, 112.0);
    d.fill_rgb(1.0, 0.282, 0.0); // Signal orange bar #FF4800
    d.rect_fill(0.0, PAGE_H - 116.0, PAGE_W, 4.0);

    d.fill_rgb(1.0, 1.0, 1.0);
    d.text(
        "F2",
        22.0,
        MARGIN,
        PAGE_H - 48.0,
        "FluxEngine Data Cleaning Report",
    );
    d.fill_rgb(0.75, 0.78, 0.84);
    d.text(
        "F3",
        9.5,
        MARGIN,
        PAGE_H - 70.0,
        &format!("Job ID: {}   |   Preset: {}", job.id, job.pipeline),
    );
    d.text(
        "F3",
        9.5,
        MARGIN,
        PAGE_H - 86.0,
        &format!(
            "Completed: {}   |   Output: {:?}   |   Wall: {:.1} ms ({} rows/sec)",
            job.updated_at.format("%Y-%m-%d %H:%M:%S UTC"),
            job.output_format,
            stats.wall_ms,
            fmt_num(stats.rows_per_sec.round() as u64)
        ),
    );

    // 4 KPI Summary Cards
    let card_y = PAGE_H - 208.0;
    let card_h = 72.0;
    let gap = 10.0;
    let card_w = (CONTENT_W - 3.0 * gap) / 4.0;
    let total_f = (stats.total.max(1)) as f64;

    let cards = [
        (
            "TOTAL ROWS",
            fmt_num(stats.total),
            "100% scanned",
            (0.07, 0.08, 0.11),
        ),
        (
            "CLEAN ROWS",
            fmt_num(stats.clean),
            &format!(
                "{:.1}% ready to use",
                (stats.clean as f64 / total_f) * 100.0
            ),
            (0.06, 0.52, 0.35),
        ),
        (
            "DUPLICATES",
            fmt_num(stats.duplicates),
            &format!(
                "{:.1}% removed",
                (stats.duplicates as f64 / total_f) * 100.0
            ),
            (0.71, 0.33, 0.04),
        ),
        (
            "QUARANTINED",
            fmt_num(stats.invalid),
            &format!(
                "{:.1}% in errors.csv",
                (stats.invalid as f64 / total_f) * 100.0
            ),
            (0.73, 0.11, 0.11),
        ),
    ];

    for (idx, (label, val, sub, (r, g, b))) in cards.iter().enumerate() {
        let x = MARGIN + (idx as f64) * (card_w + gap);
        d.fill_rgb(0.965, 0.957, 0.937);
        d.rect_fill(x, card_y, card_w, card_h);
        d.stroke_rgb(0.83, 0.81, 0.76);
        d.rect_stroke(x, card_y, card_w, card_h, 0.8);
        d.fill_rgb(*r, *g, *b);
        d.rect_fill(x, card_y + card_h - 4.0, card_w, 4.0);

        d.fill_rgb(0.35, 0.37, 0.42);
        d.text("F2", 7.8, x + 10.0, card_y + 52.0, label);
        d.fill_rgb(*r, *g, *b);
        d.text("F2", 18.0, x + 10.0, card_y + 28.0, val);
        d.fill_rgb(0.40, 0.42, 0.47);
        d.text("F1", 8.0, x + 10.0, card_y + 12.0, sub);
    }

    // Outcome Breakdown Horizontal Bar
    let bar_y = card_y - 36.0;
    d.fill_rgb(0.10, 0.11, 0.13);
    d.text("F2", 10.5, MARGIN, bar_y + 20.0, "Row Outcome Breakdown");

    let clean_w = CONTENT_W * (stats.clean as f64 / total_f);
    let dup_w = CONTENT_W * (stats.duplicates as f64 / total_f);
    let err_w = (CONTENT_W - clean_w - dup_w).max(0.0);

    d.fill_rgb(0.06, 0.73, 0.51);
    if clean_w > 0.0 {
        d.rect_fill(MARGIN, bar_y, clean_w, 12.0);
    }
    d.fill_rgb(0.96, 0.62, 0.04);
    if dup_w > 0.0 {
        d.rect_fill(MARGIN + clean_w, bar_y, dup_w, 12.0);
    }
    d.fill_rgb(0.94, 0.27, 0.27);
    if err_w > 0.0 {
        d.rect_fill(MARGIN + clean_w + dup_w, bar_y, err_w, 12.0);
    }
    d.stroke_rgb(0.75, 0.73, 0.68);
    d.rect_stroke(MARGIN, bar_y, CONTENT_W, 12.0, 0.6);

    // Top Error Reasons Table
    let mut y = bar_y - 34.0;
    d.fill_rgb(0.10, 0.11, 0.13);
    d.text("F2", 11.5, MARGIN, y, "Top Quarantine Error Reasons");
    y -= 6.0;
    d.fill_rgb(0.83, 0.81, 0.76);
    d.rect_fill(MARGIN, y, CONTENT_W, 0.8);
    y -= 16.0;

    if samples.error_counts.is_empty() {
        d.fill_rgb(0.06, 0.52, 0.35);
        d.text(
            "F1",
            9.5,
            MARGIN,
            y,
            "No quarantined errors — 100% of rows passed validation!",
        );
        y -= 18.0;
    } else {
        let max_err = samples.error_counts[0].1.max(1) as f64;
        for (reason, cnt) in &samples.error_counts {
            d.fill_rgb(0.15, 0.16, 0.20);
            d.text("F3", 9.0, MARGIN, y, &truncate_chars(reason, 36));

            let bar_x = MARGIN + 225.0;
            let bar_max_w = 215.0;
            let w = bar_max_w * (*cnt as f64 / max_err);
            d.fill_rgb(0.93, 0.92, 0.90);
            d.rect_fill(bar_x, y - 2.0, bar_max_w, 9.0);
            d.fill_rgb(0.88, 0.26, 0.26);
            d.rect_fill(bar_x, y - 2.0, w.max(2.0), 9.0);

            d.fill_rgb(0.15, 0.16, 0.20);
            d.text(
                "F2",
                9.0,
                bar_x + bar_max_w + 10.0,
                y,
                &format!("{} rows", fmt_num(*cnt)),
            );
            y -= 18.0;
        }
    }

    // Sample Cleaned Rows
    y -= 14.0;
    d.fill_rgb(0.10, 0.11, 0.13);
    d.text(
        "F2",
        11.5,
        MARGIN,
        y,
        "Sample Clean Output Rows (PII Masked & Normalized)",
    );
    y -= 6.0;
    d.fill_rgb(0.83, 0.81, 0.76);
    d.rect_fill(MARGIN, y, CONTENT_W, 0.8);
    y -= 15.0;

    if samples.sample_clean.is_empty() {
        d.fill_rgb(0.45, 0.47, 0.52);
        d.text("F1", 9.0, MARGIN, y, "No clean rows written.");
        y -= 15.0;
    } else {
        for line in &samples.sample_clean {
            d.fill_rgb(0.965, 0.985, 0.972);
            d.rect_fill(MARGIN, y - 4.0, CONTENT_W, 14.5);
            d.fill_rgb(0.08, 0.28, 0.20);
            d.text("F3", 7.4, MARGIN + 6.0, y, &truncate_chars(line, 112));
            y -= 17.0;
        }
    }

    // Sample Quarantined Rows
    y -= 14.0;
    d.fill_rgb(0.10, 0.11, 0.13);
    d.text(
        "F2",
        11.5,
        MARGIN,
        y,
        "Sample Quarantined Rows (From errors.csv)",
    );
    y -= 6.0;
    d.fill_rgb(0.83, 0.81, 0.76);
    d.rect_fill(MARGIN, y, CONTENT_W, 0.8);
    y -= 15.0;

    if samples.sample_errors.is_empty() {
        d.fill_rgb(0.06, 0.52, 0.35);
        d.text("F1", 9.0, MARGIN, y, "No rejected rows.");
    } else {
        for (row_no, reason, raw) in &samples.sample_errors {
            if y < 65.0 {
                break;
            }
            d.fill_rgb(0.992, 0.955, 0.955);
            d.rect_fill(MARGIN, y - 4.0, CONTENT_W, 14.5);
            d.fill_rgb(0.58, 0.10, 0.10);
            let msg = format!("Line {row_no} [{reason}]: {raw}");
            d.text("F3", 7.4, MARGIN + 6.0, y, &truncate_chars(&msg, 112));
            y -= 17.0;
        }
    }

    // Footer
    d.fill_rgb(0.83, 0.81, 0.76);
    d.rect_fill(MARGIN, 42.0, CONTENT_W, 0.7);
    d.fill_rgb(0.42, 0.45, 0.50);
    d.text(
        "F1",
        8.5,
        MARGIN,
        28.0,
        "Generated automatically by FluxEngine (Rust Streaming CSV Sanitization Engine) - MIT License",
    );

    Ok(assemble_pdf(&d.0))
}

#[derive(Debug, Clone, Serialize)]
pub struct NamedCount {
    pub label: String,
    pub count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sum: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NumericSummary {
    pub column: String,
    pub count: u64,
    pub sum: f64,
    pub avg: f64,
    pub min: f64,
    pub max: f64,
    pub buckets: Vec<NamedCount>,
}

#[derive(Debug, Clone, Serialize)]
pub struct JobAnalytics {
    pub job_id: String,
    pub pipeline: String,
    pub total: u64,
    pub clean: u64,
    pub duplicates: u64,
    pub invalid: u64,
    pub wall_ms: f64,
    pub rows_per_sec: f64,
    pub pii_redacted_rows: u64,
    pub numeric_summary: Option<NumericSummary>,
    pub category_column: Option<String>,
    pub categories: Vec<NamedCount>,
    pub error_reasons: Vec<NamedCount>,
    pub sample_columns: Vec<String>,
    pub sample_rows: Vec<Vec<String>>,
}

const NUMERIC_CANDIDATES: &[&str] = &["amount", "price", "expected_ctc"];
const CATEGORY_CANDIDATES: &[&str] = &["currency", "company", "status"];

/// Streams a completed job's clean and dead-letter artifacts to compute Power BI-style
/// executive metrics, category breakdowns, numeric histogram, and preview table rows.
pub fn compute_job_analytics(job: &JobRecord) -> Result<JobAnalytics, AppError> {
    let stats = job
        .stats
        .as_ref()
        .ok_or_else(|| AppError::ArtifactNotReady {
            id: job.id.to_string(),
            kind: "analytics",
        })?;

    // 1. Error reasons from errors.csv
    let mut err_map: HashMap<String, u64> = HashMap::new();
    if let Ok(file) = File::open(&job.errors_path) {
        let mut rdr = csv::ReaderBuilder::new()
            .has_headers(true)
            .flexible(true)
            .from_reader(BufReader::with_capacity(64 * 1024, file));
        let mut rec = csv::StringRecord::new();
        while let Ok(true) = rdr.read_record(&mut rec) {
            let reason = rec.get(1).unwrap_or("unknown").to_string();
            *err_map.entry(reason).or_insert(0) += 1;
        }
    }
    let mut error_reasons: Vec<NamedCount> = err_map
        .into_iter()
        .map(|(label, count)| NamedCount {
            label,
            count,
            sum: None,
        })
        .collect();
    error_reasons.sort_by_key(|x| std::cmp::Reverse(x.count));
    error_reasons.truncate(8);

    // 2. Stream clean artifact (JSONL or CSV)
    let mut pii_redacted_rows = 0u64;
    let mut num_col: Option<String> = None;
    let mut cat_col: Option<String> = None;
    let mut num_vals: Vec<f64> = Vec::new();
    let mut num_sum = 0.0f64;
    let mut num_count = 0u64;
    let mut num_min = f64::INFINITY;
    let mut num_max = f64::NEG_INFINITY;
    let mut cat_map: HashMap<String, (u64, f64)> = HashMap::new();
    let mut sample_columns: Vec<String> = Vec::new();
    let mut sample_rows: Vec<Vec<String>> = Vec::new();
    let sample_cap = 8usize;
    let hist_cap = 100_000usize;

    let mut visit_row = |pairs: &[(String, String)], raw_line: &str| {
        if raw_line.contains("[REDACTED_") {
            pii_redacted_rows += 1;
        }
        if sample_columns.is_empty() {
            sample_columns = pairs.iter().map(|(k, _)| k.clone()).collect();
            num_col = NUMERIC_CANDIDATES
                .iter()
                .find(|c| pairs.iter().any(|(k, _)| k == *c))
                .map(|s| (*s).to_string());
            cat_col = CATEGORY_CANDIDATES
                .iter()
                .find(|c| pairs.iter().any(|(k, _)| k == *c))
                .map(|s| (*s).to_string());
        }
        if sample_rows.len() < sample_cap {
            sample_rows.push(pairs.iter().map(|(_, v)| v.clone()).collect());
        }

        let mut row_num: Option<f64> = None;
        if let Some(nc) = &num_col {
            if let Some((_, val_s)) = pairs.iter().find(|(k, _)| k == nc) {
                if let Ok(v) = val_s.parse::<f64>() {
                    if v.is_finite() {
                        row_num = Some(v);
                        num_sum += v;
                        num_count += 1;
                        if v < num_min {
                            num_min = v;
                        }
                        if v > num_max {
                            num_max = v;
                        }
                        if num_vals.len() < hist_cap {
                            num_vals.push(v);
                        }
                    }
                }
            }
        }

        if let Some(cc) = &cat_col {
            if let Some((_, cval)) = pairs.iter().find(|(k, _)| k == cc) {
                if !cval.is_empty() && cat_map.len() < 128 {
                    let entry = cat_map.entry(cval.clone()).or_insert((0, 0.0));
                    entry.0 += 1;
                    entry.1 += row_num.unwrap_or(0.0);
                }
            }
        }
    };

    if let Ok(file) = File::open(&job.clean_path) {
        let reader = BufReader::with_capacity(128 * 1024, file);
        match job.output_format {
            OutputFormat::Jsonl => {
                for line in reader.lines().map_while(Result::ok) {
                    if let Ok(serde_json::Value::Object(map)) =
                        serde_json::from_str::<serde_json::Value>(&line)
                    {
                        let pairs: Vec<(String, String)> = map
                            .into_iter()
                            .map(|(k, v)| {
                                let s = match v {
                                    serde_json::Value::String(s) => s,
                                    serde_json::Value::Null => String::new(),
                                    other => other.to_string(),
                                };
                                (k, s)
                            })
                            .collect();
                        visit_row(&pairs, &line);
                    }
                }
            }
            OutputFormat::Csv => {
                let mut rdr = csv::ReaderBuilder::new()
                    .has_headers(true)
                    .flexible(true)
                    .from_reader(reader);
                let headers: Vec<String> = rdr
                    .headers()
                    .map(|h| h.iter().map(String::from).collect())
                    .unwrap_or_default();
                let mut rec = csv::StringRecord::new();
                while let Ok(true) = rdr.read_record(&mut rec) {
                    let pairs: Vec<(String, String)> = headers
                        .iter()
                        .enumerate()
                        .map(|(i, h)| (h.clone(), rec.get(i).unwrap_or("").to_string()))
                        .collect();
                    let raw = rec.iter().collect::<Vec<_>>().join(",");
                    visit_row(&pairs, &raw);
                }
            }
        }
    }

    let numeric_summary = if let (Some(col), true) = (num_col, num_count > 0) {
        let span = (num_max - num_min).max(0.0);
        let bucket_n = 6usize;
        let mut counts = vec![0u64; bucket_n];
        for &v in &num_vals {
            let idx = if span == 0.0 {
                0
            } else {
                (((v - num_min) / span) * (bucket_n as f64)).floor() as usize
            }
            .min(bucket_n - 1);
            counts[idx] += 1;
        }
        let step = if span == 0.0 {
            1.0
        } else {
            span / (bucket_n as f64)
        };
        let buckets = counts
            .into_iter()
            .enumerate()
            .map(|(i, count)| {
                let lo = num_min + (i as f64) * step;
                let hi = lo + step;
                NamedCount {
                    label: format!("{:.0}-{:.0}", lo, hi),
                    count,
                    sum: None,
                }
            })
            .collect();

        Some(NumericSummary {
            column: col,
            count: num_count,
            sum: (num_sum * 100.0).round() / 100.0,
            avg: ((num_sum / (num_count as f64)) * 100.0).round() / 100.0,
            min: num_min,
            max: num_max,
            buckets,
        })
    } else {
        None
    };

    let mut categories: Vec<NamedCount> = cat_map
        .into_iter()
        .map(|(label, (count, sum))| NamedCount {
            label,
            count,
            sum: if num_count > 0 {
                Some((sum * 100.0).round() / 100.0)
            } else {
                None
            },
        })
        .collect();
    categories.sort_by_key(|x| std::cmp::Reverse(x.count));
    categories.truncate(8);

    Ok(JobAnalytics {
        job_id: job.id.to_string(),
        pipeline: job.pipeline.clone(),
        total: stats.total,
        clean: stats.clean,
        duplicates: stats.duplicates,
        invalid: stats.invalid,
        wall_ms: stats.wall_ms,
        rows_per_sec: stats.rows_per_sec,
        pii_redacted_rows,
        numeric_summary,
        category_column: cat_col,
        categories,
        error_reasons,
        sample_columns,
        sample_rows,
    })
}

fn assemble_pdf(content_stream: &str) -> Vec<u8> {
    let stream_bytes = content_stream.as_bytes();
    let objects: Vec<Vec<u8>> = vec![
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n".to_vec(),
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n".to_vec(),
        format!(
            "3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {PAGE_W:.0} {PAGE_H:.0}] \
             /Resources << /Font << /F1 4 0 R /F2 5 0 R /F3 6 0 R >> >> /Contents 7 0 R >>\nendobj\n"
        )
        .into_bytes(),
        b"4 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n".to_vec(),
        b"5 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>\nendobj\n".to_vec(),
        b"6 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Courier >>\nendobj\n".to_vec(),
        {
            let mut v = format!(
                "7 0 obj\n<< /Length {} >>\nstream\n",
                stream_bytes.len()
            )
            .into_bytes();
            v.extend_from_slice(stream_bytes);
            v.extend_from_slice(b"\nendstream\nendobj\n");
            v
        },
    ];

    let mut pdf = Vec::with_capacity(stream_bytes.len() + 1024);
    pdf.extend_from_slice(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n");

    let mut offsets = Vec::with_capacity(objects.len());
    for obj in &objects {
        offsets.push(pdf.len());
        pdf.extend_from_slice(obj);
    }

    let xref_offset = pdf.len();
    let _ = writeln!(pdf_writer(&mut pdf), "xref\n0 {}", objects.len() + 1);
    pdf.extend_from_slice(b"0000000000 65535 f \n");
    for off in offsets {
        pdf.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n",
            objects.len() + 1
        )
        .as_bytes(),
    );
    pdf
}

struct VecFmt<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for VecFmt<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

fn pdf_writer(buf: &mut Vec<u8>) -> VecFmt<'_> {
    VecFmt(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::dynamic::PipelineStats;
    use crate::engine::spec::{DedupMode, OutputFormat};
    use crate::store::JobStatus;
    use chrono::Utc;
    use std::fs;
    use tempfile::tempdir;
    use uuid::Uuid;

    #[test]
    fn generates_valid_pdf_with_stats_and_samples() {
        let dir = tempdir().unwrap();
        let clean_path = dir.path().join("clean.jsonl");
        let errors_path = dir.path().join("errors.csv");
        fs::write(
            &clean_path,
            "{\"txn_id\":\"T1\",\"notes\":\"PAN [REDACTED_PAN]\"}\n",
        )
        .unwrap();
        fs::write(
            &errors_path,
            "row_number,error_reason,raw_row\n3,invalid_email_account_email,\"T2,bad\"\n",
        )
        .unwrap();

        let now = Utc::now();
        let job = JobRecord {
            id: Uuid::new_v4(),
            status: JobStatus::Completed,
            pipeline: "fintech_ledger".to_string(),
            output_format: OutputFormat::Jsonl,
            idempotency_key: None,
            input_path: dir.path().join("in.csv"),
            clean_path,
            errors_path,
            created_at: now,
            updated_at: now,
            stats: Some(PipelineStats {
                engine: "rust-pipeline",
                pipeline: "fintech_ledger".to_string(),
                dedup_mode: DedupMode::Exact,
                bloom_memory_bytes: None,
                total: 3,
                clean: 1,
                chunks_emitted: 1,
                duplicates: 1,
                invalid: 1,
                wall_ms: 2.5,
                rows_per_sec: 1200.0,
            }),
            error_message: None,
        };

        let pdf = generate_job_pdf(&job).unwrap();
        let text = String::from_utf8_lossy(&pdf);
        assert!(text.starts_with("%PDF-1.4"));
        assert!(text.contains("FluxEngine Data Cleaning Report"));
        assert!(text.contains("invalid_email_account_email"));
        assert!(text.contains("[REDACTED_PAN]"));
        assert!(text.trim_end().ends_with("%%EOF"));

        let analytics = compute_job_analytics(&job).unwrap();
        assert_eq!(analytics.pii_redacted_rows, 1);
        assert_eq!(analytics.error_reasons.len(), 1);
        assert_eq!(
            analytics.error_reasons[0].label,
            "invalid_email_account_email"
        );
        assert_eq!(analytics.sample_rows.len(), 1);
    }
}
