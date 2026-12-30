use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::AppError;

pub const AVAILABLE_PRESETS: &str = "ecommerce_catalog, fintech_ledger, hr_candidates, ai_rag_prep";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputFormat {
    #[default]
    Jsonl,
    Csv,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DedupMode {
    #[default]
    Exact,
    Bloom,
    /// Prefix-blocked Jaro-Winkler similarity dedup (never O(N²) full-dataset scan).
    FuzzyBlocked,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    #[default]
    String,
    Email,
    Number,
    Currency,
    IsoDate,
    Url,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Transform {
    Trim,
    Lowercase,
    Uppercase,
    StripHtml,
    IsoDate,
    PiiRedact,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnSpec {
    pub name: String,
    #[serde(default)]
    pub output_name: Option<String>,
    #[serde(default)]
    pub required: bool,
    #[serde(default, rename = "type")]
    pub col_type: ColumnType,
    #[serde(default)]
    pub min: Option<f64>,
    #[serde(default)]
    pub max: Option<f64>,
    #[serde(default)]
    pub regex: Option<String>,
    #[serde(default)]
    pub allowed_values: Option<Vec<String>>,
    #[serde(default)]
    pub transforms: Vec<Transform>,
}

impl ColumnSpec {
    pub fn out_key(&self) -> &str {
        self.output_name.as_deref().unwrap_or(self.name.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DedupSpec {
    #[serde(default)]
    pub keys: Vec<String>,
    #[serde(default)]
    pub mode: DedupMode,
    #[serde(default = "default_bloom_items")]
    pub bloom_expected_items: usize,
    #[serde(default = "default_bloom_fpr")]
    pub bloom_fpr: f64,
    /// Jaro-Winkler similarity threshold for `fuzzy_blocked` mode (e.g. `0.90`).
    #[serde(default = "default_fuzzy_threshold")]
    pub fuzzy_threshold: f64,
    /// Number of leading lowercase chars used to bucket candidates in `fuzzy_blocked` mode.
    #[serde(default = "default_fuzzy_prefix_len")]
    pub fuzzy_prefix_len: usize,
}

fn default_bloom_items() -> usize {
    1_000_000
}

fn default_bloom_fpr() -> f64 {
    0.01
}

fn default_fuzzy_threshold() -> f64 {
    0.90
}

fn default_fuzzy_prefix_len() -> usize {
    3
}

impl Default for DedupSpec {
    fn default() -> Self {
        Self {
            keys: Vec::new(),
            mode: DedupMode::Exact,
            bloom_expected_items: default_bloom_items(),
            bloom_fpr: default_bloom_fpr(),
            fuzzy_threshold: default_fuzzy_threshold(),
            fuzzy_prefix_len: default_fuzzy_prefix_len(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkingSpec {
    pub source_column: String,
    pub chunk_size: usize,
    #[serde(default)]
    pub overlap: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineSpec {
    pub name: String,
    #[serde(default)]
    pub output_format: OutputFormat,
    #[serde(default)]
    pub dedup: DedupSpec,
    #[serde(default)]
    pub chunking: Option<ChunkingSpec>,
    pub columns: Vec<ColumnSpec>,
}

impl PipelineSpec {
    pub fn from_file(path: &Path) -> Result<Self, AppError> {
        let raw = fs::read_to_string(path).map_err(|e| AppError::io(path, e))?;
        let spec: Self = serde_json::from_str(&raw)?;
        spec.validate()?;
        Ok(spec)
    }

    pub fn from_preset(name: &str) -> Result<Self, AppError> {
        let spec = match name {
            "ecommerce_catalog" => Self::ecommerce_catalog(),
            "fintech_ledger" => Self::fintech_ledger(),
            "hr_candidates" => Self::hr_candidates(),
            "ai_rag_prep" => Self::ai_rag_prep(),
            _ => {
                return Err(AppError::UnknownPreset {
                    name: name.to_string(),
                    available: AVAILABLE_PRESETS,
                });
            }
        };
        spec.validate()?;
        Ok(spec)
    }

    pub fn validate(&self) -> Result<(), AppError> {
        if self.columns.is_empty() {
            return Err(AppError::InvalidSpec(
                "pipeline spec must declare at least one column".to_string(),
            ));
        }

        for key in &self.dedup.keys {
            if !self.columns.iter().any(|c| c.name == *key) {
                return Err(AppError::InvalidSpec(format!(
                    "dedup key '{key}' is not declared in columns"
                )));
            }
        }

        if let Some(ch) = &self.chunking {
            if ch.chunk_size == 0 {
                return Err(AppError::InvalidSpec(
                    "chunking.chunk_size must be > 0".to_string(),
                ));
            }
            if ch.overlap >= ch.chunk_size {
                return Err(AppError::InvalidSpec(
                    "chunking.overlap must be smaller than chunking.chunk_size".to_string(),
                ));
            }
            if !self
                .columns
                .iter()
                .any(|c| c.name == ch.source_column || c.out_key() == ch.source_column)
            {
                return Err(AppError::InvalidSpec(format!(
                    "chunking.source_column '{}' is not declared in columns",
                    ch.source_column
                )));
            }
        }

        if self.dedup.mode == DedupMode::Bloom {
            if self.dedup.bloom_expected_items == 0 {
                return Err(AppError::InvalidSpec(
                    "dedup.bloom_expected_items must be > 0".to_string(),
                ));
            }
            if !self.dedup.bloom_fpr.is_finite()
                || self.dedup.bloom_fpr <= 0.0
                || self.dedup.bloom_fpr >= 1.0
            {
                return Err(AppError::InvalidSpec(
                    "dedup.bloom_fpr must be strictly between 0.0 and 1.0".to_string(),
                ));
            }
        }

        if self.dedup.mode == DedupMode::FuzzyBlocked {
            if !self.dedup.fuzzy_threshold.is_finite()
                || self.dedup.fuzzy_threshold <= 0.0
                || self.dedup.fuzzy_threshold > 1.0
            {
                return Err(AppError::InvalidSpec(
                    "dedup.fuzzy_threshold must be in (0.0, 1.0]".to_string(),
                ));
            }
            if self.dedup.fuzzy_prefix_len == 0 {
                return Err(AppError::InvalidSpec(
                    "dedup.fuzzy_prefix_len must be > 0".to_string(),
                ));
            }
        }

        Ok(())
    }

    pub fn ecommerce_catalog() -> Self {
        Self {
            name: "ecommerce_catalog".to_string(),
            output_format: OutputFormat::Jsonl,
            dedup: DedupSpec {
                keys: vec!["sku".to_string()],
                ..DedupSpec::default()
            },
            chunking: None,
            columns: vec![
                ColumnSpec {
                    name: "sku".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: Some(r"^[A-Z0-9\-_]{3,32}$".to_string()),
                    allowed_values: None,
                    transforms: vec![Transform::Trim, Transform::Uppercase],
                },
                ColumnSpec {
                    name: "title".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "price".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::Number,
                    min: Some(0.0),
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "currency".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::Currency,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: Some(
                        ["USD", "EUR", "GBP", "INR", "JPY"]
                            .into_iter()
                            .map(String::from)
                            .collect(),
                    ),
                    transforms: vec![Transform::Trim, Transform::Uppercase],
                },
                ColumnSpec {
                    name: "product_url".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::Url,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "description_html".to_string(),
                    output_name: Some("description".to_string()),
                    required: false,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::StripHtml],
                },
            ],
        }
    }

    pub fn fintech_ledger() -> Self {
        Self {
            name: "fintech_ledger".to_string(),
            output_format: OutputFormat::Jsonl,
            dedup: DedupSpec {
                keys: vec!["txn_id".to_string()],
                ..DedupSpec::default()
            },
            chunking: None,
            columns: vec![
                ColumnSpec {
                    name: "txn_id".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "account_email".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::Email,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim, Transform::Lowercase],
                },
                ColumnSpec {
                    name: "amount".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::Number,
                    min: Some(0.0),
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "currency".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::Currency,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: Some(
                        ["USD", "EUR", "GBP", "INR", "JPY"]
                            .into_iter()
                            .map(String::from)
                            .collect(),
                    ),
                    transforms: vec![Transform::Trim, Transform::Uppercase],
                },
                ColumnSpec {
                    name: "txn_date".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::IsoDate,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim, Transform::IsoDate],
                },
                ColumnSpec {
                    name: "notes".to_string(),
                    output_name: None,
                    required: false,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim, Transform::PiiRedact],
                },
            ],
        }
    }

    pub fn hr_candidates() -> Self {
        Self {
            name: "hr_candidates".to_string(),
            output_format: OutputFormat::Jsonl,
            dedup: DedupSpec {
                keys: vec!["email".to_string()],
                ..DedupSpec::default()
            },
            chunking: None,
            columns: vec![
                ColumnSpec {
                    name: "candidate_id".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "full_name".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "email".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::Email,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim, Transform::Lowercase],
                },
                ColumnSpec {
                    name: "phone".to_string(),
                    output_name: None,
                    required: false,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim, Transform::PiiRedact],
                },
                ColumnSpec {
                    name: "expected_ctc".to_string(),
                    output_name: None,
                    required: false,
                    col_type: ColumnType::Number,
                    min: Some(0.0),
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "notes".to_string(),
                    output_name: None,
                    required: false,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::StripHtml, Transform::PiiRedact],
                },
            ],
        }
    }

    pub fn ai_rag_prep() -> Self {
        Self {
            name: "ai_rag_prep".to_string(),
            output_format: OutputFormat::Jsonl,
            dedup: DedupSpec {
                keys: vec!["doc_id".to_string()],
                ..DedupSpec::default()
            },
            chunking: Some(ChunkingSpec {
                source_column: "content".to_string(),
                chunk_size: 500,
                overlap: 50,
            }),
            columns: vec![
                ColumnSpec {
                    name: "doc_id".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "title".to_string(),
                    output_name: None,
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::Trim],
                },
                ColumnSpec {
                    name: "content_html".to_string(),
                    output_name: Some("content".to_string()),
                    required: true,
                    col_type: ColumnType::String,
                    min: None,
                    max: None,
                    regex: None,
                    allowed_values: None,
                    transforms: vec![Transform::StripHtml, Transform::PiiRedact],
                },
            ],
        }
    }
}
