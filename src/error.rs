use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("I/O error on '{path}': {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("CSV parse error at row {row}: {source}")]
    Csv {
        row: u64,
        #[source]
        source: csv::Error,
    },

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Invalid CSV header: expected 8 columns ({expected}), got {actual}")]
    InvalidHeader {
        expected: &'static str,
        actual: String,
    },

    #[error("Empty input CSV: missing header row")]
    EmptyInput,

    #[error("Unknown preset '{name}'. Available presets: {available}")]
    UnknownPreset {
        name: String,
        available: &'static str,
    },

    #[error("Invalid pipeline spec: {0}")]
    InvalidSpec(String),

    #[error("Missing required column '{column}' in CSV header")]
    MissingColumn { column: String },

    #[error("Invalid regex pattern for column '{column}': {source}")]
    InvalidRegex {
        column: String,
        #[source]
        source: regex::Error,
    },
}

impl AppError {
    pub fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }
}
