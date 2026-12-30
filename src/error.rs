use std::path::PathBuf;

use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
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

    #[error("Bad request: {0}")]
    BadRequest(String),

    #[error("Unauthorized: missing or invalid API key")]
    Unauthorized,

    #[error("Rate limit exceeded; retry after {retry_after_secs}s")]
    RateLimited { retry_after_secs: u64 },

    #[error("Job '{id}' not found")]
    NotFound { id: String },

    #[error("Artifact '{kind}' for job '{id}' is not ready yet")]
    ArtifactNotReady { id: String, kind: &'static str },

    #[error("Internal server error: {0}")]
    Internal(String),
}

impl AppError {
    pub fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }

    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::InvalidHeader { .. }
            | Self::EmptyInput
            | Self::UnknownPreset { .. }
            | Self::InvalidSpec(_)
            | Self::MissingColumn { .. }
            | Self::InvalidRegex { .. }
            | Self::BadRequest(_)
            | Self::Json(_)
            | Self::Csv { .. } => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::RateLimited { .. } => StatusCode::TOO_MANY_REQUESTS,
            Self::NotFound { .. } => StatusCode::NOT_FOUND,
            Self::ArtifactNotReady { .. } => StatusCode::CONFLICT,
            Self::Io { .. } | Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = self.status_code();
        let retry_after = match &self {
            Self::RateLimited { retry_after_secs } => Some(*retry_after_secs),
            _ => None,
        };
        let body = Json(json!({
            "error": {
                "code": status.as_u16(),
                "message": self.to_string()
            }
        }));
        let mut resp = (status, body).into_response();
        if let Some(secs) = retry_after {
            if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                resp.headers_mut().insert(header::RETRY_AFTER, val);
            }
        }
        resp
    }
}
