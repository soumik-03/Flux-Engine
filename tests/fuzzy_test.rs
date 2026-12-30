use std::fs;

use flux_engine::engine::dynamic::{process_with_spec, PipelineRunConfig};
use flux_engine::engine::spec::{
    ColumnSpec, ColumnType, DedupMode, DedupSpec, OutputFormat, PipelineSpec, Transform,
};
use tempfile::tempdir;

#[test]
fn blocked_fuzzy_dedup_catches_typos_within_prefix_bucket() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("companies.csv");
    let clean_out = dir.path().join("clean.jsonl");
    let errors_out = dir.path().join("errors.csv");

    fs::write(
        &input,
        "\
id,company
1,Acme Incorporated
2,Acme Incorporatd
3,Beta Systems
",
    )
    .unwrap();

    let spec = PipelineSpec {
        name: "fuzzy_test".to_string(),
        output_format: OutputFormat::Jsonl,
        dedup: DedupSpec {
            keys: vec!["company".to_string()],
            mode: DedupMode::FuzzyBlocked,
            fuzzy_threshold: 0.90,
            fuzzy_prefix_len: 3,
            ..DedupSpec::default()
        },
        chunking: None,
        columns: vec![
            ColumnSpec {
                name: "id".to_string(),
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
                name: "company".to_string(),
                output_name: None,
                required: true,
                col_type: ColumnType::String,
                min: None,
                max: None,
                regex: None,
                allowed_values: None,
                transforms: vec![Transform::Trim],
            },
        ],
    };

    let stats = process_with_spec(&PipelineRunConfig {
        input,
        clean_out,
        errors_out,
        spec,
    })
    .unwrap();

    assert_eq!(stats.total, 3);
    assert_eq!(stats.clean, 2);
    assert_eq!(stats.duplicates, 1);
    assert_eq!(stats.invalid, 0);
}
