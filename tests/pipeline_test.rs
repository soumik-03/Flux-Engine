use std::fs;

use flux_engine::engine::dynamic::{process_with_spec, PipelineRunConfig};
use flux_engine::engine::spec::{DedupMode, OutputFormat, PipelineSpec};
use tempfile::tempdir;

#[test]
fn ecommerce_preset_validates_dedups_and_strips_html() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("catalog.csv");
    let clean_out = dir.path().join("clean.jsonl");
    let errors_out = dir.path().join("errors.csv");

    fs::write(
        &input,
        "\
sku,title,price,currency,product_url,description_html
sku-101,Mechanical Keyboard,89.99,usd,https://shop.example.com/kb,\"<p>Tactile <b>switches</b></p>\"
SKU-101,Duplicate KB,89.99,USD,https://shop.example.com/kb,dup
sku-102,Bad URL Item,19.00,INR,ftp://nope.example.com/item,bad url
sku-103,Negative Price,-1.00,EUR,https://shop.example.com/neg,neg
",
    )
    .unwrap();

    let stats = process_with_spec(&PipelineRunConfig {
        input,
        clean_out: clean_out.clone(),
        errors_out: errors_out.clone(),
        spec: PipelineSpec::from_preset("ecommerce_catalog").unwrap(),
    })
    .unwrap();

    assert_eq!(stats.total, 4);
    assert_eq!(stats.clean, 1);
    assert_eq!(stats.duplicates, 1);
    assert_eq!(stats.invalid, 2);

    let line = fs::read_to_string(&clean_out).unwrap();
    let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(v["sku"], "SKU-101");
    assert_eq!(v["currency"], "USD");
    assert_eq!(v["description"], "Tactile switches");
}

#[test]
fn fintech_preset_normalizes_dates_and_redacts_pii() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("ledger.csv");
    let clean_out = dir.path().join("clean.csv");
    let errors_out = dir.path().join("errors.csv");

    fs::write(
        &input,
        "\
txn_id,account_email,amount,currency,txn_date,notes
T-1,Alice@Bank.IN,250.5,inr,15/01/2025,\"PAN ABCDE1234F phone +91-9876543210\"
T-2,bob@bank.in,10.0,USD,not-a-date,bad date
",
    )
    .unwrap();

    let mut spec = PipelineSpec::from_preset("fintech_ledger").unwrap();
    spec.output_format = OutputFormat::Csv;
    let stats = process_with_spec(&PipelineRunConfig {
        input,
        clean_out: clean_out.clone(),
        errors_out,
        spec,
    })
    .unwrap();

    assert_eq!(stats.clean, 1);
    assert_eq!(stats.invalid, 1);

    let csv_out = fs::read_to_string(&clean_out).unwrap();
    assert!(csv_out.contains("2025-01-15"));
    assert!(csv_out.contains("[REDACTED_PAN]"));
    assert!(csv_out.contains("[REDACTED_PHONE]"));
}

#[test]
fn ai_rag_prep_chunks_and_redacts_with_bloom_dedup() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("docs.csv");
    let clean_out = dir.path().join("rag.jsonl");
    let errors_out = dir.path().join("errors.csv");

    let long_body = format!(
        "<p>Contact ops@acme.io for onboarding. {}</p>",
        "Rust streams data fast. ".repeat(35)
    );
    fs::write(
        &input,
        format!(
            "doc_id,title,content_html\nD1,Handbook,\"{long_body}\"\nD1,Handbook Dup,\"{long_body}\"\n"
        ),
    )
    .unwrap();

    let mut spec = PipelineSpec::from_preset("ai_rag_prep").unwrap();
    spec.dedup.mode = DedupMode::Bloom;
    spec.dedup.bloom_expected_items = 1000;
    spec.dedup.bloom_fpr = 0.01;

    let stats = process_with_spec(&PipelineRunConfig {
        input,
        clean_out: clean_out.clone(),
        errors_out,
        spec,
    })
    .unwrap();

    assert_eq!(stats.total, 2);
    assert_eq!(stats.clean, 1);
    assert_eq!(stats.duplicates, 1);
    assert!(stats.chunks_emitted >= 2);
    assert!(stats.bloom_memory_bytes.unwrap() > 0);

    let text = fs::read_to_string(&clean_out).unwrap();
    let rows: Vec<serde_json::Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows.len() as u64, stats.chunks_emitted);
    assert_eq!(rows[0]["chunk_index"], 0);
    assert!(rows[0]["content"]
        .as_str()
        .unwrap()
        .contains("[REDACTED_EMAIL]"));
    assert!(!rows[0]["content"].as_str().unwrap().contains("<p>"));
}
