use std::fs;

use flux_engine::engine::{process_csv, RunConfig};
use tempfile::tempdir;

#[test]
fn cleans_dedups_and_quarantines_rows() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("sample.csv");
    let clean_out = dir.path().join("clean.jsonl");
    let errors_out = dir.path().join("errors.csv");

    let csv_data = "\
id,name,email,company,amount,currency,created_at,notes_html
1,Alice Smith,ALICE@Acme.COM,\"Acme, Inc.\",125.50,usd,2025-01-15,\"<p>VIP <b>lead</b></p>\"
2,Alice Duplicate,alice@acme.com,Acme Inc,125.5,USD,2025-01-15,duplicate row
3,Bob Jones,bad-email,Beta,10.00,USD,2025-01-16,bad email
4,Carol Lee,carol@beta.io,Beta,-5.00,EUR,2025-01-17,negative amount
5,Dan Kim,dan@gamma.org,Gamma,99.99,BTC,2025-01-18,bad currency
6,Eve Wu,eve@delta.dev,Delta,10.00,INR,2023-02-29,invalid leap date
7,,noname@delta.dev,Delta,10.00,GBP,2025-02-01,missing name
8,Short Row,too,few
,No Id,noid@delta.dev,Delta,5.00,JPY,2025-02-02,missing id
10,Frank Z,frank@omega.co,Omega,0,inr,2024-02-29,\"<span>Valid leap</span>\"
";
    fs::write(&input, csv_data).unwrap();

    let stats = process_csv(&RunConfig {
        input,
        clean_out: clean_out.clone(),
        errors_out: errors_out.clone(),
    })
    .unwrap();

    assert_eq!(stats.total, 10);
    assert_eq!(stats.clean, 2);
    assert_eq!(stats.duplicates, 1);
    assert_eq!(stats.invalid, 7);
    assert_eq!(stats.total, stats.clean + stats.duplicates + stats.invalid);

    let clean_text = fs::read_to_string(&clean_out).unwrap();
    let lines: Vec<&str> = clean_text.lines().collect();
    assert_eq!(lines.len(), 2);

    let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(first["email"], "alice@acme.com");
    assert_eq!(first["currency"], "USD");
    assert_eq!(first["company"], "Acme, Inc.");
    assert_eq!(first["notes"], "VIP lead");
    assert_eq!(first["amount"], 125.5);

    let second: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(second["email"], "frank@omega.co");
    assert_eq!(second["currency"], "INR");
    assert_eq!(second["notes"], "Valid leap");

    let errors_text = fs::read_to_string(&errors_out).unwrap();
    let mut rdr = csv::Reader::from_reader(errors_text.as_bytes());
    let reasons: Vec<String> = rdr
        .records()
        .map(|r| r.unwrap().get(1).unwrap().to_string())
        .collect();
    assert_eq!(
        reasons,
        vec![
            "invalid_email",
            "invalid_amount",
            "invalid_currency",
            "invalid_date",
            "missing_name",
            "wrong_column_count",
            "missing_id",
        ]
    );
}
