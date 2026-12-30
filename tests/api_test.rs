use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use flux_engine::api::{build_router, AppState};
use flux_engine::store::InMemoryJobStore;
use http_body_util::BodyExt;
use serde_json::Value;
use tempfile::tempdir;
use tower::ServiceExt;

fn build_multipart_body(boundary: &str, preset: &str, csv_content: &str) -> Vec<u8> {
    format!(
        "--{boundary}\r\n\
Content-Disposition: form-data; name=\"preset\"\r\n\r\n\
{preset}\r\n\
--{boundary}\r\n\
Content-Disposition: form-data; name=\"file\"; filename=\"upload.csv\"\r\n\
Content-Type: text/csv\r\n\r\n\
{csv_content}\r\n\
--{boundary}--\r\n"
    )
    .into_bytes()
}

#[tokio::test]
async fn preview_returns_clean_and_error_counts() {
    let dir = tempdir().unwrap();
    let app = build_router(AppState::new(
        Arc::new(InMemoryJobStore::new()),
        dir.path().to_path_buf(),
        2,
    ));

    let boundary = "----flux-preview";
    let csv = "\
sku,title,price,currency,product_url,description_html
sku-1,Widget,19.50,usd,https://acme.test/w,\"<p>Great <b>item</b></p>\"
SKU-1,Widget Dup,19.50,USD,https://acme.test/w,dup
sku-2,Broken,-5.00,USD,https://acme.test/bad,neg
";
    let body = build_multipart_body(boundary, "ecommerce_catalog", csv);
    let req = Request::builder()
        .method("POST")
        .uri("/v1/jobs/preview")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(json["sampled_rows"], 3);
    assert_eq!(json["clean_count"], 1);
    assert_eq!(json["duplicate_count"], 1);
    assert_eq!(json["invalid_count"], 1);
    assert_eq!(json["sample_clean"][0]["sku"], "SKU-1");
    assert_eq!(json["sample_errors"][0]["error_reason"], "below_min_price");
}

#[tokio::test]
async fn job_lifecycle_idempotency_and_artifact_downloads() {
    let dir = tempdir().unwrap();
    let app = build_router(AppState::new(
        Arc::new(InMemoryJobStore::new()),
        dir.path().to_path_buf(),
        2,
    ));

    let boundary = "----flux-job";
    let csv = "\
txn_id,account_email,amount,currency,txn_date,notes
T1,alice@bank.in,100.00,inr,15/01/2025,\"PAN ABCDE1234F\"
T1,alice@bank.in,100.00,INR,15/01/2025,dup
T2,bad-email,10.00,USD,2025-01-16,oops
";
    let body = build_multipart_body(boundary, "fintech_ledger", csv);

    let req1 = Request::builder()
        .method("POST")
        .uri("/v1/jobs")
        .header("idempotency-key", "retry-abc-123")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body.clone()))
        .unwrap();

    let resp1 = app.clone().oneshot(req1).await.unwrap();
    assert_eq!(resp1.status(), StatusCode::ACCEPTED);
    let j1: Value =
        serde_json::from_slice(&resp1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let job_id = j1["id"].as_str().unwrap().to_string();

    // Retry with same Idempotency-Key returns existing job with 200 OK.
    let req_dup = Request::builder()
        .method("POST")
        .uri("/v1/jobs")
        .header("idempotency-key", "retry-abc-123")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .unwrap();
    let resp_dup = app.clone().oneshot(req_dup).await.unwrap();
    assert_eq!(resp_dup.status(), StatusCode::OK);
    let j_dup: Value =
        serde_json::from_slice(&resp_dup.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(j_dup["id"], job_id);

    // Poll until completed.
    let mut completed = false;
    for _ in 0..50 {
        let poll = Request::builder()
            .method("GET")
            .uri(format!("/v1/jobs/{job_id}"))
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(poll).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let j: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        if j["status"] == "completed" {
            assert_eq!(j["stats"]["clean"], 1);
            assert_eq!(j["stats"]["duplicates"], 1);
            assert_eq!(j["stats"]["invalid"], 1);
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(completed, "job did not finish in time");

    // Stream clean JSONL artifact.
    let clean_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/jobs/{job_id}/clean"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(clean_resp.status(), StatusCode::OK);
    let clean_text = String::from_utf8(
        clean_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(clean_text.contains("[REDACTED_PAN]"));
    assert!(clean_text.contains("2025-01-15"));

    // Stream dead-letter errors CSV artifact.
    let err_resp = app
        .oneshot(
            Request::builder()
                .uri(format!("/v1/jobs/{job_id}/errors"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_resp.status(), StatusCode::OK);
    let err_text = String::from_utf8(
        err_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(err_text.contains("invalid_email_account_email"));
}
