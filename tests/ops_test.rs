use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use flux_engine::api::{build_router, AppState};
use flux_engine::rate_limit::RateLimiter;
use flux_engine::store::InMemoryJobStore;
use http_body_util::BodyExt;
use serde_json::Value;
use tempfile::tempdir;
use tower::ServiceExt;

fn multipart_csv(boundary: &str, preset: &str, csv_content: &str) -> Vec<u8> {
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
async fn metrics_and_sse_stream_report_completed_job() {
    let dir = tempdir().unwrap();
    let app = build_router(AppState::new(
        Arc::new(InMemoryJobStore::new()),
        dir.path().to_path_buf(),
        2,
    ));

    let boundary = "----flux-ops";
    let csv = "\
sku,title,price,currency,product_url,description_html
SKU-1,Chair,49.00,USD,https://shop.test/c,<b>Comfy</b>
";
    let create_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/jobs")
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(multipart_csv(
                    boundary,
                    "ecommerce_catalog",
                    csv,
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::ACCEPTED);
    let created: Value =
        serde_json::from_slice(&create_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let id = created["id"].as_str().unwrap();

    // Wait briefly for the 1-row job to complete.
    tokio::time::sleep(Duration::from_millis(80)).await;

    let sse_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/jobs/{id}/stream"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let ct = sse_resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(ct.contains("text/event-stream"));
    let sse_body = String::from_utf8(
        sse_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_body.contains("event: completed"));

    let metrics_resp = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), StatusCode::OK);
    let metrics_text = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(metrics_text.contains("flux_jobs_total{status=\"completed\"} 1"));
    assert!(metrics_text.contains("flux_rows_processed_total 1"));
}

#[tokio::test]
async fn api_key_auth_and_rate_limit_return_401_and_429() {
    let dir = tempdir().unwrap();
    let limiter = RateLimiter::with_keys(vec!["secret-k1".to_string()], 1);
    let app = build_router(
        AppState::new(
            Arc::new(InMemoryJobStore::new()),
            dir.path().to_path_buf(),
            2,
        )
        .with_rate_limiter(limiter),
    );

    let boundary = "----flux-rl";
    let csv = "sku,title,price,currency,product_url,description_html\nSKU-1,Item,1.0,USD,https://a.test/1,ok\n";
    let body = multipart_csv(boundary, "ecommerce_catalog", csv);

    // Missing key -> 401
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/jobs/preview")
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // First valid call -> 200 with X-RateLimit-Remaining: 0
    let ok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/jobs/preview")
                .header("x-api-key", "secret-k1")
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    assert_eq!(ok_resp.headers().get("x-ratelimit-remaining").unwrap(), "0");

    // Second call inside window -> 429 with Retry-After
    let limited = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/jobs/preview")
                .header("x-api-key", "secret-k1")
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(limited.headers().get("retry-after").is_some());
}

#[tokio::test]
async fn dashboard_serves_html_at_root() {
    let dir = tempdir().unwrap();
    let app = build_router(AppState::new(
        Arc::new(InMemoryJobStore::new()),
        dir.path().to_path_buf(),
        2,
    ));
    let resp = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(html.contains("FluxEngine"));
    assert!(html.contains("/v1/jobs/preview"));
}
