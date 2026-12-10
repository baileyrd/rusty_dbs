//! `backup` tests.

use super::*;

#[tokio::test]
async fn api_start_backup_runs_a_disabled_source_to_a_skipped_result() {
    let config = config_with_disabled_source("disabled");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (status, body) = post_json(
        router.clone(),
        "/api/backup",
        serde_json::json!({"source": "a"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["spec"]["source"], "a");
    let id = body["id"].as_u64().unwrap();

    let snap = wait_until_done(router, id).await;
    assert_eq!(snap["status"], "done");
    let results = snap["results"].as_array().unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["status"], "skipped");
}

#[tokio::test]
async fn api_backup_current_is_null_when_nothing_has_run() {
    let (status, body) = get_json(router(None, test_opts()), "/api/backup/current").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::Value::Null);
}

#[tokio::test]
async fn api_backup_current_reflects_the_most_recently_started_job() {
    let config = config_with_disabled_source("current");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (_, body) = post_json(
        router.clone(),
        "/api/backup",
        serde_json::json!({"source": "a"}),
    )
    .await;
    let id = body["id"].as_u64().unwrap();
    wait_until_done(router.clone(), id).await;

    let (status, current) = get_json(router, "/api/backup/current").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(current["id"], id);
}

#[tokio::test]
async fn api_cancel_backup_404s_for_an_unknown_job() {
    let response = router(None, test_opts())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/backup/999999/cancel")
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn api_cancel_backup_on_an_already_finished_job_reports_not_cancelled() {
    let config = config_with_disabled_source("cancel-finished");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (_, body) = post_json(
        router.clone(),
        "/api/backup",
        serde_json::json!({"source": "a"}),
    )
    .await;
    let id = body["id"].as_u64().unwrap();
    wait_until_done(router.clone(), id).await;

    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/backup/{id}/cancel"))
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&body_string(response).await).unwrap();
    assert_eq!(body["cancelled"], false);
}

#[tokio::test]
async fn api_backup_stream_ends_with_the_final_snapshot() {
    let config = config_with_disabled_source("stream");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (_, body) = post_json(
        router.clone(),
        "/api/backup",
        serde_json::json!({"source": "a"}),
    )
    .await;
    let id = body["id"].as_u64().unwrap();
    wait_until_done(router.clone(), id).await;

    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/api/backup/{id}/stream"))
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let sse_body = body_string(response).await;
    assert!(sse_body.contains("event: end"), "{sse_body}");
    assert!(sse_body.contains(r#""status":"done""#), "{sse_body}");
}

// -- /api/connectors/:type/install|capture, /api/sources/:name/capture,
// /api/connectors/:type/import, /api/sources/:name/import (issue #175) --
