//! `research` tests.

use super::*;

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_meta_reports_a_well_formed_response() {
    let (status, body) = get_json(router(None, test_opts()), "/api/research/meta").await;
    assert_eq!(status, StatusCode::OK);
    let pip_requirements = body["pip_requirements"].as_array().unwrap();
    assert!(pip_requirements.contains(&serde_json::json!("yt-dlp")));
    let ready = body["ready"].as_bool().unwrap();
    let missing = body["missing"].as_array().unwrap();
    assert_eq!(missing.is_empty(), ready);
    assert_eq!(body["auth"]["configured"], false);
    assert_eq!(body["youtube_sources"], serde_json::json!([]));
    assert_eq!(body["default_questions"].as_array().unwrap().len(), 5);
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_meta_lists_only_youtube_type_sources() {
    let mut config = test_config();
    config.sources.insert(
        "yt".to_string(),
        dbs_core::SourceConfig {
            name: "yt".to_string(),
            type_: "youtube".to_string(),
            enabled: true,
            schedule: None,
            reconcile_every_runs: None,
            store_media: false,
            max_media_mb: 0,
            requires_vpn: false,
            keep_revisions: 0,
            export: None,
            options: std::collections::HashMap::new(),
        },
    );
    config.sources.insert(
        "rd".to_string(),
        dbs_core::SourceConfig {
            name: "rd".to_string(),
            type_: "raindrop".to_string(),
            enabled: true,
            schedule: None,
            reconcile_every_runs: None,
            store_media: false,
            max_media_mb: 0,
            requires_vpn: false,
            keep_revisions: 0,
            export: None,
            options: std::collections::HashMap::new(),
        },
    );
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/research/meta").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["youtube_sources"], serde_json::json!(["yt"]));
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_meta_reports_auth_configured_from_a_captured_storage_state() {
    let mut config = test_config();
    config.base_dir = temp_base_dir("research-auth");
    std::fs::create_dir_all(config.base_dir.join(".notebooklm")).unwrap();
    std::fs::write(
        config
            .base_dir
            .join(".notebooklm")
            .join("storage_state.json"),
        "{}",
    )
    .unwrap();
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/research/meta").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["auth"]["configured"], true);
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_start_research_requires_a_topic() {
    let (status, body) = post_json(
        router(None, test_opts()),
        "/api/research",
        serde_json::json!({"mode": "search", "topic": ""}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("topic"));
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_start_research_backup_mode_fails_cleanly_pending_the_notebooklm_adapter() {
    let config = seed_research_youtube_source("backup-mode");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (status, body) = post_json(
        router.clone(),
        "/api/research",
        serde_json::json!({
            "mode": "backup",
            "topic": "my topic",
            "sources": ["yt"],
            "count": 5,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["connector"], "my topic");
    assert_eq!(body["result"], serde_json::Value::Null);
    let id = body["id"].as_u64().unwrap();

    let snap = wait_until_research_job_done(router.clone(), id).await;
    assert_eq!(snap["status"], "error");
    assert!(snap["error"].as_str().unwrap().contains("nlm CLI"));
    assert_eq!(snap["connector"], "my topic");

    // GET .../report has nothing to serve for a failed run.
    let (report_status, _) = get_json(router, &format!("/api/research/{id}/report")).await;
    assert_eq!(report_status, StatusCode::NOT_FOUND);
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_start_research_backup_mode_errors_when_nothing_matched() {
    let router = router(None, test_opts());
    let (status, body) = post_json(
        router.clone(),
        "/api/research",
        serde_json::json!({"mode": "backup", "topic": "t", "sources": ["nonexistent"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_research_job_done(router, id).await;
    assert_eq!(snap["status"], "error");
    assert!(snap["error"].as_str().unwrap().contains("nothing to send"));
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_current_is_null_when_nothing_has_run() {
    let (status, body) = get_json(router(None, test_opts()), "/api/research/current").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::Value::Null);
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_report_404s_for_an_unknown_job() {
    let (status, _) = get_json(router(None, test_opts()), "/api/research/999999/report").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_stream_ends_with_the_reshaped_final_snapshot() {
    let config = seed_research_youtube_source("stream");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (_, body) = post_json(
        router.clone(),
        "/api/research",
        serde_json::json!({"mode": "backup", "topic": "t", "sources": ["yt"]}),
    )
    .await;
    let id = body["id"].as_u64().unwrap();
    wait_until_research_job_done(router.clone(), id).await;

    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/api/research/{id}/stream"))
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let sse_body = body_string(response).await;
    assert!(sse_body.contains("event: end"), "{sse_body}");
    assert!(sse_body.contains(r#""status":"error""#), "{sse_body}");
    assert!(sse_body.contains(r#""connector":"t""#), "{sse_body}");
    assert!(!sse_body.contains("\"results\""), "{sse_body}");
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_install_is_forbidden_when_setup_is_disabled() {
    let opts = ServeOptions {
        config: test_config(),
        allow_setup: false,
        schedule: false,
        public_origin: None,
    };
    let (status, _) = post_json(
        router(None, opts),
        "/api/research/install",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_login_is_forbidden_when_setup_is_disabled() {
    let opts = ServeOptions {
        config: test_config(),
        allow_setup: false,
        schedule: false,
        public_origin: None,
    };
    let (status, _) = post_json(
        router(None, opts),
        "/api/research/login",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[cfg(feature = "research")]
#[tokio::test]
async fn api_research_login_fails_cleanly_and_streams_via_the_shared_setup_mount() {
    let router = router(None, test_opts());
    let (status, body) =
        post_json(router.clone(), "/api/research/login", serde_json::json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_setup_job_done(router, id).await;
    assert_eq!(snap["status"], "error");
    assert!(snap["error"]
        .as_str()
        .unwrap()
        .contains("dedicated Playwright script"));
}
