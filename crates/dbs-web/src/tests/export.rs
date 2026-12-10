//! `export` tests.

use super::*;

#[tokio::test]
async fn api_export_downloads_a_json_file_with_the_right_content_type() {
    let seeded = seed_db("export-json");
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let response = router(None, opts)
        .oneshot(
            Request::builder()
                .uri("/api/export?format=json")
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(content_type, "application/json");
    let disposition = response
        .headers()
        .get(header::CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(disposition.contains("export.json"), "{disposition}");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn api_export_rejects_an_unknown_format() {
    let (status, body) = get_json(router(None, test_opts()), "/api/export?format=bogus").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("bogus"));
}

#[tokio::test]
async fn api_export_rejects_an_inverted_since_until_range() {
    let (status, body) = get_json(
        router(None, test_opts()),
        "/api/export?format=json&since=2026-08-20&until=2026-08-01",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("inverted"));
}

#[tokio::test]
async fn api_items_rejects_an_inverted_since_until_range() {
    let (status, body) = get_json(
        router(None, test_opts()),
        "/api/items?since=2026-08-20&until=2026-08-01",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("inverted"));
}

#[tokio::test]
async fn api_items_accepts_an_equal_since_and_until() {
    let (status, _body) = get_json(
        router(None, test_opts()),
        "/api/items?since=2026-08-01&until=2026-08-01",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn api_export_wiki_grouping_defaults_to_topic_and_accepts_item() {
    // format=wiki's response is a real zip file, not JSON -- check
    // status only, the same way api_export_downloads_a_json_file_
    // with_the_right_content_type does for format=json.
    for uri in [
        "/api/export?format=wiki",
        "/api/export?format=wiki&wiki_grouping=item",
    ] {
        let response = router(None, test_opts())
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(header::HOST, "127.0.0.1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
    }
}

#[tokio::test]
async fn api_export_rejects_an_unknown_wiki_grouping() {
    let (status, body) = get_json(
        router(None, test_opts()),
        "/api/export?format=wiki&wiki_grouping=bogus",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("bogus"), "{body}");
}

#[tokio::test]
async fn api_export_profiles_with_no_sources_is_an_empty_array() {
    let (status, body) = get_json(router(None, test_opts()), "/api/export/profiles").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["profiles"], serde_json::json!([]));
}

#[tokio::test]
async fn api_export_profiles_reports_a_sources_resolved_profile_and_overrides() {
    let mut config = test_config();
    config.sources.insert(
        "a".to_string(),
        dbs_core::SourceConfig {
            name: "a".to_string(),
            type_: "raindrop".to_string(),
            enabled: true,
            schedule: None,
            reconcile_every_runs: None,
            store_media: false,
            max_media_mb: 0,
            requires_vpn: false,
            keep_revisions: 0,
            export: Some(dbs_core::export_profile::ExportProfileOverride {
                enabled: Some(false),
                item_kinds: None,
                group_by: None,
                body_from: None,
                page_per: None,
            }),
            options: std::collections::HashMap::new(),
        },
    );
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/export/profiles").await;
    assert_eq!(status, StatusCode::OK);
    let profiles = body["profiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 1);
    assert_eq!(profiles[0]["source"], "a");
    assert_eq!(profiles[0]["type"], "raindrop");
    assert_eq!(profiles[0]["enabled"], false);
    assert_eq!(profiles[0]["overridden"], serde_json::json!(["enabled"]));
}

#[tokio::test]
async fn api_export_notes_writes_markdown_files_and_reports_the_count() {
    let seeded = seed_db("export-notes");
    let out_dir = std::env::temp_dir().join(format!(
        "dbs-web-api-export-notes-test-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = post_json(
        router(None, opts),
        "/api/export-notes",
        serde_json::json!({
            "out_dir": out_dir.to_str().unwrap(),
            "source": [],
            "type": [],
            "since": null,
            "full": true,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["item_count"], 2);
    assert_eq!(body["path"], out_dir.to_str().unwrap());
    let entries: Vec<_> = std::fs::read_dir(&out_dir).unwrap().collect();
    assert!(
        entries.iter().any(|e| e
            .as_ref()
            .unwrap()
            .path()
            .extension()
            .is_some_and(|e| e == "md")),
        "{entries:?}"
    );
    std::fs::remove_dir_all(&out_dir).ok();
}

// -- /api/research (issue #177) ---------------------------------------
