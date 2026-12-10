//! `core` tests.

use super::*;

#[tokio::test]
async fn index_serves_the_spa_shell_with_the_cache_bust_placeholder_substituted() {
    let response = router(None, test_opts())
        .oneshot(
            Request::builder()
                .uri("/")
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
    assert!(content_type.starts_with("text/html"), "{content_type}");
    let body = body_string(response).await;
    assert!(body.contains("<!DOCTYPE html"), "{body}");
    assert!(!body.contains("{{v}}"), "{body}");
    assert!(body.contains("/static/style.css?v="), "{body}");
    assert!(body.contains("/static/app.js?v="), "{body}");
}

#[tokio::test]
async fn static_serves_app_js_with_a_javascript_content_type() {
    let response = router(None, test_opts())
        .oneshot(
            Request::builder()
                .uri("/static/app.js")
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
    assert!(
        content_type.starts_with("text/javascript"),
        "{content_type}"
    );
    let body = body_string(response).await;
    assert!(!body.is_empty());
}

#[tokio::test]
async fn static_serves_style_css_with_a_css_content_type() {
    let response = router(None, test_opts())
        .oneshot(
            Request::builder()
                .uri("/static/style.css")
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
    assert!(content_type.starts_with("text/css"), "{content_type}");
}

#[tokio::test]
async fn static_asset_that_does_not_exist_is_a_404() {
    let response = router(None, test_opts())
        .oneshot(
            Request::builder()
                .uri("/static/nope.js")
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn an_unknown_route_is_a_404() {
    let response = router(None, test_opts())
        .oneshot(
            Request::builder()
                .uri("/nonexistent")
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn serve_binds_an_ephemeral_localhost_port_and_answers_a_real_request() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router(None, test_opts()))
            .await
            .unwrap();
    });

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8_lossy(&response);
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("<!DOCTYPE html"), "{response}");

    server.abort();
}

#[tokio::test]
async fn the_security_gate_is_actually_wired_into_the_router() {
    // Full coverage of the gate's own logic lives in `auth`'s tests;
    // this just confirms `router()` really applies it rather than
    // leaving the middleware unattached.
    let response = router(None, test_opts())
        .oneshot(
            Request::builder()
                .uri("/")
                .header(header::HOST, "attacker.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(body_string(response).await.contains("DNS-rebinding"));
}

// -- /api (issue #170) ---------------------------------------------

#[tokio::test]
async fn api_meta_reports_tool_and_core_api_versions() {
    let (status, body) = get_json(router(None, test_opts()), "/api/meta").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["tool_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(body["core_api_version"], dbs_core::CURRENT_API_VERSION);
    assert_eq!(body["setup_enabled"], true);
    assert_eq!(body["scheduler_enabled"], false);
    assert!(body["formats"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!("ndjson")));
}

#[tokio::test]
async fn api_status_with_no_sources_is_an_empty_array() {
    let (status, body) = get_json(router(None, test_opts()), "/api/status").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([]));
}

#[tokio::test]
async fn api_history_with_no_sources_is_an_empty_array() {
    let (status, body) = get_json(router(None, test_opts()), "/api/history").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([]));
}

#[tokio::test]
async fn api_metrics_on_an_empty_database_is_all_zeroes() {
    let (status, body) = get_json(router(None, test_opts()), "/api/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["by_source_kind"], serde_json::json!([]));
    assert_eq!(body["media_count"], 0);
    assert_eq!(body["media_bytes"], 0);
}

#[tokio::test]
async fn api_vpn_is_not_relevant_when_no_source_requires_it() {
    let (status, body) = get_json(router(None, test_opts()), "/api/vpn").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        serde_json::json!({"relevant": false, "up": null, "detail": ""})
    );
}

#[tokio::test]
async fn api_vpn_is_down_when_a_source_requires_it_and_the_netns_is_absent() {
    let mut config = test_config();
    config.vpn_netns = "dbs-web-test-netns-that-does-not-exist".to_string();
    config.sources.insert(
        "vpn-source".to_string(),
        dbs_core::SourceConfig {
            name: "vpn-source".to_string(),
            type_: "fake".to_string(),
            enabled: true,
            schedule: None,
            reconcile_every_runs: None,
            store_media: false,
            max_media_mb: 0,
            requires_vpn: true,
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
    let (status, body) = get_json(router(None, opts), "/api/vpn").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["relevant"], true);
    assert_eq!(body["up"], false);
    assert!(body["detail"].as_str().unwrap().contains("not up"));
}

#[tokio::test]
async fn api_verify_on_an_empty_database_reports_ok() {
    let (status, body) = get_json(router(None, test_opts()), "/api/verify").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ok"], true);
    assert_eq!(body["issues"], serde_json::json!([]));
}

// -- /api/connectors, /api/sources (issue #172) ---------------------

#[tokio::test]
async fn api_connectors_with_no_connectors_dir_is_an_empty_array() {
    let (status, body) = get_json(router(None, test_opts()), "/api/connectors").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([]));
}

#[cfg(unix)]
#[tokio::test]
async fn api_connectors_lists_a_discovered_connector_with_its_auth_capture() {
    let dir = connectors_dir_with_a_fixture_connector("list");
    let mut config = test_config();
    config.connectors_dir = Some(dir);
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/connectors").await;
    assert_eq!(status, StatusCode::OK);
    let connectors = body.as_array().unwrap();
    assert_eq!(connectors.len(), 1);
    assert_eq!(connectors[0]["type"], "fixture");
    assert_eq!(connectors[0]["auth_capture"], serde_json::Value::Null);
    // The fixture declares no pip packages, so the UI must not offer Install.
    assert_eq!(connectors[0]["needs_install"], false);
    assert_eq!(connectors[0]["install_requirements"], serde_json::json!([]));
}

#[tokio::test]
async fn api_sources_with_none_configured_is_an_empty_array() {
    let (status, body) = get_json(router(None, test_opts()), "/api/sources").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!([]));
}

#[tokio::test]
async fn api_sources_lists_a_configured_source_not_yet_backed_up() {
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
    let (status, body) = get_json(router(None, opts), "/api/sources").await;
    assert_eq!(status, StatusCode::OK);
    let sources = body.as_array().unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0]["name"], "a");
    assert_eq!(sources[0]["type"], "raindrop");
    assert_eq!(sources[0]["enabled"], true);
    assert_eq!(sources[0]["backed_up"], false);
}

#[tokio::test]
async fn api_create_source_rejects_an_unregistered_connector_type() {
    let (status, body) = post_json(
        router(None, test_opts()),
        "/api/sources",
        serde_json::json!({
            "name": "new-source",
            "type": "nonexistent",
            "options": {},
            "store_media": false,
            "max_media_mb": 0,
            "requires_vpn": false,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("nonexistent"));
}

#[cfg(unix)]
#[tokio::test]
async fn api_create_source_adds_a_source_for_a_registered_connector_type() {
    let dir = connectors_dir_with_a_fixture_connector("create");
    let mut config = test_config();
    config.connectors_dir = Some(dir);
    let config_dir = std::env::temp_dir().join(format!(
        "dbs-web-api-create-source-test-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&config_dir).unwrap();
    let config_path = config_dir.join("dbs.toml");
    std::fs::write(&config_path, "[dbs]\n").unwrap();
    config.source_path = Some(config_path.clone());
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = post_json(
        router(None, opts),
        "/api/sources",
        serde_json::json!({
            "name": "new-source",
            "type": "fixture",
            "options": {},
            "store_media": true,
            "max_media_mb": 50,
            "requires_vpn": false,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "new-source");
    assert_eq!(body["type"], "fixture");
    let written = std::fs::read_to_string(&config_path).unwrap();
    assert!(written.contains("[sources.new-source]"));
    assert!(written.contains("type = \"fixture\""));
}

#[cfg(unix)]
#[tokio::test]
async fn a_created_source_is_listed_and_backup_able_without_a_restart() {
    let dir = connectors_dir_with_a_fixture_connector("create-then-list");
    let mut config = test_config();
    config.connectors_dir = Some(dir);
    let config_dir = std::env::temp_dir().join(format!(
        "dbs-web-api-create-then-list-test-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&config_dir).unwrap();
    let config_path = config_dir.join("dbs.toml");
    std::fs::write(&config_path, "[dbs]\n").unwrap();
    config.source_path = Some(config_path);
    let app = router(
        None,
        ServeOptions {
            config,
            allow_setup: true,
            schedule: false,
            public_origin: None,
        },
    );
    let (status, _) = post_json(
        app.clone(),
        "/api/sources",
        serde_json::json!({"name": "fresh", "type": "fixture", "options": {}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // The same running server must see it: this used to return [] and
    // refuse the backup with "no such source" until a restart.
    let (_, listed) = get_json(app.clone(), "/api/status").await;
    assert_eq!(listed[0]["name"], "fresh");
    let (status, body) =
        post_json(app, "/api/backup", serde_json::json!({"source": "fresh"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

// -- DELETE/PATCH /api/sources/:name (issue #280) --------------------

#[tokio::test]
async fn api_delete_source_removes_it_from_the_config_file() {
    let config = config_dir_with_a_source("remove", "a", "fixture", true);
    let config_path = config.source_path.clone().unwrap();
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = delete_json(router(None, opts), "/api/sources/a").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "a");
    let parsed = dbs_core::load_config(&config_path).unwrap();
    assert!(!parsed.sources.contains_key("a"));
}

#[tokio::test]
async fn a_deleted_source_disappears_from_the_running_server() {
    let config = config_dir_with_a_source("remove-then-list", "a", "fixture", true);
    let app = router(
        None,
        ServeOptions {
            config,
            allow_setup: true,
            schedule: false,
            public_origin: None,
        },
    );
    let (status, _) = delete_json(app.clone(), "/api/sources/a").await;
    assert_eq!(status, StatusCode::OK);

    let (_, listed) = get_json(app.clone(), "/api/status").await;
    assert_eq!(listed, serde_json::json!([]));
    let (status, body) = post_json(app, "/api/backup", serde_json::json!({"source": "a"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("no such source"));
}

#[tokio::test]
async fn a_disabled_source_reads_back_disabled_without_a_restart() {
    let config = config_dir_with_a_source("disable-then-list", "a", "fixture", true);
    let app = router(
        None,
        ServeOptions {
            config,
            allow_setup: true,
            schedule: false,
            public_origin: None,
        },
    );
    let (status, _) = patch_json(
        app.clone(),
        "/api/sources/a",
        serde_json::json!({"enabled": false}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (_, listed) = get_json(app, "/api/status").await;
    assert_eq!(listed[0]["name"], "a");
    assert_eq!(listed[0]["enabled"], false);
}

#[tokio::test]
async fn api_delete_source_on_an_unconfigured_name_reports_an_error() {
    let (status, body) = delete_json(router(None, test_opts()), "/api/sources/nonexistent").await;
    assert!(!status.is_success());
    assert!(body["detail"].as_str().unwrap().contains("nonexistent"));
}

#[tokio::test]
async fn api_update_source_flips_the_enabled_flag() {
    let config = config_dir_with_a_source("flip", "a", "fixture", true);
    let config_path = config.source_path.clone().unwrap();
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = patch_json(
        router(None, opts),
        "/api/sources/a",
        serde_json::json!({"enabled": false}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "a");
    assert_eq!(body["enabled"], false);
    let parsed = dbs_core::load_config(&config_path).unwrap();
    assert!(!parsed.sources["a"].enabled);
}

// -- /api/secrets (issue #173) ---------------------------------------
