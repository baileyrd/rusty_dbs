//! `setup` tests.

use super::*;

#[cfg(unix)]
#[tokio::test]
async fn api_install_connector_completes_when_nothing_needs_installing() {
    let dir = connectors_dir_with_a_fixture_connector("install-noop");
    let mut config = test_config();
    config.connectors_dir = Some(dir);
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (status, body) = post_json(
        router.clone(),
        "/api/connectors/fixture/install",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_setup_job_done(router, id).await;
    assert_eq!(snap["status"], "done");
}

#[tokio::test]
async fn api_install_connector_job_errors_for_an_unregistered_connector_type() {
    let router = router(None, test_opts());
    let (status, body) = post_json(
        router.clone(),
        "/api/connectors/nonexistent/install",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_setup_job_done(router, id).await;
    assert_eq!(snap["status"], "error");
    assert!(snap["error"].as_str().unwrap().contains("nonexistent"));
}

#[tokio::test]
async fn api_install_connector_is_forbidden_when_setup_is_disabled() {
    let opts = ServeOptions {
        config: test_config(),
        allow_setup: false,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = post_json(
        router(None, opts),
        "/api/connectors/fixture/install",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body["detail"].as_str().unwrap().contains("--no-setup"));
}

#[cfg(unix)]
#[tokio::test]
async fn api_capture_connector_saves_cookies_and_registers_the_secret() {
    use_fake_capture_python();
    let dir = connectors_dir_with_a_fixture_auth_capture_connector(
        "capture-connector",
        "browser_cookies",
        "FIXTURE_COOKIES_FILE",
    );
    let mut config = test_config();
    config.connectors_dir = Some(dir.clone());
    config.base_dir = dir.clone();
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (status, body) = post_json(
        router.clone(),
        "/api/connectors/fixture/capture",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_setup_job_done(router, id).await;
    assert_eq!(snap["status"], "done", "{snap}");
    let cookies = dir.join("captures").join("fixture-cookies.txt");
    let text = std::fs::read_to_string(&cookies).unwrap();
    assert!(
        text.contains(".example.com\tTRUE\t/\tFALSE\t0\tsid\tv"),
        "{text}"
    );
    let env = std::fs::read_to_string(dir.join(".env")).unwrap();
    assert!(env.contains("FIXTURE_COOKIES_FILE="), "{env}");
    assert!(snap["events"]
        .to_string()
        .contains("A browser window is open."));
    std::fs::remove_dir_all(&dir).ok();
}

#[cfg(unix)]
#[tokio::test]
async fn api_capture_source_resolves_the_connector_via_the_configured_source_name() {
    let dir = connectors_dir_with_a_fixture_auth_capture_connector(
        "capture-source",
        "browser_session",
        "FIXTURE_SESSION_DIR",
    );
    use_fake_capture_python();
    let mut config = test_config();
    config.connectors_dir = Some(dir.clone());
    config.base_dir = dir.clone();
    config.sources.insert(
        "a".to_string(),
        dbs_core::SourceConfig {
            name: "a".to_string(),
            type_: "fixture".to_string(),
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
    let router = router(None, opts);
    let (status, body) = post_json(
        router.clone(),
        "/api/sources/a/capture",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_setup_job_done(router, id).await;
    assert_eq!(snap["status"], "done", "{snap}");
    // Keyed by the source name, kept as the browser profile itself.
    let profile = dir.join("captures").join("a-session");
    assert!(profile.join("Default").is_file());
    let env = std::fs::read_to_string(dir.join(".env")).unwrap();
    assert!(env.contains("FIXTURE_SESSION_DIR="), "{env}");
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn api_capture_connector_job_errors_for_an_unresolvable_target() {
    let router = router(None, test_opts());
    let (status, body) = post_json(
        router.clone(),
        "/api/connectors/nonexistent/capture",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_setup_job_done(router, id).await;
    assert_eq!(snap["status"], "error");
    assert!(snap["error"]
        .as_str()
        .unwrap()
        .contains("no such connector or source"));
}

#[cfg(unix)]
#[tokio::test]
async fn api_import_connector_writes_cookies_and_registers_the_secret() {
    let dir = connectors_dir_with_a_fixture_auth_capture_connector(
        "import-cookies",
        "browser_cookies",
        "FIXTURE_COOKIES_FILE",
    );
    let mut config = test_config();
    config.connectors_dir = Some(dir);
    config.base_dir = temp_base_dir("import-cookies");
    let env_path = config.env_file_path();
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let cookies = b"# Netscape HTTP Cookie File\n.example.com\tTRUE\t/\tFALSE\t0\tsid\tabc\n";
    let (status, body) = post_multipart_file(
        router,
        "/api/connectors/fixture/import",
        "cookies.txt",
        cookies,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["note"]
        .as_str()
        .unwrap()
        .contains("FIXTURE_COOKIES_FILE"));

    let env_contents = std::fs::read_to_string(&env_path).unwrap();
    assert!(env_contents.contains("FIXTURE_COOKIES_FILE="));
    assert!(env_contents.contains("fixture-cookies.txt"));

    let written_path = env_contents
        .lines()
        .find(|l| l.starts_with("FIXTURE_COOKIES_FILE="))
        .unwrap()
        .split_once('=')
        .unwrap()
        .1
        .trim_matches('"');
    assert_eq!(std::fs::read(written_path).unwrap(), cookies);
}

#[cfg(unix)]
#[tokio::test]
async fn api_import_connector_rejects_invalid_cookies_content() {
    let dir = connectors_dir_with_a_fixture_auth_capture_connector(
        "import-invalid",
        "browser_cookies",
        "FIXTURE_COOKIES_FILE",
    );
    let mut config = test_config();
    config.connectors_dir = Some(dir);
    config.base_dir = temp_base_dir("import-invalid");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = post_multipart_file(
        router(None, opts),
        "/api/connectors/fixture/import",
        "cookies.txt",
        b"not cookies at all",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("Netscape"));
}

#[tokio::test]
async fn api_import_is_forbidden_when_setup_is_disabled() {
    let opts = ServeOptions {
        config: test_config(),
        allow_setup: false,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = post_multipart_file(
        router(None, opts),
        "/api/connectors/fixture/import",
        "cookies.txt",
        b"whatever",
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(body["detail"].as_str().unwrap().contains("--no-setup"));
}

// -- /api/export, /api/export-notes (issue #176) ---------------------

#[tokio::test]
async fn capture_view_reports_inactive_and_input_needs_a_running_browser() {
    let router = router(None, test_opts());
    let (status, body) = get_json(router.clone(), "/api/capture/view").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["active"], false);
    assert_eq!(body["jpeg"], serde_json::Value::Null);

    let post = |body| post_json(router.clone(), "/api/capture/input", body);
    assert_eq!(
        post(serde_json::json!({"t": "done"})).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        post(serde_json::json!({"t": "down", "x": 9999, "y": 1}))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert!(post(serde_json::json!({"t": "eval"}))
        .await
        .0
        .is_client_error());
}

#[tokio::test]
async fn capture_input_takes_a_batch_and_long_poll_ends_at_once_when_inactive() {
    let router = router(None, test_opts());
    let post = |body| post_json(router.clone(), "/api/capture/input", body);
    // A well-formed batch reaches the "no browser" check; one bad command
    // rejects the lot before that.
    let ok = serde_json::json!([{"t": "text", "text": "a"}, {"t": "key", "key": "Enter"}]);
    assert_eq!(post(ok).await.0, StatusCode::CONFLICT);
    let bad = serde_json::json!([{"t": "text", "text": "a"}, {"t": "down", "x": 9999, "y": 1}]);
    assert_eq!(post(bad).await.0, StatusCode::BAD_REQUEST);
    let many = serde_json::Value::Array(vec![serde_json::json!({"t": "done"}); 65]);
    assert_eq!(post(many).await.0, StatusCode::BAD_REQUEST);

    // With no browser running, `wait` must not hold the request open.
    let t = std::time::Instant::now();
    let (status, body) = get_json(router, "/api/capture/view?since=0&wait=20").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["active"], false);
    assert!(t.elapsed() < std::time::Duration::from_secs(2));
}

#[tokio::test]
async fn capture_view_and_input_are_refused_with_no_setup() {
    let mut opts = test_opts();
    opts.allow_setup = false;
    let router = router(None, opts);
    let (status, _) = get_json(router.clone(), "/api/capture/view").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = post_json(
        router,
        "/api/capture/input",
        serde_json::json!({"t": "done"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn capture_remote_flag_takes_a_boolean_and_starts_a_job() {
    let router = router(None, test_opts());
    let (status, body) = post_json(
        router.clone(),
        "/api/connectors/nonexistent/capture?remote=true",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let id = body["id"].as_u64().unwrap();
    let snap = wait_until_setup_job_done(router, id).await;
    assert_eq!(snap["status"], "error");
}

/// Runs the mocked-UI tests for the capture panel (`tests-js/`) when
/// `node` is installed; they need no browser, network or credentials.
#[test]
fn capture_panel_ui_tests_pass() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests-js");
    let Ok(out) = std::process::Command::new("node")
        .arg("--test")
        .arg(dir.join("capture_input.test.js"))
        .output()
    else {
        eprintln!("node not found; skipping the capture panel UI tests");
        return;
    };
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
}
