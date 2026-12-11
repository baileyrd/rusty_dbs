//! `secrets` tests.

use super::*;

#[cfg(unix)]
#[tokio::test]
async fn api_secrets_with_no_configured_sources_reports_no_secrets_but_lists_allowed() {
    let connectors_dir =
        connectors_dir_with_a_fixture_connector_requiring_auth("none-configured", "FIXTURE_TOKEN");
    let mut config = test_config();
    config.connectors_dir = Some(connectors_dir);
    config.base_dir = temp_base_dir("none-configured");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/secrets").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["secrets"], serde_json::json!([]));
    assert_eq!(body["allowed"], serde_json::json!(["FIXTURE_TOKEN"]));
    assert_eq!(body["saved"], serde_json::json!([]));
}

#[cfg(unix)]
#[tokio::test]
async fn api_secrets_reports_a_saved_key_even_with_no_source_using_it() {
    let connectors_dir = connectors_dir_with_a_fixture_connector_requiring_auth(
        "saved-unused",
        "FIXTURE_SAVED_TOKEN",
    );
    let base_dir = temp_base_dir("saved-unused");
    std::fs::write(base_dir.join(".env"), "FIXTURE_SAVED_TOKEN=abc\n").unwrap();
    let mut config = test_config();
    config.connectors_dir = Some(connectors_dir);
    config.base_dir = base_dir;
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/secrets").await;
    assert_eq!(status, StatusCode::OK);
    // No source uses it, so it isn't in `secrets` — but it is saved.
    assert_eq!(body["secrets"], serde_json::json!([]));
    assert_eq!(body["saved"], serde_json::json!(["FIXTURE_SAVED_TOKEN"]));
}

#[cfg(unix)]
#[tokio::test]
async fn api_secrets_lists_a_configured_sources_required_key_as_not_set() {
    let connectors_dir =
        connectors_dir_with_a_fixture_connector_requiring_auth("configured", "FIXTURE_TOKEN");
    let mut config = test_config();
    config.connectors_dir = Some(connectors_dir);
    config.base_dir = temp_base_dir("configured");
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
    let (status, body) = get_json(router(None, opts), "/api/secrets").await;
    assert_eq!(status, StatusCode::OK);
    let secrets = body["secrets"].as_array().unwrap();
    assert_eq!(secrets.len(), 1);
    assert_eq!(secrets[0]["name"], "FIXTURE_TOKEN");
    assert_eq!(secrets[0]["set"], false);
    assert_eq!(secrets[0]["in_env_file"], false);
    assert_eq!(secrets[0]["in_process_env"], false);
    assert_eq!(secrets[0]["sources"], serde_json::json!(["a"]));
}

#[cfg(unix)]
#[tokio::test]
async fn secrets_import_stores_cookies_owner_only_and_reports_a_valid_session() {
    use std::os::unix::fs::PermissionsExt;
    let config = session_key_config("secret-import-ok", "FIXTURE_COOKIES_FILE");
    let base = config.base_dir.clone();
    let router = serve(config, true);

    let (_, before) = get_json(router.clone(), "/api/secrets").await;
    assert_eq!(before["secrets"][0]["session"]["state"], "unset");
    assert_eq!(before["secrets"][0]["session"]["kind"], "cookies");

    let cookies = b"# Netscape HTTP Cookie File\n.example.com\tTRUE\t/\tFALSE\t0\tsid\ttopsecret\n";
    let (status, _) = post_multipart_file(
        router.clone(),
        "/api/secrets/FIXTURE_COOKIES_FILE/import",
        "cookies.txt",
        cookies,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let stored = base.join("captures").join("fixture-cookies-file");
    assert_eq!(std::fs::read(&stored).unwrap(), cookies);
    let mode = std::fs::metadata(&stored).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    let (_, after) = get_json(router, "/api/secrets").await;
    assert_eq!(after["secrets"][0]["session"]["state"], "ok");
    // Status never carries cookie content or the stored path.
    let dump = after.to_string();
    assert!(!dump.contains("topsecret"));
    assert!(!dump.contains("captures"));
}

#[cfg(unix)]
#[tokio::test]
async fn secrets_import_rejects_garbage_and_changes_nothing() {
    let config = session_key_config("secret-import-bad", "FIXTURE_COOKIES_FILE");
    let base = config.base_dir.clone();
    let (status, body) = post_multipart_file(
        serve(config, true),
        "/api/secrets/FIXTURE_COOKIES_FILE/import",
        "x.txt",
        b"not cookies",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("Netscape"));
    assert!(!base.join(".env").exists());
    assert!(!base.join("captures").join("fixture-cookies-file").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn secrets_import_refuses_plain_tokens_unknown_keys_and_disabled_setup() {
    let config = session_key_config("secret-import-refuse", "FIXTURE_TOKEN");
    let router = serve(config.clone(), true);
    let ok = b"# Netscape HTTP Cookie File\n";
    let (s, _) =
        post_multipart_file(router.clone(), "/api/secrets/FIXTURE_TOKEN/import", "c", ok).await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "a token is not a session key");
    let (s, _) =
        post_multipart_file(router, "/api/secrets/OTHER_COOKIES_FILE/import", "c", ok).await;
    assert_eq!(s, StatusCode::BAD_REQUEST, "no connector declares the key");
    // Rejected input never opens (and so never migrates) the database.
    assert!(!config.database_path().exists());
    let (s, _) = post_multipart_file(
        serve(config, false),
        "/api/secrets/FIXTURE_COOKIES_FILE/import",
        "c",
        ok,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[cfg(unix)]
#[tokio::test]
async fn secrets_import_rolls_back_when_the_env_entry_cannot_be_saved() {
    let config = session_key_config("secret-import-rollback", "FIXTURE_COOKIES_FILE");
    let captures = config.base_dir.join("captures");
    let live = captures.join("fixture-cookies-file");
    std::fs::create_dir_all(&captures).unwrap();
    std::fs::write(&live, b"# Netscape HTTP Cookie File\nprevious\n").unwrap();
    // A directory where `.env` should be makes registration fail.
    std::fs::create_dir_all(config.base_dir.join(".env")).unwrap();
    let cookies = b"# Netscape HTTP Cookie File\n.a.com\tTRUE\t/\tFALSE\t0\tsid\tnew\n";
    let (status, _) = post_multipart_file(
        serve(config, true),
        "/api/secrets/FIXTURE_COOKIES_FILE/import",
        "c.txt",
        cookies,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        std::fs::read(&live).unwrap(),
        b"# Netscape HTTP Cookie File\nprevious\n"
    );
    let mut left: Vec<_> = std::fs::read_dir(&captures)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    left.sort();
    assert_eq!(
        left,
        ["fixture-cookies-file"],
        "no staged or backup leftovers"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn secrets_import_leaves_nothing_behind_on_a_failed_first_save() {
    let config = session_key_config("secret-import-rollback-first", "FIXTURE_COOKIES_FILE");
    let captures = config.base_dir.join("captures");
    std::fs::create_dir_all(config.base_dir.join(".env")).unwrap();
    let cookies = b"# Netscape HTTP Cookie File\n.a.com\tTRUE\t/\tFALSE\t0\tsid\tnew\n";
    let (status, _) = post_multipart_file(
        serve(config, true),
        "/api/secrets/FIXTURE_COOKIES_FILE/import",
        "c.txt",
        cookies,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(std::fs::read_dir(&captures).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn secrets_import_extracts_a_session_zip_for_a_session_dir_key() {
    use std::io::Write;
    let config = session_key_config("secret-import-zip", "FIXTURE_SESSION_DIR");
    let base = config.base_dir.clone();
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = zip::ZipWriter::new(&mut buf);
        zip.start_file("Default/Cookies", zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(b"x").unwrap();
        zip.finish().unwrap();
    }
    let router = serve(config, true);
    let (status, _) = post_multipart_file(
        router.clone(),
        "/api/secrets/FIXTURE_SESSION_DIR/import",
        "s.zip",
        buf.get_ref(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(base
        .join("captures/fixture-session-dir/Default/Cookies")
        .is_file());
    let (_, body) = get_json(router, "/api/secrets").await;
    assert_eq!(body["secrets"][0]["session"]["state"], "ok");
    assert_eq!(body["secrets"][0]["session"]["kind"], "session");
}

#[tokio::test]
async fn api_set_secret_rejects_an_unrecognized_key_name() {
    let mut config = test_config();
    config.base_dir = temp_base_dir("reject-unknown");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = post_json(
        router(None, opts),
        "/api/secrets",
        serde_json::json!({"name": "NOPE", "value": "x"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("NOPE"));
}

#[cfg(unix)]
#[tokio::test]
async fn api_set_secret_writes_the_env_file_and_a_later_get_reflects_it() {
    let connectors_dir =
        connectors_dir_with_a_fixture_connector_requiring_auth("set", "FIXTURE_TOKEN");
    let mut config = test_config();
    config.connectors_dir = Some(connectors_dir);
    config.base_dir = temp_base_dir("set");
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
    let env_path = config.env_file_path();
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);

    let (status, body) = post_json(
        router.clone(),
        "/api/secrets",
        serde_json::json!({"name": "FIXTURE_TOKEN", "value": "abc123"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "FIXTURE_TOKEN");
    assert_eq!(body["shadowed_by_process_env"], false);
    let written = std::fs::read_to_string(&env_path).unwrap();
    assert!(written.contains("FIXTURE_TOKEN=\"abc123\""));

    let (status, body) = get_json(router, "/api/secrets").await;
    assert_eq!(status, StatusCode::OK);
    let secrets = body["secrets"].as_array().unwrap();
    assert_eq!(secrets[0]["set"], true);
    assert_eq!(secrets[0]["in_env_file"], true);
}

#[tokio::test]
async fn api_delete_secret_removes_it_from_the_env_file() {
    let mut config = test_config();
    config.base_dir = temp_base_dir("delete");
    let env_path = config.env_file_path();
    envfile::set_var(&env_path, "SOME_KEY", "value").unwrap();
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let response = router(None, opts)
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/secrets/SOME_KEY")
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&body_string(response).await).unwrap();
    assert_eq!(body["removed"], true);
    let written = std::fs::read_to_string(&env_path).unwrap();
    assert!(!written.contains("SOME_KEY"));
}

#[tokio::test]
async fn api_delete_secret_on_a_key_never_set_reports_removed_false() {
    let mut config = test_config();
    config.base_dir = temp_base_dir("delete-absent");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let response = router(None, opts)
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/api/secrets/NEVER_SET")
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&body_string(response).await).unwrap();
    assert_eq!(body["removed"], false);
}

// -- /api/backup (issue #174) -----------------------------------------

#[tokio::test]
async fn api_start_backup_requires_source_or_all() {
    let (status, body) = post_json(
        router(None, test_opts()),
        "/api/backup",
        serde_json::json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"]
        .as_str()
        .unwrap()
        .contains("\"source\" or \"all\""));
}

#[tokio::test]
async fn api_start_backup_rejects_an_unconfigured_source() {
    let (status, body) = post_json(
        router(None, test_opts()),
        "/api/backup",
        serde_json::json!({"source": "nonexistent"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("nonexistent"));
}

/// A fixture connector that declares an auth capture for `key`.
#[cfg(unix)]
fn session_key_config_with_capture(label: &str, key: &str) -> dbs_core::Config {
    let config = session_key_config(label, key);
    let script = config
        .connectors_dir
        .clone()
        .unwrap()
        .join("dbs-connector-fixture");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho '{{\"type\":\"fixture\",\"core_api_version\":{},\"schema_version\":1,\"capabilities\":{{\"requires_auth\":true}},\"item_kinds\":[\"item\"],\"secret_keys\":[\"{key}\"],\"auth_capture\":{{\"kind\":\"browser_cookies\",\"secret_key\":\"{key}\",\"login_url\":\"https://example.com/login\"}}}}'\nexit 0\n",
            dbs_core::CURRENT_API_VERSION
        ),
    )
    .unwrap();
    config
}

#[cfg(unix)]
#[tokio::test]
async fn secrets_name_the_source_to_sign_in_with_only_when_setup_is_on_and_capture_matches() {
    // Capture declared for the key and setup on: the source is named.
    let router = serve(
        session_key_config_with_capture("sign-in-on", "FIXTURE_COOKIES_FILE"),
        true,
    );
    let (_, body) = get_json(router, "/api/secrets").await;
    assert_eq!(body["secrets"][0]["capture_source"], "a");

    // Setup off: no sign-in, so no hint or button either.
    let router = serve(
        session_key_config_with_capture("sign-in-off", "FIXTURE_COOKIES_FILE"),
        false,
    );
    let (_, body) = get_json(router, "/api/secrets").await;
    assert_eq!(
        body["secrets"][0]["capture_source"],
        serde_json::Value::Null
    );

    // The connector declares no capture (import only): none either.
    let router = serve(
        session_key_config("sign-in-none", "FIXTURE_COOKIES_FILE"),
        true,
    );
    let (_, body) = get_json(router, "/api/secrets").await;
    assert_eq!(
        body["secrets"][0]["capture_source"],
        serde_json::Value::Null
    );
}
