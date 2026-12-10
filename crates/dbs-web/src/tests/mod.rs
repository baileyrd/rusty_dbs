//! Router-level tests; shared fixtures here, one file per area.

use super::*;

use axum::body::Body;

use axum::http::Request;

use http_body_util::BodyExt;

use tower::ServiceExt;

pub(super) async fn body_string(response: Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// A minimal, valid `Config` for router-level tests — no sources,
/// an in-memory database, VPN disabled. `Config` has no `Default`
/// impl (every field is meaningful production config), so this is
/// the one place in the crate that constructs one by hand.
pub(super) fn test_config() -> dbs_core::Config {
    dbs_core::Config {
        database: ":memory:".to_string(),
        export_dir: "exports".to_string(),
        download_root: "downloads".to_string(),
        default_overlap_seconds: 0,
        vpn_exec: String::new(),
        vpn_status: String::new(),
        vpn_netns: String::new(),
        vpn_guard: dbs_core::VpnGuard::default(),
        notify_url: None,
        notify_on: Default::default(),
        http_timeout: 30.0,
        http_rate_limit_per_min: 0,
        batch_max: 500,
        sweep_safety_fraction: 0.5,
        parallel: 1,
        sources: std::collections::HashMap::new(),
        connectors: std::collections::HashMap::new(),
        connectors_dir: None,
        base_dir: std::path::PathBuf::from("."),
        source_path: None,
    }
}

pub(super) fn test_opts() -> ServeOptions {
    ServeOptions {
        config: test_config(),
        allow_setup: true,
        schedule: false,
        public_origin: None,
    }
}

/// A real temp-file `Config`+database — `:memory:` doesn't work for
/// items/media tests (issue #171) since every `/api` handler opens
/// its own fresh `SqliteStorage` per request, and each `:memory:`
/// connection is an independent, empty database. Seeds one source
/// with two items: one plain, one carrying a real (small, opaque)
/// PNG-shaped image blob as media, exactly the way
/// `sqlite_storage.rs`'s own `get_media_blob_round_trips_archived_bytes`
/// test seeds one, so `/api/items`/`/api/items/:id`/`/api/media/:id`/
/// `/api/thumb/:id` all have something real to find.
pub(super) struct SeededDb {
    config: dbs_core::Config,
    plain_item_id: i64,
    image_item_id: i64,
    media_id: i64,
}

pub(super) fn seed_db(label: &str) -> SeededDb {
    use dbs_core::{MediaRef, PreparedItem, SqliteStorage, Storage};

    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-items-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("dbs.sqlite3");

    let mut storage = SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
    storage.migrate().unwrap();
    let source = storage
        .upsert_source("a", "raindrop", "p", "{}", 1)
        .unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();

    let plain = PreparedItem {
        external_id: "e1".to_string(),
        item_kind: "post".to_string(),
        title: Some("Plain item".to_string()),
        url: Some("https://example.com/e1".to_string()),
        body: Some("body one".to_string()),
        tags: vec![],
        item_created_at: Some("2026-01-01T00:00:00Z".to_string()),
        item_updated_at: Some("2026-01-02T00:00:00Z".to_string()),
        content_hash: "h1".to_string(),
        raw_json: "{}".to_string(),
        deleted: false,
        media: Vec::new(),
    };
    let media = MediaRef {
        url: "https://example.com/x.png".to_string(),
        kind: "image".to_string(),
        filename: Some("x.png".to_string()),
        mime: Some("image/png".to_string()),
        data: Some(b"fake-png-bytes".to_vec()),
    };
    let with_image = PreparedItem {
        external_id: "e2".to_string(),
        item_kind: "post".to_string(),
        title: Some("Item with image".to_string()),
        url: Some("https://example.com/e2".to_string()),
        body: Some("body two".to_string()),
        tags: vec![],
        item_created_at: Some("2026-01-03T00:00:00Z".to_string()),
        item_updated_at: Some("2026-01-04T00:00:00Z".to_string()),
        content_hash: "h2".to_string(),
        raw_json: "{}".to_string(),
        deleted: false,
        media: vec![serde_json::to_value(&media).unwrap()],
    };
    storage
        .upsert_items(source.id, run_id, &[plain, with_image], true, 0)
        .unwrap();

    let (rows, _) = storage
        .browse_items(&dbs_core::ExportQuery::default(), None, 10, 0)
        .unwrap();
    let plain_item_id = rows.iter().find(|r| r["external_id"] == "e1").unwrap()["id"]
        .as_i64()
        .unwrap();
    let image_item_id = rows.iter().find(|r| r["external_id"] == "e2").unwrap()["id"]
        .as_i64()
        .unwrap();
    let media_id: i64 = storage.get_item(image_item_id).unwrap().unwrap()["media"][0]["id"]
        .as_i64()
        .unwrap();

    let mut config = test_config();
    config.database = db_path.to_str().unwrap().to_string();
    SeededDb {
        config,
        plain_item_id,
        image_item_id,
        media_id,
    }
}

/// A single `youtube`-typed source with one item whose `url` carries
/// a real `?v=` video id and no local media — the shape
/// `thumb`/`thumbUrl` (`app.js`) treat as "derive from YouTube's
/// CDN instead of a locally stored image".
pub(super) fn seed_youtube_item(label: &str) -> (dbs_core::Config, i64) {
    use dbs_core::{PreparedItem, SqliteStorage, Storage};

    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-thumb-youtube-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("dbs.sqlite3");

    let mut storage = SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
    storage.migrate().unwrap();
    let source = storage
        .upsert_source("yt", "youtube", "p", "{}", 1)
        .unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let item = PreparedItem {
        external_id: "v1".to_string(),
        item_kind: "video".to_string(),
        title: Some("A video".to_string()),
        url: Some("https://www.youtube.com/watch?v=dQw4w9WgXcQ".to_string()),
        body: None,
        tags: vec![],
        item_created_at: Some("2026-01-01T00:00:00Z".to_string()),
        item_updated_at: Some("2026-01-01T00:00:00Z".to_string()),
        content_hash: "h1".to_string(),
        raw_json: "{}".to_string(),
        deleted: false,
        media: Vec::new(),
    };
    storage
        .upsert_items(source.id, run_id, &[item], true, 0)
        .unwrap();
    let (rows, _) = storage
        .browse_items(&dbs_core::ExportQuery::default(), None, 10, 0)
        .unwrap();
    let item_id = rows[0]["id"].as_i64().unwrap();

    let mut config = test_config();
    config.database = db_path.to_str().unwrap().to_string();
    (config, item_id)
}

/// An item whose only image is a remote URL (stored without its
/// bytes, as Raindrop's covers are), in a config based at its own
/// temp dir so the thumbnail cache lives there.
pub(super) fn seed_remote_cover_item(label: &str, cover_url: &str) -> (dbs_core::Config, i64) {
    use dbs_core::{MediaRef, PreparedItem, SqliteStorage, Storage};

    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-thumb-remote-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("dbs.sqlite3");
    let mut storage = SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
    storage.migrate().unwrap();
    let source = storage
        .upsert_source("rd", "raindrop", "p", "{}", 1)
        .unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let cover = MediaRef {
        url: cover_url.to_string(),
        kind: "image".to_string(),
        filename: None,
        mime: None,
        data: None,
    };
    let item = PreparedItem {
        external_id: "r1".to_string(),
        item_kind: "link".to_string(),
        title: Some("A bookmark".to_string()),
        url: Some("https://example.com/page".to_string()),
        body: None,
        tags: vec![],
        item_created_at: Some("2026-01-01T00:00:00Z".to_string()),
        item_updated_at: Some("2026-01-01T00:00:00Z".to_string()),
        content_hash: "h1".to_string(),
        raw_json: "{}".to_string(),
        deleted: false,
        media: vec![serde_json::to_value(&cover).unwrap()],
    };
    storage
        .upsert_items(source.id, run_id, &[item], true, 0)
        .unwrap();
    let (rows, _) = storage
        .browse_items(&dbs_core::ExportQuery::default(), None, 10, 0)
        .unwrap();
    assert_eq!(
        rows[0]["thumbnail"], cover_url,
        "the tile asks for this one"
    );
    let item_id = rows[0]["id"].as_i64().unwrap();

    let mut config = test_config();
    config.database = db_path.to_str().unwrap().to_string();
    config.base_dir = dir;
    (config, item_id)
}

/// Three YouTube-like items: two in playlist "A" (one also in "B"),
/// one deleted item in "B", one untagged.
pub(super) fn seed_tagged_items(label: &str) -> (dbs_core::Config, std::path::PathBuf) {
    use dbs_core::{PreparedItem, SqliteStorage, Storage};

    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-tags-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("dbs.sqlite3");
    let mut storage = SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
    storage.migrate().unwrap();
    let source = storage
        .upsert_source("yt", "youtube", "p", "{}", 1)
        .unwrap();
    let run_id = storage.begin_run(source.id, "p", "full", None).unwrap();
    let item = |id: &str, tags: &[&str], deleted: bool| PreparedItem {
        external_id: id.to_string(),
        item_kind: "video".to_string(),
        title: Some(format!("video {id}")),
        url: None,
        body: None,
        tags: tags.iter().map(|t| t.to_string()).collect(),
        item_created_at: Some("2026-01-01T00:00:00Z".to_string()),
        item_updated_at: Some("2026-01-01T00:00:00Z".to_string()),
        content_hash: format!("h-{id}"),
        raw_json: "{}".to_string(),
        deleted,
        media: Vec::new(),
    };
    storage
        .upsert_items(
            source.id,
            run_id,
            &[
                item("v1", &["playlist:A", "playlist:B"], false),
                item("v2", &["playlist:A"], false),
                item("v3", &["playlist:B"], true),
                item("v4", &[], false),
            ],
            true,
            0,
        )
        .unwrap();
    let mut config = test_config();
    config.database = db_path.to_str().unwrap().to_string();
    (config, dir)
}

pub(super) async fn get_json(router: Router, path: &str) -> (StatusCode, serde_json::Value) {
    let response = router
        .oneshot(
            Request::builder()
                .uri(path)
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = body_string(response).await;
    (
        status,
        serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
    )
}

/// A real, spawnable `dbs-connector-fixture` shell script that writes
/// a minimal valid handshake line and exits — same technique
/// `dbs-core`'s own `registry.rs` tests use to test discovery against
/// a real subprocess rather than `ConnectorRegistry::from_resolved`'s
/// bypass, which `dbs-web`'s handlers can't reach (they only ever
/// build a registry through `dbs_core::build_registry`, i.e. a real
/// directory scan).
#[cfg(unix)]
pub(super) fn connectors_dir_with_a_fixture_connector(label: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-connectors-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("dbs-connector-fixture");
    std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho '{{\"type\":\"fixture\",\"core_api_version\":{},\"schema_version\":1,\"capabilities\":{{\"requires_auth\":false}},\"item_kinds\":[\"item\"]}}'\nexit 0\n",
                dbs_core::CURRENT_API_VERSION
            ),
        )
        .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    dir
}

pub(super) async fn post_json(
    router: Router,
    path: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::HOST, "127.0.0.1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let resp_body = body_string(response).await;
    (
        status,
        serde_json::from_str(&resp_body).unwrap_or(serde_json::Value::Null),
    )
}

/// A real config file on disk with one `[sources.NAME]` block,
/// alongside a `Config` whose `sources` map and `source_path` both
/// point at it — the shape `remove_source`/`set_source_enabled`
/// require (they check `config.sources` in memory *and* rewrite the
/// file at `config.source_path`).
pub(super) fn config_dir_with_a_source(
    label: &str,
    name: &str,
    type_: &str,
    enabled: bool,
) -> dbs_core::Config {
    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-sources-mutate-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let config_path = dir.join("dbs.toml");
    std::fs::write(
        &config_path,
        format!("[dbs]\n\n[sources.{name}]\ntype = \"{type_}\"\nenabled = {enabled}\n"),
    )
    .unwrap();
    let mut config = test_config();
    config.source_path = Some(config_path);
    config.sources.insert(
        name.to_string(),
        dbs_core::SourceConfig {
            name: name.to_string(),
            type_: type_.to_string(),
            enabled,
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
    config
}

pub(super) async fn delete_json(router: Router, path: &str) -> (StatusCode, serde_json::Value) {
    let response = router
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(path)
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let resp_body = body_string(response).await;
    (
        status,
        serde_json::from_str(&resp_body).unwrap_or(serde_json::Value::Null),
    )
}

pub(super) async fn patch_json(
    router: Router,
    path: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = router
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(path)
                .header(header::HOST, "127.0.0.1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let resp_body = body_string(response).await;
    (
        status,
        serde_json::from_str(&resp_body).unwrap_or(serde_json::Value::Null),
    )
}

/// A temp directory to use as `Config::base_dir` — `test_config()`'s
/// default (`"."`) would otherwise point `Config::env_file_path` at
/// a real `./.env` next to wherever `cargo test` happens to run,
/// which a secrets test must never read from or write to.
pub(super) fn temp_base_dir(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-secrets-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Like `connectors_dir_with_a_fixture_connector`, but the fixture
/// declares `requires_auth: true` and one `secret_key` — the shape
/// `/api/secrets` needs something to actually list.
#[cfg(unix)]
pub(super) fn connectors_dir_with_a_fixture_connector_requiring_auth(
    label: &str,
    secret_key: &str,
) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-secrets-connectors-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("dbs-connector-fixture");
    std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho '{{\"type\":\"fixture\",\"core_api_version\":{},\"schema_version\":1,\"capabilities\":{{\"requires_auth\":true}},\"item_kinds\":[\"item\"],\"secret_keys\":[\"{secret_key}\"]}}'\nexit 0\n",
                dbs_core::CURRENT_API_VERSION
            ),
        )
        .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    dir
}

/// Config with a fixture connector declaring `key` and one source using it.
#[cfg(unix)]
pub(super) fn session_key_config(label: &str, key: &str) -> dbs_core::Config {
    let mut config = test_config();
    config.connectors_dir = Some(connectors_dir_with_a_fixture_connector_requiring_auth(
        label, key,
    ));
    config.base_dir = temp_base_dir(label);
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
    config
}

#[cfg(unix)]
pub(super) fn serve(config: dbs_core::Config, allow_setup: bool) -> Router {
    router(
        None,
        ServeOptions {
            config,
            allow_setup,
            schedule: false,
            public_origin: None,
        },
    )
}

pub(super) fn config_with_disabled_source(label: &str) -> dbs_core::Config {
    let mut config = test_config();
    config.base_dir = temp_base_dir(label);
    config.sources.insert(
        "a".to_string(),
        dbs_core::SourceConfig {
            name: "a".to_string(),
            type_: "fixture".to_string(),
            enabled: false,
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
    config
}

/// Polls `GET /api/backup/:id` (the plain JSON snapshot route
/// `jobs::sse_router` nests under `/api/backup`) until the job is no
/// longer `running` — every job this test suite starts does real
/// but near-instant work (a disabled source, or an empty `--all`),
/// so a short bounded poll is enough without a fake sleep.
pub(super) async fn wait_until_done(router: Router, id: u64) -> serde_json::Value {
    for _ in 0..200 {
        let (status, body) = get_json(router.clone(), &format!("/api/backup/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        if body["status"] != "running" {
            return body;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("job {id} never finished");
}

/// Like `connectors_dir_with_a_fixture_connector_requiring_auth`
/// (#173), but the handshake also declares `auth_capture` — the
/// piece capture/import routes need to resolve a target at all.
#[cfg(unix)]
pub(super) fn connectors_dir_with_a_fixture_auth_capture_connector(
    label: &str,
    kind: &str,
    secret_key: &str,
) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-setup-connectors-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("dbs-connector-fixture");
    std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho '{{\"type\":\"fixture\",\"core_api_version\":{},\"schema_version\":1,\
                 \"capabilities\":{{\"requires_auth\":true}},\"item_kinds\":[\"item\"],\
                 \"secret_keys\":[\"{secret_key}\"],\"auth_capture\":{{\"kind\":\"{kind}\",\
                 \"secret_key\":\"{secret_key}\",\"login_url\":\"\",\"label\":\"Fixture login\",\
                 \"target_dir_option\":\"\",\"target_path\":\"\",\"per_source\":false}}}}'\nexit 0\n",
                dbs_core::CURRENT_API_VERSION
            ),
        )
        .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    dir
}

/// Points [`crate::setup::TEST_PYTHON`] at a fake Python for
/// the whole test process, so capture tests never open a browser or
/// install anything. "import playwright" succeeds; a capture prints
/// a line and writes what the real script would: a profile directory
/// for `browser_session`, else a storage-state JSON with one cookie.
/// Every caller sets the same value, so concurrent tests agree.
#[cfg(unix)]
pub(super) fn use_fake_capture_python() {
    use std::os::unix::fs::PermissionsExt;
    static FAKE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    FAKE.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!(
            "dbs-web-fake-capture-python-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("python");
        std::fs::write(
            &path,
            "#!/bin/sh\n\
                 [ \"$2\" = \"import playwright\" ] && exit 0\n\
                 echo 'A browser window is open.'\n\
                 case \"$4\" in\n\
                 browser_session) mkdir -p \"$6\" && echo profile > \"$6/Default\" ;;\n\
                 *) printf '%s' '{\"cookies\":[{\"domain\":\".example.com\",\"name\":\"sid\",\
                 \"value\":\"v\",\"path\":\"/\"}],\"origins\":[]}' > \"$6\" ;;\n\
                 esac\n",
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let _ = crate::setup::TEST_PYTHON.set(path.to_string_lossy().into_owned());
    });
}

/// Polls `GET /api/setup/:id` (the plain JSON snapshot route
/// `jobs::sse_router` nests under `/api/setup`) until the job is no
/// longer `running`.
pub(super) async fn wait_until_setup_job_done(router: Router, id: u64) -> serde_json::Value {
    for _ in 0..200 {
        let (status, body) = get_json(router.clone(), &format!("/api/setup/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        if body["status"] != "running" {
            return body;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("job {id} never finished");
}

/// A hand-built `multipart/form-data` body with one `file` field —
/// the exact shape `apiUpload` (`app.js`) sends, and simple enough
/// not to need a multipart-building dependency just for tests.
pub(super) fn multipart_file_body(filename: &str, content: &[u8]) -> (String, Vec<u8>) {
    let boundary = "dbsWebTestBoundary".to_string();
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        format!("Content-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n\r\n")
            .as_bytes(),
    );
    body.extend_from_slice(content);
    body.extend_from_slice(b"\r\n");
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    (boundary, body)
}

pub(super) async fn post_multipart_file(
    router: Router,
    path: &str,
    filename: &str,
    content: &[u8],
) -> (StatusCode, serde_json::Value) {
    let (boundary, body) = multipart_file_body(filename, content);
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::HOST, "127.0.0.1")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let resp_body = body_string(response).await;
    (
        status,
        serde_json::from_str(&resp_body).unwrap_or(serde_json::Value::Null),
    )
}

#[cfg(feature = "research")]
/// A configured `youtube`-type source with one backed-up video
/// whose `raw` carries a real video id/channel/view/duration —
/// unlike `seed_youtube_item` (whose `raw_json` is `"{}"`, fine for
/// the thumbnail-redirect tests but missing the `id` field
/// `BackupService::select_youtube_backup_videos` requires to
/// select anything at all).
pub(super) fn seed_research_youtube_source(label: &str) -> dbs_core::Config {
    use dbs_core::{PreparedItem, SqliteStorage, Storage};

    let dir = std::env::temp_dir().join(format!(
        "dbs-web-api-research-test-{label}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("dbs.sqlite3");

    let mut storage = SqliteStorage::open(db_path.to_str().unwrap()).unwrap();
    storage.migrate().unwrap();
    let source = storage
        .upsert_source("yt", "youtube", "p", "{}", 1)
        .unwrap();
    let run_id = storage
        .begin_run(source.id, "p", "incremental", None)
        .unwrap();
    let item = PreparedItem {
        external_id: "v1".to_string(),
        item_kind: "video".to_string(),
        title: Some("A great video".to_string()),
        url: Some("https://www.youtube.com/watch?v=dQw4w9WgXcQ".to_string()),
        body: None,
        tags: vec![],
        item_created_at: Some("2026-01-01T00:00:00Z".to_string()),
        item_updated_at: Some("2026-01-01T00:00:00Z".to_string()),
        content_hash: "h1".to_string(),
        raw_json: serde_json::json!({
            "id": "dQw4w9WgXcQ",
            "channel": "A Channel",
            "view_count": 12345,
            "duration_seconds": 212,
        })
        .to_string(),
        deleted: false,
        media: Vec::new(),
    };
    storage
        .upsert_items(source.id, run_id, &[item], true, 0)
        .unwrap();

    let mut config = test_config();
    config.database = db_path.to_str().unwrap().to_string();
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
    config
}

#[cfg(feature = "research")]
pub(super) async fn wait_until_research_job_done(router: Router, id: u64) -> serde_json::Value {
    for _ in 0..200 {
        let (status, body) = get_json(router.clone(), "/api/research/current").await;
        assert_eq!(status, StatusCode::OK);
        if body["id"] == id && body["status"] != "running" {
            return body;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("research job {id} never finished");
}

mod backup;
mod core;
mod export;
mod items;
mod login;
#[cfg(feature = "research")]
mod research;
mod secrets;
mod setup;
