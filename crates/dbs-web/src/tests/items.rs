//! `items` tests.

use super::*;

#[tokio::test]
async fn api_items_lists_seeded_items() {
    let seeded = seed_db("list");
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/items").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total"], 2);
    assert_eq!(body["items"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn api_items_filters_by_search_query() {
    let seeded = seed_db("search");
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), "/api/items?q=body+two").await;
    assert_eq!(status, StatusCode::OK);
    let items = body["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["external_id"], "e2");
}

#[tokio::test]
async fn api_item_detail_returns_the_full_row_with_media() {
    let seeded = seed_db("detail");
    let image_item_id = seeded.image_item_id;
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, body) = get_json(router(None, opts), &format!("/api/items/{image_item_id}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["external_id"], "e2");
    let media = body["media"].as_array().unwrap();
    assert_eq!(media.len(), 1);
    assert_eq!(media[0]["mime"], "image/png");
    assert_eq!(media[0]["has_data"], true);
}

#[tokio::test]
async fn api_item_detail_404s_for_an_unknown_id() {
    let (status, body) = get_json(router(None, test_opts()), "/api/items/999999").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body["detail"].as_str().unwrap().contains("no such item"));
}

#[tokio::test]
async fn api_media_serves_the_raw_bytes_with_the_stored_content_type() {
    let seeded = seed_db("media");
    let media_id = seeded.media_id;
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let response = router(None, opts)
        .oneshot(
            Request::builder()
                .uri(format!("/api/media/{media_id}"))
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
    assert_eq!(content_type, "image/png");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"fake-png-bytes");
}

#[tokio::test]
async fn api_media_404s_for_an_unknown_id() {
    let (status, _) = get_json(router(None, test_opts()), "/api/media/999999").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn api_thumb_serves_an_items_own_local_image_media() {
    let seeded = seed_db("thumb-local");
    let image_item_id = seeded.image_item_id;
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let response = router(None, opts)
        .oneshot(
            Request::builder()
                .uri(format!("/api/thumb/{image_item_id}"))
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"fake-png-bytes");
}

#[tokio::test]
async fn api_thumb_redirects_to_the_youtube_cdn_for_a_derivable_video() {
    let (config, item_id) = seed_youtube_item("redirect");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let response = router(None, opts)
        .oneshot(
            Request::builder()
                .uri(format!("/api/thumb/{item_id}"))
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
    let location = response
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(
        location,
        "https://img.youtube.com/vi/dQw4w9WgXcQ/mqdefault.jpg"
    );
}

#[tokio::test]
async fn api_thumb_serves_a_remote_cover_from_the_thumbnail_cache() {
    let cover = "https://covers.example.test/a.png";
    let (config, item_id) = seed_remote_cover_item("cached", cover);
    // Fill the cache the way a first request's download would, so
    // the route never needs the network.
    let png = crate::thumbs::Thumb {
        data: b"\x89PNG cached".to_vec(),
        mime: "image/png".to_string(),
    };
    let cache = crate::thumbs::cache_dir(&config.base_dir);
    crate::thumbs::cached_or_fetch(&cache, cover, |_| Ok(png.clone())).unwrap();
    let base_dir = config.base_dir.clone();

    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let response = router(None, opts)
        .oneshot(
            Request::builder()
                .uri(format!("/api/thumb/{item_id}"))
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "image/png");
    assert!(response.headers().contains_key(header::CACHE_CONTROL));
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"\x89PNG cached");
    std::fs::remove_dir_all(&base_dir).ok();
}

#[tokio::test]
async fn api_source_tags_counts_each_tag_on_live_items_most_used_first() {
    let (config, dir) = seed_tagged_items("counts");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let (status, body) = get_json(router.clone(), "/api/sources/yt/tags").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["tags"],
        serde_json::json!([
            {"tag": "playlist:A", "count": 2},
            {"tag": "playlist:B", "count": 1},
        ])
    );
    let (_, body) = get_json(router, "/api/sources/yt/tags?include_deleted=true").await;
    assert_eq!(
        body["tags"][1],
        serde_json::json!({"tag": "playlist:B", "count": 2})
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn api_items_filters_by_tag() {
    let (config, dir) = seed_tagged_items("filter");
    let opts = ServeOptions {
        config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let router = router(None, opts);
    let ids = |body: &serde_json::Value| {
        let mut ids: Vec<String> = body["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["external_id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        ids
    };
    let (status, body) = get_json(router.clone(), "/api/items?source=yt&tag=playlist%3AA").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ids(&body), ["v1", "v2"]);
    assert_eq!(body["total"], 2);
    // Repeated `tag`: items carrying any of them.
    let (_, body) = get_json(
        router.clone(),
        "/api/items?source=yt&tag=playlist%3AB&tag=playlist%3AA",
    )
    .await;
    assert_eq!(ids(&body), ["v1", "v2"]);
    let (_, body) = get_json(router, "/api/items?source=yt").await;
    assert_eq!(body["total"], 3, "no tag filter: every live item");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_capture_path_never_carries_the_windows_verbatim_prefix() {
    // Chromium given a `\\?\` profile directory saves no cookies,
    // and a canonicalized `base_dir` carries that prefix on Windows.
    let mut config = test_config();
    config.base_dir = std::path::PathBuf::from(r"\\?\C:\data");
    let spec = dbs_core::AuthCapture {
        kind: "browser_session".to_string(),
        secret_key: "K".to_string(),
        login_url: String::new(),
        label: String::new(),
        target_dir_option: String::new(),
        target_path: String::new(),
        per_source: true,
        login_cookie: String::new(),
    };
    let path = crate::api::capture_target_path(&config, "reddit", &spec).unwrap();
    let text = path.to_string_lossy();
    assert!(!text.starts_with(r"\\?\"), "{text}");
    assert!(text.ends_with("reddit-session"), "{text}");
}

#[tokio::test]
async fn api_thumb_404s_for_a_plain_non_derivable_item() {
    let seeded = seed_db("thumb-none");
    let plain_item_id = seeded.plain_item_id;
    let opts = ServeOptions {
        config: seeded.config,
        allow_setup: true,
        schedule: false,
        public_origin: None,
    };
    let (status, _) = get_json(router(None, opts), &format!("/api/thumb/{plain_item_id}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
