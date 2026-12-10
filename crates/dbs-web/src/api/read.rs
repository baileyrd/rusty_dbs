//! `/api` read handlers.

use super::*;

pub(super) async fn meta(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "tool_version": env!("CARGO_PKG_VERSION"),
        "core_api_version": CURRENT_API_VERSION,
        "research": cfg!(feature = "research"),
        "config_path": state
            .config
            .current()
            .source_path
            .as_deref()
            .map(dbs_core::display_path)
            .unwrap_or_default(),
        "setup_enabled": state.allow_setup,
        "scheduler_enabled": state.scheduler_enabled,
        "formats": EXPORT_FORMATS,
    }))
}

#[derive(Deserialize)]
pub(super) struct SourceParam {
    source: Option<String>,
}

pub(super) async fn status(
    State(state): State<AppState>,
    Query(params): Query<SourceParam>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let rows = service.status(params.source.as_deref())?;
        Ok(serde_json::to_value(rows).unwrap_or(Value::Null))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

pub(super) async fn metrics(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let row = service.metrics()?;
        Ok(serde_json::to_value(row).unwrap_or(Value::Null))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

#[derive(Deserialize)]
pub(super) struct HistoryParams {
    source: Option<String>,
    #[serde(default = "default_history_limit")]
    limit: u32,
}

pub(super) fn default_history_limit() -> u32 {
    25
}

pub(super) async fn history(
    State(state): State<AppState>,
    Query(params): Query<HistoryParams>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let runs = service.history(params.source.as_deref(), params.limit)?;
        Ok(serde_json::to_value(runs).unwrap_or(Value::Null))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

/// Single aggregate object, not a per-source list — matches exactly
/// what the shipped frontend's `refreshVpn`/`applyVpnUI` (`app.js`)
/// expect: `relevant` (any enabled source is `requires_vpn`), `up`
/// (`false` whenever a through-VPN run would currently fail — either
/// the namespace isn't up at all, or it's up but this process isn't
/// joined to it; both are "fail-closed, disable Run" per the
/// frontend's own comment), and a human `detail` string.
pub(super) async fn vpn(State(state): State<AppState>) -> Json<Value> {
    let config = state.config.current();
    let relevant = config.sources.values().any(|s| s.enabled && s.requires_vpn);
    if !relevant {
        return Json(json!({"relevant": false, "up": null, "detail": ""}));
    }
    if config.vpn_guard == VpnGuard::Off {
        return Json(json!({
            "relevant": true,
            "up": null,
            "detail": "vpn_guard=off (not enforced)",
        }));
    }
    let ns = &config.vpn_netns;
    if in_named_netns(ns) {
        return Json(json!({
            "relevant": true,
            "up": true,
            "detail": format!("running inside the {ns:?} netns"),
        }));
    }
    let detail = if named_netns_exists(ns) {
        format!(
            "the {ns:?} netns is up but this process isn't in it \u{2014} run via `{}`",
            config.vpn_exec
        )
    } else {
        format!(
            "the {ns:?} netns is not up \u{2014} start it (e.g. `sudo systemctl start vpn-netns`), \
             then run via `{}`",
            config.vpn_exec
        )
    };
    Json(json!({"relevant": true, "up": false, "detail": detail}))
}

/// Bridges `BackupService::verify` — mirrors the reference's
/// `GET /api/verify` (`src/dbs/web/app.py`).
pub(super) async fn verify(
    State(state): State<AppState>,
    Query(params): Query<SourceParam>,
) -> Result<Json<Value>, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        let report = service.verify(params.source.as_deref())?;
        Ok(json!({
            "ok": report.ok,
            "issues": report.issues.iter().map(|x| json!({
                "source": x.source,
                "kind": x.kind,
                "detail": x.detail,
            })).collect::<Vec<_>>(),
        }))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

// -- items / media (issue #171) ----------------------------------------

/// A minimal `?key=val&key=val` multi-value query parser — `app.js`'s
/// `browseParams()` sends `source`/`type` as repeated keys (one per
/// selected filter chip), which `axum::extract::Query` (built on
/// `serde_urlencoded`) can't collect into a `Vec` the way this needs.
/// Built on `url::form_urlencoded` (already a `dbs-web` dependency for
/// other reasons) rather than pulling in a new query-string crate just
/// for this.
pub(super) struct MultiQuery(Vec<(String, String)>);

impl MultiQuery {
    pub(super) fn parse(raw: Option<&str>) -> Self {
        Self(
            url::form_urlencoded::parse(raw.unwrap_or("").as_bytes())
                .into_owned()
                .collect(),
        )
    }

    pub(super) fn all(&self, key: &str) -> Vec<String> {
        self.0
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .collect()
    }

    pub(super) fn one(&self, key: &str) -> Option<String> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    }
}

/// Mirrors `dbs-cli`'s `parse_date_arg` (`main.rs`), which accepts
/// either a full ISO-8601 timestamp or a bare `YYYY-MM-DD` date — same
/// acceptance rules, translated to a 400 `ApiError` instead of a CLI
/// error string.
pub(super) fn parse_date_param(
    value: Option<String>,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, ApiError> {
    let Some(text) = value else {
        return Ok(None);
    };
    let text = text.trim();
    if text.is_empty() {
        return Ok(None);
    }
    if let Some(dt) = dbs_core::parse_iso(Some(text)) {
        return Ok(Some(dt));
    }
    chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .map(|d| d.and_hms_opt(0, 0, 0).map(|t| t.and_utc()))
        .map_err(|e| {
            ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid date {text:?}: {e}"),
            )
        })
}

/// Rejects an inverted `since`/`until` range (closes #275) — shared by
/// every `/api` route that accepts both (`items`, `export_download`):
/// without this, an inverted range silently matches nothing and the
/// caller gets a `200 OK` with an empty result instead of a clear
/// error telling them their dates are backwards.
pub(super) fn validate_date_range(
    since: Option<chrono::DateTime<chrono::Utc>>,
    until: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<(), ApiError> {
    if let (Some(since), Some(until)) = (since, until) {
        if since > until {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("since ({since}) is after until ({until}) — the date range is inverted"),
            ));
        }
    }
    Ok(())
}

/// `GET /api/items` — mirrors `dbs items`' (`cmd_items` in
/// `dbs-cli/src/main.rs`) list branch: `source`/`type` (repeatable),
/// `tag` (repeatable: items carrying any of them), `q` (search text),
/// `since`/`until`, `include_deleted`, `limit`, `offset`. Response envelope (`{items, total, limit, offset}`)
/// matches both the CLI's own `--json` output and what `app.js`'s
/// `loadBrowseCardsFlat`/`loadBrowseTable`/`updateBrowsePager` expect.
pub(super) async fn items(
    State(state): State<AppState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<Value>, ApiError> {
    let q = MultiQuery::parse(raw.as_deref());
    let sources = q.all("source");
    let item_types = q.all("type");
    let tags = q.all("tag");
    let search = q.one("q");
    let since = parse_date_param(q.one("since"))?;
    let until = parse_date_param(q.one("until"))?;
    validate_date_range(since, until)?;
    let include_deleted = q.one("include_deleted").as_deref() == Some("true");
    let limit: u32 = q.one("limit").and_then(|v| v.parse().ok()).unwrap_or(50);
    let offset: u32 = q.one("offset").and_then(|v| v.parse().ok()).unwrap_or(0);

    let config = state.config.current();
    // Reads storage directly: this runs for every page of tiles, and
    // building the service would rediscover (start) every connector.
    let result = tokio::task::spawn_blocking(move || -> Result<Value, DbsError> {
        let storage = open_storage(&config)?;
        let query = ExportQuery {
            sources: (!sources.is_empty()).then_some(sources),
            item_types: (!item_types.is_empty()).then_some(item_types),
            tags: (!tags.is_empty()).then_some(tags),
            since,
            until,
            include_deleted,
            ..Default::default()
        };
        let (rows, total) = storage.browse_items(&query, search.as_deref(), limit, offset)?;
        Ok(json!({"items": rows, "total": total, "limit": limit, "offset": offset}))
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(Json(result))
}

/// `GET /api/sources/:name/tags` — every tag on that source's items
/// with how many carry it, most used first: the source page's filter
/// panel (playlists, subreddits, communities, ...). `include_deleted`
/// matches `/api/items`. Pick one with `/api/items?tag=...`.
pub(super) async fn source_tags(
    State(state): State<AppState>,
    Path(name): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<Value>, ApiError> {
    let include_deleted = MultiQuery::parse(raw.as_deref())
        .one("include_deleted")
        .as_deref()
        == Some("true");
    let config = state.config.current();
    let tags = tokio::task::spawn_blocking(move || -> Result<Vec<(String, u64)>, DbsError> {
        open_storage(&config)?.tag_counts(&name, include_deleted)
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    let tags: Vec<Value> = tags
        .into_iter()
        .map(|(tag, count)| json!({"tag": tag, "count": count}))
        .collect();
    Ok(Json(json!({ "tags": tags })))
}

/// `GET /api/items/:id` — mirrors `dbs items <id>`'s detail branch.
/// Already carries a `media` array (`id`/`filename`/`mime`/`kind`/
/// `byte_size`/`has_data` per entry, from `Storage::get_item`'s own
/// `media_for_item` join) matching `openItemDrawer`'s (`app.js`)
/// expectations exactly — no gap to close here beyond bridging.
pub(super) async fn item_detail(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Option<ItemRow>, DbsError> {
        let mut storage = open_storage(&config)?;
        let (registry, _report) = build_registry(&config);
        let runner = SubprocessRunner::new(&config);
        let service = BackupService::new(&mut storage, &config, &registry, &runner);
        service.get_item(id)
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(match result {
        Some(row) => Json(row).into_response(),
        None => not_found("no such item"),
    })
}

pub(super) fn not_found(message: &str) -> Response {
    (StatusCode::NOT_FOUND, Json(json!({"detail": message}))).into_response()
}

/// Reconstructs the raw bytes `Storage::get_media_blob`'s generic
/// `ItemRow` shape carries as `data`: a JSON array of byte values (from
/// `serde_json::to_value(&Vec<u8>)`, chosen storage-side to keep that
/// method's return type uniform with every other `ItemRow`-returning
/// one) — converted back here rather than adding a raw-bytes-typed
/// `Storage` method just for this one caller.
pub(super) fn bytes_from_blob_row(row: &ItemRow) -> Vec<u8> {
    row.get("data")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_u64)
                .map(|b| b as u8)
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn mime_from_blob_row(row: &ItemRow) -> String {
    row.get("mime")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| "application/octet-stream".to_string())
}

/// `GET /api/media/:id` — a real binary response (not JSON), matching
/// how `app.js` uses it directly as an `<img src>`/download `<a href>`
/// (`openItemDrawer`'s media list).
pub(super) async fn media(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let config = state.config.current();
    let result = tokio::task::spawn_blocking(move || -> Result<Option<ItemRow>, DbsError> {
        let storage = open_storage(&config)?;
        storage.get_media_blob(id)
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;
    Ok(match result {
        Some(row) => {
            let mime = mime_from_blob_row(&row);
            let data = bytes_from_blob_row(&row);
            (StatusCode::OK, [(header::CONTENT_TYPE, mime)], data).into_response()
        }
        None => not_found("no such media"),
    })
}

/// The 11-character YouTube video id from a `?v=` query parameter —
/// mirrors `app.js`'s own `/[?&]v=[\w-]{11}/` detection (`thumbUrl`),
/// just via a real URL parse instead of a regex.
pub(super) fn extract_youtube_video_id(url: &str) -> Option<String> {
    let parsed = url::Url::parse(url).ok()?;
    parsed
        .query_pairs()
        .find(|(k, _)| k == "v")
        .map(|(_, v)| v.into_owned())
        .filter(|v| v.len() == 11)
}

pub(super) enum ThumbOutcome {
    Media { data: Vec<u8>, mime: String },
    Redirect(String),
    NotFound,
}

/// `GET /api/thumb/:id` — `:id` is an *item* id, not a media id (see
/// `app.js`'s `thumbUrl(it)`: `withToken(\`/api/thumb/${it.id}\`)`).
/// In order:
///
/// 1. the item's own locally-stored image media (same bytes
///    `/api/media/:id` would serve);
/// 2. for a YouTube item whose URL carries a `v=` video id, a redirect
///    to YouTube's public thumbnail CDN (YouTube items have no image
///    media rows);
/// 3. the item's `thumbnail` URL (Raindrop's cover, a site's
///    og:image), downloaded once into [`crate::thumbs`]' cache.
///
/// Reads the item straight from storage: this route is hit once per
/// tile, so it must not rediscover connectors (which starts every
/// connector binary) the way the service-backed routes do.
pub(super) async fn thumb(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let config = state.config.current();
    let outcome = tokio::task::spawn_blocking(move || -> Result<ThumbOutcome, DbsError> {
        let storage = open_storage(&config)?;
        let Some(item) = storage.get_item(id)? else {
            return Ok(ThumbOutcome::NotFound);
        };

        let image_media_id = item
            .get("media")
            .and_then(Value::as_array)
            .and_then(|media| {
                media.iter().find(|m| {
                    m.get("has_data").and_then(Value::as_bool).unwrap_or(false)
                        && m.get("mime")
                            .and_then(Value::as_str)
                            .is_some_and(|mime| mime.starts_with("image/"))
                })
            })
            .and_then(|m| m.get("id"))
            .and_then(Value::as_i64);
        if let Some(media_id) = image_media_id {
            if let Some(blob) = storage.get_media_blob(media_id)? {
                return Ok(ThumbOutcome::Media {
                    data: bytes_from_blob_row(&blob),
                    mime: mime_from_blob_row(&blob),
                });
            }
        }

        if item.get("type").and_then(Value::as_str) == Some("youtube") {
            if let Some(video_id) = item
                .get("url")
                .and_then(Value::as_str)
                .and_then(extract_youtube_video_id)
            {
                return Ok(ThumbOutcome::Redirect(format!(
                    "https://img.youtube.com/vi/{video_id}/mqdefault.jpg"
                )));
            }
        }

        // Same source as the listing's `thumbnail`: the first image media
        // row's URL, kept even when the image bytes weren't stored.
        let remote = item
            .get("media")
            .and_then(Value::as_array)
            .and_then(|media| {
                media
                    .iter()
                    .find(|m| m.get("kind").and_then(Value::as_str) == Some("image"))
            })
            .and_then(|m| m.get("url"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let cache = crate::thumbs::cache_dir(&config.base_dir);
        Ok(
            match crate::thumbs::cached_or_fetch(&cache, remote, crate::thumbs::fetch_over_http) {
                Some(t) => ThumbOutcome::Media {
                    data: t.data,
                    mime: t.mime,
                },
                None => ThumbOutcome::NotFound,
            },
        )
    })
    .await
    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;

    Ok(match outcome {
        // A day in the browser's cache: a thumbnail doesn't change, and
        // a page of tiles shouldn't re-request each one on every visit.
        ThumbOutcome::Media { data, mime } => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, mime),
                (header::CACHE_CONTROL, "private, max-age=86400".to_string()),
            ],
            data,
        )
            .into_response(),
        ThumbOutcome::Redirect(url) => Redirect::temporary(&url).into_response(),
        ThumbOutcome::NotFound => not_found("no thumbnail available"),
    })
}

// -- sources / connectors (issue #172) ----------------------------------
