//! Reddit listing child -> record/`Item` conversion.

use super::*;

/// Absolutizes a Reddit-relative permalink (`/r/rust/...` ->
/// `https://www.reddit.com/r/rust/...`); leaves an already-absolute
/// URL alone.
pub(super) fn abs_permalink(permalink: &str) -> String {
    if !permalink.is_empty() && !permalink.starts_with("http") {
        format!("https://www.reddit.com{permalink}")
    } else {
        permalink.to_string()
    }
}

/// Maps one saved-listing child (`t3` post / `t1` comment) to the raw
/// record shape the rest of this connector consumes. `None` for any
/// other listing kind, or a child with no `name` (fullname) to key
/// off of. Public so the knowledge pipeline maps a thread's post and
/// comments the same way (Mill Board #1664).
pub fn record_from_child(child: &Value, extracted_at: &str) -> Option<Value> {
    let kind = child.get("kind").and_then(|v| v.as_str());
    if kind != Some("t3") && kind != Some("t1") {
        return None;
    }
    let d = child.get("data").cloned().unwrap_or(Value::Null);
    let fullname = d
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())?;
    let permalink = abs_permalink(d.get("permalink").and_then(|v| v.as_str()).unwrap_or(""));
    let created = d
        .get("created_utc")
        .and_then(|v| v.as_f64())
        .and_then(|epoch| chrono::DateTime::<chrono::Utc>::from_timestamp(epoch as i64, 0))
        .map(dbs_core::iso_z)
        .unwrap_or_default();
    let subreddit = d
        .get("subreddit_name_prefixed")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let author = d.get("author").and_then(|v| v.as_str()).unwrap_or("");
    let score = d.get("score").and_then(|v| v.as_i64()).unwrap_or(0);

    if kind == Some("t3") {
        let mut outbound = d
            .get("url_overridden_by_dest")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                d.get("url")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("")
            .to_string();
        if outbound == permalink {
            // Self post: "outbound" is just itself.
            outbound.clear();
        }
        let thumb = d.get("thumbnail").and_then(|v| v.as_str()).unwrap_or("");
        // "self"/"default"/"nsfw"/... tokens are not real URLs.
        let thumb = if thumb.starts_with("http") { thumb } else { "" };
        Some(serde_json::json!({
            "id": fullname,
            "item_type": "post",
            "title": d.get("title").and_then(|v| v.as_str()).unwrap_or(""),
            "subreddit": subreddit,
            "author": author,
            "permalink": permalink,
            "url": outbound,
            "score": score,
            "num_comments": d.get("num_comments").and_then(|v| v.as_i64()).unwrap_or(0),
            "flair": d.get("link_flair_text").and_then(|v| v.as_str()).unwrap_or(""),
            "created_utc": created,
            "selftext": d.get("selftext").and_then(|v| v.as_str()).unwrap_or(""),
            "comment_body": "",
            "thumbnail": thumb,
            "extracted_at": extracted_at,
        }))
    } else {
        Some(serde_json::json!({
            "id": fullname,
            "item_type": "comment",
            "title": "",
            "subreddit": subreddit,
            "author": author,
            "permalink": permalink,
            "url": "",
            "score": score,
            "num_comments": 0,
            "flair": "",
            "created_utc": created,
            "selftext": "",
            "comment_body": d.get("body").and_then(|v| v.as_str()).unwrap_or(""),
            "thumbnail": "",
            "extracted_at": extracted_at,
        }))
    }
}

/// A minimal MIME → extension map for `maybe_fetch_outbound_link`'s
/// filename. Intentionally local and small: `dbs-connector-support`'s
/// own doc comment defers a shared `ext_for_mime` "to whichever
/// media/export issue actually needs it" — this one only needs a
/// handful of common cases.
pub(super) fn ext_for_mime(mime: Option<&str>) -> &'static str {
    match mime.map(|m| m.split(';').next().unwrap_or(m).trim()) {
        Some("text/html") => ".html",
        Some("application/pdf") => ".pdf",
        Some("image/jpeg") => ".jpg",
        Some("image/png") => ".png",
        Some("image/gif") => ".gif",
        Some("text/plain") => ".txt",
        Some("application/json") => ".json",
        _ => ".bin",
    }
}

/// Best-effort: fetch the outbound link a saved post points to.
/// Returns `None` on any failure — this must never abort the run,
/// since it's opportunistic enrichment and a dead link / timeout /
/// non-2xx must never fail the backup. A single hop with no header to
/// protect (an arbitrary external site, not Reddit's own API).
pub(super) fn maybe_fetch_outbound_link(
    http: &RefCell<ManagedHttpClient>,
    ext_id: &str,
    url: &str,
) -> Option<MediaRef> {
    let response = http.borrow_mut().get(url).ok()?;
    if !response.status().is_success() {
        return None;
    }
    let mime = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = response.bytes().ok()?;
    if bytes.is_empty() {
        return None;
    }
    Some(MediaRef {
        url: url.to_string(),
        kind: "archive".to_string(),
        filename: Some(format!("{ext_id}{}", ext_for_mime(mime.as_deref()))),
        mime,
        data: Some(bytes.to_vec()),
    })
}

/// Maps one raw saved-listing record (as produced by
/// [`record_from_child`]) to a `BackupItem`. `None` for a record with
/// no usable id.
pub(super) fn to_item(
    cfg: &RedditConfig,
    http: Option<&RefCell<ManagedHttpClient>>,
    store_media: bool,
    raw: &Value,
) -> Option<BackupItem> {
    let ext_id = raw
        .get("id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let kind = if raw.get("item_type").and_then(|v| v.as_str()) == Some("comment") {
        "comment"
    } else {
        "post"
    };
    let tags: Vec<String> = [
        raw.get("subreddit").and_then(|v| v.as_str()),
        raw.get("flair").and_then(|v| v.as_str()),
    ]
    .into_iter()
    .flatten()
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    let mut media = Vec::new();
    if let Some(thumb) = raw
        .get("thumbnail")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        media.push(MediaRef {
            url: thumb.to_string(),
            kind: "image".to_string(),
            filename: None,
            mime: None,
            data: None,
        });
    }

    let outbound_url = raw.get("url").and_then(|v| v.as_str()).unwrap_or("");
    let permalink = raw.get("permalink").and_then(|v| v.as_str()).unwrap_or("");
    if cfg.archive_outbound_link
        && store_media
        && kind == "post"
        && !outbound_url.is_empty()
        && outbound_url != permalink
    {
        if let Some(http) = http {
            if let Some(link_media) = maybe_fetch_outbound_link(http, ext_id, outbound_url) {
                media.push(link_media);
            }
        }
    }

    let mut item = BackupItem::new(ext_id, kind, raw.clone()).ok()?;
    item.title = raw
        .get("title")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    item.url = raw
        .get("permalink")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            raw.get("url")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
        })
        .map(str::to_string);
    item.body = raw
        .get("selftext")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            raw.get("comment_body")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
        })
        .map(str::to_string);
    item.tags = tags;
    item.created_at = raw
        .get("created_utc")
        .and_then(|v| v.as_str())
        .and_then(|s| parse_iso(Some(s)));
    item.media = media;
    Some(item)
}
