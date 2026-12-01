//! Server-side cache of items' remote thumbnails, served by
//! `GET /api/thumb/:id`.
//!
//! Items carry a `thumbnail` URL (Raindrop's cover, a site's og:image).
//! The UI doesn't hotlink it: some hosts refuse cross-origin image
//! requests (Reddit returns 403), and a copy kept here survives link rot.
//! The server downloads each URL once and keeps it under
//! `<config dir>/cache/thumbs/`, named by a hash of the URL. A failed
//! download is remembered for [`MISS_TTL`] so a dead image isn't retried
//! on every page load.
//!
//! Only `http`/`https` URLs are fetched, at most [`MAX_THUMB_BYTES`],
//! and only an image is kept: a declared `image/*` type, or bytes that
//! start like a PNG, JPEG, GIF or WebP.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Largest thumbnail kept; bigger downloads are cut off and rejected.
pub const MAX_THUMB_BYTES: u64 = 5 * 1024 * 1024;

/// How long a failed download is remembered before it is tried again.
pub const MISS_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Per-download timeout.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// A thumbnail's bytes and MIME type.
#[derive(Debug, Clone, PartialEq)]
pub struct Thumb {
    pub data: Vec<u8>,
    pub mime: String,
}

/// The cache directory under a config's base directory.
pub fn cache_dir(base_dir: &Path) -> PathBuf {
    base_dir.join("cache").join("thumbs")
}

/// The thumbnail for `url`: from the cache in `dir`, else downloaded
/// with `fetch` and stored. `None` if the URL isn't http(s), the
/// download fails or isn't an image, or it failed within [`MISS_TTL`].
pub fn cached_or_fetch(
    dir: &Path,
    url: &str,
    fetch: impl FnOnce(&str) -> Result<Thumb, String>,
) -> Option<Thumb> {
    if !(url.starts_with("https://") || url.starts_with("http://")) {
        return None;
    }
    let key = dbs_core::hashing::content_hash(&serde_json::Value::from(url));
    let data_path = dir.join(format!("{key}.img"));
    let mime_path = dir.join(format!("{key}.type"));
    let miss_path = dir.join(format!("{key}.miss"));

    if let (Ok(data), Ok(mime)) = (
        std::fs::read(&data_path),
        std::fs::read_to_string(&mime_path),
    ) {
        return Some(Thumb { data, mime });
    }
    if recently_missed(&miss_path) {
        return None;
    }
    std::fs::create_dir_all(dir).ok()?;
    match fetch(url) {
        Ok(thumb) => {
            // Write via temp files and rename, so a concurrent request
            // for the same URL never reads half a file.
            write_atomically(&mime_path, thumb.mime.as_bytes());
            write_atomically(&data_path, &thumb.data);
            Some(thumb)
        }
        Err(_) => {
            std::fs::write(&miss_path, b"").ok();
            None
        }
    }
}

/// Whether `miss_path` records a failure younger than [`MISS_TTL`].
fn recently_missed(miss_path: &Path) -> bool {
    std::fs::metadata(miss_path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| SystemTime::now().duration_since(t).ok())
        .is_some_and(|age| age < MISS_TTL)
}

/// Best-effort write: a cache file that can't be written is simply
/// fetched again next time.
fn write_atomically(path: &Path, data: &[u8]) {
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    if std::fs::write(&tmp, data).is_ok() && std::fs::rename(&tmp, path).is_err() {
        std::fs::remove_file(&tmp).ok();
    }
}

/// Downloads `url` as a thumbnail over HTTP.
pub fn fetch_over_http(url: &str) -> Result<Thumb, String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(FETCH_TIMEOUT)
        // Some image hosts refuse requests without a browser-like agent.
        .user_agent("Mozilla/5.0 (compatible; rusty_dbs thumbnail cache)")
        .build()
        .map_err(|e| e.to_string())?;
    let response = client
        .get(url)
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .map_err(|e| e.to_string())?;
    let declared = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let mut data = Vec::new();
    response
        .take(MAX_THUMB_BYTES + 1)
        .read_to_end(&mut data)
        .map_err(|e| e.to_string())?;
    if data.len() as u64 > MAX_THUMB_BYTES {
        return Err("thumbnail too large".to_string());
    }
    let mime = image_mime(&declared, &data).ok_or("not an image")?;
    Ok(Thumb { data, mime })
}

/// The MIME type to serve `data` as, if it is an image: the declared
/// `image/*` type, else one sniffed from the first bytes.
fn image_mime(declared: &str, data: &[u8]) -> Option<String> {
    let declared = declared.split(';').next().unwrap_or("").trim();
    if declared.starts_with("image/") {
        return Some(declared.to_string());
    }
    let sniffed = if data.starts_with(b"\x89PNG") {
        "image/png"
    } else if data.starts_with(b"\xFF\xD8\xFF") {
        "image/jpeg"
    } else if data.starts_with(b"GIF8") {
        "image/gif"
    } else if data.len() >= 12 && &data[..4] == b"RIFF" && &data[8..12] == b"WEBP" {
        "image/webp"
    } else {
        return None;
    };
    Some(sniffed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "dbs-web-thumbs-{label}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::remove_dir_all(&dir).ok();
        dir
    }

    fn png() -> Thumb {
        Thumb {
            data: b"\x89PNG\r\n".to_vec(),
            mime: "image/png".to_string(),
        }
    }

    #[test]
    fn a_thumbnail_is_downloaded_once_then_served_from_the_cache() {
        let dir = temp_dir("once");
        let calls = Cell::new(0);
        let fetch = |_: &str| {
            calls.set(calls.get() + 1);
            Ok(png())
        };
        assert_eq!(
            cached_or_fetch(&dir, "https://a.test/x.png", fetch),
            Some(png())
        );
        assert_eq!(
            cached_or_fetch(&dir, "https://a.test/x.png", fetch),
            Some(png())
        );
        assert_eq!(calls.get(), 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_failed_download_is_not_retried_within_the_miss_ttl() {
        let dir = temp_dir("miss");
        let calls = Cell::new(0);
        let fetch = |_: &str| {
            calls.set(calls.get() + 1);
            Err("404".to_string())
        };
        assert_eq!(
            cached_or_fetch(&dir, "https://a.test/gone.png", fetch),
            None
        );
        assert_eq!(
            cached_or_fetch(&dir, "https://a.test/gone.png", fetch),
            None
        );
        assert_eq!(calls.get(), 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn only_http_urls_are_fetched() {
        let dir = temp_dir("scheme");
        for url in ["file:///etc/passwd", "data:image/png;base64,AAAA", ""] {
            let result = cached_or_fetch(&dir, url, |_| panic!("fetched {url}"));
            assert_eq!(result, None);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn an_image_is_recognised_by_type_or_by_its_first_bytes() {
        assert_eq!(
            image_mime("image/jpeg; charset=binary", b""),
            Some("image/jpeg".to_string())
        );
        assert_eq!(
            image_mime("application/octet-stream", b"\xFF\xD8\xFF\xE0"),
            Some("image/jpeg".to_string())
        );
        assert_eq!(
            image_mime("", b"RIFF\0\0\0\0WEBPVP8 "),
            Some("image/webp".to_string())
        );
        assert_eq!(image_mime("text/html", b"<!doctype html>"), None);
    }
}
