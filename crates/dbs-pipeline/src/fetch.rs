//! Fetch port: the live page, then Raindrop's stored copy, then the
//! Wayback Machine, then, for an x.com status only, X's oEmbed answer
//! (#1670). Every attempt is kept, so a success says which path worked
//! and a failure carries the whole chain.

use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use dbs_clip::{x, FetchPath};
use dbs_core::ManagedHttpClient;
use serde_json::Value;
use url::Url;

use crate::ledger::normalize_url;
use crate::source::{ItemKey, RaindropApi};

/// Pages larger than this are refused before the body is read.
const MAX_PAGE_BYTES: u64 = 20 * 1024 * 1024;
/// Redirect hops followed for one page (share.google takes two).
const MAX_REDIRECTS: usize = 10;
/// A generic client name; no personal details. The `Mozilla/5.0
/// (compatible; …)` form is the usual one for a named fetcher; some sites
/// (Splunk's blog, #1678) refuse a bare tool name with a 403.
const USER_AGENT: &str = "Mozilla/5.0 (compatible; rusty_dbs-pipeline/0.1)";

/// What a fetch returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Content {
    Html(String),
    /// Plain text, such as Raindrop's flat-text stored copy.
    Text(String),
    /// A PDF: recorded as such, not clipped.
    Pdf,
    /// An X post from oEmbed, rendered by [`x::render`].
    XPost(x::Post),
}

/// One failed step of the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    pub path: FetchPath,
    pub error: String,
}

impl fmt::Display for Attempt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.error)
    }
}

/// A path whose content was accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched<T> {
    pub path: FetchPath,
    /// What `accept` made of the path's content.
    pub content: T,
    /// Where the live link landed after redirects, if the live fetch
    /// got a page (even one `accept` refused).
    pub resolved: Option<Url>,
    /// Steps that failed before this one succeeded.
    pub failed_before: Vec<Attempt>,
}

/// Every step failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchFailure {
    pub attempts: Vec<Attempt>,
    /// As [`Fetched::resolved`].
    pub resolved: Option<Url>,
}

impl fmt::Display for FetchFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let chain: Vec<String> = self.attempts.iter().map(Attempt::to_string).collect();
        f.write_str(&chain.join("; "))
    }
}

/// Where a bookmark's stored copy lives (the Raindrop API in practice).
pub trait CopyStore {
    fn copy_location(&self, id: u64) -> Result<Option<Url>, String>;
}

/// No stored copies: for sources other than Raindrop, whose links have
/// none.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoCopies;

impl CopyStore for NoCopies {
    fn copy_location(&self, _id: u64) -> Result<Option<Url>, String> {
        Ok(None)
    }
}

/// Shared between workers: Raindrop's rate limit is per user, so one
/// limiter guards every worker's calls.
impl CopyStore for Mutex<RaindropApi> {
    fn copy_location(&self, id: u64) -> Result<Option<Url>, String> {
        let mut api = self
            .lock()
            .map_err(|_| "Raindrop client lock poisoned".to_string())?;
        api.cached_copy_location(id).map_err(|e| e.to_string())
    }
}

/// Runs the fallback chain for one page at a time.
pub struct Fetcher<'a, C: CopyStore + ?Sized> {
    pages: ManagedHttpClient,
    copies: &'a C,
    wayback_base: Url,
    x_oembed_base: Url,
}

impl<'a, C: CopyStore + ?Sized> Fetcher<'a, C> {
    /// `pages` fetches pages and snapshots (see [`page_http_client`]);
    /// `wayback_base` is `https://archive.org/` and `x_oembed_base`
    /// `https://publish.x.com/` outside tests.
    pub fn new(
        pages: ManagedHttpClient,
        copies: &'a C,
        wayback_base: Url,
        x_oembed_base: Url,
    ) -> Self {
        Self {
            pages,
            copies,
            wayback_base,
            x_oembed_base,
        }
    }

    /// Live page, then stored copy (Raindrop keys only), then Wayback,
    /// then X's oEmbed (only when the link, or where it landed, is an
    /// x.com status; otherwise the path is not tried), until `accept`
    /// takes a path's content. A refusal (say, a JS-only page that clips
    /// to nothing) counts as that path failing, so the chain moves on.
    pub fn fetch<T>(
        &mut self,
        key: &ItemKey,
        link: &Url,
        mut accept: impl FnMut(FetchPath, Option<&Url>, Content) -> Result<T, String>,
    ) -> Result<Fetched<T>, FetchFailure> {
        let mut attempts = Vec::new();
        let mut resolved = None;
        for path in [
            FetchPath::Live,
            FetchPath::RaindropCache,
            FetchPath::Wayback,
            FetchPath::XOembed,
        ] {
            if path == FetchPath::XOembed && x_status(link, resolved.as_ref()).is_none() {
                continue;
            }
            let taken = self.try_path(path, key, link, resolved.as_ref());
            let taken = taken.and_then(|(url, content)| {
                if path == FetchPath::Live {
                    resolved = Some(url);
                }
                accept(path, resolved.as_ref(), content)
            });
            match taken {
                Ok(content) => {
                    return Ok(Fetched {
                        path,
                        content,
                        resolved,
                        failed_before: attempts,
                    })
                }
                Err(error) => attempts.push(Attempt { path, error }),
            }
        }
        Err(FetchFailure { attempts, resolved })
    }

    fn try_path(
        &mut self,
        path: FetchPath,
        key: &ItemKey,
        link: &Url,
        resolved: Option<&Url>,
    ) -> Result<(Url, Content), String> {
        match path {
            FetchPath::Live => self.get_page(link),
            FetchPath::RaindropCache => {
                let id = key.raindrop_id().ok_or("not a Raindrop item")?;
                self.stored_copy(id, link)
            }
            FetchPath::Wayback => self.wayback(link, resolved),
            FetchPath::XOembed => {
                let status = x_status(link, resolved).ok_or("not an X post")?;
                self.x_oembed(&status)
            }
        }
    }

    /// X's public oEmbed endpoint: no credentials, the post as HTML.
    fn x_oembed(&mut self, status: &Url) -> Result<(Url, Content), String> {
        let mut api = self
            .x_oembed_base
            .join("oembed")
            .map_err(|e| format!("bad X oEmbed base: {e}"))?;
        api.query_pairs_mut()
            .append_pair("url", status.as_str())
            .append_pair("omit_script", "1")
            .append_pair("dnt", "true");
        let body: Value = self
            .pages
            .get(api.as_str())
            .map_err(|e| e.to_string())?
            .json()
            .map_err(|e| format!("invalid X oEmbed JSON: {e}"))?;
        let post = oembed_post(&body).ok_or_else(|| "X oEmbed answer has no html".to_string())?;
        Ok((status.clone(), Content::XPost(post)))
    }

    fn stored_copy(&mut self, id: u64, link: &Url) -> Result<(Url, Content), String> {
        let location = self
            .copies
            .copy_location(id)?
            .ok_or_else(|| "no stored copy".to_string())?;
        if same_page(&location, link) {
            // Raindrop answers a bookmark with no copy (`cache: null`) by
            // redirecting to the saved link itself (#1678): not a copy.
            return Err("no stored copy (Raindrop redirects to the live page)".to_string());
        }
        // A plain request: the Raindrop token never reaches the storage host.
        self.get_page(&location)
    }

    /// The saved link's snapshot, else the one of where it landed (#1678):
    /// Wayback files a shortened link's page (share.google, t.co) under
    /// the real URL. The saved link goes first because the landing page
    /// may be a login or consent redirect.
    fn wayback(&mut self, link: &Url, resolved: Option<&Url>) -> Result<(Url, Content), String> {
        let landed = resolved.filter(|r| normalize_url(r) != normalize_url(link));
        let snapshot = match (self.closest_snapshot(link)?, landed) {
            (Some(snapshot), _) => snapshot,
            (None, Some(landed)) => self
                .closest_snapshot(landed)?
                .ok_or_else(|| "no Wayback snapshot of the link or where it landed".to_string())?,
            (None, None) => return Err("no Wayback snapshot".to_string()),
        };
        self.get_page(&raw_snapshot_url(&snapshot))
    }

    fn closest_snapshot(&mut self, link: &Url) -> Result<Option<Url>, String> {
        let mut api = self
            .wayback_base
            .join("wayback/available")
            .map_err(|e| format!("bad Wayback base: {e}"))?;
        api.query_pairs_mut().append_pair("url", link.as_str());
        let body: Value = self
            .pages
            .get(api.as_str())
            .map_err(|e| e.to_string())?
            .json()
            .map_err(|e| format!("invalid Wayback availability JSON: {e}"))?;
        Ok(closest_snapshot(&body))
    }

    fn get_page(&mut self, url: &Url) -> Result<(Url, Content), String> {
        let response = self.pages.get(url.as_str()).map_err(|e| e.to_string())?;
        let final_url = response.url().clone();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let bytes = response.bytes().map_err(|e| format!("reading body: {e}"))?;
        Ok((final_url, classify(&content_type, &bytes)?))
    }
}

/// Same host and path, whatever the query: how Raindrop's redirect for
/// a bookmark without a copy compares to the saved link.
fn same_page(a: &Url, b: &Url) -> bool {
    let host = |u: &Url| {
        u.host_str()
            .map(|h| h.trim_start_matches("www.").to_ascii_lowercase())
    };
    let path = |u: &Url| u.path().trim_end_matches('/').to_string();
    host(a) == host(b) && path(a) == path(b)
}

/// Decides what a body is from its type and first bytes.
pub fn classify(content_type: &str, body: &[u8]) -> Result<Content, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Err("empty body".to_string());
    }
    if content_type.contains("application/pdf") || body.starts_with(b"%PDF-") {
        return Ok(Content::Pdf);
    }
    let text = String::from_utf8_lossy(body).into_owned();
    if content_type.contains("html") || (content_type.is_empty() && looks_like_html(&text)) {
        return Ok(Content::Html(text));
    }
    if content_type.starts_with("text/") || content_type.is_empty() {
        return Ok(Content::Text(text));
    }
    Err(format!("unsupported content type {content_type}"))
}

fn looks_like_html(text: &str) -> bool {
    let head = text
        .trim_start()
        .get(..64)
        .unwrap_or(text.trim_start())
        .to_ascii_lowercase();
    head.starts_with("<!doctype html") || head.starts_with("<html") || head.starts_with('<')
}

/// The x.com post to ask oEmbed for: where the live link landed
/// (share.google resolves to the post), else the saved link.
pub(crate) fn x_status(link: &Url, resolved: Option<&Url>) -> Option<Url> {
    resolved
        .and_then(x::status_url)
        .or_else(|| x::status_url(link))
}

/// The post in X's oEmbed answer, if it has embed markup.
fn oembed_post(body: &Value) -> Option<x::Post> {
    let html = body.get("html")?.as_str()?.trim();
    if html.is_empty() {
        return None;
    }
    let author = body
        .get("author_name")
        .and_then(Value::as_str)
        .unwrap_or("");
    Some(x::Post {
        author: author.to_string(),
        html: html.to_string(),
    })
}

/// The usable closest snapshot from Wayback's availability answer.
fn closest_snapshot(body: &Value) -> Option<Url> {
    let closest = body.get("archived_snapshots")?.get("closest")?;
    let available = closest.get("available").and_then(Value::as_bool) == Some(true);
    let ok = closest.get("status").and_then(Value::as_str) == Some("200");
    if !(available && ok) {
        return None;
    }
    Url::parse(closest.get("url")?.as_str()?).ok()
}

/// `…/web/20150101000000/https://x` becomes `…/web/20150101000000id_/https://x`,
/// Wayback's raw form without its toolbar and rewritten links.
pub fn raw_snapshot_url(snapshot: &Url) -> Url {
    let text = snapshot.as_str();
    let Some(start) = text.find("/web/").map(|i| i + "/web/".len()) else {
        return snapshot.clone();
    };
    let stamp_len = text[start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .count();
    if stamp_len == 0 || text[start + stamp_len..].starts_with("id_") {
        return snapshot.clone();
    }
    let raw = format!(
        "{}id_{}",
        &text[..start + stamp_len],
        &text[start + stamp_len..]
    );
    Url::parse(&raw).unwrap_or_else(|_| snapshot.clone())
}

/// A client for pages: follows redirects (share.google links redirect
/// twice), two attempts, a 20 MB cap and a timeout.
pub fn page_http_client(timeout: Duration) -> Result<ManagedHttpClient, String> {
    let client = reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS))
        .timeout(timeout)
        .user_agent(USER_AGENT)
        .build()
        .map_err(|e| format!("cannot build HTTP client: {e}"))?;
    Ok(ManagedHttpClient::new(client)
        .max_attempts(2)
        .max_response_bytes(MAX_PAGE_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn classify_by_type_and_magic() {
        assert_eq!(classify("application/pdf", b"x"), Ok(Content::Pdf));
        assert_eq!(classify("", b"%PDF-1.7"), Ok(Content::Pdf));
        assert_eq!(
            classify("text/html; charset=utf-8", b"<p>x</p>"),
            Ok(Content::Html("<p>x</p>".into()))
        );
        assert_eq!(
            classify("", b"  <!DOCTYPE html><p>x"),
            Ok(Content::Html("  <!DOCTYPE html><p>x".into()))
        );
        assert_eq!(
            classify("text/plain", b"flat"),
            Ok(Content::Text("flat".into()))
        );
        assert_eq!(classify("text/html", b" \n "), Err("empty body".into()));
        assert!(classify("image/png", b"\x89PNG").is_err());
    }

    #[test]
    fn raw_snapshot_url_inserts_id_once() {
        let snap =
            Url::parse("http://web.archive.org/web/20150701000000/http://lisp.example/m.html")
                .expect("url");
        assert_eq!(
            raw_snapshot_url(&snap).as_str(),
            "http://web.archive.org/web/20150701000000id_/http://lisp.example/m.html"
        );
        let already = raw_snapshot_url(&snap);
        assert_eq!(raw_snapshot_url(&already), already);
    }

    #[test]
    fn x_status_prefers_where_the_link_landed() {
        let url = |s: &str| Url::parse(s).expect("url");
        let share = url("https://share.google/abc");
        let post = url("https://x.com/a/status/1");
        let landed = url("https://x.com/a/status/1?s=20");
        assert_eq!(x_status(&share, Some(&landed)), Some(post.clone()));
        assert_eq!(x_status(&post, None), Some(post.clone()));
        let login = url("https://x.com/i/flow/login");
        assert_eq!(x_status(&post, Some(&login)), Some(post.clone()));
        assert_eq!(x_status(&share, None), None);
    }

    #[test]
    fn oembed_post_needs_html() {
        let post = oembed_post(&json!({"author_name": "A", "html": "<blockquote/>"}));
        assert_eq!(post.map(|p| p.author), Some("A".to_string()));
        assert!(oembed_post(&json!({"author_name": "A", "html": " "})).is_none());
        assert!(oembed_post(&json!({"error": "x"})).is_none());
    }

    #[test]
    fn closest_snapshot_needs_available_and_200() {
        let ok = json!({"archived_snapshots": {"closest": {"available": true, "status": "200", "url": "http://web.archive.org/web/1/http://a"}}});
        assert!(closest_snapshot(&ok).is_some());
        let gone = json!({"archived_snapshots": {"closest": {"available": true, "status": "404", "url": "http://web.archive.org/web/1/http://a"}}});
        assert!(closest_snapshot(&gone).is_none());
        assert!(closest_snapshot(&json!({"archived_snapshots": {}})).is_none());
    }
}
