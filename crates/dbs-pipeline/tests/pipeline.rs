//! End-to-end batches against fake HTTP servers: each fallback branch,
//! rate limiting, resume after a crash, dedupe and cancellation.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use chrono::NaiveDate;
use dbs_clip::Clipped;
use dbs_core::{CancelToken, ManagedHttpClient};
use dbs_pipeline::fetch::CopyStore;
use dbs_pipeline::ledger::{Entry, Ledger, Status};
use dbs_pipeline::runner::{run, Batch, Summary};
use dbs_pipeline::source::{Body, Item, ItemKey, Link, RaindropApi, Source};
use mockito::{Matcher, Server, ServerGuard};
use url::Url;

const ARTICLE: &str = "<html><head><title>Cron returns</title></head><body><article>\
<p>Teams are moving scheduled jobs back to cron, because a cron line is easy to read, cheap, and hard to break.</p>\
<p>The notes list the jobs that moved, with costs, incidents, and timings, for each team.</p></article></body></html>";

/// A copy store with no copies, for tests that do not reach Raindrop.
struct NoCopies;

impl CopyStore for NoCopies {
    fn copy_location(&self, _id: u64) -> Result<Option<Url>, String> {
        Ok(None)
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("dbs-pipeline-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("temp dir");
        Dir(path)
    }

    fn ledger_path(&self) -> PathBuf {
        self.0.join("ledger.jsonl")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn no_sleep_client(redirects: reqwest::redirect::Policy) -> ManagedHttpClient {
    let client = reqwest::blocking::Client::builder()
        .redirect(redirects)
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client");
    ManagedHttpClient::with_sleep(client, |_| {}).max_attempts(2)
}

fn pages() -> Result<ManagedHttpClient, String> {
    Ok(no_sleep_client(reqwest::redirect::Policy::limited(10)))
}

fn raindrop(server: &ServerGuard) -> RaindropApi {
    RaindropApi::new(
        no_sleep_client(reqwest::redirect::Policy::none()),
        Url::parse(&server.url()).expect("url"),
        "secret-token".to_string(),
    )
}

fn bookmark(id: u64, link: &str) -> Item {
    item(ItemKey::raindrop(id), link)
}

fn item(key: ItemKey, link: &str) -> Item {
    Item {
        key,
        saved: NaiveDate::from_ymd_opt(2026, 11, 1),
        tags: vec!["ops".to_string()],
        highlights: vec![],
        body: Body::Link(Link {
            url: Url::parse(link).expect("link"),
            title: "Saved title".to_string(),
        }),
    }
}

fn key(text: &str) -> ItemKey {
    text.parse().expect("key")
}

fn batch(dir: &Dir, wayback: &str, concurrency: usize) -> Batch {
    Batch {
        out_dir: dir.0.join("notes"),
        clipped: NaiveDate::from_ymd_opt(2026, 11, 24).expect("date"),
        concurrency,
        wayback_base: Url::parse(wayback).expect("wayback url"),
        x_oembed_base: Url::parse(wayback).expect("oembed url"),
    }
}

fn run_with<C: CopyStore + Sync + ?Sized>(
    dir: &Dir,
    items: Vec<Item>,
    copies: &C,
    wayback: &str,
    cancel: &CancelToken,
) -> Summary {
    let (ledger, _) = Ledger::open(&dir.ledger_path()).expect("ledger");
    run(
        items,
        &Mutex::new(ledger),
        copies,
        &pages,
        &batch(dir, wayback, 1),
        cancel,
    )
    .expect("run")
}

fn entries(path: &Path) -> Vec<Entry> {
    fs::read_to_string(path)
        .expect("ledger file")
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

#[test]
fn live_page_is_clipped_and_recorded() {
    let mut site = Server::new();
    let page = site
        .mock("GET", "/post")
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let dir = Dir::new("live");
    let summary = run_with(
        &dir,
        vec![bookmark(11, &format!("{}/post", site.url()))],
        &NoCopies,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    page.assert();
    assert_eq!(summary.done, 1);
    let note = fs::read_to_string(dir.0.join("notes/raindrop/11.md")).expect("note");
    assert!(note.contains("raindrop_id: 11\n"), "{note}");
    assert!(note.contains("fetch_path: live\n"));
    assert!(note.contains("cron line is easy to read"));
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(
        (&e.key, e.status, e.fetch_path.map(|p| p.as_str())),
        (&ItemKey::raindrop(11), Status::Done, Some("live"))
    );
    assert!(e.content_hash.as_deref().is_some_and(|h| note.contains(h)));
}

#[test]
fn dead_page_falls_back_to_raindrop_copy_without_leaking_the_token() {
    let mut site = Server::new();
    site.mock("GET", "/gone").with_status(404).create();
    let mut api_server = Server::new();
    let mut storage = Server::new();
    let cache = api_server
        .mock("GET", "/rest/v1/raindrop/22/cache")
        .match_header("authorization", "Bearer secret-token")
        .with_status(307)
        .with_header("location", &format!("{}/copies/22", storage.url()))
        .create();
    let copy = storage
        .mock("GET", "/copies/22")
        .match_header("authorization", Matcher::Missing)
        .with_header("content-type", "text/plain")
        .with_body("Raindrop kept this text, with commas, and periods, for twenty years.\n\nA second paragraph, also long enough, to count as content.")
        .create();
    let dir = Dir::new("cache");
    let api = Mutex::new(raindrop(&api_server));
    let summary = run_with(
        &dir,
        vec![bookmark(22, &format!("{}/gone", site.url()))],
        &api,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    cache.assert();
    copy.assert();
    assert_eq!(summary.done, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(e.fetch_path.map(|p| p.as_str()), Some("raindrop_cache"));
    let note = fs::read_to_string(dir.0.join("notes/raindrop/22.md")).expect("note");
    assert!(note.contains("Raindrop kept this text"));
    assert!(note.contains(&format!("source: \"{}/gone\"", site.url())));
}

#[test]
fn falls_back_to_wayback_raw_snapshot() {
    let mut site = Server::new();
    let live = site.mock("GET", "/old").with_status(503).expect(2).create();
    let mut wayback = Server::new();
    let original = format!("{}/old", site.url());
    let snapshot = format!("{}/web/20150701000000/{original}", wayback.url());
    wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::UrlEncoded("url".into(), original.clone()))
        .with_header("content-type", "application/json")
        .with_body(format!(r#"{{"archived_snapshots":{{"closest":{{"available":true,"status":"200","url":"{snapshot}"}}}}}}"#))
        .create();
    let raw = wayback
        .mock("GET", format!("/web/20150701000000id_/{original}").as_str())
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let dir = Dir::new("wayback");
    let summary = run_with(
        &dir,
        vec![bookmark(33, &original)],
        &NoCopies,
        &format!("{}/", wayback.url()),
        &CancelToken::new(),
    );
    live.assert();
    raw.assert();
    assert_eq!(summary.done, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(e.fetch_path.map(|p| p.as_str()), Some("wayback"));
}

#[test]
fn every_path_failing_records_the_whole_chain_and_is_retried_later() {
    let mut site = Server::new();
    site.mock("GET", "/x").with_status(410).create();
    let mut wayback = Server::new();
    wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(r#"{"archived_snapshots":{}}"#)
        .create();
    let dir = Dir::new("fail");
    let link = format!("{}/x", site.url());
    let summary = run_with(
        &dir,
        vec![bookmark(44, &link)],
        &NoCopies,
        &format!("{}/", wayback.url()),
        &CancelToken::new(),
    );
    assert_eq!(summary.failed, 1);
    let e = &entries(&dir.ledger_path())[0];
    let reason = e.reason.as_deref().unwrap_or_default();
    assert!(
        reason.starts_with("live: ") && reason.contains("410"),
        "{reason}"
    );
    assert!(
        reason.contains("raindrop_cache: no stored copy"),
        "{reason}"
    );
    assert!(reason.contains("wayback: no Wayback snapshot"), "{reason}");
    let (ledger, _) = Ledger::read_only(&dir.ledger_path()).expect("ledger");
    assert!(
        !ledger.is_settled(&ItemKey::raindrop(44)),
        "failed ids are retried"
    );
}

/// #1678: a shortened link whose live page clips to nothing and that
/// Wayback has only under the URL it lands on (share.google to x.com).
#[test]
fn wayback_also_asks_for_where_a_short_link_landed() {
    let mut site = Server::new();
    site.mock("GET", "/share/9")
        .with_status(302)
        .with_header("location", "/status/9")
        .create();
    site.mock("GET", "/status/9")
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .create();
    let saved = format!("{}/share/9", site.url());
    let landed = format!("{}/status/9", site.url());
    let mut wayback = Server::new();
    let none = wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::UrlEncoded("url".into(), saved.clone()))
        .with_body(r#"{"archived_snapshots":{}}"#)
        .create();
    let snapshot = format!("{}/web/20261201000000/{landed}", wayback.url());
    wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::UrlEncoded("url".into(), landed.clone()))
        .with_body(format!(r#"{{"archived_snapshots":{{"closest":{{"available":true,"status":"200","url":"{snapshot}"}}}}}}"#))
        .create();
    let raw = wayback
        .mock("GET", format!("/web/20261201000000id_/{landed}").as_str())
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let dir = Dir::new("wayback-landed");
    let summary = run_with(
        &dir,
        vec![bookmark(91, &saved)],
        &NoCopies,
        &format!("{}/", wayback.url()),
        &CancelToken::new(),
    );
    none.assert();
    raw.assert();
    assert_eq!(summary.done, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(e.fetch_path.map(|p| p.as_str()), Some("wayback"));
}

#[test]
fn wayback_names_both_urls_when_neither_has_a_snapshot() {
    let mut site = Server::new();
    site.mock("GET", "/share/8")
        .with_status(302)
        .with_header("location", "/status/8")
        .create();
    site.mock("GET", "/status/8")
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .create();
    let mut wayback = Server::new();
    let asked = wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(r#"{"archived_snapshots":{}}"#)
        .expect(2)
        .create();
    let dir = Dir::new("wayback-neither");
    let summary = run_with(
        &dir,
        vec![bookmark(92, &format!("{}/share/8", site.url()))],
        &NoCopies,
        &format!("{}/", wayback.url()),
        &CancelToken::new(),
    );
    asked.assert();
    assert_eq!(summary.failed, 1);
    let reason = entries(&dir.ledger_path())[0]
        .reason
        .clone()
        .unwrap_or_default();
    assert!(
        reason.ends_with("wayback: no Wayback snapshot of the link or where it landed"),
        "{reason}"
    );
}

/// #1678: for a bookmark with no copy (`cache: null`), Raindrop's
/// `/cache` redirects to the saved link itself; that is not fetched again.
#[test]
fn a_cache_redirect_back_to_the_saved_page_is_no_copy() {
    let mut site = Server::new();
    let live = site
        .mock("GET", "/blog/post.html")
        .with_status(403)
        .expect(1)
        .create();
    let mut wayback = Server::new();
    wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(r#"{"archived_snapshots":{}}"#)
        .create();
    let link = format!("{}/blog/post.html", site.url());
    let store = CopyAt(Url::parse(&format!("{link}?utm_source=raindrop")).expect("url"));
    let dir = Dir::new("cache-self");
    let summary = run_with(
        &dir,
        vec![bookmark(93, &link)],
        &store,
        &format!("{}/", wayback.url()),
        &CancelToken::new(),
    );
    live.assert();
    assert_eq!(summary.failed, 1);
    let reason = entries(&dir.ledger_path())[0]
        .reason
        .clone()
        .unwrap_or_default();
    assert!(
        reason.contains("raindrop_cache: no stored copy (Raindrop redirects to the live page)"),
        "{reason}"
    );
}

/// What a JS-only page (x.com, an SPA) serves: a 200 with an empty shell.
const JS_SHELL: &str = "<html><head><title>X</title></head><body><div id=\"root\"></div>\
<script>boot()</script></body></html>";

/// A copy store whose stored copy for every id lives at `location`.
struct CopyAt(Url);

impl CopyStore for CopyAt {
    fn copy_location(&self, _id: u64) -> Result<Option<Url>, String> {
        Ok(Some(self.0.clone()))
    }
}

#[test]
fn live_page_with_no_article_falls_back_to_the_stored_copy() {
    let mut site = Server::new();
    site.mock("GET", "/share/1")
        .with_status(302)
        .with_header("location", "/status/1?shem=g1")
        .create();
    let live = site
        .mock("GET", "/status/1")
        .match_query(Matcher::Any)
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .create();
    let copy = site
        .mock("GET", "/copies/66")
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let dir = Dir::new("no-content-cache");
    let store = CopyAt(Url::parse(&format!("{}/copies/66", site.url())).expect("url"));
    let summary = run_with(
        &dir,
        vec![bookmark(66, &format!("{}/share/1", site.url()))],
        &store,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    live.assert();
    copy.assert();
    assert_eq!(summary.done, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(
        (e.status, e.fetch_path.map(|p| p.as_str())),
        (Status::Done, Some("raindrop_cache"))
    );
    let resolved = format!("{}/status/1", site.url());
    assert_eq!(e.resolved_url.as_deref(), Some(resolved.as_str()));
    // The live page was not the one clipped, so the note cites the bookmark.
    let note = fs::read_to_string(dir.0.join("notes/raindrop/66.md")).expect("note");
    let link = format!("{}/share/1", site.url());
    assert!(note.contains(&format!("source: \"{link}\"")), "{note}");
}

/// A copy store with each id's copy at `<base>/copies/<id>`.
struct CopyById(String);

impl CopyStore for CopyById {
    fn copy_location(&self, id: u64) -> Result<Option<Url>, String> {
        Url::parse(&format!("{}/copies/{id}", self.0))
            .map(Some)
            .map_err(|e| e.to_string())
    }
}

#[test]
fn links_redirected_to_one_login_page_keep_their_own_fallback_copies() {
    let mut site = Server::new();
    for (path, copy) in [("/a", "/copies/1"), ("/b", "/copies/2")] {
        site.mock("GET", path)
            .with_status(302)
            .with_header("location", "/login")
            .create();
        let body = ARTICLE.replace("Teams are", &format!("Copy {copy}: teams are"));
        site.mock("GET", copy)
            .with_header("content-type", "text/html")
            .with_body(body)
            .create();
    }
    site.mock("GET", "/login")
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .expect(2)
        .create();
    let dir = Dir::new("login-wall");
    let summary = run_with(
        &dir,
        vec![
            bookmark(1, &format!("{}/a", site.url())),
            bookmark(2, &format!("{}/b", site.url())),
        ],
        &CopyById(site.url()),
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    assert_eq!((summary.done, summary.skipped), (2, 0));
    let login = format!("{}/login", site.url());
    for e in entries(&dir.ledger_path()) {
        assert_eq!(e.fetch_path.map(|p| p.as_str()), Some("raindrop_cache"));
        assert_eq!(e.resolved_url.as_deref(), Some(login.as_str()));
    }
}

#[test]
fn every_path_with_no_article_fails_naming_all_three() {
    let mut site = Server::new();
    site.mock("GET", Matcher::Regex("^/(spa|copies/77)$".into()))
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .expect(2)
        .create();
    let mut wayback = Server::new();
    let original = format!("{}/spa", site.url());
    let snapshot = format!("{}/web/20260101000000/{original}", wayback.url());
    wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(format!(r#"{{"archived_snapshots":{{"closest":{{"available":true,"status":"200","url":"{snapshot}"}}}}}}"#))
        .create();
    wayback
        .mock("GET", format!("/web/20260101000000id_/{original}").as_str())
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .create();
    let dir = Dir::new("no-content-all");
    let store = CopyAt(Url::parse(&format!("{}/copies/77", site.url())).expect("url"));
    let summary = run_with(
        &dir,
        vec![bookmark(77, &original)],
        &store,
        &format!("{}/", wayback.url()),
        &CancelToken::new(),
    );
    assert_eq!(summary.failed, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(e.status, Status::Failed);
    assert_eq!(
        e.reason.as_deref(),
        Some(
            "live: page had no article content; \
             raindrop_cache: page had no article content; \
             wayback: page had no article content"
        )
    );
}

#[test]
fn links_that_redirect_to_the_same_page_settle_as_a_duplicate() {
    let mut site = Server::new();
    for share in ["/share/a", "/share/b"] {
        site.mock("GET", share)
            .with_status(302)
            .with_header("location", "/post?shem=g&utm_source=share&id=9")
            .create();
    }
    site.mock("GET", "/post")
        .match_query(Matcher::Any)
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .expect(2)
        .create();
    let dir = Dir::new("resolved-dedupe");
    let summary = run_with(
        &dir,
        vec![
            bookmark(1, &format!("{}/share/a", site.url())),
            bookmark(2, &format!("{}/share/b", site.url())),
        ],
        &NoCopies,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    assert_eq!((summary.done, summary.skipped), (1, 1));
    let e = entries(&dir.ledger_path());
    let resolved = format!("{}/post?id=9", site.url());
    assert_eq!(e[0].resolved_url.as_deref(), Some(resolved.as_str()));
    assert_eq!(e[1].resolved_url.as_deref(), Some(resolved.as_str()));
    assert_eq!(e[1].duplicate_of, Some(ItemKey::raindrop(1)));
    assert_eq!(e[1].reason.as_deref(), Some("duplicate: same resolved URL"));
    let note = fs::read_to_string(dir.0.join("notes/raindrop/1.md")).expect("note");
    assert!(note.contains(&format!("source: \"{resolved}\"")), "{note}");
}

#[test]
fn pdf_is_recorded_as_skipped() {
    let mut site = Server::new();
    site.mock("GET", "/paper.pdf")
        .with_header("content-type", "application/pdf")
        .with_body("%PDF-1.7 ...")
        .create();
    let dir = Dir::new("pdf");
    let summary = run_with(
        &dir,
        vec![bookmark(55, &format!("{}/paper.pdf", site.url()))],
        &NoCopies,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    assert_eq!(summary.skipped, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(
        (e.status, e.reason.as_deref()),
        (Status::Skipped, Some("pdf"))
    );
    assert!(!dir.0.join("notes/raindrop/55.md").exists());
}

#[test]
fn same_article_saved_twice_is_deduped_by_url_and_by_content() {
    let mut site = Server::new();
    let page = site
        .mock("GET", "/post")
        .match_query(Matcher::Any)
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .expect(1)
        .create();
    site.mock("GET", "/mirror")
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let dir = Dir::new("dedupe");
    let summary = run_with(
        &dir,
        vec![
            bookmark(1902093857, &format!("{}/post", site.url())),
            bookmark(1900852003, &format!("{}/post?utm_source=feed", site.url())),
            bookmark(1900000001, &format!("{}/mirror", site.url())),
        ],
        &NoCopies,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    page.assert();
    assert_eq!((summary.done, summary.skipped), (1, 2));
    let e = entries(&dir.ledger_path());
    assert_eq!(e[1].duplicate_of, Some(ItemKey::raindrop(1902093857)));
    assert_eq!(e[1].reason.as_deref(), Some("duplicate: same URL"));
    assert_eq!(e[2].duplicate_of, Some(ItemKey::raindrop(1902093857)));
    assert_eq!(e[2].reason.as_deref(), Some("duplicate: same content"));
}

#[test]
fn resume_after_a_crash_skips_done_ids_and_survives_a_torn_line() {
    let mut site = Server::new();
    let done_page = site.mock("GET", "/done").expect(0).create();
    let next_page = site
        .mock("GET", "/next")
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let dir = Dir::new("resume");
    let done_line = format!(
        r#"{{"id":1,"status":"done","url":"{}/done","fetch_path":"live","content_hash":"aa","at":"2026-11-24T08:00:00Z"}}"#,
        site.url()
    );
    // A crash mid-write leaves a partial last line.
    fs::write(dir.ledger_path(), format!("{done_line}\n{{\"id\":2,\"sta")).expect("seed ledger");
    let (ledger, report) = Ledger::open(&dir.ledger_path()).expect("ledger");
    assert_eq!((report.entries, report.unreadable), (1, 1));
    let bookmarks = vec![
        bookmark(1, &format!("{}/done", site.url())),
        bookmark(2, &format!("{}/next", site.url())),
    ];
    let summary = run(
        bookmarks,
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch(&dir, "http://unused.invalid/", 1),
        &CancelToken::new(),
    )
    .expect("run");
    done_page.assert();
    next_page.assert();
    assert_eq!((summary.already_settled, summary.done), (1, 1));
    let (_, report) = Ledger::read_only(&dir.ledger_path()).expect("reload");
    assert_eq!((report.entries, report.unreadable), (2, 1));
    let last = entries(&dir.ledger_path()).pop().expect("entry");
    assert_eq!(
        (last.key, last.status),
        (ItemKey::raindrop(2), Status::Done)
    );
}

#[test]
fn cancelled_run_starts_nothing_and_writes_nothing() {
    let dir = Dir::new("cancel");
    let cancel = CancelToken::new();
    cancel.cancel();
    let summary = run_with(
        &dir,
        vec![
            bookmark(1, "https://a.invalid/"),
            bookmark(2, "https://b.invalid/"),
        ],
        &NoCopies,
        "http://unused.invalid/",
        &cancel,
    );
    assert_eq!(summary.not_started, 2);
    assert!(entries(&dir.ledger_path()).is_empty());
}

#[test]
fn concurrent_workers_settle_every_item_once() {
    let mut site = Server::new();
    let page = site
        .mock("GET", Matcher::Regex("^/p/\\d+$".into()))
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .expect(1)
        .create();
    let other = site
        .mock("GET", Matcher::Regex("^/q/\\d+$".into()))
        .with_status(404)
        .expect(5)
        .create();
    let dir = Dir::new("concurrent");
    let mut bookmarks = vec![bookmark(100, &format!("{}/p/0", site.url()))];
    bookmarks.extend((1..=5).map(|i| bookmark(100 + i, &format!("{}/q/{i}", site.url()))));
    let (ledger, _) = Ledger::open(&dir.ledger_path()).expect("ledger");
    let summary = run(
        bookmarks,
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch(&dir, "http://127.0.0.1:9/", 4),
        &CancelToken::new(),
    )
    .expect("run");
    page.assert();
    other.assert();
    assert_eq!((summary.done, summary.failed), (1, 5));
    let mut ids: Vec<ItemKey> = entries(&dir.ledger_path())
        .into_iter()
        .map(|e| e.key)
        .collect();
    ids.sort_unstable();
    let mut want: Vec<ItemKey> = (100..=105).map(ItemKey::raindrop).collect();
    want.sort_unstable();
    assert_eq!(ids, want);
}

#[test]
fn source_honours_retry_after_and_pages_newest_first() {
    let mut api_server = Server::new();
    let limited = api_server
        .mock("GET", "/rest/v1/raindrops/0")
        .match_query(Matcher::UrlEncoded("page".into(), "0".into()))
        .with_status(429)
        .with_header("retry-after", "1")
        .expect(1)
        .create();
    let items: Vec<String> = (0..50)
        .map(|i| {
            format!(
                r#"{{"_id":{},"link":"https://e.com/{i}","created":"2026-11-0{}T00:00:00Z"}}"#,
                1000 - i,
                1 + i % 9
            )
        })
        .collect();
    let page0 = api_server
        .mock("GET", "/rest/v1/raindrops/0")
        .match_query(Matcher::AllOf(vec![
            Matcher::UrlEncoded("page".into(), "0".into()),
            Matcher::UrlEncoded("sort".into(), "-created".into()),
        ]))
        .match_header("authorization", "Bearer secret-token")
        .with_body(format!(r#"{{"items":[{}]}}"#, items.join(",")))
        .create();
    let page1 = api_server
        .mock("GET", "/rest/v1/raindrops/0")
        .match_query(Matcher::UrlEncoded("page".into(), "1".into()))
        .with_body(
            r#"{"items":[{"_id":900,"link":"https://e.com/last"},{"_id":899,"link":"ftp://bad"}]}"#,
        )
        .create();
    let listing = raindrop(&api_server).newest(60).expect("listing");
    limited.assert();
    page0.assert();
    page1.assert();
    assert_eq!(listing.items.len(), 51);
    assert_eq!(listing.items[0].key, ItemKey::raindrop(1000));
    assert_eq!(listing.rejected.len(), 1);
    assert_eq!(listing.rejected[0].key, Some(ItemKey::raindrop(899)));
}

#[test]
fn by_ids_keeps_order_and_reports_auth_failures() {
    let mut api_server = Server::new();
    api_server
        .mock("GET", "/rest/v1/raindrop/7")
        .with_body(r#"{"item":{"_id":7,"link":"https://e.com/7","highlights":[{"text":"hi"}]}}"#)
        .create();
    api_server
        .mock("GET", "/rest/v1/raindrop/8")
        .with_status(404)
        .create();
    let listing = raindrop(&api_server)
        .by_ids(&ids(&["8", "7", "x"]))
        .expect("listing");
    assert_eq!(listing.items[0].highlights, ["hi"]);
    assert_eq!(listing.rejected[0].key, Some(ItemKey::raindrop(8)));
    assert_eq!(listing.rejected[1].key, None);
    assert_eq!(listing.rejected[1].reason, "invalid Raindrop id \"x\"");

    let mut denied = Server::new();
    denied
        .mock("GET", "/rest/v1/raindrop/7")
        .with_status(401)
        .create();
    let err = raindrop(&denied).by_ids(&ids(&["7"])).expect_err("auth");
    assert!(
        err.to_string().starts_with("authentication failed"),
        "{err}"
    );
    assert!(!err.to_string().contains("secret-token"));
}

fn ids(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

/// A copy store that must not be asked: only Raindrop items have copies.
struct NoStore;

impl CopyStore for NoStore {
    fn copy_location(&self, id: u64) -> Result<Option<Url>, String> {
        panic!("asked for a stored copy of {id}")
    }
}

fn document(body: &str) -> Body {
    Body::Document(Clipped {
        title: "A video".to_string(),
        frontmatter: "---\nsource_kind: youtube\n---\n".to_string(),
        body: body.to_string(),
        content_hash: format!("hash-of-{body}"),
        quality: dbs_clip::Quality::Ok,
    })
}

#[test]
fn documents_skip_fetch_and_clip_and_dedupe_by_content() {
    let dir = Dir::new("documents");
    let items = vec![
        Item {
            key: key("youtube/dQw4w9WgXcQ"),
            saved: None,
            tags: vec![],
            highlights: vec![],
            body: document("transcript"),
        },
        Item {
            key: key("youtube/again_1234"),
            saved: None,
            tags: vec![],
            highlights: vec![],
            body: document("transcript"),
        },
    ];
    // An unreachable Wayback and a panicking store: any fetch would show.
    let summary = run_with(
        &dir,
        items,
        &NoStore,
        "http://127.0.0.1:9/",
        &CancelToken::new(),
    );
    assert_eq!((summary.done, summary.skipped), (1, 1));
    let note = fs::read_to_string(dir.0.join("notes/youtube/dQw4w9WgXcQ.md")).expect("note");
    assert_eq!(note, "---\nsource_kind: youtube\n---\n\ntranscript");
    assert!(!dir.0.join("notes/youtube/again_1234.md").exists());
    let e = entries(&dir.ledger_path());
    assert_eq!(
        (&e[0].key, e[0].status),
        (&key("youtube/dQw4w9WgXcQ"), Status::Done)
    );
    assert_eq!((e[0].url.as_deref(), e[0].fetch_path), (None, None));
    assert_eq!(e[0].content_hash.as_deref(), Some("hash-of-transcript"));
    assert_eq!(e[1].duplicate_of, Some(key("youtube/dQw4w9WgXcQ")));
    assert_eq!(e[1].reason.as_deref(), Some("duplicate: same content"));
}

#[test]
fn link_items_from_other_sources_go_to_their_folder_without_a_stored_copy() {
    let mut site = Server::new();
    site.mock("GET", "/gone").with_status(404).create();
    let page = site
        .mock("GET", "/post")
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let dir = Dir::new("reddit-link");
    let mut wayback = Server::new();
    wayback
        .mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(r#"{"archived_snapshots":{}}"#)
        .create();
    let summary = run_with(
        &dir,
        vec![
            item(key("reddit/t3_abc"), &format!("{}/post", site.url())),
            item(key("reddit/t3_dead"), &format!("{}/gone", site.url())),
        ],
        &NoStore,
        &format!("{}/", wayback.url()),
        &CancelToken::new(),
    );
    page.assert();
    assert_eq!((summary.done, summary.failed), (1, 1));
    let note = fs::read_to_string(dir.0.join("notes/reddit/t3_abc.md")).expect("note");
    assert!(
        note.contains("source_kind: reddit\nsource_id: \"t3_abc\"\nraindrop_id:\n"),
        "{note}"
    );
    let e = entries(&dir.ledger_path());
    let reason = e[1].reason.as_deref().unwrap_or_default();
    assert!(
        reason.contains("raindrop_cache: not a Raindrop item"),
        "{reason}"
    );
}

/// A page of `paragraphs` paragraphs drawn from a fixed pool of sentences,
/// starting at sentence `from`, with `extra` boilerplate paragraphs after.
fn long_page(title: &str, from: usize, paragraphs: usize, extra: &str) -> String {
    let body: String = (from..from + paragraphs)
        .map(|i| {
            format!(
                "<p>Paragraph {i} explains how the scheduler {i} keeps queue {i} small, \
                 retries job {i} with backoff, and reports failures from worker {i} to the board.</p>"
            )
        })
        .collect();
    format!("<html><head><title>{title}</title></head><body><article>{body}{extra}</article></body></html>")
}

const BOILERPLATE: &str = "<p>Reporting is indexed from another publisher. Rights remain with the \
    original publisher and cited sources, and corrections stay with the source.</p>";

#[test]
fn near_copy_on_another_site_is_skipped_even_after_a_restart() {
    let mut site = Server::new();
    for (path, page) in [
        ("/original", long_page("Scheduler news", 0, 12, "")),
        (
            "/copy",
            long_page("Scheduler news | Copy Site", 0, 12, BOILERPLATE),
        ),
        ("/other", long_page("Other news", 100, 12, "")),
        (
            "/later-copy",
            long_page("Scheduler news | Mirror", 0, 11, BOILERPLATE),
        ),
    ] {
        site.mock("GET", path)
            .with_header("content-type", "text/html")
            .with_body(page)
            .create();
    }
    let dir = Dir::new("near-copy");
    let url = |p: &str| format!("{}/{p}", site.url());
    let first = run_with(
        &dir,
        vec![
            bookmark(1912172691, &url("original")),
            bookmark(1911641090, &url("copy")),
            bookmark(1900000002, &url("other")),
        ],
        &NoCopies,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    assert_eq!((first.done, first.skipped), (2, 1));
    assert!(!dir.0.join("notes/raindrop/1911641090.md").exists());
    // A new run rebuilds the sketches from the notes under the raw root.
    let second = run_with(
        &dir,
        vec![bookmark(1900000003, &url("later-copy"))],
        &NoCopies,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    assert_eq!(second.skipped, 1);
    let e = entries(&dir.ledger_path());
    for skipped in [&e[1], &e[3]] {
        assert_eq!(skipped.status, Status::Skipped);
        assert_eq!(skipped.duplicate_of, Some(ItemKey::raindrop(1912172691)));
        let reason = skipped.reason.as_deref().unwrap_or_default();
        assert!(
            reason.starts_with("duplicate: similar content (J="),
            "{reason}"
        );
        assert!(skipped.content_hash.is_some());
    }
}

#[test]
fn an_existing_raindrop_note_suppresses_a_near_copy_but_not_another_source() {
    let mut site = Server::new();
    for (path, page) in [
        (
            "/copy",
            long_page("Scheduler news | Copy Site", 0, 12, BOILERPLATE),
        ),
        (
            "/reddit-copy",
            long_page("Scheduler news | Thread", 0, 11, BOILERPLATE),
        ),
    ] {
        site.mock("GET", path)
            .with_header("content-type", "text/html")
            .with_body(page)
            .create();
    }
    let dir = Dir::new("near-copy-sources");
    // A note an earlier batch left under the raw root, with no ledger line.
    let raindrop_dir = dir.0.join("notes/raindrop");
    fs::create_dir_all(&raindrop_dir).expect("raw dir");
    let earlier: String = (0..12)
        .map(|i| {
            format!(
                "Paragraph {i} explains how the scheduler {i} keeps queue {i} small, \
                 retries job {i} with backoff, and reports failures from worker {i} to the board.\n\n"
            )
        })
        .collect();
    let note = format!("---\ntitle: \"Scheduler news\"\nfetch_path: live\n---\n\n{earlier}");
    fs::write(raindrop_dir.join("1912172691.md"), &note).expect("note");
    let url = |p: &str| format!("{}/{p}", site.url());
    let summary = run_with(
        &dir,
        vec![
            bookmark(1911641090, &url("copy")),
            // The same external id as the earlier note, in another source.
            item(key("reddit/1912172691"), &url("reddit-copy")),
        ],
        &NoCopies,
        "http://unused.invalid/",
        &CancelToken::new(),
    );
    assert_eq!((summary.done, summary.skipped), (1, 1));
    let e = entries(&dir.ledger_path());
    let raindrop = e
        .iter()
        .find(|x| x.key == ItemKey::raindrop(1911641090))
        .expect("raindrop");
    assert_eq!(raindrop.status, Status::Skipped);
    assert_eq!(raindrop.duplicate_of, Some(ItemKey::raindrop(1912172691)));
    let reddit = e
        .iter()
        .find(|x| x.key == key("reddit/1912172691"))
        .expect("reddit");
    assert_eq!(
        (reddit.status, reddit.duplicate_of.as_ref()),
        (Status::Done, None)
    );
    assert!(dir.0.join("notes/reddit/1912172691.md").exists());
    assert_eq!(
        fs::read_to_string(raindrop_dir.join("1912172691.md")).expect("note"),
        format!("---\ntitle: \"Scheduler news\"\nfetch_path: live\ntags:\n  - \"ops\"\n---\n\n{earlier}"),
        "the reddit note does not overwrite the raindrop note, which only gains the copy's tags (#1684)"
    );
}

/// What X's oEmbed endpoint answers for a post.
const X_OEMBED: &str = r#"{"url":"https://x.com/DanKornas/status/2116646648952783046","author_name":"Dan Kornas","html":"<blockquote class=\"twitter-tweet\" data-dnt=\"true\"><p lang=\"en\" dir=\"ltr\">Give your coding agents a task board you can actually follow.<br><br>Kanzo is a local kanban board. <a href=\"https://t.co/HhuruQk51T\">pic.twitter.com/HhuruQk51T</a></p>&mdash; Dan Kornas (@DanKornas) <a href=\"https://x.com/DanKornas/status/2116646648952783046?ref_src=twsrc%5Etfw\">October 31, 2026</a></blockquote>\n\n","type":"rich","provider_name":"X","version":"1.0"}"#;

#[test]
fn x_post_no_page_path_can_clip_settles_through_oembed() {
    // x.com is reached through `xsite`, acting as its HTTP proxy.
    let mut xsite = Server::new();
    let status = "http://x.com/DanKornas/status/2116646648952783046";
    let live = xsite
        .mock("GET", "/DanKornas/status/2116646648952783046")
        .match_query(Matcher::Any)
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .create();
    let mut site = Server::new();
    site.mock("GET", "/share/1")
        .with_status(302)
        .with_header("location", &format!("{status}?s=20"))
        .create();
    let copy = site
        .mock("GET", "/copies/1911641090")
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .create();
    let mut api = Server::new();
    // Wayback is asked about the share link, then where it landed (#1678).
    let no_snapshot = api
        .mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(r#"{"archived_snapshots":{}}"#)
        .expect(2)
        .create();
    let oembed = api
        .mock("GET", "/oembed")
        .match_query(Matcher::AllOf(vec![
            Matcher::UrlEncoded("url".into(), status.into()),
            Matcher::UrlEncoded("omit_script".into(), "1".into()),
        ]))
        .with_header("content-type", "application/json")
        .with_body(X_OEMBED)
        .create();
    let proxy = Url::parse(&xsite.url()).expect("proxy url");
    let pages = move || {
        let proxy = proxy.clone();
        let client = reqwest::blocking::Client::builder()
            .proxy(reqwest::Proxy::custom(move |url| {
                (url.host_str() == Some("x.com")).then(|| proxy.clone())
            }))
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(ManagedHttpClient::with_sleep(client, |_| {}).max_attempts(2))
    };
    let dir = Dir::new("x-oembed");
    let (ledger, _) = Ledger::open(&dir.ledger_path()).expect("ledger");
    let store = CopyAt(Url::parse(&format!("{}/copies/1911641090", site.url())).expect("url"));
    let summary = run(
        vec![bookmark(1911641090, &format!("{}/share/1", site.url()))],
        &Mutex::new(ledger),
        &store,
        &pages,
        &batch(&dir, &format!("{}/", api.url()), 1),
        &CancelToken::new(),
    )
    .expect("run");
    live.assert();
    copy.assert();
    no_snapshot.assert();
    oembed.assert();
    assert_eq!(summary.done, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert_eq!(
        (e.status, e.fetch_path.map(|p| p.as_str())),
        (Status::Done, Some("x_oembed"))
    );
    let note = fs::read_to_string(dir.0.join("notes/raindrop/1911641090.md")).expect("note");
    assert!(
        note.contains("Give your coding agents a task board"),
        "{note}"
    );
    assert!(note.contains("fetch_path: x_oembed"), "{note}");
    assert!(note.contains("author: \"[[Dan Kornas]]\""), "{note}");
    // The note cites the post, tracking parameter removed, not share.google.
    assert!(note.contains(&format!("source: \"{status}\"")), "{note}");
}

#[test]
fn x_oembed_is_not_tried_for_other_links() {
    let mut site = Server::new();
    site.mock("GET", "/spa")
        .with_header("content-type", "text/html")
        .with_body(JS_SHELL)
        .create();
    let mut api = Server::new();
    api.mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(r#"{"archived_snapshots":{}}"#)
        .create();
    let oembed = api.mock("GET", "/oembed").expect(0).create();
    let dir = Dir::new("x-oembed-other");
    let summary = run_with(
        &dir,
        vec![bookmark(5, &format!("{}/spa", site.url()))],
        &NoCopies,
        &format!("{}/", api.url()),
        &CancelToken::new(),
    );
    oembed.assert();
    assert_eq!(summary.failed, 1);
    let e = &entries(&dir.ledger_path())[0];
    assert!(!e.reason.as_deref().unwrap_or("").contains("x_oembed"));
}

#[test]
fn x_post_saved_with_share_parts_cites_the_post_when_live_fails() {
    let mut xsite = Server::new();
    let saved = "http://x.com/a/status/9/photo/1?s=20";
    let post = "http://x.com/a/status/9";
    xsite
        .mock("GET", "/a/status/9/photo/1")
        .match_query(Matcher::Any)
        .with_status(503)
        .create();
    let mut api = Server::new();
    api.mock("GET", "/wayback/available")
        .match_query(Matcher::Any)
        .with_body(r#"{"archived_snapshots":{}}"#)
        .create();
    let oembed = api
        .mock("GET", "/oembed")
        .match_query(Matcher::UrlEncoded("url".into(), post.into()))
        .with_body(X_OEMBED)
        .create();
    let proxy = Url::parse(&xsite.url()).expect("proxy url");
    let pages = move || {
        let proxy = proxy.clone();
        let client = reqwest::blocking::Client::builder()
            .proxy(reqwest::Proxy::custom(move |url| {
                (url.host_str() == Some("x.com")).then(|| proxy.clone())
            }))
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(ManagedHttpClient::with_sleep(client, |_| {}).max_attempts(2))
    };
    let dir = Dir::new("x-oembed-saved");
    let (ledger, _) = Ledger::open(&dir.ledger_path()).expect("ledger");
    let summary = run(
        vec![bookmark(9, saved)],
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch(&dir, &format!("{}/", api.url()), 1),
        &CancelToken::new(),
    )
    .expect("run");
    oembed.assert();
    assert_eq!(summary.done, 1);
    let note = fs::read_to_string(dir.0.join("notes/raindrop/9.md")).expect("note");
    assert!(note.contains(&format!("source: \"{post}\"")), "{note}");
}

fn annotated(key: ItemKey, link: &str, tag: &str, highlight: &str) -> Item {
    Item {
        tags: vec![tag.to_string()],
        highlights: vec![highlight.to_string()],
        ..item(key, link)
    }
}

/// #1684, Codex on #314: a second save of a URL whose first save is still
/// fetching is deferred until that fetch settles, then merged into its
/// note, instead of being recorded with nowhere to put its annotations.
#[test]
fn a_same_url_duplicate_of_a_page_in_flight_waits_for_its_note() {
    let mut site = Server::new();
    let page = site
        .mock("GET", "/slow")
        .with_header("content-type", "text/html")
        .with_chunked_body(|w| {
            std::thread::sleep(Duration::from_millis(500));
            w.write_all(ARTICLE.as_bytes())
        })
        .expect(1)
        .create();
    let dir = Dir::new("in-flight");
    let url = format!("{}/slow", site.url());
    let items = vec![
        annotated(ItemKey::raindrop(1), &url, "first", "one"),
        annotated(ItemKey::raindrop(2), &url, "second", "two"),
    ];
    let (ledger, _) = Ledger::open(&dir.ledger_path()).expect("ledger");
    let summary = run(
        items,
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch(&dir, "http://127.0.0.1:9/", 2),
        &CancelToken::new(),
    )
    .expect("run");
    page.assert();
    assert_eq!(
        (summary.done, summary.skipped, summary.not_started),
        (1, 1, 0)
    );
    // Either save may claim the URL first: the other one is its duplicate.
    let e = entries(&dir.ledger_path());
    let owner = e
        .iter()
        .find(|x| x.status == Status::Done)
        .expect("owner")
        .key
        .clone();
    let copy = e.iter().find(|x| x.key != owner).expect("duplicate");
    assert_eq!(copy.duplicate_of.as_ref(), Some(&owner));
    let note =
        fs::read_to_string(dir.0.join(format!("notes/raindrop/{}.md", owner.id()))).expect("note");
    for line in [
        "  - \"first\"\n",
        "  - \"second\"\n",
        "  - \"one\"\n",
        "  - \"two\"\n",
    ] {
        assert!(note.contains(line), "{line:?} in {note}");
    }
}

/// #1684, review on #314: an owner that failed in an earlier run claims
/// its URL again when retried. A save of that URL while the retry fetches
/// waits for it too, rather than being settled with its annotations lost.
#[test]
fn a_same_url_duplicate_of_a_retried_failure_waits_for_its_note() {
    let mut site = Server::new();
    let url = format!("{}/retry", site.url());
    let page = site
        .mock("GET", "/retry")
        .with_header("content-type", "text/html")
        .with_chunked_body(|w| {
            std::thread::sleep(Duration::from_millis(500));
            w.write_all(ARTICLE.as_bytes())
        })
        .expect(1)
        .create();
    let dir = Dir::new("retried");
    let failed = format!(
        r#"{{"key":"raindrop/1","status":"failed","url":"{url}","at":"2026-11-23T08:00:00Z","reason":"timeout"}}"#
    );
    fs::write(dir.ledger_path(), format!("{failed}\n")).expect("ledger");
    let fast = site.mock("GET", "/other").with_status(404).create();
    let items = vec![
        annotated(ItemKey::raindrop(1), &url, "first", "one"),
        bookmark(9, &format!("{}/other", site.url())),
        annotated(ItemKey::raindrop(2), &url, "second", "two"),
    ];
    let (ledger, _) = Ledger::open(&dir.ledger_path()).expect("ledger");
    let summary = run(
        items,
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch(&dir, "http://127.0.0.1:9/", 2),
        &CancelToken::new(),
    )
    .expect("run");
    page.assert();
    drop(fast);
    assert_eq!(
        (summary.done, summary.skipped, summary.not_started),
        (1, 1, 0),
        "{summary:?}"
    );
    let e = entries(&dir.ledger_path());
    let done = e.iter().find(|x| x.status == Status::Done).expect("owner");
    let note = fs::read_to_string(dir.0.join(format!("notes/raindrop/{}.md", done.key.id())))
        .expect("note");
    for line in [
        "  - \"first\"\n",
        "  - \"second\"\n",
        "  - \"one\"\n",
        "  - \"two\"\n",
    ] {
        assert!(note.contains(line), "{line:?} in {note}");
    }
}

/// #1684, Codex on #314: B's content is A's, so B is A's duplicate but
/// keeps B's URL claim. A later save of B's URL is merged into A's note.
#[test]
fn a_save_of_a_duplicates_url_annotates_the_surviving_note() {
    let mut site = Server::new();
    for path in ["/a", "/b"] {
        site.mock("GET", path)
            .with_header("content-type", "text/html")
            .with_body(ARTICLE)
            .create();
    }
    let dir = Dir::new("chain");
    let a = format!("{}/a", site.url());
    let b = format!("{}/b", site.url());
    let summary = run_with(
        &dir,
        vec![
            annotated(ItemKey::raindrop(1), &a, "a", "from a"),
            annotated(ItemKey::raindrop(2), &b, "b", "from b"),
            annotated(ItemKey::raindrop(3), &b, "c", "from c"),
        ],
        &NoCopies,
        "http://127.0.0.1:9/",
        &CancelToken::new(),
    );
    assert_eq!((summary.done, summary.skipped), (1, 2), "{summary:?}");
    let note = fs::read_to_string(dir.0.join("notes/raindrop/1.md")).expect("note");
    assert!(
        note.contains("tags:\n  - \"a\"\n  - \"b\"\n  - \"c\"\n"),
        "{note}"
    );
    assert!(
        note.contains("highlights:\n  - \"from a\"\n  - \"from b\"\n  - \"from c\"\n"),
        "{note}"
    );
    let e = entries(&dir.ledger_path());
    let third = e
        .iter()
        .find(|x| x.key == ItemKey::raindrop(3))
        .expect("third");
    assert_eq!(third.duplicate_of, Some(ItemKey::raindrop(2)));
}
