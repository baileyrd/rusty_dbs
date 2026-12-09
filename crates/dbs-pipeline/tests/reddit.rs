//! The Reddit saved-items source (Mill Board #1664): thread fixtures for
//! a saved post, a saved comment and a link post, rendered and compared
//! with their expected notes, and the incremental daily walk run end to
//! end over a fake acquisition stub.
//!
//! Each fixture is `{"child": <saved-listing child>, "thread": <the
//! thread JSON acquire.py fetches>}`, hand-made in Reddit's shape. The
//! expected notes are `<name>.md` beside them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::cell::RefCell;
use std::fs;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use chrono::NaiveDate;
use dbs_connector_reddit::{AcquireOutput, Request, Walk};
use dbs_core::{CancelToken, ConnectorError, ManagedHttpClient};
use dbs_pipeline::fetch::NoCopies;
use dbs_pipeline::ledger::Ledger;
use dbs_pipeline::reddit::{self, parse_thread, RedditSaved};
use dbs_pipeline::runner::{run, Batch};
use dbs_pipeline::source::{Body, Item, Source};
use mockito::Server;
use serde_json::Value;
use url::Url;

const ARTICLE: &str = "<html><head><title>Ownership, deeply</title></head><body><article>\
<p>Ownership is the rule that every value has exactly one owner, and the value is dropped when the owner goes away.</p>\
<p>Borrowing lends access without moving the value, and the borrow checker proves no borrow outlives its owner.</p></article></body></html>";

fn clipped() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 2).expect("date")
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("tests/fixtures/reddit/{name}"))
}

/// A saved child with its thread attached, as acquire.py returns it.
fn fixture(name: &str) -> Value {
    let text = fs::read_to_string(fixture_path(&format!("{name}.json"))).expect("fixture");
    let raw: Value = serde_json::from_str(&text).expect("fixture json");
    let mut child = raw["child"].clone();
    child["thread"] = raw["thread"].clone();
    child
}

fn expected(name: &str) -> String {
    fs::read_to_string(fixture_path(&format!("{name}.md"))).expect("expected note")
}

fn render(name: &str) -> String {
    let child = fixture(name);
    let thread = parse_thread(&child, &child["thread"]).expect("valid thread");
    dbs_clip::reddit::render(&thread, clipped()).markdown()
}

#[test]
fn a_saved_post_renders_its_top_comments() {
    let note = render("self_post");
    assert_eq!(note, expected("self_post"));
    assert!(!note.contains("[deleted]"));
    assert!(!note.contains("AutoModerator"));
}

#[test]
fn a_saved_comment_renders_its_ancestors_and_replies() {
    assert_eq!(render("comment"), expected("comment"));
}

#[test]
fn a_link_post_renders_the_thread_and_links_the_target() {
    assert_eq!(render("link_post"), expected("link_post"));
}

/// A fake acquisition: records each walk asked for and answers with
/// `children` (newest first), the listing's end reached.
fn stub(
    children: Vec<Value>,
    walks: &RefCell<Vec<Request>>,
) -> impl FnMut(&Request) -> Result<AcquireOutput, ConnectorError> + '_ {
    walk_ending(children, walks, true)
}

/// A fake acquisition whose walk did (`complete`) or did not reach the
/// listing's end.
fn walk_ending(
    children: Vec<Value>,
    walks: &RefCell<Vec<Request>>,
    complete: bool,
) -> impl FnMut(&Request) -> Result<AcquireOutput, ConnectorError> + '_ {
    move |walk| {
        walks.borrow_mut().push(walk.clone());
        Ok(AcquireOutput {
            account: "me".to_string(),
            children: children.clone(),
            complete,
            ..AcquireOutput::default()
        })
    }
}

fn keys(items: &[Item]) -> Vec<String> {
    items.iter().map(|i| i.key.to_string()).collect()
}

#[test]
fn newest_takes_the_oldest_unsettled_saves_oldest_first() {
    let mut broken = fixture("self_post");
    broken["data"]["name"] = "t3_newest".into();
    drop_thread(&mut broken);
    broken["thread_error"] = "HTTP 404".into();
    broken["thread_gone"] = true.into();
    let children = vec![
        broken,
        fixture("comment"),
        fixture("link_post"),
        fixture("self_post"),
    ];
    let walks = RefCell::new(Vec::new());
    let known = vec!["t3_known".to_string()];
    let mut source = RedditSaved::new(stub(children, &walks), known.clone(), clipped());

    let listing = source.newest(3).expect("listing");

    assert_eq!(
        walks.borrow().as_slice(),
        [Request::Saved(Walk {
            skip: known,
            threads: 3
        })]
    );
    assert_eq!(
        keys(&listing.items),
        [
            "reddit/t3_1h2self",
            "reddit/t3_5link-link",
            "reddit/t3_5link",
            "reddit/t1_saved1",
        ]
    );
    assert!(matches!(listing.items[0].body, Body::Document(_)));
    let link = listing.items[1]
        .link()
        .expect("the target, queued before its thread");
    assert_eq!(
        link.url.as_str(),
        "https://example.com/rust-ownership?utm_source=reddit"
    );
    assert!(listing.rejected.is_empty(), "the broken save was not taken");
    assert_eq!(
        listing.warnings,
        ["1 newer saves are left for the next run"]
    );

    let listing = source.newest(10).expect("listing");
    assert!(listing.rejected.is_empty(), "{:?}", listing.rejected);
    let gone = listing.items.last().expect("the gone save");
    assert_eq!(gone.key.to_string(), "reddit/t3_newest");
    let Body::Document(note) = &gone.body else {
        panic!("a thread-less note");
    };
    assert!(
        note.body.contains("push while iterating"),
        "the post text is kept"
    );
    assert!(!note.body.contains("## Top comments"));
}

fn drop_thread(child: &mut Value) {
    child.as_object_mut().expect("object").remove("thread");
}

#[test]
fn a_saved_comment_whose_thread_is_gone_keeps_the_comment() {
    let mut comment = fixture("comment");
    drop_thread(&mut comment);
    comment["thread_gone"] = true.into();
    comment["data"]["link_title"] = "Async runtimes compared".into();
    comment["data"]["link_author"] = "ferris".into();
    comment["data"]["link_permalink"] = "https://www.reddit.com/r/rust/comments/9qctx/slug/".into();
    let walks = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(stub(vec![comment], &walks), vec![], clipped());
    let listing = source.newest(1).expect("listing");
    let Body::Document(note) = &listing.items[0].body else {
        panic!("a note");
    };
    assert!(note.title.contains("Async runtimes compared"));
    assert!(note.body.contains("**pick by ecosystem**"));
}

#[test]
fn a_malformed_comment_listing_is_not_read_as_no_comments() {
    for bad in [
        Value::Null,
        serde_json::json!({}),
        serde_json::json!({"data": {"children": {}}}),
    ] {
        let mut child = fixture("self_post");
        child["thread"][1] = bad.clone();
        let thread = child["thread"].clone();
        let err = parse_thread(&child, &thread).expect_err("malformed");
        assert!(err.contains("comment listing"), "{bad}: {err}");
    }
    let mut empty = fixture("self_post");
    empty["thread"][1]["data"]["children"] = serde_json::json!([]);
    let thread = empty["thread"].clone();
    assert!(
        parse_thread(&empty, &thread).is_ok(),
        "an empty listing is fine"
    );
}

#[test]
fn a_walk_that_reached_neither_a_known_save_nor_the_end_is_refused() {
    let walks = RefCell::new(Vec::new());
    let children = vec![fixture("comment"), fixture("self_post")];
    let known = vec!["t3_known".to_string()];
    let mut source = RedditSaved::new(walk_ending(children, &walks, false), known, clipped());
    let err = source.newest(10).expect_err("a gap is never ingested");
    assert!(err.to_string().contains("nothing was taken"), "{err}");
}

#[test]
fn a_thread_that_may_come_back_is_rejected_and_left_unsettled() {
    let mut flaky = fixture("link_post");
    flaky
        .as_object_mut()
        .expect("object")
        .remove("thread")
        .expect("thread");
    flaky["thread_error"] = "malformed thread JSON".into();
    let mut gone = fixture("self_post");
    drop_thread(&mut gone);
    gone["data"]["name"] = "t3_private".into();
    gone["thread_error"] = "HTTP 403".into();
    gone["thread_gone"] = true.into();
    // Newest first: comment, flaky link post, gone, self post (oldest).
    let children = vec![fixture("comment"), flaky, gone, fixture("self_post")];
    let walks = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(stub(children, &walks), vec![], clipped());

    let listing = source.newest(10).expect("listing");

    assert_eq!(
        keys(&listing.items),
        ["reddit/t3_1h2self", "reddit/t3_private", "reddit/t1_saved1"],
        "nothing holds: the flaky save is simply walked again next run"
    );
    let rejected: Vec<String> = listing
        .rejected
        .iter()
        .filter_map(|r| r.key.as_ref().map(ToString::to_string))
        .collect();
    assert_eq!(rejected, ["reddit/t3_5link"]);
    assert!(listing.warnings.is_empty(), "{:?}", listing.warnings);
}

#[test]
fn reddit_hosted_link_posts_yield_only_the_thread() {
    let mut image = fixture("link_post");
    let url = "https://i.redd.it/abc123.png";
    image["data"]["url"] = url.into();
    image["thread"][0]["data"]["children"][0]["data"]["url"] = url.into();
    let walks = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(stub(vec![image], &walks), vec![], clipped());
    assert_eq!(
        keys(&source.newest(5).expect("listing").items),
        ["reddit/t3_5link"]
    );
}

#[test]
fn a_thread_for_another_post_is_rejected() {
    let mut child = fixture("self_post");
    child["data"]["name"] = "t3_other".into();
    let thread = child["thread"].clone();
    let err = parse_thread(&child, &thread).expect_err("mismatch");
    assert!(err.contains("not t3_other"), "{err}");
    let mut comment = fixture("comment");
    comment["data"]["name"] = "t1_elsewhere".into();
    let thread = comment["thread"].clone();
    assert!(parse_thread(&comment, &thread).is_err());
}

/// A fake acquisition that answers each ids request from `found` (name
/// to child) and names the rest missing, failing on the `fail_on`-th
/// request (1-based).
fn by_id_stub(
    found: Vec<Value>,
    requests: &RefCell<Vec<Request>>,
    fail_on: Option<usize>,
) -> impl FnMut(&Request) -> Result<AcquireOutput, ConnectorError> + '_ {
    move |request| {
        requests.borrow_mut().push(request.clone());
        if Some(requests.borrow().len()) == fail_on {
            return Err(ConnectorError::RateLimited("HTTP 429".to_string()));
        }
        let Request::Ids(ids) = request else {
            return Err(ConnectorError::Config(
                "expected an ids request".to_string(),
            ));
        };
        let name = |c: &Value| c["data"]["name"].as_str().unwrap_or_default().to_string();
        let children: Vec<Value> = ids
            .iter()
            .filter_map(|id| found.iter().find(|c| name(c) == *id).cloned())
            .collect();
        let missing = ids
            .iter()
            .filter(|id| !children.iter().any(|c| name(c) == **id))
            .cloned()
            .collect();
        Ok(AcquireOutput {
            account: "me".to_string(),
            children,
            missing,
            ..AcquireOutput::default()
        })
    }
}

#[test]
fn by_ids_fetches_saves_in_the_order_asked_and_rejects_the_rest() {
    let requests = RefCell::new(Vec::new());
    let found = vec![fixture("self_post"), fixture("comment")];
    let mut source = RedditSaved::new(by_id_stub(found, &requests, None), vec![], clipped());
    let ids: Vec<String> = ["t1_saved1", "t3_gone", "t3_1h2self", "../x"]
        .iter()
        .map(|s| s.to_string())
        .collect();

    let listing = source.by_ids(&ids).expect("listing");

    assert_eq!(
        keys(&listing.items),
        ["reddit/t1_saved1", "reddit/t3_1h2self"]
    );
    let rejected: Vec<String> = listing.rejected.iter().map(|r| r.reason.clone()).collect();
    assert_eq!(rejected.len(), 2, "{rejected:?}");
    assert!(rejected[0].contains("not a post or comment fullname"));
    assert!(rejected[1].contains("did not return it"));
    assert_eq!(
        requests.borrow().as_slice(),
        [Request::Ids(vec![
            "t1_saved1".to_string(),
            "t3_gone".to_string(),
            "t3_1h2self".to_string()
        ])],
        "the invalid id never reaches a request"
    );
}

#[test]
fn by_ids_asks_a_hundred_at_a_time_and_keeps_what_came_before_a_failure() {
    let ids: Vec<String> = (0..250).map(|n| format!("t3_x{n}")).collect();
    let requests = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(by_id_stub(vec![], &requests, Some(3)), vec![], clipped());
    let listing = source.by_ids(&ids).expect("the first runs worked");
    let sizes: Vec<usize> = requests
        .borrow()
        .iter()
        .map(|r| match r {
            Request::Ids(ids) => ids.len(),
            _ => 0,
        })
        .collect();
    assert_eq!(sizes, [reddit::IDS_PER_CALL, reddit::IDS_PER_CALL, 50]);
    assert_eq!(
        listing.rejected.len(),
        200,
        "the first two runs' ids, all missing"
    );
    assert!(
        listing.warnings[0].contains("50 saves not fetched"),
        "{:?}",
        listing.warnings
    );

    let requests = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(by_id_stub(vec![], &requests, Some(1)), vec![], clipped());
    assert!(
        source.by_ids(&ids).is_err(),
        "a failing first run is an error"
    );
}

/// The review case of #309: newest-first feed `[new, imported, old]`
/// with only `imported` settled (a partial import). The walk has no stop
/// point, so `old` is still taken.
#[test]
fn a_save_older_than_an_imported_one_is_still_taken() {
    let mut new = fixture("self_post");
    new["thread"][0]["data"]["children"][0]["data"]["name"] = "t3_new".into();
    new["data"]["name"] = "t3_new".into();
    let old = fixture("comment");
    // The acquisition leaves `imported` out, as acquire.py does with `skip`.
    let children = vec![new, old];
    let requests = RefCell::new(Vec::new());
    let skip = vec!["t3_imported".to_string()];
    let mut source = RedditSaved::new(stub(children, &requests), skip.clone(), clipped());
    let listing = source.newest(5).expect("listing");
    assert_eq!(keys(&listing.items), ["reddit/t1_saved1", "reddit/t3_new"]);
    assert_eq!(
        requests.borrow().as_slice(),
        [Request::Saved(Walk { skip, threads: 5 })]
    );
}

fn pages() -> Result<ManagedHttpClient, String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| e.to_string())?;
    Ok(ManagedHttpClient::with_sleep(client, |_| {}).max_attempts(2))
}

/// The daily walk end to end: one file per t3_/t1_ id under
/// `raw/reddit/`, the link post's target clipped beside them, and the
/// next walk asked to skip what this one settled.
#[test]
fn a_daily_walk_writes_one_note_per_save_and_the_next_walk_skips_them() {
    let mut server = Server::new();
    let _page = server
        .mock("GET", "/rust-ownership")
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let mut link_post = fixture("link_post");
    let target = format!("{}/rust-ownership", server.url());
    link_post["thread"][0]["data"]["children"][0]["data"]["url"] = target.clone().into();
    let children = vec![fixture("comment"), link_post, fixture("self_post")];

    let root = std::env::temp_dir().join(format!("dbs-pipeline-reddit-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ledger_path = root.join("raindrop/ledger.jsonl");
    let walks = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(stub(children, &walks), vec![], clipped());
    let listing = source.newest(10).expect("listing");

    let (ledger, _) = Ledger::open(&ledger_path).expect("ledger");
    let batch = Batch {
        out_dir: root.clone(),
        clipped: clipped(),
        concurrency: 2,
        wayback_base: Url::parse(&server.url()).expect("url"),
        x_oembed_base: Url::parse(&server.url()).expect("url"),
    };
    let summary = run(
        listing.items,
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch,
        &CancelToken::new(),
    )
    .expect("run");
    assert_eq!(summary.done, 4, "{summary:?}");

    let mut files: Vec<String> = fs::read_dir(root.join("reddit"))
        .expect("reddit folder")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    files.sort();
    assert_eq!(
        files,
        [
            "t1_saved1.md",
            "t3_1h2self.md",
            "t3_5link-link.md",
            "t3_5link.md"
        ]
    );
    let thread = fs::read_to_string(root.join("reddit/t3_1h2self.md")).expect("note");
    assert_eq!(thread, expected("self_post"));
    let target_note = fs::read_to_string(root.join("reddit/t3_5link-link.md")).expect("note");
    assert!(target_note.contains("source_id: \"t3_5link-link\""));
    assert!(target_note.contains("Ownership is the rule"));

    let (ledger, _) = Ledger::read_only(&ledger_path).expect("ledger");
    let mut known = reddit::known_saves(&ledger);
    known.sort();
    assert_eq!(
        known,
        ["t1_saved1", "t3_1h2self", "t3_5link"],
        "every settled save is skipped by the next walk, never the -link page"
    );
    let lines = fs::read_to_string(&ledger_path).expect("ledger text");
    assert!(lines
        .lines()
        .all(|l| serde_json::from_str::<Value>(l).expect("line")["status"] == "done"));
    fs::remove_dir_all(&root).expect("cleanup");
}

/// A saved comment repeats its saved post's text; both are written, not
/// one deduped as a near copy of the other (#1661 applies to pages).
#[test]
fn a_saved_post_and_a_saved_comment_in_its_thread_are_both_kept() {
    let mut post = fixture("self_post");
    let long: String = (0..400).map(|i| format!("word{i} ")).collect();
    post["thread"][0]["data"]["children"][0]["data"]["selftext"] = long.clone().into();
    post["data"]["selftext"] = long.into();
    let top = post["thread"][1]["data"]["children"][11].clone();
    let mut comment = top.clone();
    comment["data"]["replies"] = "".into();
    comment["thread"] = post["thread"].clone();
    comment["thread"][1]["data"]["children"] = serde_json::json!([top]);
    let walks = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(stub(vec![comment, post], &walks), vec![], clipped());
    let listing = source.newest(10).expect("listing");

    let root =
        std::env::temp_dir().join(format!("dbs-pipeline-reddit-both-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let (ledger, _) = Ledger::open(&root.join("raindrop/ledger.jsonl")).expect("ledger");
    let batch = Batch {
        out_dir: root.clone(),
        clipped: clipped(),
        concurrency: 1,
        wayback_base: Url::parse("http://127.0.0.1:9/").expect("url"),
        x_oembed_base: Url::parse("http://127.0.0.1:9/").expect("url"),
    };
    let summary = run(
        listing.items,
        &Mutex::new(ledger),
        &NoCopies,
        &pages,
        &batch,
        &CancelToken::new(),
    )
    .expect("run");
    assert_eq!((summary.done, summary.skipped), (2, 0), "{summary:?}");
    assert!(root.join("reddit/t3_1h2self.md").exists());
    assert!(root.join("reddit/t1_c11.md").exists());
    fs::remove_dir_all(&root).expect("cleanup");
}

/// A thread written by an earlier run is not reloaded as a page either,
/// so a link target with the same prose is written whichever run it
/// comes in (Codex on #305).
#[test]
fn a_thread_from_an_earlier_run_does_not_make_a_page_a_near_copy() {
    let prose: String = (0..12)
        .map(|i| {
            format!(
                "Paragraph {i} explains how the scheduler {i} keeps queue {i} small, \
                 retries job {i} with backoff, and reports failures from worker {i}.\n\n"
            )
        })
        .collect();
    let mut post = fixture("self_post");
    post["thread"][0]["data"]["children"][0]["data"]["selftext"] = prose.clone().into();
    post["thread"][1]["data"]["children"] = serde_json::json!([]);
    let walks = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(stub(vec![post], &walks), vec![], clipped());
    let thread_items = source.newest(1).expect("listing").items;

    let mut server = Server::new();
    let html = format!(
        "<html><head><title>Scheduler</title></head><body><article>{}</article></body></html>",
        prose
            .split("\n\n")
            .filter(|p| !p.is_empty())
            .map(|p| format!("<p>{p}</p>"))
            .collect::<String>()
    );
    let _page = server
        .mock("GET", "/scheduler")
        .with_header("content-type", "text/html")
        .with_body(html)
        .create();
    let root =
        std::env::temp_dir().join(format!("dbs-pipeline-reddit-runs-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ledger_path = root.join("raindrop/ledger.jsonl");
    let batch = Batch {
        out_dir: root.clone(),
        clipped: clipped(),
        concurrency: 1,
        wayback_base: Url::parse(&server.url()).expect("url"),
        x_oembed_base: Url::parse(&server.url()).expect("url"),
    };
    let run_once = |items: Vec<Item>| {
        let (ledger, _) = Ledger::open(&ledger_path).expect("ledger");
        run(
            items,
            &Mutex::new(ledger),
            &NoCopies,
            &pages,
            &batch,
            &CancelToken::new(),
        )
        .expect("run")
    };
    assert_eq!(run_once(thread_items).done, 1);
    let target = Item {
        key: "reddit/t3_other-link".parse().expect("key"),
        saved: None,
        tags: vec![],
        highlights: vec![],
        body: Body::Link(dbs_pipeline::source::Link {
            url: Url::parse(&format!("{}/scheduler", server.url())).expect("url"),
            title: "Scheduler".to_string(),
        }),
    };
    let second = run_once(vec![target]);
    assert_eq!((second.done, second.skipped), (1, 0), "{second:?}");
    assert!(root.join("reddit/t3_other-link.md").exists());
    fs::remove_dir_all(&root).expect("cleanup");
}

/// #1684: a Raindrop bookmark of a page a Reddit link post already
/// clipped is a `same URL` duplicate; its tags and highlights go onto the
/// Reddit note, whose body stays as it was. Merging again changes nothing.
#[test]
fn a_bookmark_of_a_link_target_annotates_the_reddit_note() {
    let mut server = Server::new();
    let _page = server
        .mock("GET", "/rust-ownership")
        .with_header("content-type", "text/html")
        .with_body(ARTICLE)
        .create();
    let mut link_post = fixture("link_post");
    let target = format!("{}/rust-ownership", server.url());
    link_post["thread"][0]["data"]["children"][0]["data"]["url"] = target.clone().into();
    let walks = RefCell::new(Vec::new());
    let mut source = RedditSaved::new(stub(vec![link_post], &walks), vec![], clipped());
    let thread_items = source.newest(10).expect("listing").items;

    let root = std::env::temp_dir().join(format!(
        "dbs-pipeline-reddit-annotate-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let ledger_path = root.join("raindrop/ledger.jsonl");
    let batch = Batch {
        out_dir: root.clone(),
        clipped: clipped(),
        concurrency: 1,
        wayback_base: Url::parse(&server.url()).expect("url"),
        x_oembed_base: Url::parse(&server.url()).expect("url"),
    };
    let run_once = |items: Vec<Item>| {
        let (ledger, _) = Ledger::open(&ledger_path).expect("ledger");
        run(
            items,
            &Mutex::new(ledger),
            &NoCopies,
            &pages,
            &batch,
            &CancelToken::new(),
        )
        .expect("run")
    };
    assert_eq!(run_once(thread_items).done, 2);
    let note_path = root.join("reddit/t3_5link-link.md");
    let before = fs::read_to_string(&note_path).expect("note");

    let bookmark = |id: u64| Item {
        key: dbs_pipeline::source::ItemKey::raindrop(id),
        saved: NaiveDate::from_ymd_opt(2026, 12, 1),
        tags: vec!["ownership-notes".to_string()],
        highlights: vec!["every value has exactly one owner".to_string()],
        body: Body::Link(dbs_pipeline::source::Link {
            url: Url::parse(&target).expect("url"),
            title: "Saved".to_string(),
        }),
    };
    let second = run_once(vec![bookmark(7)]);
    assert_eq!((second.done, second.skipped), (0, 1), "{second:?}");
    assert!(!root.join("raindrop/7.md").exists());
    let after = fs::read_to_string(&note_path).expect("note");
    assert!(after.contains("  - \"ownership-notes\"\n"), "{after}");
    assert!(
        after.contains("highlights:\n  - \"every value has exactly one owner\"\n"),
        "{after}"
    );
    let body = |note: &str| note.split_once("\n---\n").expect("fence").1.to_string();
    assert_eq!(body(&after), body(&before));
    let hash = |note: &str| {
        note.lines()
            .find(|l| l.starts_with("content_hash:"))
            .map(str::to_string)
    };
    assert_eq!(hash(&after), hash(&before));

    // Settled, then another bookmark with the same annotations: no change.
    let third = run_once(vec![bookmark(7), bookmark(8)]);
    assert_eq!((third.already_settled, third.skipped), (1, 1), "{third:?}");
    assert_eq!(fs::read_to_string(&note_path).expect("note"), after);
    fs::remove_dir_all(&root).expect("cleanup");
}
