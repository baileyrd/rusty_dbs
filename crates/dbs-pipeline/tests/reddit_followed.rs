//! Followed subreddits and their retention (Mill Board #1666): the weekly
//! selection over hand-made Reddit JSON, a weekly run end to end, and
//! expiry after 90 days with its promotion rules, dry-run listing and
//! ledger record.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::cell::RefCell;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{DateTime, Duration, NaiveDate, Utc};
use dbs_connector_reddit::{AcquireOutput, Request};
use dbs_core::{CancelToken, ConnectorError, ManagedHttpClient};
use dbs_pipeline::fetch::NoCopies;
use dbs_pipeline::ledger::{Entry, Ledger, Status};
use dbs_pipeline::reddit_followed::{self, select_weekly, PER_SUBREDDIT};
use dbs_pipeline::retention::{self, parse_cited, Promotion, RAW_TTL_DAYS};
use dbs_pipeline::runner::{run, Batch};
use dbs_pipeline::source::{Body, ItemKey};
use serde_json::Value;
use url::Url;

fn clipped() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 4).expect("date")
}

/// A listing child with its thread, from the R1 fixtures.
fn fixture(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!("tests/fixtures/reddit/{name}.json"));
    let raw: Value =
        serde_json::from_str(&fs::read_to_string(path).expect("fixture")).expect("json");
    let mut child = raw["child"].clone();
    child["thread"] = raw["thread"].clone();
    child
}

fn keys(listing: &dbs_pipeline::source::Listing) -> Vec<String> {
    listing.items.iter().map(|i| i.key.to_string()).collect()
}

#[test]
fn the_weekly_selection_takes_top_posts_per_subreddit_once_and_skips_known_ones() {
    let mut other_sub = fixture("link_post");
    other_sub["data"]["subreddit_name_prefixed"] = "r/programming".into();
    let mut no_thread = fixture("self_post");
    no_thread.as_object_mut().expect("object").remove("thread");
    no_thread["thread_error"] = "malformed thread JSON".into();
    let same_sub = [fixture("self_post"), fixture("link_post")];
    let capped = select_weekly(&same_sub, &HashSet::new(), 1, clipped());
    assert_eq!(
        keys(&capped),
        ["reddit/t3_1h2self-top"],
        "the cap is per subreddit"
    );

    let children = vec![
        fixture("self_post"),
        fixture("self_post"),
        other_sub,
        fixture("comment"),
    ];
    let listing = select_weekly(&children, &HashSet::new(), 1, clipped());
    assert_eq!(
        keys(&listing),
        ["reddit/t3_1h2self-top", "reddit/t3_5link-top"],
        "one per subreddit, each post once"
    );
    assert!(matches!(listing.items[0].body, Body::Document(_)));
    assert!(listing.items[0].tags.contains(&"followed".to_string()));
    assert!(
        listing.items.iter().all(|i| i.link().is_none()),
        "targets are not fetched"
    );
    assert_eq!(listing.rejected.len(), 1);
    assert!(
        listing.rejected[0].reason.contains("not a post"),
        "the comment"
    );

    let known: HashSet<String> = ["t3_1h2self".to_string()].into();
    let listing = select_weekly(&same_sub, &known, PER_SUBREDDIT, clipped());
    assert_eq!(
        keys(&listing),
        ["reddit/t3_5link-top"],
        "a known post makes room"
    );

    let listing = select_weekly(&[no_thread], &HashSet::new(), PER_SUBREDDIT, clipped());
    assert!(listing.items.is_empty());
    assert!(listing.rejected[0].reason.contains("malformed thread JSON"));
}

fn pages() -> Result<ManagedHttpClient, String> {
    let client = reqwest::blocking::Client::builder()
        .build()
        .map_err(|e| e.to_string())?;
    Ok(ManagedHttpClient::with_sleep(client, |_| {}).max_attempts(1))
}

fn temp_root(label: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("dbs-followed-{label}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    root
}

#[test]
fn a_weekly_run_writes_top_notes_and_the_next_week_skips_them() {
    let root = temp_root("weekly");
    let ledger_path = root.join("raindrop/ledger.jsonl");
    let requests = RefCell::new(Vec::new());
    let mut acquire = |request: &Request| -> Result<AcquireOutput, ConnectorError> {
        requests.borrow_mut().push(request.clone());
        Ok(AcquireOutput {
            children: vec![fixture("self_post")],
            subreddits: vec!["rust".to_string()],
            ..AcquireOutput::default()
        })
    };
    let listing = reddit_followed::weekly(&mut acquire, Vec::new(), clipped()).expect("listing");
    assert!(listing.warnings[0].contains("1 subscribed subreddits"));
    let (ledger, _) = Ledger::open(&ledger_path).expect("ledger");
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
    assert_eq!(summary.done, 1);
    let note = fs::read_to_string(root.join("reddit/t3_1h2self-top.md")).expect("note");
    assert!(note.contains("source_kind: reddit"));

    let (ledger, _) = Ledger::read_only(&ledger_path).expect("ledger");
    assert_eq!(reddit_followed::known_posts(&ledger), ["t3_1h2self"]);
    assert!(
        dbs_pipeline::reddit::known_saves(&ledger).is_empty(),
        "not a save"
    );
    assert_eq!(
        requests.borrow().as_slice(),
        [Request::Followed {
            per_subreddit: PER_SUBREDDIT,
            skip: Vec::new()
        }]
    );
    fs::remove_dir_all(&root).expect("cleanup");
}

fn done(key: &str, at: DateTime<Utc>) -> Entry {
    Entry {
        key: key.parse().expect("key"),
        status: Status::Done,
        url: None,
        resolved_url: None,
        fetch_path: None,
        content_hash: Some(format!("hash-{key}")),
        at,
        reason: None,
        duplicate_of: None,
        incomplete: false,
    }
}

/// A raw root with followed notes written `age` days ago, and the ledger.
fn followed_root(label: &str, notes: &[(&str, i64)]) -> (PathBuf, PathBuf) {
    let root = temp_root(label);
    let ledger_path = root.join("raindrop/ledger.jsonl");
    let (mut ledger, _) = Ledger::open(&ledger_path).expect("ledger");
    fs::create_dir_all(root.join("reddit")).expect("dir");
    for (key, age) in notes {
        ledger
            .record(&done(key, Utc::now() - Duration::days(*age)))
            .expect("record");
        let id = key.trim_start_matches("reddit/");
        fs::write(root.join(format!("reddit/{id}.md")), "note").expect("note");
    }
    (root, ledger_path)
}

fn note_exists(root: &Path, id: &str) -> bool {
    root.join(format!("reddit/{id}.md")).exists()
}

#[test]
fn expiry_lists_first_then_deletes_only_unpromoted_old_followed_notes() {
    let old = RAW_TTL_DAYS + 1;
    let (root, ledger_path) = followed_root(
        "expiry",
        &[
            ("reddit/t3_old-top", old),
            ("reddit/t3_young-top", RAW_TTL_DAYS - 1),
            ("reddit/t3_saved-top", old),
            ("reddit/t3_saved", old),
            ("reddit/t3_cited-top", old),
            ("reddit/t3_ancient", old * 3),
        ],
    );
    let cited = parse_cited("# from remind-me\nreddit/t3_cited-top\n\n").expect("cited");

    let (ledger, _) = Ledger::read_only(&ledger_path).expect("ledger");
    let plan = retention::plan(&ledger, &cited, Utc::now());
    let mut listed: Vec<(String, Option<Promotion>)> =
        plan.iter().map(|v| (v.key.to_string(), v.kept)).collect();
    listed.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        listed,
        [
            ("reddit/t3_cited-top".to_string(), Some(Promotion::Cited)),
            ("reddit/t3_old-top".to_string(), None),
            ("reddit/t3_saved-top".to_string(), Some(Promotion::Saved)),
        ],
        "young notes and saves are never listed"
    );
    assert!(plan
        .iter()
        .any(|v| v.to_string().starts_with("reddit/t3_old-top\texpire\t")));
    assert!(note_exists(&root, "t3_old-top"), "the plan deletes nothing");

    let (mut ledger, _) = Ledger::open(&ledger_path).expect("ledger");
    fs::remove_file(root.join("reddit/t3_cited-top.md")).expect("a kept note may be gone");
    let expired = retention::expire(&mut ledger, &root, &plan).expect("expire");
    assert_eq!((expired.deleted, expired.already_gone), (1, 0));
    assert!(!note_exists(&root, "t3_old-top"));
    for kept in ["t3_young-top", "t3_saved-top", "t3_saved", "t3_ancient"] {
        assert!(note_exists(&root, kept), "{kept}");
    }

    let text = fs::read_to_string(&ledger_path).expect("ledger text");
    let last: Value = serde_json::from_str(text.lines().last().expect("a line")).expect("json");
    assert_eq!(last["key"], "reddit/t3_old-top");
    assert_eq!(last["status"], "expired");
    assert!(last["reason"].as_str().expect("reason").contains("90 days"));

    let (ledger, _) = Ledger::read_only(&ledger_path).expect("ledger");
    let key: ItemKey = "reddit/t3_old-top".parse().expect("key");
    assert!(
        ledger.is_settled(&key),
        "an expired thread is not fetched again"
    );
    let again = retention::plan(&ledger, &cited, Utc::now());
    assert!(again.iter().all(|v| v.key != key), "expired once");
    fs::remove_dir_all(&root).expect("cleanup");
}

#[test]
fn expiry_records_a_note_already_gone_and_refuses_a_bad_cited_list() {
    let (root, ledger_path) = followed_root("gone", &[("reddit/t3_gone-top", RAW_TTL_DAYS + 5)]);
    fs::remove_file(root.join("reddit/t3_gone-top.md")).expect("remove");
    let (mut ledger, _) = Ledger::open(&ledger_path).expect("ledger");
    let plan = retention::plan(&ledger, &HashSet::new(), Utc::now());
    let expired = retention::expire(&mut ledger, &root, &plan).expect("expire");
    assert_eq!((expired.deleted, expired.already_gone), (0, 1));
    let text = fs::read_to_string(&ledger_path).expect("ledger text");
    assert!(text.lines().last().expect("line").contains("already gone"));

    let err = parse_cited("reddit/t3_ok-top\nnot a key\n").unwrap_err();
    assert!(err.contains("line 2"), "{err}");
    fs::remove_dir_all(&root).expect("cleanup");
}

#[test]
fn a_weekly_run_stopped_by_the_rate_limit_says_so_and_keeps_what_it_has() {
    let mut acquire = |_: &Request| -> Result<AcquireOutput, ConnectorError> {
        Ok(AcquireOutput {
            children: vec![fixture("self_post")],
            subreddits: vec!["rust".to_string(), "golang".to_string()],
            stopped: Some("Reddit rate limit (HTTP 429) at r/golang".to_string()),
            ..AcquireOutput::default()
        })
    };
    let listing = reddit_followed::weekly(&mut acquire, Vec::new(), clipped()).expect("listing");
    assert_eq!(listing.items.len(), 1);
    assert!(
        listing
            .warnings
            .iter()
            .any(|w| w.contains("stopped early") && w.contains("r/golang")),
        "{:?}",
        listing.warnings
    );
}
