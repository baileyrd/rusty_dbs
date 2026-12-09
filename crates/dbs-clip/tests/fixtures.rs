#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test helpers
//! Fixture pages, one per kind in #763's first batch: an article with
//! boilerplate, a GitHub repo page, a gist with a comment thread, an
//! arXiv abstract page, a redirect target (share.google), a
//! script-only page and a 2015 table-and-`<br>` page.
//!
//! The fixtures are hand-made, modeled on the real pages' structure, so
//! the expected output is stable and the files stay small. The batch's
//! own fetched pages are captured by the first batch run (#1310).
//!
//! The batch-1 fixtures (#1660) are modeled on the pages batch 1 got
//! wrong, named by Raindrop id. The brennenputh.me and InfoQ ones keep
//! those sites' markup; MarkTechPost refuses automated fetches, so its
//! "preferred source" line is shown in both forms such sites use.

use chrono::NaiveDate;
use dbs_clip::{
    clip, ClipError, Clipped, FetchPath, ItemKey, Quality, SourceKind, SourceMeta, Url,
};

fn fixture(name: &str) -> String {
    let path = format!("{}/tests/fixtures/{name}.html", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

fn meta(source: &str) -> SourceMeta {
    SourceMeta {
        source: Url::parse(source).expect("fixture url"),
        clipped: NaiveDate::from_ymd_opt(2026, 11, 24).expect("date"),
        fetch_path: FetchPath::Live,
        key: Some(ItemKey::raindrop(1914904474)),
        saved: NaiveDate::from_ymd_opt(2026, 11, 2),
        title: Some("Bookmark title".to_string()),
        tags: vec!["Rust".to_string()],
        highlights: vec!["the owner decides when the value is dropped".to_string()],
    }
}

fn clip_fixture(name: &str, source: &str) -> Clipped {
    clip(&fixture(name), &meta(source)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn assert_contains_all(body: &str, landmarks: &[&str]) {
    for landmark in landmarks {
        assert!(body.contains(landmark), "missing {landmark:?} in:\n{body}");
    }
}

fn assert_contains_none(body: &str, absent: &[&str]) {
    for text in absent {
        assert!(!body.contains(text), "unexpected {text:?} in:\n{body}");
    }
}

#[test]
fn article_frontmatter_snapshot() {
    let clipped = clip_fixture("article", "https://example.com/blog/ownership");
    let expected = format!(
        "---
category: \"[[Clippings]]\"
author: \"[[Ada Lovelace]]\"
title: \"Why Ownership Matters: A Field Guide | Example Blog\"
description: \"How ownership shapes Rust APIs, with examples.\"
source: \"https://example.com/blog/ownership\"
clipped: 2026-11-24
published: 2026-10-30
tags:
  - \"Rust\"
  - \"ownership\"
  - \"api design\"
source_kind: raindrop
source_id: \"1914904474\"
raindrop_id: 1914904474
saved: 2026-11-02
highlights:
  - \"the owner decides when the value is dropped\"
fetch_path: live
content_hash: {}
quality: thin
---
",
        clipped.content_hash
    );
    assert_eq!(clipped.frontmatter, expected);
    assert_eq!(
        clipped.title,
        "Why Ownership Matters: A Field Guide | Example Blog"
    );
}

#[test]
fn article_keeps_content_and_drops_boilerplate() {
    let body = clip_fixture("article", "https://example.com/blog/ownership").body;
    assert_contains_all(
        &body,
        &[
            "## Introduction\n",
            "takes a `String` by value",
            "![Borrow diagram](https://example.com/img/borrow.png)",
            "- Ownership can move, *explicitly*.\n    - Moves are cheap.",
            "```rust\nfn consume(s: String) {\n    println!(\"{s}\");\n}\n```",
            "> Make illegal states unrepresentable",
            "[the borrowing post](https://example.com/posts/borrowing)",
        ],
    );
    assert_contains_none(
        &body,
        &[
            "Home",
            "5 min read",
            "Share on Twitter",
            "Great post",
            "newsletter",
            "Copyright",
            "analytics",
            "[#]",
        ],
    );
}

#[test]
fn github_repo_page_yields_the_readme() {
    let body = clip_fixture("github_repo", "https://github.com/example/fastgrep").body;
    assert!(
        body.starts_with("# fastgrep\n\nfastgrep is a line-oriented search tool"),
        "{body}"
    );
    assert_contains_all(
        &body,
        &[
            "## Installation\n\n```\n$ cargo install fastgrep\n$ fg --version\n```",
            "| Tool | Time |\n| --- | --- |\n| fastgrep | 0.08s |",
            "(https://github.com/example/fastgrep/blob/main/BENCHMARKS.md)",
        ],
    );
    assert_contains_none(
        &body,
        &[
            "Pricing",
            "Bump version",
            "Licensed under MIT",
            "Terms, Privacy",
        ],
    );
}

#[test]
fn gist_yields_the_gist_not_its_comments() {
    let body = clip_fixture(
        "gist_with_comments",
        "https://gist.github.com/example/abc123",
    )
    .body;
    assert_contains_all(&body, &["# LLM Notes", "knowledge accumulates"]);
    assert_contains_none(&body, &["Inspired by this", "rerankers", "team of five"]);
}

#[test]
fn arxiv_abstract_page_yields_the_abstract() {
    let body = clip_fixture("arxiv_abstract", "https://arxiv.org/abs/2501.00001").body;
    assert_contains_all(
        &body,
        &[
            "# Title:Sparse Mixtures for Long Context",
            "[Jane Doe](https://arxiv.org/a/doe_j_1)",
            "> Abstract:We study sparse mixtures of experts",
        ],
    );
    assert_contains_none(&body, &["arXivLabs", "View PDF"]);
}

#[test]
fn redirect_target_links_resolve_against_the_final_url() {
    let body = clip_fixture("redirect_target", "https://opsweekly.example/2026/cron").body;
    assert_contains_all(
        &body,
        &[
            "# The quiet return of the cron job",
            "[field notes](https://opsweekly.example/2026/notes/cron.html)",
        ],
    );
}

#[test]
fn script_only_page_is_a_clear_no_content_error() {
    let result = clip(&fixture("script_only"), &meta("https://app.example/"));
    assert_eq!(result, Err(ClipError::NoContent));
    assert_eq!(
        ClipError::NoContent.to_string(),
        "no article content found in the page"
    );
}

#[test]
fn empty_input_is_no_content() {
    assert_eq!(
        clip("", &meta("https://example.com/")),
        Err(ClipError::NoContent)
    );
}

#[test]
fn old_table_layout_page_keeps_its_paragraphs() {
    let clipped = clip_fixture("old_table_layout_2015", "http://lisp.example/macros.html");
    assert_eq!(
        clipped.body,
        "March 2015\n\nMacros are programs that write programs, and in Lisp they are ordinary functions that run at compile time, which is why they feel so natural.\n\nMost languages make you choose between power and readability. Lisp lets you build the readability yourself, one macro at a time, with care.\n\n**Thanks** to the readers of [earlier drafts](http://lisp.example/drafts.html).\n"
    );
    assert_contains_none(&clipped.frontmatter, &["author: \""]);
}

#[test]
fn clipping_is_deterministic() {
    let first = clip_fixture("article", "https://example.com/blog/ownership");
    let second = clip_fixture("article", "https://example.com/blog/ownership");
    assert_eq!(first, second);
}

#[test]
fn content_hash_is_sha256_of_the_body_and_pinned() {
    let clipped = clip_fixture("old_table_layout_2015", "http://lisp.example/macros.html");
    assert_eq!(
        clipped.content_hash,
        "044996169a849f7aa420acd99957c863d6b99479bafbfdb0beef8d6646544124"
    );
    assert!(clipped
        .frontmatter
        .contains(&format!("content_hash: {}\n", clipped.content_hash)));
}

#[test]
fn the_same_page_saved_twice_hashes_the_same() {
    // Raindrop ids 1902093857 and 1900852003 are one article saved twice:
    // the body hash is what dedupes them; the frontmatter differs.
    let html = fixture("article");
    let mut first = meta("https://example.com/blog/ownership");
    first.key = Some(ItemKey::raindrop(1902093857));
    let mut second = meta("https://example.com/blog/ownership?utm_source=feed");
    second.key = Some(ItemKey::raindrop(1900852003));
    second.fetch_path = FetchPath::Wayback;
    let a = clip(&html, &first).expect("first");
    let b = clip(&html, &second).expect("second");
    assert_eq!(a.content_hash, b.content_hash);
    assert_ne!(a.frontmatter, b.frontmatter);
    assert!(b.frontmatter.contains("fetch_path: wayback\n"));
}

#[test]
fn markdown_joins_frontmatter_and_body() {
    let clipped = clip_fixture("redirect_target", "https://opsweekly.example/2026/cron");
    assert_eq!(
        clipped.markdown(),
        format!("{}\n{}", clipped.frontmatter, clipped.body)
    );
    assert!(clipped.markdown().contains("---\n\n# The quiet return"));
}

#[test]
fn frontmatter_names_the_source_and_keeps_raindrop_id_for_raindrop_only() {
    let html = fixture("article");
    let mut reddit = meta("https://example.com/blog/ownership");
    reddit.key = Some(ItemKey::new(SourceKind::Reddit, "t3_abc").expect("key"));
    let fm = clip(&html, &reddit).expect("reddit").frontmatter;
    assert!(
        fm.contains("source_kind: reddit\nsource_id: \"t3_abc\"\nraindrop_id:\n"),
        "{fm}"
    );

    let mut unkeyed = meta("https://example.com/blog/ownership");
    unkeyed.key = None;
    let fm = clip(&html, &unkeyed).expect("unkeyed").frontmatter;
    assert!(
        fm.contains("source_kind:\nsource_id:\nraindrop_id:\n"),
        "{fm}"
    );
}

#[test]
fn home_link_and_job_banner_are_dropped_1903167596() {
    let body = clip_fixture(
        "printable_job_banner",
        "https://brennenputh.me/blog/printable-websites/",
    )
    .body;
    assert!(
        body.starts_with("## Websites Should Be Printable\n\n2026-10-24\n\nI read"),
        "{body}"
    );
    assert_contains_all(
        &body,
        &["### Making Things Printable", "```\n@media print {"],
    );
    assert_contains_none(&body, &["Home", "looking for work", "Email me"]);
}

#[test]
fn preferred_source_line_is_dropped_1908342527() {
    let body = clip_fixture(
        "preferred_source",
        "https://www.marktechpost.com/2026/11/meet-leann/",
    )
    .body;
    assert_contains_all(
        &body,
        &[
            "LEANN is a vector index",
            "latency low enough for a laptop.",
        ],
    );
    assert_contains_none(
        &body,
        &[
            "preferred source",
            "google.com/preferences",
            "Google preferred",
        ],
    );
}

#[test]
fn author_box_footer_is_dropped_1902093857() {
    let body = clip_fixture(
        "infoq_author_box",
        "https://www.infoq.com/news/2026/10/google-argon-optimizes-adk/",
    )
    .body;
    assert!(body.ends_with("those copies compound.\n"), "{body}");
    assert_contains_none(&body, &["About the Author", "Sergio", "Show more"]);
}

#[test]
fn code_in_list_items_stays_fenced_1912448825() {
    let body = clip_fixture(
        "github_list_code",
        "https://github.com/example/ontology-kit",
    )
    .body;
    assert_contains_all(
        &body,
        &[
            "1. Install the package:\n    ```\n    pip install ontology-kit\n    ontology-kit --version\n    ```\n",
            "2. Point it at your documents:\n    ```\n    ontology-kit build ./docs \\\n        --out ontology.ttl\n    ```\n",
        ],
    );
}

#[test]
fn landing_copy_is_kept_but_flagged_thin_1903071288() {
    let clipped = clip_fixture("thin_landing", "https://plurilog.example/");
    assert_eq!(clipped.quality, Quality::Thin);
    assert!(clipped.frontmatter.contains("\nquality: thin\n"));
    assert!(clipped.body.contains("One chat, every model."));
}

#[test]
fn a_feed_date_after_the_bookmark_is_not_published_1911036731() {
    // The feed shows the day it is fetched; the bookmark is older.
    let mut feed = meta("https://lacuna.example/");
    feed.clipped = NaiveDate::from_ymd_opt(2026, 12, 1).expect("date");
    let clipped = clip(&fixture("daily_feed"), &feed).expect("clips");
    assert!(
        clipped.frontmatter.contains("\npublished:\n"),
        "{}",
        clipped.frontmatter
    );
    assert!(clipped.frontmatter.contains("\nclipped: 2026-12-01\n"));
}

#[test]
fn bloated_highlights_are_capped_and_marked_1683537766() {
    let gist = "knowledge accumulates in the wiki as the model reads ".repeat(170);
    let mut bloated = meta("https://gist.github.com/example/abc123");
    bloated.highlights = vec![gist; 4];
    let clipped = clip(&fixture("gist_with_comments"), &bloated).expect("clips");
    let highlights = clipped
        .frontmatter
        .split("highlights:\n")
        .nth(1)
        .and_then(|rest| rest.split("fetch_path:").next())
        .expect("highlights block");
    let words = highlights.split_whitespace().filter(|w| *w != "-").count();
    assert!(words <= 310, "{words} words kept:\n{highlights}");
    // Each is cut to 100 words; the fourth no longer fits the total.
    assert_eq!(highlights.lines().count(), 3, "{highlights}");
    assert!(
        highlights.lines().all(|h| h.ends_with("[…]\"")),
        "{highlights}"
    );
}
