//! Clip core for the knowledge pipeline (Mill Board #1306, parent #763):
//! HTML in, Obsidian-style markdown with YAML frontmatter out.
//!
//! A Rust port of url2obs's extractor (baileyrd/url2obs@9d47b33,
//! `src/content_extractor.py`): `MetadataExtractor` ([`metadata`]),
//! `HtmlCleaner` ([`dom`]), `ContentScorer` ([`score`]) and
//! `ContentFormatter` ([`article`]). url2obs kept the article as HTML; the
//! markdown walk ([`markdown`]) is new.
//!
//! [`clip`] is pure: no I/O, no clock (the clip date is an input), and
//! deterministic, so the same page and metadata always give the same
//! bytes and the same [`Clipped::content_hash`].
//!
//! # Differences from url2obs
//!
//! The port keeps url2obs's patterns, thresholds and order of passes.
//! Each change below fixes a wrong pick seen on a real page:
//!
//! * Blocks with their own text and no block children vote like `<p>`,
//!   and boilerplate class names cost as much as content ones earn
//!   (Mozilla Readability's rules; arXiv abstracts, gists, old pages).
//! * Code is recognised by tag or class, not id (gist comment ids).
//! * The final cleanup never removes the chosen article root, and the
//!   document root is never a candidate.
//! * Frontmatter strings are quoted YAML and tags are a list; heading
//!   permalinks (`#`, `¶`) and `data:` images are dropped.
//!
//! [`youtube`] renders a video and its captions (#1667); it shares the
//! frontmatter helpers and content hash with [`clip`]. [`annotate`] adds
//! a duplicate's tags and highlights to the note it duplicates (#1684).
//!
//! # Batch 1 fixes (Mill Board #1660)
//!
//! * Boilerplate that sits inside the article (a home link, a job-search
//!   banner, a "preferred source" line, an author box) is removed after
//!   the article is chosen ([`boilerplate`]).
//! * Highlights are capped, with the cut marked `[…]`.
//! * Code blocks inside list items stay fenced.
//! * A body under [`THIN_WORD_FLOOR`] words is flagged [`Quality::Thin`].
//! * A `published` date later than the bookmark (or the clip) is dropped:
//!   it is a feed or "today" date, not when the page was published.
//!
//! # Other renderers
//!
//! Sources that already hold their content skip the HTML path and use a
//! pure renderer of their own: [`reddit::render`] (Mill Board #1664).
//! An x.com post, whose page is a JS shell, renders from X's oEmbed
//! answer with [`x::render`] (#1670).

mod annotate;
mod article;
mod boilerplate;
mod dom;
mod frontmatter;
mod key;
mod markdown;
mod metadata;
mod patterns;
pub mod reddit;
mod score;
pub mod x;
pub mod youtube;

use std::fmt;

use chrono::NaiveDate;
use sha2::{Digest, Sha256};

pub use annotate::annotate;
pub use key::{ItemKey, KeyError, SourceKind};
pub use url::Url;

/// How the page's HTML was obtained; recorded in the frontmatter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FetchPath {
    /// The live page.
    Live,
    /// Raindrop's stored copy of the page.
    RaindropCache,
    /// A Wayback Machine snapshot.
    Wayback,
    /// X's oEmbed answer for an x.com status, rendered by [`x::render`].
    XOembed,
}

impl FetchPath {
    /// The frontmatter and ledger spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            FetchPath::Live => "live",
            FetchPath::RaindropCache => "raindrop_cache",
            FetchPath::Wayback => "wayback",
            FetchPath::XOembed => "x_oembed",
        }
    }
}

impl fmt::Display for FetchPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What the pipeline knows about a page besides its HTML.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceMeta {
    /// The bookmarked URL: the base for relative links, and `source:`.
    pub source: Url,
    /// The clip date (`clipped:`), passed in so clipping stays pure.
    pub clipped: NaiveDate,
    /// How the HTML was fetched.
    pub fetch_path: FetchPath,
    /// The saved item this page is for, if any: `source_kind` and
    /// `source_id` in the frontmatter, and `raindrop_id` for Raindrop.
    pub key: Option<ItemKey>,
    /// When the bookmark was saved.
    pub saved: Option<NaiveDate>,
    /// The bookmark's own title, used when the page has no `<title>`.
    pub title: Option<String>,
    /// The bookmark's tags; page keywords are appended after them.
    pub tags: Vec<String>,
    /// Highlights made on the bookmark, verbatim.
    pub highlights: Vec<String>,
}

/// Bodies with fewer words than this are flagged [`Quality::Thin`].
pub const THIN_WORD_FLOOR: usize = 150;

/// How much a clipped body is worth keeping; recorded as `quality:`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Quality {
    /// At least [`THIN_WORD_FLOOR`] words.
    Ok,
    /// Fewer words than [`THIN_WORD_FLOOR`]: landing copy, a stub, a
    /// teaser. Kept, not failed, so a reviewer decides.
    Thin,
}

impl Quality {
    /// The frontmatter spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Quality::Ok => "ok",
            Quality::Thin => "thin",
        }
    }

    /// The quality of a markdown body, by its word count.
    pub fn of_body(body: &str) -> Self {
        if word_count(body) < THIN_WORD_FLOOR {
            return Quality::Thin;
        }
        Quality::Ok
    }
}

/// Words in a markdown body: whitespace-separated runs holding a letter
/// or digit, so list markers, fences and `#`s do not count.
fn word_count(body: &str) -> usize {
    body.split_whitespace()
        .filter(|w| w.chars().any(char::is_alphanumeric))
        .count()
}

/// A clipped page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Clipped {
    /// The page title (or the bookmark title when the page has none).
    pub title: String,
    /// The YAML frontmatter, including its `---` fences.
    pub frontmatter: String,
    /// The article as markdown.
    pub body: String,
    /// Lowercase hex SHA-256 of [`Clipped::body`]; also in the frontmatter.
    pub content_hash: String,
    /// Whether the body is long enough to be an article; also in the
    /// frontmatter.
    pub quality: Quality,
}

impl Clipped {
    /// The whole note: frontmatter, a blank line, then the body.
    pub fn markdown(&self) -> String {
        format!("{}\n{}", self.frontmatter, self.body)
    }
}

/// Why a page could not be clipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClipError {
    /// No article was found: no paragraph scored (a script-rendered
    /// page, an empty document) or the article rendered to nothing.
    NoContent,
}

impl fmt::Display for ClipError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClipError::NoContent => f.write_str("no article content found in the page"),
        }
    }
}

impl std::error::Error for ClipError {}

/// Clips `html` to markdown with frontmatter.
///
/// # Errors
/// [`ClipError::NoContent`] when the page has no extractable article.
pub fn clip(html: &str, meta: &SourceMeta) -> Result<Clipped, ClipError> {
    let mut dom = dom::Dom::parse_and_clean(html);
    let mut page = metadata::extract(&dom.doc);
    page.published = plausible_published(page.published, meta);
    let scores = score::score_paragraphs(&dom);
    let roots = article::select_roots(&dom, &scores).ok_or(ClipError::NoContent)?;
    article::final_clean(&mut dom, &roots);
    boilerplate::remove(&mut dom, &roots, &meta.source);
    let body = markdown::render(&dom, &roots, &meta.source);
    if body.is_empty() {
        return Err(ClipError::NoContent);
    }
    let content_hash = sha256_hex(&body);
    let quality = Quality::of_body(&body);
    let title = choose_title(&page.title, meta.title.as_deref());
    let frontmatter = frontmatter::render(&title, &page, meta, &content_hash, quality);
    Ok(Clipped {
        title,
        frontmatter,
        body,
        content_hash,
        quality,
    })
}

/// A page cannot be published after it was bookmarked or clipped. A
/// later date is the page's "today" (a daily feed, a live clock), so it
/// is dropped rather than recorded as when the page was published.
fn plausible_published(published: Option<NaiveDate>, meta: &SourceMeta) -> Option<NaiveDate> {
    let latest = meta
        .saved
        .map_or(meta.clipped, |saved| saved.min(meta.clipped));
    published.filter(|date| *date <= latest)
}

fn choose_title(page_title: &str, bookmark_title: Option<&str>) -> String {
    if !page_title.is_empty() {
        return page_title.to_string();
    }
    bookmark_title
        .map(metadata::collapse_whitespace)
        .unwrap_or_default()
}

fn sha256_hex(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_falls_back_to_the_bookmark() {
        assert_eq!(choose_title("Page", Some("Bookmark")), "Page");
        assert_eq!(choose_title("", Some(" Book  mark ")), "Book mark");
        assert_eq!(choose_title("", None), "");
    }

    #[test]
    fn quality_is_thin_below_the_word_floor() {
        let words = |n: usize| vec!["word"; n].join(" ");
        assert_eq!(Quality::of_body(&words(THIN_WORD_FLOOR - 1)), Quality::Thin);
        assert_eq!(Quality::of_body(&words(THIN_WORD_FLOOR)), Quality::Ok);
        assert_eq!(Quality::of_body(""), Quality::Thin);
    }

    #[test]
    fn markdown_syntax_is_not_counted_as_words() {
        assert_eq!(
            word_count("## Title\n\n- one\n- two\n\n```\nx = 1\n```\n> - ---"),
            5
        );
    }

    #[test]
    fn published_after_the_bookmark_or_clip_is_dropped() {
        let day = |d: u32| NaiveDate::from_ymd_opt(2026, 11, d);
        let meta = |saved: Option<NaiveDate>| SourceMeta {
            source: Url::parse("https://example.com/").expect("url"),
            clipped: day(30).expect("date"),
            fetch_path: FetchPath::Live,
            key: None,
            saved,
            title: None,
            tags: vec![],
            highlights: vec![],
        };
        assert_eq!(plausible_published(day(20), &meta(day(20))), day(20));
        assert_eq!(plausible_published(day(21), &meta(day(20))), None);
        assert_eq!(plausible_published(day(30), &meta(None)), day(30));
        assert_eq!(plausible_published(None, &meta(day(20))), None);
    }

    #[test]
    fn sha256_of_empty_is_the_known_digest() {
        assert_eq!(
            sha256_hex(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }
}
