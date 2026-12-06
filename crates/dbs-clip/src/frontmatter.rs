//! YAML frontmatter: url2obs's keys first, then the pipeline's.
//!
//! url2obs wrote values unquoted, so a title holding `: ` or `#` broke
//! the YAML. Every string here is double-quoted and escaped, and tags are
//! a YAML list (Obsidian's form) instead of url2obs's space-joined string.
//!
//! Highlights are capped: one Raindrop bookmark in batch 1 (#1660)
//! carried about 1.5k words of highlights that repeated the page.

use std::fmt::Write as _;

use crate::metadata::PageMeta;
use crate::{ItemKey, Quality, SourceMeta};

/// Words kept from one highlight.
const MAX_HIGHLIGHT_WORDS: usize = 100;
/// Words kept across all highlights.
const MAX_HIGHLIGHTS_WORDS: usize = 300;
/// Ends a highlight that was shortened, or the last one kept when later
/// highlights were dropped.
const CUT_MARK: &str = "[…]";

pub(crate) fn render(
    title: &str,
    page: &PageMeta,
    meta: &SourceMeta,
    content_hash: &str,
    quality: Quality,
) -> String {
    let author = if page.author.is_empty() {
        String::new()
    } else {
        format!("[[{}]]", page.author)
    };
    let mut out = String::from("---\n");
    scalar(&mut out, "category", &quote("[[Clippings]]"));
    scalar(&mut out, "author", &quote(&author));
    scalar(&mut out, "title", &quote(title));
    scalar(&mut out, "description", &quote(&page.description));
    scalar(&mut out, "source", &quote(meta.source.as_str()));
    scalar(&mut out, "clipped", &meta.clipped.to_string());
    scalar(
        &mut out,
        "published",
        &page.published.map(|d| d.to_string()).unwrap_or_default(),
    );
    list(&mut out, "tags", &merge_tags(&meta.tags, &page.keywords));
    let key = meta.key.as_ref();
    scalar(
        &mut out,
        "source_kind",
        key.map(|k| k.source().as_str()).unwrap_or_default(),
    );
    scalar(
        &mut out,
        "source_id",
        &quote(key.map(ItemKey::id).unwrap_or_default()),
    );
    scalar(
        &mut out,
        "raindrop_id",
        &key.and_then(ItemKey::raindrop_id)
            .map(|id| id.to_string())
            .unwrap_or_default(),
    );
    scalar(
        &mut out,
        "saved",
        &meta.saved.map(|d| d.to_string()).unwrap_or_default(),
    );
    list(&mut out, "highlights", &cap_highlights(&meta.highlights));
    scalar(&mut out, "fetch_path", meta.fetch_path.as_str());
    scalar(&mut out, "content_hash", content_hash);
    scalar(&mut out, "quality", quality.as_str());
    out.push_str("---\n");
    out
}

/// Highlights in order, each at most [`MAX_HIGHLIGHT_WORDS`] words and
/// all together at most [`MAX_HIGHLIGHTS_WORDS`]. A shortened highlight
/// ends in [`CUT_MARK`]; when later ones are dropped, so does the last
/// one kept. Highlights that fit are kept verbatim.
pub(crate) fn cap_highlights(highlights: &[String]) -> Vec<String> {
    let mut budget = MAX_HIGHLIGHTS_WORDS;
    let mut kept = Vec::new();
    for highlight in highlights {
        if budget == 0 {
            mark_cut(&mut kept);
            break;
        }
        let words: Vec<&str> = highlight.split_whitespace().collect();
        let keep = words.len().min(MAX_HIGHLIGHT_WORDS).min(budget);
        budget -= keep;
        if keep == words.len() {
            kept.push(highlight.clone());
            continue;
        }
        kept.push(format!("{} {CUT_MARK}", words[..keep].join(" ")));
    }
    kept
}

fn mark_cut(kept: &mut [String]) {
    let Some(last) = kept.last_mut() else {
        return;
    };
    if !last.ends_with(CUT_MARK) {
        last.push(' ');
        last.push_str(CUT_MARK);
    }
}

/// Bookmark tags first, then page keywords; trimmed, first spelling of
/// each (case-insensitively) kept.
pub(crate) fn merge_tags(bookmark: &[String], keywords: &[String]) -> Vec<String> {
    let mut seen = Vec::<String>::new();
    let mut tags = Vec::new();
    for tag in bookmark.iter().chain(keywords).map(|t| t.trim()) {
        let key = tag.to_lowercase();
        if tag.is_empty() || seen.contains(&key) {
            continue;
        }
        seen.push(key);
        tags.push(tag.to_string());
    }
    tags
}

/// `key: value`, or a bare `key:` (YAML null) when the value is empty.
pub(crate) fn scalar(out: &mut String, key: &str, value: &str) {
    if value.is_empty() {
        let _ = writeln!(out, "{key}:");
        return;
    }
    let _ = writeln!(out, "{key}: {value}");
}

pub(crate) fn list(out: &mut String, key: &str, items: &[String]) {
    if items.is_empty() {
        let _ = writeln!(out, "{key}: []");
        return;
    }
    let _ = writeln!(out, "{key}:");
    for item in items {
        let _ = writeln!(out, "  - {}", quote(item));
    }
}

/// A YAML double-quoted scalar; empty input stays empty (null).
pub(crate) fn quote(value: &str) -> String {
    if value.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_escapes_yaml_specials() {
        assert_eq!(quote("a: \"b\" # c\\d\n"), r#""a: \"b\" # c\\d\n""#);
        assert_eq!(quote("\u{7}"), r#""\u0007""#);
        assert_eq!(quote(""), "");
    }

    fn words(n: usize) -> String {
        vec!["w"; n].join(" ")
    }

    #[test]
    fn short_highlights_are_kept_verbatim() {
        let kept = vec!["  key  line ".to_string(), String::new()];
        assert_eq!(cap_highlights(&kept), kept);
    }

    #[test]
    fn a_long_highlight_is_cut_and_marked() {
        let capped = cap_highlights(&[words(MAX_HIGHLIGHT_WORDS + 1)]);
        assert_eq!(
            capped,
            [format!("{} {CUT_MARK}", words(MAX_HIGHLIGHT_WORDS))]
        );
    }

    #[test]
    fn the_total_is_capped_and_dropped_highlights_are_marked() {
        let many = vec![words(MAX_HIGHLIGHT_WORDS); 5];
        let capped = cap_highlights(&many);
        assert_eq!(capped.len(), MAX_HIGHLIGHTS_WORDS / MAX_HIGHLIGHT_WORDS);
        assert_eq!(capped[..2], many[..2]);
        assert_eq!(
            capped[2],
            format!("{} {CUT_MARK}", words(MAX_HIGHLIGHT_WORDS))
        );
        let total: usize = capped.iter().map(|h| h.split_whitespace().count()).sum();
        assert_eq!(total, MAX_HIGHLIGHTS_WORDS + 1);
    }

    #[test]
    fn exactly_the_budget_is_not_marked() {
        let exact = vec![words(MAX_HIGHLIGHT_WORDS); 3];
        assert_eq!(cap_highlights(&exact), exact);
    }

    #[test]
    fn tags_merge_bookmark_first_without_case_duplicates() {
        let bookmark = vec!["Rust".to_string(), " ".to_string()];
        let keywords = vec!["rust".to_string(), "html".to_string()];
        assert_eq!(merge_tags(&bookmark, &keywords), ["Rust", "html"]);
    }
}
