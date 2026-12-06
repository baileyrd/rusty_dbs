//! Merges a duplicate's annotations into a note already written (#1684).
//!
//! An item that settles as a duplicate of another note is never written,
//! so what its saver added (tags, highlights) would be lost. They go into
//! the surviving note's frontmatter instead. The body, and so the content
//! hash, stay as they are.

use std::ops::Range;

use crate::frontmatter::{cap_highlights, list, merge_tags};

const FENCE: &str = "---\n";
const ITEM: &str = "  - ";

/// `markdown` with `tags` and `highlights` merged into its frontmatter.
///
/// The note's own entries come first, then new ones: tags compared
/// without case, highlights capped as when a note is written. A list the
/// note lacks is added at the end of its frontmatter.
///
/// `None` when nothing would change, or when the frontmatter is missing
/// or holds a list this crate could not have written: a note that cannot
/// be read safely is left alone rather than rewritten.
pub fn annotate(markdown: &str, tags: &[String], highlights: &[String]) -> Option<String> {
    let rest = markdown.strip_prefix(FENCE)?;
    let close = rest.find("\n---\n")? + 1;
    let (head, after) = rest.split_at(close);
    let body = &after[FENCE.len()..];
    let mut lines: Vec<String> = head.lines().map(str::to_string).collect();
    let tags_changed = merge_list(&mut lines, "tags", |old| merge_tags(old, tags))?;
    let highlights_changed = merge_list(&mut lines, "highlights", |old| {
        merge_highlights(old, highlights)
    })?;
    if !tags_changed && !highlights_changed {
        return None;
    }
    Some(format!("{FENCE}{}\n{FENCE}{body}", lines.join("\n")))
}

/// Replaces (or appends) the list `key` with `merge` of its entries.
/// `Some(changed)`, or `None` when the list cannot be read.
fn merge_list(
    lines: &mut Vec<String>,
    key: &str,
    merge: impl FnOnce(&[String]) -> Vec<String>,
) -> Option<bool> {
    let found = find_list(lines, key)?;
    let (range, old) = found.unwrap_or((lines.len()..lines.len(), Vec::new()));
    let new = merge(&old);
    if new == old {
        return Some(false);
    }
    let mut rendered = String::new();
    list(&mut rendered, key, &new);
    lines.splice(range, rendered.lines().map(str::to_string));
    Some(true)
}

/// The lines and entries of the list `key`: `Some(None)` when there is
/// none, `None` when it is not a list of quoted strings.
fn find_list(lines: &[String], key: &str) -> Option<Option<(Range<usize>, Vec<String>)>> {
    let Some(start) = lines
        .iter()
        .position(|l| l.split_once(':').is_some_and(|(k, _)| k == key))
    else {
        return Some(None);
    };
    let value = lines[start][key.len() + 1..].trim();
    if value == "[]" {
        return Some(Some((start..start + 1, Vec::new())));
    }
    if !value.is_empty() {
        return None;
    }
    let mut entries = Vec::new();
    let mut end = start + 1;
    while let Some(item) = lines.get(end).and_then(|l| l.strip_prefix(ITEM)) {
        entries.push(unquote(item)?);
        end += 1;
    }
    Some(Some((start..end, entries)))
}

/// The note's highlights, then each new one it does not hold yet (as
/// given or as capped), all capped together.
fn merge_highlights(old: &[String], new: &[String]) -> Vec<String> {
    let mut all = old.to_vec();
    for highlight in new {
        let capped = cap_highlights(std::slice::from_ref(highlight));
        let held = all.contains(highlight) || capped.iter().any(|c| all.contains(c));
        if !held {
            all.push(highlight.clone());
        }
    }
    cap_highlights(&all)
}

/// Reads a value [`crate::frontmatter::quote`] wrote; empty stays empty.
fn unquote(value: &str) -> Option<String> {
    if value.is_empty() {
        return Some(String::new());
    }
    let inner = value.strip_prefix('"')?.strip_suffix('"')?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next()? {
            '"' => out.push('"'),
            '\\' => out.push('\\'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'u' => {
                let hex: String = chars.by_ref().take(4).collect();
                out.push(char::from_u32(u32::from_str_radix(&hex, 16).ok()?)?);
            }
            _ => return None,
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontmatter::quote;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    const NOTE: &str = "---\ntitle: \"T\"\ntags:\n  - \"rust\"\nsaved:\nhighlights: []\ncontent_hash: ab\n---\n\nBody\n---\nmore\n";

    #[test]
    fn merges_tags_and_highlights_and_keeps_the_body() {
        let merged =
            annotate(NOTE, &strings(&["Rust", "ops"]), &strings(&["a \"line\""])).expect("changed");
        assert_eq!(
            merged,
            "---\ntitle: \"T\"\ntags:\n  - \"rust\"\n  - \"ops\"\nsaved:\nhighlights:\n  - \"a \\\"line\\\"\"\ncontent_hash: ab\n---\n\nBody\n---\nmore\n"
        );
    }

    #[test]
    fn merging_again_changes_nothing() {
        let tags = strings(&["ops"]);
        let highlights = strings(&["x\ty", "é \u{1}"]);
        let once = annotate(NOTE, &tags, &highlights).expect("changed");
        assert_eq!(annotate(&once, &tags, &highlights), None);
        assert_eq!(annotate(NOTE, &strings(&["RUST"]), &[]), None);
    }

    #[test]
    fn adds_missing_lists_at_the_end_of_the_frontmatter() {
        let note = "---\ntitle: \"V\"\nquality: ok\n---\n\nBody\n";
        let merged = annotate(note, &strings(&["talks"]), &strings(&["hi"])).expect("changed");
        assert_eq!(
            merged,
            "---\ntitle: \"V\"\nquality: ok\ntags:\n  - \"talks\"\nhighlights:\n  - \"hi\"\n---\n\nBody\n"
        );
    }

    #[test]
    fn a_capped_highlight_is_not_added_twice() {
        let long = vec!["w"; 150].join(" ");
        let once = annotate(NOTE, &[], std::slice::from_ref(&long)).expect("changed");
        assert_eq!(annotate(&once, &[], &[long]), None);
    }

    #[test]
    fn unreadable_or_missing_frontmatter_is_left_alone() {
        let tags = strings(&["ops"]);
        assert_eq!(annotate("Body only\n", &tags, &[]), None);
        assert_eq!(annotate("---\ntags: rust\n---\nB", &tags, &[]), None);
        assert_eq!(annotate("---\ntags:\n  - rust\n---\nB", &tags, &[]), None);
    }

    #[test]
    fn unquote_reads_what_quote_writes() {
        for value in ["plain", "a \"q\" \\ b", "line\nbreak\r\t", "\u{7f}ctl"] {
            assert_eq!(unquote(&quote(value)).as_deref(), Some(value));
        }
        assert_eq!(unquote("\"bad \\x\""), None);
    }
}
