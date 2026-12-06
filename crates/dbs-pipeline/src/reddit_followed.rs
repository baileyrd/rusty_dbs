//! Followed subreddits (Mill Board #1666; Nano's 1(a), 2026-12-01): each
//! subscribed subreddit's top [`PER_SUBREDDIT`] posts of the week, run
//! weekly, rendered with the same thread shape as a saved post.
//!
//! A followed thread is keyed `<fullname>-top`, apart from the post's own
//! key, because it is kept only [`crate::retention::RAW_TTL_DAYS`] days
//! while a save is kept forever: saving the post later writes the save's
//! own note and promotes the followed one (see [`crate::retention`]). The
//! suffix also keeps followed threads out of the saves a walk skips.
//!
//! A followed link post's target page is not fetched (the note keeps it
//! in `link:`): only saves bring in outside pages.

use std::collections::HashSet;

use chrono::NaiveDate;
use dbs_clip::reddit;
use dbs_connector_reddit::{AcquireOutput, Request};
use dbs_core::ConnectorError;
use serde_json::Value;

use crate::ledger::Ledger;
use crate::reddit::{is_fullname, parse_thread};
use crate::source::{Body, Item, ItemKey, Listing, Rejected, SourceError, SourceKind};

/// Posts taken from each subreddit's week.
pub const PER_SUBREDDIT: usize = 5;
/// What a followed thread's key adds to the post's fullname.
pub const SUFFIX: &str = "-top";

/// The key of the followed thread of post `fullname`.
pub fn followed_key(fullname: &str) -> Result<ItemKey, String> {
    if !fullname.starts_with("t3_") || !is_fullname(fullname) {
        return Err(format!("not a post fullname: {fullname:?}"));
    }
    ItemKey::new(SourceKind::Reddit, &format!("{fullname}{SUFFIX}")).map_err(|e| e.to_string())
}

/// The post's fullname, for a followed thread's key; `None` for any other key.
pub fn followed_post(key: &ItemKey) -> Option<&str> {
    if key.source() != SourceKind::Reddit {
        return None;
    }
    key.id()
        .strip_suffix(SUFFIX)
        .filter(|post| is_fullname(post))
}

/// Posts not to fetch again: every settled save, and every post already
/// followed (settled or expired).
pub fn known_posts(ledger: &Ledger) -> Vec<String> {
    ledger
        .recent_settled(SourceKind::Reddit, usize::MAX)
        .iter()
        .filter_map(|key| followed_post(key).or(Some(key.id()).filter(|id| is_fullname(id))))
        .map(str::to_string)
        .collect()
}

/// This week's followed threads: asks the acquisition for each
/// subscribed subreddit's top posts, then [`select_weekly`].
pub fn weekly<A>(
    acquire: &mut A,
    known: Vec<String>,
    clipped: NaiveDate,
) -> Result<Listing, SourceError>
where
    A: FnMut(&Request) -> Result<AcquireOutput, ConnectorError>,
{
    let request = Request::Followed {
        per_subreddit: PER_SUBREDDIT,
        skip: known.clone(),
    };
    let acquired = acquire(&request).map_err(|e| match e {
        ConnectorError::Auth(m) => SourceError::Auth(m),
        other => SourceError::Http(other.to_string()),
    })?;
    let known: HashSet<String> = known.into_iter().collect();
    let mut listing = select_weekly(&acquired.children, &known, PER_SUBREDDIT, clipped);
    listing.warnings.insert(
        0,
        format!("{} subscribed subreddits listed", acquired.subreddits.len()),
    );
    if let Some(why) = &acquired.stopped {
        listing.warnings.push(format!("stopped early: {why}"));
    }
    Ok(listing)
}

/// The week's selection, validated at the boundary whatever the
/// acquisition returned: posts only, at most `per_subreddit` from each
/// subreddit in listing order (Reddit's top-of-week order), each post
/// once, none already `known`, each with its thread.
pub fn select_weekly(
    children: &[Value],
    known: &HashSet<String>,
    per_subreddit: usize,
    clipped: NaiveDate,
) -> Listing {
    let mut listing = Listing::default();
    let mut taken: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut seen: HashSet<String> = HashSet::new();
    for child in children {
        let name = child
            .pointer("/data/name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let subreddit = ["/data/subreddit_name_prefixed", "/data/subreddit"]
            .iter()
            .find_map(|p| child.pointer(p).and_then(Value::as_str))
            .unwrap_or_default()
            .trim_start_matches("r/")
            .to_ascii_lowercase();
        if known.contains(name) || !seen.insert(name.to_string()) {
            continue;
        }
        let key = match followed_key(name) {
            Ok(key) => key,
            Err(reason) => {
                listing.rejected.push(Rejected { key: None, reason });
                continue;
            }
        };
        let count = taken.entry(subreddit).or_insert(0);
        if *count >= per_subreddit {
            continue;
        }
        match followed_item(child, key, clipped) {
            Ok(item) => {
                *count += 1;
                listing.items.push(item);
            }
            Err(rejected) => listing.rejected.push(rejected),
        }
    }
    listing
}

fn followed_item(child: &Value, key: ItemKey, clipped: NaiveDate) -> Result<Item, Rejected> {
    let reject = |reason: String| Rejected {
        key: Some(key.clone()),
        reason,
    };
    let raw = child.get("thread").ok_or_else(|| {
        let error = child.get("thread_error").and_then(Value::as_str);
        reject(format!(
            "thread not fetched: {}",
            error.unwrap_or("no thread")
        ))
    })?;
    let thread = parse_thread(child, raw).map_err(reject)?;
    Ok(Item {
        key,
        saved: None,
        tags: vec![
            "reddit".to_string(),
            thread.post.subreddit.clone(),
            "followed".to_string(),
        ],
        highlights: Vec::new(),
        body: Body::Document(reddit::render(&thread, clipped)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn followed_keys_wrap_post_fullnames_only() {
        let key = followed_key("t3_abc").expect("a post");
        assert_eq!(key.to_string(), "reddit/t3_abc-top");
        assert_eq!(followed_post(&key), Some("t3_abc"));
        assert!(followed_key("t1_abc").is_err());
        assert!(followed_key("t3_ABC").is_err());
        let saved: ItemKey = "reddit/t3_abc".parse().expect("key");
        let link: ItemKey = "reddit/t3_abc-link".parse().expect("key");
        assert_eq!(followed_post(&saved), None);
        assert_eq!(followed_post(&link), None);
    }

    #[test]
    fn known_posts_are_saves_and_followed_posts_but_not_link_pages() {
        let line = |key: &str, status: &str| {
            format!(r#"{{"key":"{key}","status":"{status}","at":"2026-12-02T08:00:00Z"}}"#)
        };
        let text = [
            line("reddit/t3_saved", "done"),
            line("reddit/t3_saved-link", "done"),
            line("reddit/t3_f-top", "done"),
            line("reddit/t3_old-top", "expired"),
            line("reddit/t3_failed", "failed"),
            line("raindrop/1", "done"),
        ]
        .join("\n");
        let dir = std::env::temp_dir().join(format!("dbs-followed-known-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("ledger.jsonl");
        std::fs::write(&path, text).expect("write");
        let (ledger, _) = Ledger::read_only(&path).expect("ledger");
        let mut known = known_posts(&ledger);
        known.sort();
        assert_eq!(known, ["t3_f", "t3_old", "t3_saved"]);
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }
}
