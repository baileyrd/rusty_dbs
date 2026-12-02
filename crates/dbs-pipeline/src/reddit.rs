//! Reddit saved-items adapter (design §3.1 of
//! `docs/design/knowledge-pipeline-reddit-youtube.md`, Mill Board #1664).
//!
//! Acquisition is `dbs-connector-reddit`'s: its `acquire.py` walks the
//! saved feed in Nano's logged-in browser session, ends the walk at the
//! first save already in the ledger (`stop_at`), and fetches the thread
//! around each new one. This module validates that JSON at the boundary
//! (`record_from_child`, the backup's own mapping, reads every post and
//! comment) and hands the thread to the pure renderer
//! [`dbs_clip::reddit::render`].
//!
//! # Order, and why it matters
//!
//! The walk stops at the newest save already settled, so the settled
//! saves must always be the oldest ones walked. [`RedditSaved::newest`]
//! therefore returns the `n` saves just after the ledger's frontier,
//! oldest first, not the newest `n`: a run that is cut short (Ctrl-C,
//! `--newest` smaller than the backlog) leaves only newer saves behind,
//! and the next walk reaches them again.
//!
//! Two more rules keep the frontier from passing a save that was not
//! ingested:
//!
//! * A walk that ended neither at a known save nor at the end of the
//!   feed (a malformed page, `max_pages`) is refused as a whole: its
//!   oldest saves need not be the ones just after the frontier.
//! * A save whose thread could not be read for a reason that may pass
//!   (a malformed answer) holds the frontier: it and everything newer is
//!   left for the next run. A thread Reddit will not serve (404, or 403
//!   for a private subreddit) is rendered from the saved listing alone
//!   (the post or comment, no thread), so it settles like any save.
//!
//! A saved link post also yields its target page as a [`Body::Link`]
//! item keyed `<fullname>-link`, queued just before the thread so it is
//! always settled when the thread is, which the runner fetches, clips and
//! dedupes by URL against Raindrop like any bookmark. Reddit-hosted
//! targets (images, videos, galleries, crossposts) are the thread itself
//! and are not fetched.

use chrono::{DateTime, NaiveDate};
use dbs_clip::reddit::{self, Comment, Focus, Post, Thread};
use dbs_connector_reddit::{record_from_child, AcquireOutput, Walk};
use dbs_core::ConnectorError;
use serde_json::Value;
use url::Url;

use crate::ledger::Ledger;
use crate::source::{
    Body, Item, ItemKey, Link, Listing, Rejected, Source, SourceError, SourceKind,
};

/// Reddit listings stop near 1,000 items (PRAW's documented cap); a walk
/// this long that did not reach a known save may have lost older ones.
pub const LISTING_CAP_GUARD: usize = 990;

/// Settled saves a walk may stop at; several, so unsaving the newest
/// one does not send the walk through the whole feed.
pub const STOP_SET: usize = 25;

/// The fullnames a walk may stop at: the most recently settled thread
/// keys, not a link post's `-link` page.
pub fn stop_at(ledger: &Ledger) -> Vec<String> {
    ledger
        .recent_settled(SourceKind::Reddit, STOP_SET * 2)
        .iter()
        .map(ItemKey::id)
        .filter(|id| !id.contains('-'))
        .take(STOP_SET)
        .map(str::to_string)
        .collect()
}

/// The saved-items source over an acquisition function (in production
/// `dbs_connector_reddit::acquire_saved`, in tests a stub).
pub struct RedditSaved<A> {
    acquire: A,
    stop_at: Vec<String>,
    clipped: NaiveDate,
}

impl<A> RedditSaved<A>
where
    A: FnMut(&Walk) -> Result<AcquireOutput, ConnectorError>,
{
    /// `stop_at` holds fullnames already settled in the ledger, the most
    /// recent first; `clipped` dates the rendered notes.
    pub fn new(acquire: A, stop_at: Vec<String>, clipped: NaiveDate) -> Self {
        Self {
            acquire,
            stop_at,
            clipped,
        }
    }
}

impl<A> Source for RedditSaved<A>
where
    A: FnMut(&Walk) -> Result<AcquireOutput, ConnectorError>,
{
    /// Up to `n` saves made since the ledger's newest one, **oldest
    /// first** (see the module docs).
    fn newest(&mut self, n: usize) -> Result<Listing, SourceError> {
        let walk = Walk {
            stop_at: self.stop_at.clone(),
            threads: n,
        };
        let acquired = (self.acquire)(&walk).map_err(source_error)?;
        let walked = acquired.children.len();
        if !acquired.stopped && !acquired.complete {
            return Err(SourceError::Http(format!(
                "the Reddit walk ended after {walked} saves without reaching a save already \
                 ingested or the end of the feed; nothing was taken, so no save is skipped. \
                 Run again; if it repeats, the saved feed is answering malformed pages"
            )));
        }
        let take = walked.min(n);
        let mut listing = Listing::default();
        let mut taken = 0;
        for child in acquired.children[walked - take..].iter().rev() {
            match items_from(child, self.clipped) {
                Ok(items) => listing.items.extend(items),
                Err(rejected) if thread_gone(child) => listing.rejected.push(rejected),
                Err(rejected) => {
                    listing.warnings.push(format!(
                        "held at {}: it and newer saves are left for the next run",
                        rejected
                            .key
                            .as_ref()
                            .map_or("-".to_string(), ToString::to_string)
                    ));
                    listing.rejected.push(rejected);
                    break;
                }
            }
            taken += 1;
        }
        listing
            .warnings
            .extend(walk_warnings(&acquired, &self.stop_at, taken));
        Ok(listing)
    }

    /// Not built yet: fetching saves by id is R2's backlog import from
    /// Reddit's data export.
    fn by_ids(&mut self, ids: &[String]) -> Result<Listing, SourceError> {
        let rejected = ids
            .iter()
            .map(|id| Rejected {
                key: ItemKey::new(SourceKind::Reddit, id).ok(),
                reason: "Reddit saves by id come with the backlog import (R2), not built yet"
                    .to_string(),
            })
            .collect();
        Ok(Listing {
            rejected,
            ..Listing::default()
        })
    }
}

fn source_error(e: ConnectorError) -> SourceError {
    match e {
        ConnectorError::Auth(m) => SourceError::Auth(m),
        other => SourceError::Http(other.to_string()),
    }
}

/// Reddit will not serve this save's thread (`acquire.py` marks it), so
/// waiting for it would stop the walk for good.
fn thread_gone(child: &Value) -> bool {
    child.get("thread_gone").and_then(Value::as_bool) == Some(true)
}

/// What the caller should know about a complete or stopped walk: the
/// listing cap, and saves left for the next run.
fn walk_warnings(acquired: &AcquireOutput, stop_at: &[String], taken: usize) -> Vec<String> {
    let walked = acquired.children.len();
    let mut warnings = Vec::new();
    let past_cap = walked >= LISTING_CAP_GUARD && !acquired.stopped;
    if past_cap && !stop_at.is_empty() {
        warnings.push(format!(
            "{walked} new saves since the last run is near Reddit's ~1,000 listing cap; \
             saves older than the listing are only in Reddit's data export"
        ));
    }
    if taken < walked {
        warnings.push(format!(
            "{} newer saves are left for the next run",
            walked - taken
        ));
    }
    warnings
}

/// The items one saved child yields: its thread, and for a link post
/// the target page.
fn items_from(child: &Value, clipped: NaiveDate) -> Result<Vec<Item>, Rejected> {
    let name = child
        .pointer("/data/name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let key = ItemKey::new(SourceKind::Reddit, name).map_err(|e| Rejected {
        key: None,
        reason: e.to_string(),
    })?;
    let reject = |reason: String| Rejected {
        key: Some(key.clone()),
        reason,
    };
    let thread = match child.get("thread") {
        Some(raw) => parse_thread(child, raw).map_err(reject)?,
        None if thread_gone(child) => thread_from_saved(child).map_err(reject)?,
        None => {
            let error = child.get("thread_error").and_then(Value::as_str);
            return Err(reject(format!(
                "thread not fetched: {}",
                error.unwrap_or("no thread in the walk")
            )));
        }
    };
    // The target first: the runner takes items in order and finishes
    // every item it took, so whenever the thread is in the ledger (and
    // so a stop point) its target is too.
    let mut items = Vec::new();
    if let Some(link) = target_link(&thread) {
        let link_key = ItemKey::new(SourceKind::Reddit, &format!("{name}-link"))
            .map_err(|e| reject(e.to_string()))?;
        items.push(Item {
            key: link_key,
            saved: None,
            tags: tags(&thread.post),
            body: Body::Link(Link {
                url: link.clone(),
                title: thread.post.title.clone(),
                highlights: Vec::new(),
            }),
        });
    }
    items.push(Item {
        key,
        saved: None,
        tags: tags(&thread.post),
        body: Body::Document(reddit::render(&thread, clipped)),
    });
    Ok(items)
}

fn tags(post: &Post) -> Vec<String> {
    vec!["reddit".to_string(), post.subreddit.clone()]
}

/// A saved link post's target, unless Reddit hosts it.
fn target_link(thread: &Thread) -> Option<&Url> {
    if !matches!(thread.focus, Focus::Post { .. }) {
        return None;
    }
    thread.post.link.as_ref().filter(|url| !reddit_hosted(url))
}

fn reddit_hosted(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    ["reddit.com", "redd.it", "redditmedia.com"]
        .iter()
        .any(|domain| host == *domain || host.ends_with(&format!(".{domain}")))
}

/// Validates a fetched thread (Reddit's `[post listing, comment
/// listing]`) against the saved child it was fetched for.
pub fn parse_thread(saved: &Value, raw: &Value) -> Result<Thread, String> {
    let post_child = raw
        .pointer("/0/data/children/0")
        .ok_or("thread has no post")?;
    let post = parse_post(post_child)?;
    let listing = raw
        .pointer("/1/data/children")
        .filter(|children| children.is_array())
        .ok_or("thread has no comment listing")?;
    let comments = parse_comments(Some(listing));
    let name = saved
        .pointer("/data/name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if name.starts_with("t3_") {
        if name != post.id {
            return Err(format!("thread is for {}, not {name}", post.id));
        }
        return Ok(Thread {
            post,
            focus: Focus::Post { comments },
        });
    }
    let mut path = find_path(&comments, name)
        .ok_or_else(|| format!("saved comment {name} is not in its thread"))?;
    let comment = path.pop().ok_or("empty comment path")?;
    let saved_record = record_from_child(saved, "").ok_or("saved comment has no fullname")?;
    let permalink = url_field(&saved_record, "permalink")
        .ok_or_else(|| format!("saved comment {name} has no permalink"))?;
    Ok(Thread {
        post,
        focus: Focus::Comment {
            ancestors: path,
            comment,
            permalink,
        },
    })
}

/// The thread of a save Reddit will not serve (deleted, private
/// subreddit), built from the saved listing alone: the post, or the
/// comment with what the listing says of its post. No other comments.
fn thread_from_saved(saved: &Value) -> Result<Thread, String> {
    let record = record_from_child(saved, "").ok_or("save has no fullname")?;
    if text(&record, "item_type") == "post" {
        return Ok(Thread {
            post: parse_post(saved)?,
            focus: Focus::Post {
                comments: Vec::new(),
            },
        });
    }
    let comment = parse_comment(saved).ok_or("save is neither a post nor a comment")?;
    let data = saved.get("data").unwrap_or(&Value::Null);
    let post = Post {
        id: text(data, "link_id"),
        subreddit: text(&record, "subreddit"),
        author: text(data, "link_author"),
        title: text(data, "link_title"),
        score: 0,
        created: None,
        permalink: url_field(data, "link_permalink").ok_or("saved comment has no post link")?,
        link: None,
        flair: String::new(),
        selftext: String::new(),
    };
    let permalink = url_field(&record, "permalink").ok_or("saved comment has no permalink")?;
    Ok(Thread {
        post,
        focus: Focus::Comment {
            ancestors: Vec::new(),
            comment,
            permalink,
        },
    })
}

fn parse_post(child: &Value) -> Result<Post, String> {
    let record = record_from_child(child, "").ok_or("thread's post is not a post")?;
    if text(&record, "item_type") != "post" {
        return Err("thread's post is not a post".to_string());
    }
    Ok(Post {
        id: text(&record, "id"),
        subreddit: text(&record, "subreddit"),
        author: text(&record, "author"),
        title: text(&record, "title"),
        score: record.get("score").and_then(Value::as_i64).unwrap_or(0),
        created: date(&record),
        permalink: url_field(&record, "permalink").ok_or("post has no permalink")?,
        link: url_field(&record, "url"),
        flair: text(&record, "flair"),
        selftext: text(&record, "selftext"),
    })
}

/// The `t1` comments in a listing's `children`, with their replies;
/// "more" stubs and anything malformed are left out.
fn parse_comments(children: Option<&Value>) -> Vec<Comment> {
    let Some(children) = children.and_then(Value::as_array) else {
        return Vec::new();
    };
    children.iter().filter_map(parse_comment).collect()
}

fn parse_comment(child: &Value) -> Option<Comment> {
    let record = record_from_child(child, "")?;
    if text(&record, "item_type") != "comment" {
        return None;
    }
    Some(Comment {
        id: text(&record, "id"),
        author: text(&record, "author"),
        score: record.get("score").and_then(Value::as_i64).unwrap_or(0),
        created: date(&record),
        body: text(&record, "comment_body"),
        replies: parse_comments(child.pointer("/data/replies/data/children")),
    })
}

/// The chain from a top-level comment down to `id`, ancestors' replies
/// dropped; `None` when `id` is not in the tree.
fn find_path(comments: &[Comment], id: &str) -> Option<Vec<Comment>> {
    for comment in comments {
        if comment.id == id {
            return Some(vec![comment.clone()]);
        }
        if let Some(mut path) = find_path(&comment.replies, id) {
            let ancestor = Comment {
                replies: Vec::new(),
                ..comment.clone()
            };
            path.insert(0, ancestor);
            return Some(path);
        }
    }
    None
}

fn text(record: &Value, key: &str) -> String {
    record
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn url_field(record: &Value, key: &str) -> Option<Url> {
    record
        .get(key)
        .and_then(Value::as_str)
        .and_then(|u| Url::parse(u).ok())
        .filter(|u| matches!(u.scheme(), "http" | "https"))
}

fn date(record: &Value) -> Option<NaiveDate> {
    record
        .get("created_utc")
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.date_naive())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn comment(id: &str, replies: Vec<Comment>) -> Comment {
        Comment {
            id: id.to_string(),
            author: "a".to_string(),
            score: 1,
            created: None,
            body: "b".to_string(),
            replies,
        }
    }

    #[test]
    fn find_path_returns_the_chain_without_the_ancestors_other_replies() {
        let tree = vec![
            comment("t1_x", vec![]),
            comment(
                "t1_top",
                vec![
                    comment("t1_side", vec![]),
                    comment(
                        "t1_mid",
                        vec![comment("t1_me", vec![comment("t1_reply", vec![])])],
                    ),
                ],
            ),
        ];
        let path = find_path(&tree, "t1_me").expect("found");
        let ids: Vec<&str> = path.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["t1_top", "t1_mid", "t1_me"]);
        assert!(path[0].replies.is_empty() && path[1].replies.is_empty());
        assert_eq!(
            path[2].replies.len(),
            1,
            "the saved comment keeps its replies"
        );
        assert!(find_path(&tree, "t1_none").is_none());
    }

    #[test]
    fn reddit_hosted_targets_are_not_fetched() {
        for (url, hosted) in [
            ("https://i.redd.it/abc.png", true),
            ("https://v.redd.it/abc", true),
            ("https://www.reddit.com/gallery/abc", true),
            ("https://reddit.com/r/x/comments/abc/", true),
            ("https://notreddit.com/a", false),
            ("https://example.com/post", false),
        ] {
            assert_eq!(
                reddit_hosted(&Url::parse(url).expect("url")),
                hosted,
                "{url}"
            );
        }
    }

    fn acquired(n: usize, complete: bool, stopped: bool) -> AcquireOutput {
        AcquireOutput {
            account: "me".to_string(),
            children: vec![Value::Null; n],
            complete,
            stopped,
        }
    }

    #[test]
    fn warnings_name_the_cap_and_what_was_left() {
        let known = vec!["t3_k".to_string()];
        assert!(walk_warnings(&acquired(3, false, true), &known, 3).is_empty());
        assert!(walk_warnings(&acquired(3, true, false), &[], 3).is_empty());
        let cap = walk_warnings(&acquired(LISTING_CAP_GUARD, true, false), &known, 5);
        assert!(cap[0].contains("listing cap"), "{cap:?}");
        assert!(cap[1].contains("985 newer saves"), "{cap:?}");
    }
}
