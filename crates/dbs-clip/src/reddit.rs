//! Reddit thread renderer (design §3.1 of
//! `docs/design/knowledge-pipeline-reddit-youtube.md`, Mill Board #1664).
//!
//! Pure, like [`crate::clip`]: a thread already fetched and validated by
//! the pipeline goes in, a note with frontmatter comes out. The renderer
//! owns the selection rules, so they hold whatever the API returned:
//!
//! * A saved **post**: the post, then its top [`TOP_COMMENTS`] top-level
//!   comments by score, each with its best [`REPLIES_PER_COMMENT`]
//!   replies.
//! * A saved **comment**: the post as context, the comment's ancestors
//!   from the top down, the comment, and its top [`COMMENT_REPLIES`]
//!   replies.
//!
//! Deleted and removed comments, and AutoModerator's, are left out of
//! the selections; an ancestor is kept whatever it holds, because the
//! chain is the saved comment's context.

use std::fmt::Write as _;

use chrono::NaiveDate;

use crate::frontmatter::{list, quote, scalar};
use crate::{sha256_hex, Clipped, Quality, Url};

/// Top-level comments kept under a saved post.
pub const TOP_COMMENTS: usize = 10;
/// Replies kept under each of those comments.
pub const REPLIES_PER_COMMENT: usize = 2;
/// Replies kept under a saved comment.
pub const COMMENT_REPLIES: usize = 5;

/// The post a thread belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Post {
    /// Fullname, `t3_…`.
    pub id: String,
    /// With its prefix, `r/rust`.
    pub subreddit: String,
    pub author: String,
    pub title: String,
    pub score: i64,
    pub created: Option<NaiveDate>,
    pub permalink: Url,
    /// Where a link post points; `None` for a self post.
    pub link: Option<Url>,
    pub flair: String,
    /// The self text, Reddit markdown; empty for a link post.
    pub selftext: String,
}

/// A comment and the replies the API returned under it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Comment {
    /// Fullname, `t1_…`.
    pub id: String,
    pub author: String,
    pub score: i64,
    pub created: Option<NaiveDate>,
    /// Reddit markdown.
    pub body: String,
    pub replies: Vec<Comment>,
}

/// What was saved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Focus {
    /// The post itself, with its top-level comments.
    Post { comments: Vec<Comment> },
    /// One comment: its ancestors from the top-level one down (their
    /// replies are not rendered), and the comment with its replies.
    Comment {
        ancestors: Vec<Comment>,
        comment: Comment,
        permalink: Url,
    },
}

/// A saved Reddit item with the thread around it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thread {
    pub post: Post,
    pub focus: Focus,
}

impl Thread {
    /// The saved item's fullname: the note's `source_id`.
    pub fn saved_id(&self) -> &str {
        match &self.focus {
            Focus::Post { .. } => &self.post.id,
            Focus::Comment { comment, .. } => &comment.id,
        }
    }
}

/// Renders `thread` as a note clipped on `clipped`.
pub fn render(thread: &Thread, clipped: NaiveDate) -> Clipped {
    let body = body(thread);
    let content_hash = sha256_hex(&body);
    let quality = Quality::of_body(&body);
    let title = title(thread);
    let frontmatter = frontmatter(thread, &title, clipped, &content_hash, quality);
    Clipped {
        title,
        frontmatter,
        body,
        content_hash,
        quality,
    }
}

fn title(thread: &Thread) -> String {
    match &thread.focus {
        Focus::Post { .. } => thread.post.title.clone(),
        Focus::Comment { comment, .. } => {
            format!("u/{} on \"{}\"", comment.author, thread.post.title)
        }
    }
}

fn frontmatter(
    thread: &Thread,
    title: &str,
    clipped: NaiveDate,
    content_hash: &str,
    quality: Quality,
) -> String {
    let post = &thread.post;
    let (kind, author, source, created, score) = match &thread.focus {
        Focus::Post { .. } => (
            "post",
            &post.author,
            &post.permalink,
            post.created,
            post.score,
        ),
        Focus::Comment {
            comment, permalink, ..
        } => (
            "comment",
            &comment.author,
            permalink,
            comment.created,
            comment.score,
        ),
    };
    let mut out = String::from("---\n");
    scalar(&mut out, "category", &quote("[[Clippings]]"));
    scalar(&mut out, "author", &quote(&format!("[[u/{author}]]")));
    scalar(&mut out, "title", &quote(title));
    scalar(&mut out, "source", &quote(source.as_str()));
    scalar(&mut out, "clipped", &clipped.to_string());
    scalar(&mut out, "published", &date(created));
    list(&mut out, "tags", &tags(post));
    scalar(&mut out, "source_kind", "reddit");
    scalar(&mut out, "source_id", &quote(thread.saved_id()));
    // Reddit's saved listing carries no save time.
    scalar(&mut out, "saved", "");
    scalar(&mut out, "subreddit", &quote(&post.subreddit));
    scalar(&mut out, "reddit_kind", kind);
    scalar(&mut out, "score", &score.to_string());
    scalar(&mut out, "flair", &quote(&post.flair));
    scalar(
        &mut out,
        "link",
        &quote(post.link.as_ref().map(Url::as_str).unwrap_or_default()),
    );
    scalar(&mut out, "content_hash", content_hash);
    scalar(&mut out, "quality", quality.as_str());
    out.push_str("---\n");
    out
}

/// `reddit` and the subreddit's name.
fn tags(post: &Post) -> Vec<String> {
    let name = post.subreddit.trim_start_matches("r/");
    let mut tags = vec!["reddit".to_string()];
    if !name.is_empty() && name != "reddit" {
        tags.push(name.to_string());
    }
    tags
}

fn body(thread: &Thread) -> String {
    let mut out = String::new();
    match &thread.focus {
        Focus::Post { comments } => {
            post_section(&mut out, &thread.post, None);
            let top = best(comments, TOP_COMMENTS);
            if !top.is_empty() {
                out.push_str("## Top comments\n\n");
            }
            for comment in top {
                comment_block(&mut out, comment, "###", "");
                for reply in best(&comment.replies, REPLIES_PER_COMMENT) {
                    comment_block(&mut out, reply, "####", "↳ ");
                }
            }
        }
        Focus::Comment {
            ancestors, comment, ..
        } => {
            post_section(&mut out, &thread.post, Some("## Post: "));
            out.push_str("## Thread\n\n");
            for ancestor in ancestors {
                comment_block(&mut out, ancestor, "###", "");
            }
            comment_block(&mut out, comment, "###", "★ ");
            for reply in best(&comment.replies, COMMENT_REPLIES) {
                comment_block(&mut out, reply, "####", "↳ ");
            }
        }
    }
    out.trim_end().to_string() + "\n"
}

/// The byline, the post's title as a heading when `heading` is given
/// (the post is context for a saved comment), and its text.
fn post_section(out: &mut String, post: &Post, heading: Option<&str>) {
    if let Some(prefix) = heading {
        let _ = writeln!(out, "{prefix}{}\n", post.title);
    }
    let mut byline = vec![
        format!("**{}**", post.subreddit),
        format!("u/{}", post.author),
    ];
    if let Some(day) = post.created {
        byline.push(day.to_string());
    }
    byline.push(points(post.score));
    if let Some(link) = &post.link {
        byline.push(format!("[link]({link})"));
    }
    let _ = writeln!(out, "{}\n", byline.join(" · "));
    let text = post.selftext.trim();
    if !text.is_empty() {
        let _ = writeln!(out, "{text}\n");
    }
}

fn comment_block(out: &mut String, comment: &Comment, heading: &str, mark: &str) {
    let _ = writeln!(
        out,
        "{heading} {mark}u/{} · {}\n",
        comment.author,
        points(comment.score)
    );
    let text = comment.body.trim();
    if !text.is_empty() {
        let _ = writeln!(out, "{text}\n");
    }
}

fn points(score: i64) -> String {
    if score == 1 {
        return "1 point".to_string();
    }
    format!("{score} points")
}

fn date(day: Option<NaiveDate>) -> String {
    day.map(|d| d.to_string()).unwrap_or_default()
}

/// The `n` highest-scoring comments worth showing, in score order (ties
/// keep the API's order).
fn best(comments: &[Comment], n: usize) -> Vec<&Comment> {
    let mut kept: Vec<&Comment> = comments.iter().filter(|c| worth_showing(c)).collect();
    kept.sort_by_key(|c| std::cmp::Reverse(c.score));
    kept.truncate(n);
    kept
}

fn worth_showing(comment: &Comment) -> bool {
    let body = comment.body.trim();
    !matches!(body, "" | "[deleted]" | "[removed]") && comment.author != "AutoModerator"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn comment(id: &str, score: i64, replies: Vec<Comment>) -> Comment {
        Comment {
            id: id.to_string(),
            author: format!("user_{id}"),
            score,
            created: None,
            body: format!("body of {id}"),
            replies,
        }
    }

    fn post() -> Post {
        Post {
            id: "t3_p".to_string(),
            subreddit: "r/rust".to_string(),
            author: "op".to_string(),
            title: "A \"quoted\" title".to_string(),
            score: 1,
            created: NaiveDate::from_ymd_opt(2026, 11, 30),
            permalink: Url::parse("https://www.reddit.com/r/rust/comments/p/x/").expect("url"),
            link: None,
            flair: String::new(),
            selftext: "Self text.".to_string(),
        }
    }

    #[test]
    fn best_skips_unshowable_comments_and_keeps_score_order() {
        let mut deleted = comment("d", 99, vec![]);
        deleted.body = "[deleted]".to_string();
        let mut bot = comment("b", 98, vec![]);
        bot.author = "AutoModerator".to_string();
        let comments = vec![
            comment("a", 1, vec![]),
            deleted,
            bot,
            comment("c", 5, vec![]),
            comment("e", 5, vec![]),
        ];
        let ids: Vec<&str> = best(&comments, 2).iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["c", "e"]);
    }

    #[test]
    fn a_saved_post_keeps_ten_comments_with_two_replies_each() {
        let comments = (0..12)
            .map(|i| {
                let replies = (0..3)
                    .map(|r| comment(&format!("r{i}_{r}"), r, vec![]))
                    .collect();
                comment(&format!("c{i}"), i, replies)
            })
            .collect();
        let thread = Thread {
            post: post(),
            focus: Focus::Post { comments },
        };
        let note = render(&thread, NaiveDate::from_ymd_opt(2026, 12, 2).expect("date"));
        assert_eq!(note.body.matches("\n### ").count(), TOP_COMMENTS);
        assert_eq!(
            note.body.matches("#### ↳").count(),
            TOP_COMMENTS * REPLIES_PER_COMMENT
        );
        assert!(note.body.contains("### u/user_c11 · 11 points"));
        assert!(!note.body.contains("u/user_c1 ·"), "lowest scores dropped");
        assert!(note.body.contains("u/user_r11_2"));
        assert!(!note.body.contains("u/user_r11_0"), "worst reply dropped");
        assert!(note
            .frontmatter
            .contains("title: \"A \\\"quoted\\\" title\"\n"));
        assert_eq!(note.content_hash, sha256_hex(&note.body));
    }

    #[test]
    fn one_point_is_singular() {
        assert_eq!(points(1), "1 point");
        assert_eq!(points(-3), "-3 points");
    }
}
