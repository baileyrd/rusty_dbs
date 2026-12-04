//! X (Twitter) post renderer (Mill Board #1670).
//!
//! An x.com status page is an empty JS shell, so [`crate::clip`] finds no
//! article in it, and Raindrop's copy and Wayback hold the same shell.
//! X's public oEmbed endpoint (`publish.x.com/oembed`, no credentials)
//! answers with the post as a `<blockquote class="twitter-tweet">`; the
//! pipeline fetches that and this module renders it.
//!
//! Pure, like [`crate::clip`]. A post is the whole content, so a short
//! one is kept and flagged [`crate::Quality::Thin`], never refused; only a
//! post with no text at all is [`ClipError::NoContent`].
//!
//! oEmbed cuts a long post ("note tweet") with `…`; the note keeps what
//! oEmbed gave.

use chrono::NaiveDate;
use scraper::{ElementRef, Selector};
use url::Url;

use crate::dom::Dom;
use crate::metadata::{collapse_whitespace, PageMeta};
use crate::{frontmatter, markdown, plausible_published, sha256_hex};
use crate::{ClipError, Clipped, Quality, SourceMeta};

/// Characters of the post kept in the note title.
const TITLE_CHARS: usize = 80;

/// What X's oEmbed endpoint returned for one post.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Post {
    /// The author's display name, `author_name`.
    pub author: String,
    /// The embed markup, `html`: a blockquote holding the post's `<p>`,
    /// then `&mdash; Name (@handle)` and a link whose text is the date.
    pub html: String,
}

/// The post an x.com or twitter.com status link names, as
/// `<scheme>://<host>/<user>/status/<id>`: share parameters (`s`, `t`)
/// and trailing parts (`/photo/1`) dropped. `None` for any other link.
pub fn status_url(url: &Url) -> Option<Url> {
    let host = url.host_str()?;
    let bare = host.strip_prefix("www.").unwrap_or(host);
    let bare = bare.strip_prefix("mobile.").unwrap_or(bare);
    if bare != "x.com" && bare != "twitter.com" {
        return None;
    }
    let segments: Vec<&str> = url.path_segments()?.collect();
    let [user, "status", id, ..] = segments.as_slice() else {
        return None;
    };
    if user.is_empty() || id.is_empty() || !id.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Url::parse(&format!("{}://{host}/{user}/status/{id}", url.scheme())).ok()
}

/// Renders `post` as a note; `meta.source` is the bookmarked link.
///
/// # Errors
/// [`ClipError::NoContent`] when the embed holds no post text.
pub fn render(post: &Post, meta: &SourceMeta) -> Result<Clipped, ClipError> {
    let dom = Dom::parse(&post.html);
    let quote = select_first(&dom, "blockquote").ok_or(ClipError::NoContent)?;
    let text = select_in(quote, "p").ok_or(ClipError::NoContent)?;
    let body = markdown::render(&dom, &[text.id()], &meta.source);
    if body.is_empty() {
        return Err(ClipError::NoContent);
    }
    let page = PageMeta {
        author: post.author.trim().to_string(),
        title: String::new(),
        description: String::new(),
        published: plausible_published(posted_on(quote), meta),
        keywords: Vec::new(),
    };
    let title = title(&page.author, &text);
    let content_hash = sha256_hex(&body);
    let quality = Quality::of_body(&body);
    let frontmatter = frontmatter::render(&title, &page, meta, &content_hash, quality);
    Ok(Clipped {
        title,
        frontmatter,
        body,
        content_hash,
        quality,
    })
}

/// `Name on X: "first words…"`, the form X gives its own pages.
fn title(author: &str, text: &ElementRef<'_>) -> String {
    // Text nodes joined with a space: a `<br>` between lines is a break.
    let words = collapse_whitespace(&text.text().collect::<Vec<_>>().join(" "));
    let mut short: String = words.chars().take(TITLE_CHARS).collect();
    if words.chars().count() > TITLE_CHARS {
        short.push('…');
    }
    let author = if author.is_empty() { "Post" } else { author };
    format!("{author} on X: \"{short}\"")
}

/// The date link after the post: its text reads like `October 31, 2026`.
fn posted_on(quote: ElementRef<'_>) -> Option<NaiveDate> {
    let link = quote
        .children()
        .filter_map(ElementRef::wrap)
        .filter(|el| el.value().name() == "a")
        .last()?;
    let text = collapse_whitespace(&link.text().collect::<String>());
    NaiveDate::parse_from_str(&text, "%B %d, %Y").ok()
}

fn select_first<'a>(dom: &'a Dom, selector: &str) -> Option<ElementRef<'a>> {
    let parsed = Selector::parse(selector).ok()?;
    dom.doc.select(&parsed).next()
}

fn select_in<'a>(el: ElementRef<'a>, selector: &str) -> Option<ElementRef<'a>> {
    let parsed = Selector::parse(selector).ok()?;
    el.select(&parsed).next()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FetchPath, ItemKey};

    const EMBED: &str = r#"<blockquote class="twitter-tweet" data-dnt="true"><p lang="en" dir="ltr">Give your coding agents a task board you can actually follow.<br><br>Kanzo is a local kanban board. <a href="https://t.co/HhuruQk51T">pic.twitter.com/HhuruQk51T</a></p>&mdash; Dan Kornas (@DanKornas) <a href="https://x.com/DanKornas/status/2116646648952783046?ref_src=twsrc%5Etfw">October 31, 2026</a></blockquote>

"#;

    fn meta() -> SourceMeta {
        SourceMeta {
            source: Url::parse("https://share.google/abc").expect("url"),
            clipped: NaiveDate::from_ymd_opt(2026, 12, 4).expect("date"),
            fetch_path: FetchPath::XOembed,
            key: Some(ItemKey::raindrop(1911641090)),
            saved: NaiveDate::from_ymd_opt(2026, 11, 1),
            title: Some("Bookmark".into()),
            tags: vec!["agents".into()],
            highlights: vec![],
        }
    }

    fn post(html: &str) -> Post {
        Post {
            author: "Dan Kornas".into(),
            html: html.into(),
        }
    }

    #[test]
    fn renders_the_post_text_author_and_date() {
        let clipped = render(&post(EMBED), &meta()).expect("clipped");
        assert!(clipped
            .body
            .contains("Give your coding agents a task board"));
        assert!(clipped.body.contains("Kanzo is a local kanban board."));
        assert!(!clipped.body.contains("October 31"), "{}", clipped.body);
        assert_eq!(
            clipped.title,
            "Dan Kornas on X: \"Give your coding agents a task board you can actually follow. Kanzo is a local k…\""
        );
        let fm = &clipped.frontmatter;
        assert!(fm.contains("author: \"[[Dan Kornas]]\""), "{fm}");
        assert!(fm.contains("published: 2026-10-31"), "{fm}");
        assert!(fm.contains("fetch_path: x_oembed"), "{fm}");
        assert!(fm.contains("raindrop_id: 1911641090"), "{fm}");
        assert!(fm.contains("source: \"https://share.google/abc\""), "{fm}");
    }

    #[test]
    fn a_short_post_is_kept_as_thin() {
        let clipped = render(
            &post("<blockquote><p>gm</p>&mdash; A</blockquote>"),
            &meta(),
        )
        .expect("kept");
        assert_eq!(clipped.body, "gm\n");
        assert_eq!(clipped.quality, Quality::Thin);
    }

    #[test]
    fn an_embed_without_post_text_is_no_content() {
        assert_eq!(render(&post(""), &meta()), Err(ClipError::NoContent));
        assert_eq!(
            render(&post("<blockquote><p> </p></blockquote>"), &meta()),
            Err(ClipError::NoContent)
        );
    }

    #[test]
    fn a_date_after_the_bookmark_is_dropped() {
        let mut early = meta();
        early.saved = NaiveDate::from_ymd_opt(2026, 10, 1);
        let clipped = render(&post(EMBED), &early).expect("clipped");
        assert!(clipped.frontmatter.contains("published:\n"));
    }

    #[test]
    fn status_urls_are_recognised_and_trimmed() {
        let yes = [
            (
                "https://x.com/DanKornas/status/2116646648952783046",
                "https://x.com/DanKornas/status/2116646648952783046",
            ),
            (
                "https://twitter.com/a/status/1?s=20",
                "https://twitter.com/a/status/1",
            ),
            (
                "https://mobile.twitter.com/a/status/1/photo/1",
                "https://mobile.twitter.com/a/status/1",
            ),
            (
                "https://www.x.com/a/status/1#m",
                "https://www.x.com/a/status/1",
            ),
        ];
        let no = [
            "https://x.com/DanKornas",
            "https://x.com/a/status/abc",
            "https://notx.com/a/status/1",
            "https://example.com/a/status/1",
        ];
        for (url, post) in yes {
            let got = status_url(&Url::parse(url).expect("url"));
            assert_eq!(got.as_ref().map(Url::as_str), Some(post), "{url}");
        }
        for url in no {
            assert_eq!(status_url(&Url::parse(url).expect("url")), None, "{url}");
        }
    }
}
