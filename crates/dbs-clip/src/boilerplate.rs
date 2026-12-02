//! Boilerplate inside the chosen article, found by its text or link
//! rather than its class (Mill Board #1660, batch 1).
//!
//! Class patterns ([`crate::patterns`]) catch boilerplate that sits
//! beside the article. Batch 1 found some that sits inside it, with no
//! telling class: a "← Home" link, a "looking for work" banner, an "Add
//! as a preferred source on Google" line, an "About the Author" box.
//! They are removed after the article is chosen, so they cannot change
//! which block wins, only what it renders.

use ego_tree::NodeId;
use scraper::ElementRef;
use url::Url;

use crate::article;
use crate::dom::Dom;

/// Lowercase phrases that mark a block as boilerplate.
const PHRASES: &[&str] = &[
    "looking for work",
    "preferred source on google",
    "about the author",
];

/// A block with at most this many characters of text is boilerplate
/// when it holds a phrase; longer ones are prose that mentions it.
const SHORT_BLOCK_CHARS: usize = 200;

/// Tags that can hold a whole boilerplate block.
const BLOCK_TAGS: &[&str] = &["p", "div", "section", "details", "aside", "li", "footer"];

/// Tags whose text titles the block they open.
const TITLE_TAGS: &[&str] = &["h1", "h2", "h3", "h4", "h5", "h6", "summary"];

/// Containers in which a lone link is navigation, not prose.
const CONTAINER_TAGS: &[&str] = &["div", "section", "main", "article", "header", "body", "nav"];

/// A link to the site's home with at most this many words is navigation.
const HOME_LINK_WORDS: usize = 3;

/// Google's "preferred source" opt-in, linked from news sites' articles.
const PREFERRED_SOURCE_URL: &str = "google.com/preferences/source";

/// Removes boilerplate under `roots`; the roots themselves and code stay.
pub(crate) fn remove(dom: &mut Dom, roots: &[NodeId], source: &Url) {
    let doomed = article::collect(dom, roots, |dom, el| {
        !roots.contains(&el.id()) && is_boilerplate(dom, el, source)
    });
    for id in doomed {
        dom.remove(id);
    }
}

fn is_boilerplate(dom: &Dom, el: ElementRef<'_>, source: &Url) -> bool {
    let name = el.value().name();
    if name == "a" {
        return is_preferred_source_link(el) || is_home_link(dom, el, source);
    }
    if !BLOCK_TAGS.contains(&name) {
        return false;
    }
    is_titled_by_phrase(dom, el) || is_short_phrase_block(dom, el)
}

/// A block whose first child is a heading or `<summary>` holding a
/// phrase: the banner or author box as a whole, however long.
fn is_titled_by_phrase(dom: &Dom, el: ElementRef<'_>) -> bool {
    dom.live_children(el)
        .next()
        .filter(|first| TITLE_TAGS.contains(&first.value().name()))
        .is_some_and(|title| has_phrase(&text_of(dom, title)))
}

fn is_short_phrase_block(dom: &Dom, el: ElementRef<'_>) -> bool {
    let text = text_of(dom, el);
    text.chars().count() <= SHORT_BLOCK_CHARS && has_phrase(&text)
}

fn is_preferred_source_link(a: ElementRef<'_>) -> bool {
    a.value()
        .attr("href")
        .is_some_and(|href| href.contains(PREFERRED_SOURCE_URL))
}

/// A short link to the site's home page that stands alone: its parent is
/// a container, or holds nothing but the link.
fn is_home_link(dom: &Dom, a: ElementRef<'_>, source: &Url) -> bool {
    let Some(target) = a.value().attr("href").and_then(|h| source.join(h).ok()) else {
        return false;
    };
    let is_home = target.host_str() == source.host_str() && target.path() == "/";
    let text = text_of(dom, a);
    let short = text.split_whitespace().count() <= HOME_LINK_WORDS;
    if !is_home || !short {
        return false;
    }
    let Some(parent) = a.parent().and_then(ElementRef::wrap) else {
        return false;
    };
    CONTAINER_TAGS.contains(&parent.value().name()) || text_of(dom, parent) == text
}

fn has_phrase(text: &str) -> bool {
    let text = text.to_lowercase();
    PHRASES.iter().any(|phrase| text.contains(phrase))
}

/// The live text under `el`, whitespace collapsed to single spaces.
fn text_of(dom: &Dom, el: ElementRef<'_>) -> String {
    let text: Vec<String> = el
        .descendants()
        .filter(|n| dom.is_live(*n))
        .filter_map(|n| n.value().as_text().map(|t| t.to_string()))
        .collect();
    text.concat()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use scraper::Selector;

    const PARA: &str = "<p>A paragraph long enough to vote, with a comma, and a full stop.</p>";

    /// Live ids under `#root` after removal.
    fn live_ids_after(body: &str) -> Vec<String> {
        let mut dom = Dom::parse_and_clean(&format!(
            "<html><body><div id=\"root\">{PARA}{body}</div></body></html>"
        ));
        let sel = Selector::parse("#root").expect("selector");
        let root = dom.doc.select(&sel).next().expect("root").id();
        let source = Url::parse("https://blog.example/posts/one/").expect("url");
        remove(&mut dom, &[root], &source);
        let root = dom.element(root).expect("root");
        dom.live_elements(root)
            .filter_map(|el| el.value().id().map(str::to_string))
            .collect()
    }

    #[test]
    fn a_lone_home_link_goes_but_one_in_prose_stays() {
        let live = live_ids_after(
            r#"<a id="home" href="/">← Home</a>
               <a id="other" href="https://other.example/">Home</a>
               <a id="post" href="/posts/">All posts</a>
               <p id="p">Back <a id="inline" href="https://blog.example/">home</a> soon.</p>
               <p id="lone"><a id="alone" href="/">Home</a></p>"#,
        );
        assert_eq!(live, ["root", "other", "post", "p", "inline", "lone"]);
    }

    #[test]
    fn a_details_banner_titled_by_a_phrase_goes_whole() {
        let live = live_ids_after(
            r#"<details id="job"><summary>I'm looking for work! (click to expand)</summary>
               <div><p>A long story about the kind of work I want, at length.</p></div></details>
               <details id="faq"><summary>FAQ</summary><p>Answers.</p></details>"#,
        );
        assert_eq!(live, ["root", "faq"]);
    }

    #[test]
    fn an_about_the_author_box_goes() {
        let live = live_ids_after(
            r#"<div id="box"><h2>About the Author</h2><h4><strong>Ada</strong></h4></div>"#,
        );
        assert_eq!(live, ["root"]);
    }

    #[test]
    fn short_phrase_lines_go_and_long_prose_stays() {
        let long = "This essay is about the author of a novel, and how ".repeat(5);
        let live = live_ids_after(&format!(
            r#"<p id="line">Add MarkTechPost as a preferred source on Google</p>
               <p id="img"><a href="https://www.google.com/preferences/source?q=x"><img alt="pref"></a></p>
               <p id="prose">{long}</p>"#
        ));
        assert_eq!(live, ["root", "img", "prose"]);
    }

    #[test]
    fn the_preferred_source_link_goes_even_without_text() {
        let mut dom = Dom::parse_and_clean(&format!(
            r#"<body><div id="root">{PARA}<p id="img"><a id="a" href="https://www.google.com/preferences/source?q=x"><img src="b.png"></a></p></div></body>"#
        ));
        let sel = Selector::parse("#root").expect("selector");
        let root = dom.doc.select(&sel).next().expect("root").id();
        remove(
            &mut dom,
            &[root],
            &Url::parse("https://news.example/").expect("url"),
        );
        let a = Selector::parse("#a").expect("selector");
        let link = dom.doc.select(&a).next().expect("link");
        assert!(!dom.is_live(*link));
    }

    #[test]
    fn the_root_is_never_removed() {
        let mut dom = Dom::parse_and_clean(
            r#"<body><div id="root"><p>I am looking for work.</p></div></body>"#,
        );
        let sel = Selector::parse("#root").expect("selector");
        let root = dom.doc.select(&sel).next().expect("root").id();
        remove(
            &mut dom,
            &[root],
            &Url::parse("https://a.example/").expect("url"),
        );
        let el = dom.element(root).expect("root");
        assert!(dom.is_live(*el));
    }
}
