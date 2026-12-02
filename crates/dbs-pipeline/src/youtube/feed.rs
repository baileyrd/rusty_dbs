//! Subscriptions (#1668): channel ids, the transcript allowlist, and
//! each channel's upload feed (`feeds/videos.xml?channel_id=…`, the
//! latest 15 uploads, no Data API quota).

use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;

use chrono::{DateTime, NaiveDate};
use dbs_clip::youtube::VideoId;

const ATOM: &str = "http://www.w3.org/2005/Atom";
const YT: &str = "http://www.youtube.com/xml/schemas/2015";
const MEDIA: &str = "http://search.yahoo.com/mrss/";

/// A channel id: `UC` and 22 ASCII letters, digits, `_` or `-`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChannelId(String);

impl ChannelId {
    /// The id, if `text` is shaped like a YouTube channel id.
    pub fn parse(text: &str) -> Option<ChannelId> {
        let rest = text.strip_prefix("UC")?;
        let valid = rest.len() == 22
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        valid.then(|| ChannelId(text.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Channels whose uploads get transcripts; every other subscription is
/// recorded as metadata only (Nano's 2(a), 2026-12-01).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Allowlist(BTreeSet<ChannelId>);

impl Allowlist {
    /// Parses one channel id per line; `#` starts a comment, blank lines
    /// are ignored. Every line is checked, so a typo fails the load
    /// instead of quietly dropping a channel's transcripts.
    ///
    /// # Errors
    /// Each line that is not a channel id, by line number.
    pub fn parse(text: &str) -> Result<Allowlist, String> {
        let mut ids = BTreeSet::new();
        let mut bad = Vec::new();
        for (n, line) in text.lines().enumerate() {
            let entry = line.split('#').next().unwrap_or_default().trim();
            if entry.is_empty() {
                continue;
            }
            match ChannelId::parse(entry) {
                Some(id) => {
                    ids.insert(id);
                }
                None => bad.push(format!("line {}: {entry:?} is not a channel id", n + 1)),
            }
        }
        if !bad.is_empty() {
            return Err(bad.join("; "));
        }
        Ok(Allowlist(ids))
    }

    /// Reads and parses an allowlist file.
    ///
    /// # Errors
    /// The file cannot be read, or a line is not a channel id.
    pub fn load(path: &Path) -> Result<Allowlist, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Allowlist::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn contains(&self, id: &ChannelId) -> bool {
        self.0.contains(id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &ChannelId> {
        self.0.iter()
    }
}

/// One upload from a channel's feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedEntry {
    pub id: VideoId,
    pub channel_id: ChannelId,
    pub channel: String,
    pub title: String,
    pub published: Option<NaiveDate>,
    pub description: String,
}

/// A parsed upload feed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Feed {
    /// Newest first, as served.
    pub entries: Vec<FeedEntry>,
    /// Entries without a valid video and channel id, by their `<id>`.
    pub invalid: Vec<String>,
}

/// Parses a channel's Atom upload feed.
///
/// # Errors
/// The text is not XML.
pub fn parse_feed(xml: &str) -> Result<Feed, String> {
    let doc = roxmltree::Document::parse(xml).map_err(|e| format!("invalid feed: {e}"))?;
    let mut feed = Feed::default();
    for node in doc
        .root_element()
        .children()
        .filter(|n| n.has_tag_name((ATOM, "entry")))
    {
        match feed_entry(&node) {
            Some(entry) => feed.entries.push(entry),
            None => feed.invalid.push(child_text(&node, ATOM, "id")),
        }
    }
    Ok(feed)
}

fn child_text(node: &roxmltree::Node<'_, '_>, ns: &str, name: &str) -> String {
    node.descendants()
        .find(|n| n.has_tag_name((ns, name)))
        .and_then(|n| n.text())
        .map(str::trim)
        .unwrap_or_default()
        .to_string()
}

fn feed_entry(entry: &roxmltree::Node<'_, '_>) -> Option<FeedEntry> {
    let text = |ns: &str, name: &str| child_text(entry, ns, name);
    let author = entry.children().find(|n| n.has_tag_name((ATOM, "author")));
    let channel = author
        .and_then(|a| a.children().find(|n| n.has_tag_name((ATOM, "name"))))
        .and_then(|n| n.text())
        .unwrap_or_default();
    let published = DateTime::parse_from_rfc3339(&text(ATOM, "published"))
        .ok()
        .map(|d| d.date_naive());
    Some(FeedEntry {
        id: VideoId::parse(&text(YT, "videoId"))?,
        channel_id: ChannelId::parse(&text(YT, "channelId"))?,
        channel: channel.trim().to_string(),
        title: text(ATOM, "title"),
        published,
        description: text(MEDIA, "description"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_ids_are_validated() {
        assert!(ChannelId::parse("UCabcdefghijklmnopqrstuv").is_some());
        assert!(ChannelId::parse("UCabcdefghijklmnopqrstu").is_none());
        assert!(ChannelId::parse("XXabcdefghijklmnopqrstuv").is_none());
        assert!(ChannelId::parse("UCabcdefghijklmnopqrst/v").is_none());
    }

    #[test]
    fn allowlist_reads_ids_and_comments() {
        let list = Allowlist::parse(
            "# transcripts\nUCabcdefghijklmnopqrstuv  # Ops Talks\n\n  UC0123456789012345678901\n",
        )
        .expect("valid");
        let ids: Vec<&str> = list.iter().map(ChannelId::as_str).collect();
        assert_eq!(
            ids,
            ["UC0123456789012345678901", "UCabcdefghijklmnopqrstuv"]
        );
    }

    #[test]
    fn allowlist_names_every_bad_line() {
        let err = Allowlist::parse("UCabcdefghijklmnopqrstuv\n@opstalks\nUCshort\n").unwrap_err();
        assert_eq!(
            err,
            "line 2: \"@opstalks\" is not a channel id; line 3: \"UCshort\" is not a channel id"
        );
    }

    #[test]
    fn parses_a_channel_feed_fixture() {
        let xml = include_str!("../../tests/fixtures/channel_feed.xml");
        let feed = parse_feed(xml).expect("feed");
        assert_eq!(feed.invalid, ["yt:video:broken"]);
        let first = &feed.entries[0];
        assert_eq!(first.id.as_str(), "sub0000new1");
        assert_eq!(first.channel_id.as_str(), "UCabcdefghijklmnopqrstuv");
        assert_eq!(first.channel, "Ops Talks");
        assert_eq!(first.title, "Cron & friends");
        assert_eq!(first.published, NaiveDate::from_ymd_opt(2026, 11, 30));
        assert_eq!(
            first.description,
            "Scheduling, the boring way.\nLinks below."
        );
        let ids: Vec<&str> = feed.entries.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, ["sub0000new1", "liked000001"]);
        assert_eq!(feed.entries[1].description, "");
    }

    #[test]
    fn a_feed_that_is_not_xml_is_an_error() {
        assert!(parse_feed("<feed").is_err());
    }
}
