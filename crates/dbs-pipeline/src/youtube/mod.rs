//! YouTube source (design §3.2 of
//! `docs/design/knowledge-pipeline-reddit-youtube.md`): Liked and Watch
//! Later (#1667) and, optionally, subscriptions (#1668), as one note per
//! video id rendered by `dbs_clip::youtube`.
//!
//! * Lists come from `dbs-connector-youtube`'s flat extraction with the
//!   user's cookies; uploads of subscribed channels from each channel's
//!   upload feed. No Data API, no Takeout, no speech-to-text.
//! * A video found in several lists is one item whose `lists:` names
//!   them all.
//! * Videos the ledger has already settled are left out before any
//!   per-video call, so a daily run costs one flat extraction per list,
//!   one feed per channel, and two yt-dlp calls per new video.
//! * Captions: a manual track in the video's language, else the
//!   original-language auto track; never a translated one. A video with
//!   neither is written with `transcript: none` and recorded as an
//!   incomplete skip (`no_captions`), so a later run retries it.
//! * Subscriptions: uploads of allowlisted channels go the same way;
//!   every other upload is written once as a metadata-only note
//!   (`distill: false`, an incomplete skip `metadata_only`), and gets
//!   its transcript later if it turns up in Liked or Watch Later.

mod feed;
mod ytdlp;

use chrono::NaiveDate;
use dbs_clip::youtube::{
    parse_json3, render, with_bookmark, Bookmark, Captions, Transcript, Video, VideoId,
};
use dbs_connector_youtube::{YouTubeConnector, LIKED, WATCH_LATER};
use dbs_core::ManagedHttpClient;
use serde_json::Value;
use url::Url;

pub use feed::{parse_feed, Allowlist, ChannelId, Feed, FeedEntry};
pub use ytdlp::{choose_track, video_from_info, Cookies, Track, YtDlp};

use crate::ledger::Ledger;
use crate::source::{Body, Item, Listing, Rejected, Source, SourceError};

/// The `lists:` label of a subscription upload.
pub const SUBSCRIPTIONS: &str = "subscriptions";
/// The channels the account subscribes to, for a flat extraction.
const CHANNELS_FEED: &str = "https://www.youtube.com/feed/channels";
/// Ledger reason for a video with no usable caption track.
pub const NO_CAPTIONS: &str = "no_captions";
/// Ledger reason for a subscription upload that gets no transcript.
pub const METADATA_ONLY: &str = "metadata_only";

/// The subscription half (#1668): the allowlist and the feed client.
pub struct Subscriptions {
    pub allowlist: Allowlist,
    /// Fetches the upload feeds.
    pub feeds: ManagedHttpClient,
    /// `https://www.youtube.com/` outside tests.
    pub feed_base: Url,
}

/// The YouTube adapter of the [`Source`] port.
pub struct YouTubeSource<'a> {
    lists: YouTubeConnector,
    /// The cookie file for the flat extraction; a browser profile is in
    /// `lists`' own config.
    cookie_file: Option<String>,
    videos: YtDlp,
    subscriptions: Option<Subscriptions>,
    ledger: &'a Ledger,
    clipped: NaiveDate,
}

/// What a video needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Want {
    MetadataOnly,
    Transcript,
}

/// A video found in one or more lists, before any per-video call.
#[derive(Debug, Clone)]
struct Candidate {
    id: VideoId,
    lists: Vec<String>,
    want: Want,
    /// Its feed entry, when found through a subscription.
    feed: Option<FeedEntry>,
}

/// Candidates in the order first found, one per video id.
#[derive(Debug, Default)]
struct Candidates(Vec<Candidate>);

impl Candidates {
    fn add(&mut self, id: VideoId, list: Option<&str>, want: Want, feed: Option<FeedEntry>) {
        let Some(found) = self.0.iter_mut().find(|c| c.id == id) else {
            let lists = list.map(str::to_string).into_iter().collect();
            self.0.push(Candidate {
                id,
                lists,
                want,
                feed,
            });
            return;
        };
        if let Some(list) = list.filter(|l| !found.lists.iter().any(|x| x == l)) {
            found.lists.push(list.to_string());
        }
        found.want = found.want.max(want);
        if found.feed.is_none() {
            found.feed = feed;
        }
    }
}

impl<'a> YouTubeSource<'a> {
    /// `lists` runs the flat extractions (its config carries a browser
    /// cookie profile and the timeout); `cookie_file` is passed to it per
    /// call. `ledger` decides which videos are already settled; `clipped`
    /// is the run's date.
    pub fn new(
        lists: YouTubeConnector,
        cookie_file: Option<String>,
        videos: YtDlp,
        ledger: &'a Ledger,
        clipped: NaiveDate,
    ) -> Self {
        YouTubeSource {
            lists,
            cookie_file,
            videos,
            subscriptions: None,
            ledger,
            clipped,
        }
    }

    /// Also reads subscribed channels' uploads (#1668).
    pub fn with_subscriptions(mut self, subscriptions: Subscriptions) -> Self {
        self.subscriptions = Some(subscriptions);
        self
    }

    fn dump(&self, label: &str, url: &str, n: Option<usize>) -> Result<Vec<Value>, String> {
        let end = n.map(|n| u32::try_from(n).unwrap_or(u32::MAX));
        let (_, entries) = self
            .lists
            .dump_list(label, url, end, self.cookie_file.as_deref())?;
        Ok(entries)
    }

    /// Liked and Watch Later, `n` newest of each. Either list failing
    /// fails the call: they are always in scope, and a missing list
    /// usually means the cookies expired.
    fn saved_lists(
        &self,
        n: usize,
        found: &mut Candidates,
        listing: &mut Listing,
    ) -> Result<(), SourceError> {
        for (label, url) in [LIKED, WATCH_LATER] {
            let entries = self
                .dump(label, url, Some(n))
                .map_err(|e| SourceError::Http(format!("youtube {label}: {e}")))?;
            for entry in &entries {
                let text = entry.get("id").and_then(Value::as_str).unwrap_or_default();
                match VideoId::parse(text) {
                    Some(id) => found.add(id, Some(label), Want::Transcript, None),
                    None => listing.rejected.push(rejected(
                        None,
                        format!("{label}: invalid video id {text:?}"),
                    )),
                }
            }
        }
        Ok(())
    }

    /// Uploads of every subscribed or allowlisted channel, `n` newest of
    /// each. A channel that fails is reported and the rest continue.
    fn subscription_uploads(&mut self, n: usize, found: &mut Candidates, listing: &mut Listing) {
        let Some(subs) = &self.subscriptions else {
            return;
        };
        let mut channels: Vec<ChannelId> = subs.allowlist.iter().cloned().collect();
        match self.dump(SUBSCRIPTIONS, CHANNELS_FEED, None) {
            Ok(entries) => {
                for id in entries.iter().filter_map(channel_id) {
                    if !channels.contains(&id) {
                        channels.push(id);
                    }
                }
            }
            Err(e) => listing
                .rejected
                .push(rejected(None, format!("subscriptions: {e}"))),
        }
        for channel in &channels {
            let feed = match self.feed(channel) {
                Ok(feed) => feed,
                Err(e) => {
                    listing
                        .rejected
                        .push(rejected(None, format!("feed {channel}: {e}")));
                    continue;
                }
            };
            for entry in feed.entries.into_iter().take(n) {
                let want = self.route(&entry.channel_id);
                found.add(entry.id.clone(), Some(SUBSCRIPTIONS), want, Some(entry));
            }
            for id in feed.invalid {
                let reason =
                    format!("feed {channel}: entry {id:?} has no valid video or channel id");
                listing.rejected.push(rejected(None, reason));
            }
        }
    }

    fn route(&self, channel: &ChannelId) -> Want {
        let allowed = self
            .subscriptions
            .as_ref()
            .is_some_and(|s| s.allowlist.contains(channel));
        if allowed {
            return Want::Transcript;
        }
        Want::MetadataOnly
    }

    fn feed(&mut self, channel: &ChannelId) -> Result<Feed, String> {
        let subs = self
            .subscriptions
            .as_mut()
            .ok_or_else(|| "subscriptions are off".to_string())?;
        let mut url = subs
            .feed_base
            .join("feeds/videos.xml")
            .map_err(|e| e.to_string())?;
        url.query_pairs_mut()
            .append_pair("channel_id", channel.as_str());
        let response = subs.feeds.get(url.as_str()).map_err(|e| e.to_string())?;
        let text = response
            .text()
            .map_err(|e| format!("cannot read feed: {e}"))?;
        parse_feed(&text)
    }

    /// Turns the candidates the ledger has not settled into items.
    fn resolve(&self, found: Candidates, listing: &mut Listing) {
        for candidate in found.0 {
            let key = candidate.id.key();
            let settled = match candidate.want {
                Want::Transcript => self.ledger.is_settled(key),
                Want::MetadataOnly => self.ledger.is_known(key),
            };
            if settled {
                continue;
            }
            let result = match candidate.want {
                Want::Transcript => self.transcript_item(candidate),
                Want::MetadataOnly => metadata_item(candidate, self.clipped),
            };
            match result {
                Ok(item) => listing.items.push(item),
                Err(r) => listing.rejected.push(r),
            }
        }
    }

    /// Metadata, then the caption track. A failed call is a rejection,
    /// not a `no_captions` skip: nothing is recorded and the next run
    /// tries again.
    fn transcript_item(&self, candidate: Candidate) -> Result<Item, Rejected> {
        let id = candidate.id;
        let body = video_body(&self.videos, &id, candidate.lists, self.clipped)
            .map_err(|reason| rejected(Some(&id), reason))?;
        Ok(Item {
            key: id.key().clone(),
            saved: None,
            tags: Vec::new(),
            highlights: Vec::new(),
            body,
        })
    }
}

/// A video's note body: its metadata, then its caption track, or an
/// incomplete `no_captions` document when it has none.
///
/// # Errors
/// A yt-dlp call failed (a private or removed video, a 429).
fn video_body(
    videos: &YtDlp,
    id: &VideoId,
    lists: Vec<String>,
    clipped: NaiveDate,
) -> Result<Body, String> {
    let info = videos.info(id)?;
    let video = video_from_info(&info, lists)
        .filter(|v| &v.id == id)
        .ok_or_else(|| "yt-dlp returned another or no video id".to_string())?;
    let transcript = match choose_track(&info) {
        None => Transcript::Missing,
        Some(track) => transcript(videos, id, &track)?,
    };
    let document = render(&video, &transcript, clipped);
    Ok(match transcript {
        Transcript::Missing => Body::Incomplete {
            document,
            reason: NO_CAPTIONS.to_string(),
        },
        _ => Body::Document(document),
    })
}

fn transcript(videos: &YtDlp, id: &VideoId, track: &Track) -> Result<Transcript, String> {
    let json3 = videos.captions(id, track)?;
    let cues = parse_json3(&json3).map_err(|e| e.to_string())?;
    if cues.is_empty() {
        return Ok(Transcript::Missing);
    }
    Ok(Transcript::Captions(Captions {
        kind: track.kind,
        language: track.language.clone(),
        cues,
    }))
}

/// Routes another source's links to YouTube videos through the caption
/// path (#1677): a Raindrop bookmark of a video becomes the note the
/// YouTube source writes, with the source's name (`raindrop`) in
/// `lists:` and the bookmark's saved date, tags and highlights in the
/// frontmatter, keyed and ledgered as the bookmark so batches resume.
///
/// Planning only (a dry run) should list the inner source directly: this
/// adapter runs yt-dlp.
///
/// A video saved both here and in Liked is written once: both notes have
/// the same body, so the runner records the later one as a `same content`
/// duplicate. Items that are not video links, and links the ledger has
/// settled, pass through untouched. A failed yt-dlp call is a rejection,
/// as in [`YouTubeSource`], so the next run tries again.
pub struct VideoLinks<'a, S: Source + ?Sized> {
    inner: &'a mut S,
    videos: YtDlp,
    ledger: &'a Ledger,
    clipped: NaiveDate,
    resolve: Option<Resolver<'a>>,
}

/// Where a link lands after its redirects.
pub type Resolver<'a> = Box<dyn Fn(&Url) -> Result<Url, String> + 'a>;

/// Hosts whose links only redirect (batch 2 saved four videos as
/// share.google links): resolved before routing, so a video behind one
/// is found (#1677). Other links are not resolved, to keep listing cheap.
const SHORTENERS: &[&str] = &["share.google", "goo.gl", "g.co", "t.co", "bit.ly"];

impl<'a, S: Source + ?Sized> VideoLinks<'a, S> {
    /// `clipped` is the run's date.
    pub fn new(inner: &'a mut S, videos: YtDlp, ledger: &'a Ledger, clipped: NaiveDate) -> Self {
        VideoLinks {
            inner,
            videos,
            ledger,
            clipped,
            resolve: None,
        }
    }

    /// Resolves shortened links (see [`SHORTENERS`]) before routing. A
    /// link that fails to resolve goes on as a page, whose fetch then
    /// records the failure.
    pub fn with_resolver(mut self, resolve: Resolver<'a>) -> Self {
        self.resolve = Some(resolve);
        self
    }

    fn video_of(&self, link: &Url) -> Option<VideoId> {
        if let Some(id) = VideoId::from_url(link) {
            return Some(id);
        }
        let host = link.host_str()?.to_ascii_lowercase();
        if !SHORTENERS.contains(&host.as_str()) {
            return None;
        }
        let landed = self.resolve.as_ref()?(link).ok()?;
        VideoId::from_url(&landed)
    }

    fn route(&self, mut listing: Listing) -> Listing {
        for item in std::mem::take(&mut listing.items) {
            match self.video_item(item) {
                Ok(item) => listing.items.push(item),
                Err(r) => listing.rejected.push(r),
            }
        }
        listing
    }

    fn video_item(&self, item: Item) -> Result<Item, Rejected> {
        let Body::Link(link) = &item.body else {
            return Ok(item);
        };
        if self.ledger.is_settled(&item.key) {
            return Ok(item);
        }
        let Some(id) = self.video_of(&link.url) else {
            return Ok(item);
        };
        let lists = vec![item.key.source().as_str().to_string()];
        let body =
            video_body(&self.videos, &id, lists, self.clipped).map_err(|reason| Rejected {
                reason: format!("youtube {id}: {reason}"),
                key: Some(item.key.clone()),
            })?;
        let bookmark = Bookmark {
            saved: item.saved,
            tags: &item.tags,
            highlights: &item.highlights,
        };
        let body = match body {
            Body::Document(note) => Body::Document(with_bookmark(note, bookmark)),
            Body::Incomplete { document, reason } => Body::Incomplete {
                document: with_bookmark(document, bookmark),
                reason,
            },
            link @ Body::Link(_) => link,
        };
        Ok(Item { body, ..item })
    }
}

impl<S: Source + ?Sized> Source for VideoLinks<'_, S> {
    fn newest(&mut self, n: usize) -> Result<Listing, SourceError> {
        let listing = self.inner.newest(n)?;
        Ok(self.route(listing))
    }

    fn by_ids(&mut self, ids: &[String]) -> Result<Listing, SourceError> {
        let listing = self.inner.by_ids(ids)?;
        Ok(self.route(listing))
    }
}

impl Source for YouTubeSource<'_> {
    /// The `n` newest videos of Liked and of Watch Later and, with
    /// subscriptions on, of each channel's uploads (at most 15 there).
    fn newest(&mut self, n: usize) -> Result<Listing, SourceError> {
        let mut listing = Listing::default();
        let mut found = Candidates::default();
        self.saved_lists(n, &mut found, &mut listing)?;
        self.subscription_uploads(n, &mut found, &mut listing);
        self.resolve(found, &mut listing);
        Ok(listing)
    }

    /// Given video ids (a research run's picks), with transcripts and
    /// no `lists:`.
    fn by_ids(&mut self, ids: &[String]) -> Result<Listing, SourceError> {
        let mut listing = Listing::default();
        let mut found = Candidates::default();
        for text in ids {
            match VideoId::parse(text) {
                Some(id) => found.add(id, None, Want::Transcript, None),
                None => listing
                    .rejected
                    .push(rejected(None, format!("invalid video id {text:?}"))),
            }
        }
        self.resolve(found, &mut listing);
        Ok(listing)
    }
}

/// A metadata-only note from the feed entry alone: no yt-dlp call.
fn metadata_item(candidate: Candidate, clipped: NaiveDate) -> Result<Item, Rejected> {
    let feed = candidate
        .feed
        .ok_or_else(|| rejected(Some(&candidate.id), "no feed entry".to_string()))?;
    let video = Video {
        id: candidate.id,
        title: feed.title,
        channel: feed.channel,
        channel_id: feed.channel_id.to_string(),
        published: feed.published,
        duration_seconds: None,
        lists: candidate.lists,
        chapters: Vec::new(),
        description: feed.description,
    };
    Ok(Item {
        key: video.id.key().clone(),
        saved: feed.published,
        tags: Vec::new(),
        highlights: Vec::new(),
        body: Body::Incomplete {
            document: render(&video, &Transcript::NotWanted, clipped),
            reason: METADATA_ONLY.to_string(),
        },
    })
}

/// A channel id from a flat `feed/channels` entry.
fn channel_id(entry: &Value) -> Option<ChannelId> {
    ["channel_id", "id"]
        .iter()
        .filter_map(|k| entry.get(*k).and_then(Value::as_str))
        .find_map(ChannelId::parse)
}

fn rejected(id: Option<&VideoId>, reason: String) -> Rejected {
    Rejected {
        key: id.map(|i| i.key().clone()),
        reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(text: &str) -> VideoId {
        VideoId::parse(text).expect("id")
    }

    #[test]
    fn one_candidate_per_video_with_every_list_and_the_strongest_want() {
        let mut found = Candidates::default();
        found.add(id("aaaaaaaaaaa"), Some("liked"), Want::Transcript, None);
        found.add(
            id("bbbbbbbbbbb"),
            Some(SUBSCRIPTIONS),
            Want::MetadataOnly,
            None,
        );
        found.add(
            id("aaaaaaaaaaa"),
            Some("watch-later"),
            Want::Transcript,
            None,
        );
        found.add(id("aaaaaaaaaaa"), Some("liked"), Want::Transcript, None);
        found.add(id("bbbbbbbbbbb"), Some("liked"), Want::Transcript, None);
        let summary: Vec<(&str, Vec<&str>, Want)> = found
            .0
            .iter()
            .map(|c| {
                let lists = c.lists.iter().map(String::as_str).collect();
                (c.id.as_str(), lists, c.want)
            })
            .collect();
        assert_eq!(
            summary,
            [
                (
                    "aaaaaaaaaaa",
                    vec!["liked", "watch-later"],
                    Want::Transcript
                ),
                (
                    "bbbbbbbbbbb",
                    vec![SUBSCRIPTIONS, "liked"],
                    Want::Transcript
                ),
            ]
        );
    }

    #[test]
    fn channel_ids_come_from_flat_channel_entries() {
        let entry = serde_json::json!({"id": "UCabcdefghijklmnopqrstuv", "title": "Ops"});
        assert_eq!(
            channel_id(&entry).map(|c| c.to_string()),
            Some("UCabcdefghijklmnopqrstuv".to_string())
        );
        assert_eq!(channel_id(&serde_json::json!({"id": "@ops"})), None);
    }
}
