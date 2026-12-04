//! YouTube renderer (Mill Board #1667, design §3.2 of
//! `docs/design/knowledge-pipeline-reddit-youtube.md`): a video's
//! metadata and its caption track in, one markdown note out.
//!
//! Pure like [`crate::clip`]: no I/O, no clock. The adapter in
//! `dbs-pipeline` runs yt-dlp; this module only parses the json3 caption
//! file ([`parse_json3`]) and renders ([`render`]).
//!
//! The body is the description, then the transcript as paragraphs that
//! each open with a `[mm:ss](https://youtu.be/<id>?t=<s>)` anchor, about
//! one a minute, under a heading per chapter where the video has them.
//! Auto-captions repeat words as their lines roll; [`render`] collapses
//! those repeats. Manual captions are kept as written.

use std::fmt::{self, Write as _};

use chrono::NaiveDate;
use url::Url;

use crate::frontmatter::{cap_highlights, list, quote, scalar};
use crate::{sha256_hex, Clipped, ItemKey, Quality, SourceKind};

/// A paragraph closes once it spans this long.
const PARAGRAPH_MS: u64 = 60_000;
/// Longest rolled-over run of words looked for between two cues.
const MAX_OVERLAP_WORDS: usize = 40;
/// A cue starting this long after the one before is new speech, not a
/// rolled-over line, so nothing is dropped from it.
const ROLL_WINDOW_MS: u64 = 10_000;

/// A YouTube video id: 11 ASCII letters, digits, `_` or `-`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct VideoId(ItemKey);

impl VideoId {
    /// The id, if `text` is shaped like a YouTube video id.
    pub fn parse(text: &str) -> Option<VideoId> {
        if text.len() != 11 {
            return None;
        }
        ItemKey::new(SourceKind::YouTube, text).ok().map(VideoId)
    }

    /// The video a link points at: `youtube.com/watch?v=`, `youtu.be/`
    /// or `/shorts/` (#1677). Playlists, channels and other hosts are not
    /// videos, so they give `None`.
    pub fn from_url(url: &Url) -> Option<VideoId> {
        if !matches!(url.scheme(), "http" | "https") {
            return None;
        }
        let host = url.host_str()?.to_ascii_lowercase();
        let mut segments = url.path_segments()?.filter(|s| !s.is_empty());
        let id = match host.as_str() {
            "youtu.be" => segments.next()?.to_string(),
            "youtube.com" | "www.youtube.com" | "m.youtube.com" => match segments.next()? {
                "watch" => url.query_pairs().find(|(k, _)| k == "v")?.1.into_owned(),
                "shorts" => segments.next()?.to_string(),
                _ => return None,
            },
            _ => return None,
        };
        VideoId::parse(&id)
    }

    pub fn as_str(&self) -> &str {
        self.0.id()
    }

    /// The pipeline key, `youtube/<id>`.
    pub fn key(&self) -> &ItemKey {
        &self.0
    }

    /// The watch page.
    pub fn watch_url(&self) -> String {
        format!("https://www.youtube.com/watch?v={}", self.as_str())
    }
}

impl fmt::Display for VideoId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A chapter mark from the video's description or YouTube's chapters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chapter {
    pub start_seconds: u64,
    pub title: String,
}

/// What is known about a video, besides its captions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Video {
    pub id: VideoId,
    pub title: String,
    pub channel: String,
    pub channel_id: String,
    pub published: Option<NaiveDate>,
    pub duration_seconds: Option<u64>,
    /// The lists it was found in (`liked`, `watch-later`,
    /// `subscriptions`): one note per video, whatever the lists.
    pub lists: Vec<String>,
    pub chapters: Vec<Chapter>,
    pub description: String,
}

/// One timed caption line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cue {
    pub start_ms: u64,
    pub text: String,
}

/// Who wrote a caption track.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptionKind {
    /// Uploaded by the channel.
    Manual,
    /// YouTube's speech recognition, in the video's own language.
    Auto,
}

impl CaptionKind {
    /// The `transcript:` spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            CaptionKind::Manual => "manual",
            CaptionKind::Auto => "auto",
        }
    }
}

/// A caption track in the video's own language.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Captions {
    pub kind: CaptionKind,
    pub language: String,
    pub cues: Vec<Cue>,
}

/// The transcript part of a note.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transcript {
    Captions(Captions),
    /// Wanted, but the video has no usable caption track (yet).
    Missing,
    /// Not wanted: a metadata-only note, never distilled (#1668).
    NotWanted,
}

/// Why a json3 caption file could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptionError(String);

impl fmt::Display for CaptionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid json3 captions: {}", self.0)
    }
}

impl std::error::Error for CaptionError {}

/// Cues from a yt-dlp `json3` caption file, in time order. Events with
/// no text (window definitions, line breaks) are dropped, and line
/// breaks inside a cue become spaces.
///
/// # Errors
/// [`CaptionError`] when the text is not json3 (no `events` array).
pub fn parse_json3(text: &str) -> Result<Vec<Cue>, CaptionError> {
    let doc: serde_json::Value =
        serde_json::from_str(text).map_err(|e| CaptionError(e.to_string()))?;
    let events = doc
        .get("events")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| CaptionError("no events array".to_string()))?;
    let mut cues: Vec<Cue> = events.iter().filter_map(event_cue).collect();
    cues.sort_by_key(|c| c.start_ms);
    Ok(cues)
}

fn event_cue(event: &serde_json::Value) -> Option<Cue> {
    let start_ms = event.get("tStartMs")?.as_u64()?;
    let text: String = event
        .get("segs")?
        .as_array()?
        .iter()
        .filter_map(|s| s.get("utf8").and_then(serde_json::Value::as_str))
        .collect();
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    (!text.is_empty()).then_some(Cue { start_ms, text })
}

/// What a bookmark of a video adds to its note (#1677).
#[derive(Debug, Clone, Copy)]
pub struct Bookmark<'a> {
    pub saved: Option<NaiveDate>,
    pub tags: &'a [String],
    pub highlights: &'a [String],
}

/// Adds a bookmark's annotations to a rendered video note's frontmatter,
/// as the page clipper writes them. The body, and so the content hash,
/// stays as is: the note still dedupes against the same video from Liked.
pub fn with_bookmark(mut note: Clipped, bookmark: Bookmark<'_>) -> Clipped {
    let Some(head) = note.frontmatter.strip_suffix("---\n") else {
        return note;
    };
    let mut frontmatter = head.to_string();
    let saved = bookmark.saved.map(|d| d.to_string()).unwrap_or_default();
    scalar(&mut frontmatter, "saved", &saved);
    list(&mut frontmatter, "tags", bookmark.tags);
    list(
        &mut frontmatter,
        "highlights",
        &cap_highlights(bookmark.highlights),
    );
    frontmatter.push_str("---\n");
    note.frontmatter = frontmatter;
    note
}

/// Renders a video note. `clipped` is the run's date.
pub fn render(video: &Video, transcript: &Transcript, clipped: NaiveDate) -> Clipped {
    let body = body(video, transcript);
    let content_hash = sha256_hex(&body);
    let quality = Quality::of_body(&body);
    let frontmatter = frontmatter(video, transcript, clipped, &content_hash, quality);
    Clipped {
        title: video.title.clone(),
        frontmatter,
        body,
        content_hash,
        quality,
    }
}

fn frontmatter(
    video: &Video,
    transcript: &Transcript,
    clipped: NaiveDate,
    content_hash: &str,
    quality: Quality,
) -> String {
    let (kind, language) = match transcript {
        Transcript::Captions(c) => (c.kind.as_str(), c.language.as_str()),
        Transcript::Missing | Transcript::NotWanted => ("none", ""),
    };
    let chapters: Vec<String> = video
        .chapters
        .iter()
        .map(|c| format!("{} {}", timestamp(c.start_seconds), c.title))
        .collect();
    let mut out = String::from("---\n");
    scalar(&mut out, "category", &quote("[[Clippings]]"));
    scalar(&mut out, "title", &quote(&video.title));
    scalar(&mut out, "source", &quote(&video.id.watch_url()));
    scalar(&mut out, "clipped", &clipped.to_string());
    let published = video.published.map(|d| d.to_string()).unwrap_or_default();
    scalar(&mut out, "published", &published);
    scalar(&mut out, "source_kind", SourceKind::YouTube.as_str());
    scalar(&mut out, "source_id", &quote(video.id.as_str()));
    scalar(&mut out, "channel", &quote(&video.channel));
    scalar(&mut out, "channel_id", &quote(&video.channel_id));
    let duration = video.duration_seconds.map(|d| d.to_string());
    scalar(&mut out, "duration", &duration.unwrap_or_default());
    list(&mut out, "lists", &video.lists);
    list(&mut out, "chapters", &chapters);
    scalar(&mut out, "transcript", kind);
    scalar(&mut out, "language", language);
    let distill = !matches!(transcript, Transcript::NotWanted);
    scalar(&mut out, "distill", if distill { "true" } else { "false" });
    scalar(&mut out, "content_hash", content_hash);
    scalar(&mut out, "quality", quality.as_str());
    out.push_str("---\n");
    out
}

fn body(video: &Video, transcript: &Transcript) -> String {
    let mut out = String::new();
    let description = description(&video.description);
    if !description.is_empty() {
        let _ = write!(out, "## Description\n\n{description}\n");
    }
    let section = match transcript {
        Transcript::NotWanted => return out,
        Transcript::Missing => "_No captions available._\n".to_string(),
        Transcript::Captions(c) => transcript_section(video, c),
    };
    if !out.is_empty() {
        out.push('\n');
    }
    let _ = write!(out, "## Transcript\n\n{section}");
    out
}

/// The description as markdown paragraphs: blank lines split them,
/// line breaks inside one are kept as hard breaks (a trailing `\`), and a leading `#` or
/// `>` is escaped so a line cannot become a heading or a quote.
fn description(text: &str) -> String {
    let lines: Vec<String> = text.lines().map(|l| escape_line(l.trim_end())).collect();
    lines
        .split(|l| l.is_empty())
        .filter(|p| !p.is_empty())
        .map(|p| p.join("\\\n"))
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn escape_line(line: &str) -> String {
    match line.chars().next() {
        Some('#' | '>') => format!("\\{line}"),
        _ => line.to_string(),
    }
}

fn transcript_section(video: &Video, captions: &Captions) -> String {
    let cues = match captions.kind {
        CaptionKind::Auto => collapse_rolling(&captions.cues),
        CaptionKind::Manual => captions.cues.clone(),
    };
    let mut writer = Paragraphs::new(&video.id);
    let mut chapters = video.chapters.iter().peekable();
    for cue in &cues {
        while let Some(chapter) = chapters.next_if(|c| c.start_seconds * 1000 <= cue.start_ms) {
            writer.heading(&chapter.title);
        }
        writer.push(cue);
    }
    writer.finish()
}

/// Builds anchored paragraphs.
struct Paragraphs<'a> {
    id: &'a VideoId,
    out: String,
    /// The open paragraph's start and words.
    open: Option<(u64, Vec<String>)>,
}

impl<'a> Paragraphs<'a> {
    fn new(id: &'a VideoId) -> Self {
        Paragraphs {
            id,
            out: String::new(),
            open: None,
        }
    }

    fn heading(&mut self, title: &str) {
        self.close();
        let _ = write!(self.out, "### {title}\n\n");
    }

    fn push(&mut self, cue: &Cue) {
        if self
            .open
            .as_ref()
            .is_some_and(|(start, _)| cue.start_ms >= start + PARAGRAPH_MS)
        {
            self.close();
        }
        let (_, text) = self.open.get_or_insert_with(|| (cue.start_ms, Vec::new()));
        text.push(cue.text.clone());
    }

    fn close(&mut self) {
        let Some((start_ms, text)) = self.open.take() else {
            return;
        };
        let seconds = start_ms / 1000;
        let _ = write!(
            self.out,
            "[{}](https://youtu.be/{}?t={seconds}) {}\n\n",
            timestamp(seconds),
            self.id,
            text.join(" ")
        );
    }

    fn finish(mut self) -> String {
        self.close();
        let trimmed = self.out.trim_end().len();
        self.out.truncate(trimmed);
        self.out.push('\n');
        self.out
    }
}

/// `m:ss`-style anchors: `mm:ss` under an hour, `h:mm:ss` from one.
fn timestamp(seconds: u64) -> String {
    let (h, m, s) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    if h > 0 {
        return format!("{h}:{m:02}:{s:02}");
    }
    format!("{m:02}:{s:02}")
}

/// Drops the words each auto-caption cue repeats from the text before
/// it. A rolled-over run must be at least two words, or the whole cue,
/// so a word that is merely said twice is kept. Only a cue within
/// [`ROLL_WINDOW_MS`] of the one before can repeat it: a phrase said
/// again after a pause is kept.
fn collapse_rolling(cues: &[Cue]) -> Vec<Cue> {
    let mut out: Vec<Cue> = Vec::new();
    let mut tail: Vec<String> = Vec::new();
    let mut last_start: Option<u64> = None;
    for cue in cues {
        if last_start.is_some_and(|t| cue.start_ms.saturating_sub(t) > ROLL_WINDOW_MS) {
            tail.clear();
        }
        last_start = Some(cue.start_ms);
        let words: Vec<String> = cue.text.split_whitespace().map(str::to_string).collect();
        let overlap = overlap(&tail, &words);
        let fresh = &words[overlap..];
        if fresh.is_empty() {
            continue;
        }
        tail.extend(fresh.iter().cloned());
        let excess = tail.len().saturating_sub(MAX_OVERLAP_WORDS);
        tail.drain(..excess);
        out.push(Cue {
            start_ms: cue.start_ms,
            text: fresh.join(" "),
        });
    }
    out
}

/// The longest `k` where the last `k` words of `tail` are the first `k`
/// of `words`, counted only when `k` is at least 2 or all of `words`.
fn overlap(tail: &[String], words: &[String]) -> usize {
    let longest = tail.len().min(words.len());
    (1..=longest)
        .rev()
        .find(|&k| (k >= 2 || k == words.len()) && tail[tail.len() - k..] == words[..k])
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn video_in(link: &str) -> Option<String> {
        let url = Url::parse(link).expect("url");
        VideoId::from_url(&url).map(|id| id.to_string())
    }

    #[test]
    fn video_ids_come_from_watch_short_and_shorts_links_only() {
        let id = Some("dQw4w9WgXcQ".to_string());
        assert_eq!(video_in("https://www.youtube.com/watch?v=dQw4w9WgXcQ"), id);
        assert_eq!(
            video_in("https://m.youtube.com/watch?feature=share&v=dQw4w9WgXcQ&t=42"),
            id
        );
        assert_eq!(video_in("https://youtu.be/dQw4w9WgXcQ?si=abc"), id);
        assert_eq!(video_in("http://YouTube.com/shorts/dQw4w9WgXcQ"), id);
        assert_eq!(
            video_in("https://www.youtube.com/playlist?list=PL123"),
            None
        );
        assert_eq!(video_in("https://www.youtube.com/@channel/videos"), None);
        assert_eq!(video_in("https://www.youtube.com/watch?v=short"), None);
        assert_eq!(video_in("https://vimeo.com/123456789"), None);
        assert_eq!(video_in("https://notyoutube.com/watch?v=dQw4w9WgXcQ"), None);
        assert_eq!(video_in("ftp://youtu.be/dQw4w9WgXcQ"), None);
    }

    fn cue(start_ms: u64, text: &str) -> Cue {
        Cue {
            start_ms,
            text: text.to_string(),
        }
    }

    fn texts(cues: &[Cue]) -> Vec<&str> {
        cues.iter().map(|c| c.text.as_str()).collect()
    }

    #[test]
    fn video_ids_are_eleven_safe_characters() {
        assert!(VideoId::parse("dQw4w9WgXcQ").is_some());
        assert!(VideoId::parse("dQw4w9WgXc").is_none());
        assert!(VideoId::parse("dQw4w9WgXc/").is_none());
        let id = VideoId::parse("a-b_c123456").expect("id");
        assert_eq!(id.key().to_string(), "youtube/a-b_c123456");
    }

    #[test]
    fn timestamps_switch_to_hours_at_one_hour() {
        assert_eq!(timestamp(0), "00:00");
        assert_eq!(timestamp(61), "01:01");
        assert_eq!(timestamp(3599), "59:59");
        assert_eq!(timestamp(3661), "1:01:01");
    }

    #[test]
    fn rolled_over_words_are_dropped_once() {
        let cues = [
            cue(0, "so today we are"),
            cue(1000, "today we are going to talk"),
            cue(2000, "going to talk about cron"),
            cue(3000, "about cron"),
        ];
        let collapsed = collapse_rolling(&cues);
        assert_eq!(
            texts(&collapsed),
            ["so today we are", "going to talk", "about cron"]
        );
        assert_eq!(collapsed[2].start_ms, 2000);
    }

    #[test]
    fn a_phrase_said_again_after_a_pause_is_kept() {
        let cues = [
            cue(0, "thank you"),
            cue(600_000, "thank you"),
            cue(600_500, "thank you"),
        ];
        assert_eq!(texts(&collapse_rolling(&cues)), ["thank you", "thank you"]);
    }

    #[test]
    fn a_single_repeated_word_is_kept_unless_it_is_the_whole_cue() {
        let cues = [
            cue(0, "it is no"),
            cue(1000, "no it is not"),
            cue(2000, "not"),
        ];
        assert_eq!(
            texts(&collapse_rolling(&cues)),
            ["it is no", "no it is not"]
        );
    }

    #[test]
    fn json3_errors_are_reported() {
        assert!(parse_json3("not json").is_err());
        assert!(parse_json3("{\"wireMagic\":\"pb3\"}").is_err());
        assert_eq!(parse_json3("{\"events\":[]}").expect("empty"), []);
    }

    #[test]
    fn description_lines_are_kept_and_headings_escaped() {
        assert_eq!(
            description("# Links\n\n\n\nhttps://e.com\nmore  \n\n"),
            "\\# Links\n\nhttps://e.com\\\nmore"
        );
    }
}
