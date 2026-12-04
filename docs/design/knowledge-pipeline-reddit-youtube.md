# Knowledge pipeline: Reddit and YouTube sources (design)

Mill Board #1313, child of #763. Design only: nothing here is built yet.
Written 2026-11-30 against `main` at c622698.

The Raindrop path (`dbs-pipeline`, `dbs-clip`; #1306, #1308) turns a
bookmark into one raw markdown file. This adds Reddit and YouTube as the
second and third sources on the same source port, the same ledger and the
same raw sink. The Raindrop design approved on #763 (2026-11-06) is not
reopened.

## 1. Verified limits (2026-11-30)

| Claim | Verdict | Evidence |
|---|---|---|
| Reddit listings stop at ~1,000 items, including Saved | **Documented by PRAW, not by Reddit.** Reddit's API reference only caps a page at 100 (`limit`). PRAW's `ListingGenerator` docs: "Most of Reddit's listings contain a maximum of 1000 items, and are returned 100 at a time." Not measured on Nano's account yet. | [PRAW ListingGenerator](https://praw.readthedocs.io/en/v7.8.2/code_overview/other/listinggenerator.html); third-party guides agree |
| Reddit's data export holds saves past the cap | Likely (third-party guides only). The export's `saved_posts.csv` / `saved_comments.csv` carry **id and permalink only**, no text. | [contextbolt](https://contextbolt.com/blog/reddit-save-limit-workaround/), [takeoutday](https://takeoutday.org/guides/how-to-export-reddit-data) |
| Reddit OAuth API is open to a personal script | **No longer self-service.** Since 2025-11-11 the Responsible Builder Policy needs a reviewed request before any new OAuth app gets data; approvals are slow and uncertain. Free tier, where granted: 100 queries/min per client id. | [r/redditdev announcement](https://r.datuan.dev/r/redditdev/comments/1oug31u/introducing_the_responsible_builder_policy_new/), secondary pricing write-ups |
| YouTube Data API hides Watch Later and history | **True** for the API (placeholder ids since 2016-09-15). It does **not** force Takeout: `dbs-connector-youtube` already reads `WL`, `LL` and `:ythistory` with yt-dlp and the user's cookies. | revision history (noted on #763); `crates/dbs-connector-youtube/src/lib.rs` |
| Data API quota | 10,000 units/day, resets midnight Pacific. `subscriptions.list`, `playlistItems.list`, `videos.list`: 1 unit per call (up to 50 results). `captions.list` 50. `captions.download` 200 **and needs edit rights on the video**, so it cannot read anyone else's captions. | [quota table](https://developers.google.com/youtube/v3/determine_quota_cost), [captions.download](https://developers.google.com/youtube/v3/docs/captions/download) |
| Transcripts for other people's videos | Only through the player's caption tracks, which yt-dlp reads (`--write-subs --write-auto-subs --skip-download`). Needs cookies and, at times, a PO token; translated auto-captions are the tracks that get 429s, original-language ones are not. | [yt-dlp PO Token Guide](https://github.com/yt-dlp/yt-dlp/wiki/PO-Token-Guide), [yt-dlp #13831](https://github.com/yt-dlp/yt-dlp/issues/13831) |
| Per-channel upload feed without quota | `https://www.youtube.com/feeds/videos.xml?channel_id=UC…` returns the latest 15 uploads. Undocumented by Google, still working in October 2026. | [feeder.co](https://feeder.co/ja/knowledge-base/youtube-rss/), [rustypipe](https://docs.rs/crate/rustypipe/latest/source/src/client/channel_rss.rs) |

**Consequence:** both new sources keep the DBS approach of reading
Nano's own logged-in session (Playwright for Reddit, yt-dlp cookies for
YouTube). Neither needs an OAuth app, a Reddit approval or Google
Takeout. The Data API stays an option for subscriptions only (§3.2).

### Found while verifying: the saved feed's reconcile can drop old saves

`dbs-connector-reddit` is full-enumeration: each run walks
`saved.json` and emits one `ReconcileMarker` over every id it saw, and
the engine soft-deletes anything missing. If the 1,000 cap holds, once
Nano passes 1,000 saves the oldest ones fall out of the listing and
**the backup marks them deleted** although they are still saved. The
pipeline below does not depend on that marker, but the backup connector
should withhold its marker when the walk returns ≥ 990 items. Proposed
as child card R0.

## 2. The port change

Today the port is Raindrop-shaped: `BookmarkSource` yields `Bookmark { id:
u64, link: Url, … }`, the fetcher fetches `link`, the ledger is keyed by
`u64`. Reddit and YouTube already hold their content (post JSON, caption
track), so they need no page fetch. Two real adapters now justify
generalising it, and only this far:

```rust
/// Where an item came from and its id there: the ledger and file key.
pub struct ItemKey { pub source: SourceKind, pub id: String } // "raindrop"/"1914904474", "reddit"/"t3_abc", "youtube"/"dQw4w9WgXcQ"

pub enum SourceKind { Raindrop, Reddit, YouTube }

/// What an adapter hands the runner.
pub enum Body {
    /// A page to fetch and clip (Raindrop; a Reddit link post's target).
    Link(Url),
    /// Already rendered by a pure renderer in dbs-clip; written as is.
    Document(String),
}

pub struct Item { pub key: ItemKey, pub saved: Option<NaiveDate>, pub tags: Vec<String>, pub body: Body }

pub trait Source {
    /// Items saved after the watermark, newest first, at most `n`.
    fn newest(&mut self, n: usize) -> Result<Listing, SourceError>;
    /// The given ids, in order (backlog from an export, or a research run).
    fn by_ids(&mut self, ids: &[String]) -> Result<Listing, SourceError>;
}
```

- The ledger `Entry.id: u64` becomes `key: ItemKey`. Existing Raindrop
  lines (bare `id`) are read as `raindrop/<id>`, so no ledger rewrite.
- The sink writes `raw/<source>/<id>.md`. Batch 1's default folder is
  already `~/knowledge/raw/raindrop/` (#1310), so no Raindrop file moves;
  if Nano chose another folder, the existing files stay where they are
  and only new sources use the per-source layout.
- Frontmatter gains `source_kind` and `source_id`; `raindrop_id` stays for
  Raindrop files so nothing written by batch 1 changes.
- Renderers are pure (data in, markdown out) and live in `dbs-clip` next
  to the HTML clipper: `reddit::render(thread)`, `youtube::render(video,
  transcript)`. Fixtures test them, as with batch 1.
- Acquisition stays in the existing connector crates. The pipeline
  adapters call their pure mapping functions (`record_from_child`,
  the yt-dlp entry mapping) and their acquisition scripts; nothing is
  duplicated and no new third-party dependency is added (the optional
  speech-to-text in Q3(b) is the one exception and needs Nano's yes).
- Redaction applies unchanged when these files are ingested into
  remind-me (#1311): Reddit and YouTube text gets no exemption.

## 3. Sources

### 3.1 Reddit

**Saved posts and comments (always in scope).**
- Acquisition: the existing Playwright session and `scripts/acquire.py`,
  extended with a `stop_at` id so an incremental walk ends at the first
  already-ledgered id instead of paging the whole feed. `saved.json` is
  ordered by save time, newest first. *Changed with R2 (#1665):* the
  walk now pages the whole listing (at most ~1,000 saves) and skips every
  settled id, because a backlog imported by id leaves no settled id that
  marks where unsettled saves end.
- Cadence: **daily**. Nano saves far fewer than 1,000 items a day, so a
  daily walk never loses anything to the cap; a weekly one is also safe
  unless a week holds 1,000 saves.
- Backlog: one Reddit data export (Nano requests it once at
  reddit.com/settings/data-request). Its id lists feed `by_ids`, which
  fetches each thread through the same browser session
  (`/api/info.json?id=t3_a,t3_b,…`, 100 ids a call). This also
  **measures the cap**: export row count vs. what a full walk returns.
- Raw artifact, one file per saved item:
  - Saved **post**: frontmatter (subreddit, author, score, created,
    saved, permalink, outbound link, flair) + selftext + the top 10
    top-level comments by score with their best 2 replies each
    (`/comments/<id>.json?sort=top&limit=10&depth=2`).
  - Saved **comment**: the parent post's title and body, the comment's
    ancestor chain, the comment, and its top 5 replies. The file is keyed
    by the comment id (`t1_…`); the post is context, not a second artifact.
  - A link post's target page also goes through the Raindrop clip path
    as its own artifact (`Body::Link`), deduped by normalised URL against
    Raindrop, which the ledger already does.
- Retention: saved items are kept forever, like Raindrop.

**Followed subreddits (scope for Nano, §5 Q1).**
- List from `/subreddits/mine/subscriber.json` (same session).
- Recommended: **top 5 posts per subreddit per week**
  (`/r/<sub>/top.json?t=week&limit=5`), with the same thread shape as a
  saved post, run weekly. "All new posts" is not offered as a default:
  busy subreddits post hundreds a day.
- Volume: 5 × S subreddits × 52 weeks. At S = 50 that is 13,000 threads a
  year, about 260 MB of raw markdown at ~20 KB a thread. Distilling them
  with the local writer at the wiki compile's measured ~30 s a source is
  ~110 hours a year, about 2 hours a week on BaileyAi's single model slot.
- Retention: raw threads from followed subreddits expire after **90 days**
  unless promoted (Nano saved it later, or a distilled memory cites it);
  the distilled summary is kept. Saved items never expire.

### 3.2 YouTube

**Liked videos and Watch Later (always in scope).**
- Acquisition: `dbs-connector-youtube`'s existing flat extraction of `LL`
  and `WL` (yt-dlp, cookies). No Data API, no Takeout.
- Cadence: daily; a flat extraction is metadata only and fast.
- Watch history is **out of scope by default**: it is huge, timestamp-less
  through yt-dlp, and weak as a signal of interest. Takeout's
  `watch-history.json` is the route if Nano ever wants it.

**Subscriptions (scope for Nano, §5 Q2).**
- List: yt-dlp `https://www.youtube.com/feed/channels` with cookies, or
  Data API `subscriptions.list mine=true` (1 unit per 50 channels).
- New uploads: each channel's RSS feed (0 quota, 15 latest) polled daily.
  The Data API route costs ~1 unit per channel per poll: 300 channels ≈
  306 units/day, 3% of the quota. It also needs a Google OAuth client
  for `youtube.readonly`, and an unverified app in Testing mode gets
  refresh tokens that expire after 7 days. **Recommend RSS + yt-dlp; no
  Data API.**
- Recommended scope: an **allowlist** of channels Nano marks for
  transcripts; every other subscription is recorded as metadata only
  (title, channel, date, link; no transcript, no distillation). All
  uploads with transcripts is the alternative: at 300 channels ×
  ~1.5 uploads a week that is ~450 videos and ~110 hours of video a week.

**Raw artifact**, one file per video id (a video in both Liked and Watch
Later is one file whose `lists:` holds both):
- Frontmatter: video_id, title, channel, channel_id, published, duration,
  lists, chapters, `transcript: manual | auto | stt | none`, language.
- Body: description, then the transcript as paragraphs with a
  `[mm:ss](https://youtu.be/<id>?t=<s>)` anchor about every 60 s (by
  chapter where chapters exist).
- Transcript: yt-dlp `--skip-download --write-subs --write-auto-subs
  --sub-langs "<lang>,<lang>-orig" --sub-format json3`. Prefer manual
  tracks, then original-language auto tracks; never translated tracks.
  Auto-caption rolling duplicates are collapsed by the pure renderer.

**No-caption fallback (§5 Q3).**
- Default: **skip and record** (`transcript: none`, ledger `skipped`,
  reason `no_captions`), so the video can be retried if captions appear.
- Option: local speech-to-text (whisper.cpp or faster-whisper, model
  large-v3-turbo) for Liked and Watch Later only. It needs the audio
  (yt-dlp `-f bestaudio`), so it adds a download per video. Cost
  estimate, not measured: on a GPU roughly 30-60× real time, so a 20-min
  video takes under a minute; CPU-only is near 1-3× real time with a
  smaller model. It competes with the wiki compile for BaileyAi's GPU,
  so it runs only in a nightly window. Expected volume is small: most
  liked videos have auto-captions.

**Reuse of the G_mode YouTube research skills.**
- G_mode's `yt-search` and `yt-pipeline` are already ported to Rust in
  `dbs-research` (`youtube_search.rs`, `VideoMeta`), with NotebookLM
  behind the `NotebookLmClient` trait. The YouTube source reuses that
  crate's yt-dlp invocation and `VideoMeta`; no parallel pipeline.
- NotebookLM is **not** the transcript source: it needs a notebook and
  Google auth per batch, and it fails on the same caption-less videos
  (G_mode notes ~40% of videos fail to ingest).
- The two connect the other way round: the ids a research run selects go
  into the YouTube source's `by_ids`, so research videos also land as raw
  artifacts in the hub, and later research can start from them.

## 4. Build plan (proposed child cards of #763)

Order assumes batch 1 (#1310) has proven the Raindrop path.

| # | Card | Depends on |
|---|---|---|
| R0 | Reddit backup: withhold the reconcile marker when the saved walk returns ≥ 990 items (stops old saves being soft-deleted). Small fix, can go now. | — |
| P1 | Generalise the port: `ItemKey`, `Body`, ledger keyed by `ItemKey` (reads old lines), sink `raw/<source>/<id>.md`, frontmatter `source_kind`/`source_id`. No behaviour change for Raindrop. | #1310 |
| R1 | Reddit thread renderer (pure, fixtures) + saved-items adapter with `stop_at` incremental walk and thread fetch. | P1 |
| R2 | Reddit backlog: import the data export's id lists through `by_ids`; report the cap measurement. Needs Nano's export. Built (#1665): `--export DIR`, cap in its `--dry-run`. | R1 |
| Y1 | YouTube transcript renderer (pure, json3 fixtures, rolling-dupe collapse) + Liked/Watch Later adapter with yt-dlp subtitles; no-caption → skip and record. | P1 |
| R3 | Followed subreddits: top-N weekly + 90-day raw expiry. Per Nano's Q1. Built (#1666): `--followed`, `--expire-followed`. | R1 |
| Y2 | Subscriptions: RSS poll + allowlist (or Nano's Q2 choice). | Y1 |
| ~~Y3~~ | ~~Optional local STT~~ (dropped: Nano chose skip and record, 2026-12-01). | — |

Distillation is not repeated here: every raw file goes through #1311's
ingest + distill like a Raindrop clip.

## 5. Questions for Nano

**Answered by Nano on 2026-12-01: 1(a), 2(a), 3(a), 4 yes.** Followed
subreddits are top 5 a week with a 90-day raw expiry; subscriptions use
an allowlist for transcripts; caption-less videos are skipped and
recorded, so Y3 (local speech-to-text) is dropped; Nano requests the
Reddit data export. Saved in remind-me as decisions tagged `mill-1313`.


1. **Followed subreddits:** (a) top 5 a week per subreddit, raw kept 90
   days *(recommended; this approves the 90-day automatic deletion of raw
   followed-subreddit threads in the rusty_dbs raw folder, not in
   remind-me)*; (b) every new post; (c) not now, saved items only.
2. **YouTube subscriptions:** (a) allowlisted channels get transcripts,
   the rest metadata only *(recommended)*; (b) every upload with a
   transcript; (c) not now, Liked and Watch Later only.
3. **No captions:** (a) skip and record *(recommended)*; (b) local
   speech-to-text for Liked and Watch Later (adds whisper.cpp or
   faster-whisper and a model: a new dependency).
4. **Reddit backlog:** request the Reddit data export once so saves older
   than the newest ~1,000 can be recovered and the cap measured. Yes/no.
