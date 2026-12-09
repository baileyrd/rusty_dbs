# Release Notes

No PR workflow yet on this repo's first commit — this pushes directly to the
`claude/repo-config-danror` branch to establish the default branch and initial
scaffold. Once there's a real default branch and a second change lands through a
PR, switch to one entry per merged PR (reverse chronological), same convention as
[AISF's RELEASE_NOTES.md](https://github.com/baileyrd/AISF/blob/main/RELEASE_NOTES.md).

---


## Serde JSON security update
**2026-12-07**

Lock `serde_json` to 1.0.157 to address RUSTSEC-2026-0649 and
RUSTSEC-2026-0650. No other dependency versions or behavior changed.

---
## Knowledge pipeline: Reddit export import without /api/info (Mill Board #1665)
**2026-12-05**

Nano's first export run measured the cap (the saved listing ends after
896 saves; 3,237 of 4,133 exported saves are only in the export), but
the import stopped on its first batch: `/api/info.json?id=<100 ids>`
answered HTTP 403, though the saved walk and thread fetches in the same
session worked.

`acquire.py` `ids` mode now takes each saved post from its own thread
(`/comments/<id>.json`, whose first listing is the post), the address
the walk's and followed runs' thread fetches already use: one request a
post instead of an info batch plus a thread each. A post Reddit will not
serve (403, 404) or whose thread does not hold it comes back `missing`
(rejected, unsettled), as before. Saved comments still go through
`/api/info`, one at a time, since their thread URL needs the post id; a
403 there marks the comment missing instead of failing the run.

At 5 s a request, an import takes about 9 minutes per 100 saves.

---

## Knowledge pipeline: live progress and slower pacing for Reddit runs (Mill Board #1666)
**2026-12-04**

Nano's first `--followed` run after #311 looked stuck: the acquisition
script's progress went to a piped stderr that was read only when the
run ended, so a 15-minute run printed nothing.

- `dbs_connector_support::run_python_script_echoing`: like
  `run_python_script_using`, but a thread copies each stderr line to this
  process's stderr as it arrives and still keeps all of it in
  `Output::stderr`.
- `dbs_connector_reddit::acquire` takes a `Progress` (`Quiet` or
  `Echo`). The pipeline passes `Echo`; the backup's connector passes
  `Quiet`, because its parent pipes the connector's stderr without
  reading it while it runs.
- `acquire.py` `_progress` lines: `saved page N: K items`,
  `ids N/M looked up`, `N subscribed subreddits`,
  `r/<sub> (i/N): K new posts`, `thread i/N`, and the 429 retry and
  passed-over lines, each flushed.

Pacing: the pipeline's Reddit runs now wait 5 s between requests
(`REDDIT_DELAY_SECS`, was 2 s; the backup keeps its own 2 s). Nano's first
real `--followed` run, straight after a dry run, wrote 66 of 197 threads
before a 429 outlasted the 420 s retry budget; the other 131 were left
unsettled as designed. At 5 s a weekly run of about 240 requests takes
about 20 minutes.

Tests: the echoing launcher keeps stdout, stderr and the exit code; the
followed driver test checks the progress lines. No new dependencies.

---

## Knowledge pipeline: wait out Reddit's rate limit (Mill Board #1666)
**2026-12-04**

The first live `--followed` dry run on Nano's machine failed twice with
HTTP 429 on a thread fetch, about ten minutes apart, after #309 merged.
A followed run is one long request (the subscriptions, each subreddit's
top posts, then up to five threads each, 2 s apart), and one 429 anywhere
failed all of it.

- `acquire.py` `_get`: every request answered 429 is retried after 60,
  120 and 240 s before the 429 is judged, up to 420 s of such waiting in
  one run (`_RATE_LIMIT_BUDGET`); the Rust watchdog adds the same budget
  (`RATE_LIMIT_BUDGET`), so a recovering run is never abandoned. The saved
  walk and ids requests still fail on a 429 that outlasts that, as before.
- A followed request that still hits the limit ends early with what it
  has: posts listed so far keep their threads, the rest carry
  `thread_error` (not `thread_gone`, so they stay unsettled), and the
  result's new `stopped` field says where. `AcquireOutput.stopped`
  carries it, and `reddit_followed::weekly` adds a `stopped early: …`
  warning.

Tests drive the real script: a 429 retried into a 200, a saved walk that
still fails on a lasting 429, and a followed request that keeps one thread
and names the subreddit it stopped at. No new dependencies.

---

## Knowledge pipeline: Reddit backlog and followed subreddits (Mill Board #1665, #1666)
**2026-12-04**

R2 and R3 of `docs/design/knowledge-pipeline-reddit-youtube.md` §4, on
the Reddit source of #1664. Nano's answers of 2026-12-01 apply: he
requests the data export once (4 yes), and followed subreddits are top 5
a week whose raw threads expire after 90 days unless promoted (1(a),
which approves that deletion in the raw folder only, never remind-me).

**Acquisition requests.** `acquire.py` takes an optional JSON request
file instead of the two positional walk arguments: `saved` (the walk,
now also with `skip`), `ids` (fullnames through `/api/info`, 100 a call,
each with its thread; ids not returned come back as `missing`) and
`followed` (subscribed subreddits, each one's `top.json?t=week`, threads
attached). Rust's `Request` enum builds it; the backup still passes no
file and walks the whole feed. `acquire_saved` is now `acquire`, and the
walk's `stop_at` / `stopped` are gone (below).

**Backlog import** (`--source reddit --export DIR`, #1665). The unzipped
export's `saved_posts.csv` and `saved_comments.csv` are parsed in
`reddit_export` (header-located `id` column, RFC 4180 quoting, bare or
prefixed base-36 ids; any other row is reported with file and line and
never requested). Saves the ledger has not settled are fetched with
`RedditSaved::by_ids` and written 100 at a time, so a stopped import
resumes. `--dry-run` counts what is left and walks the whole saved feed
once: `CapReport` prints exported vs walked saves and the verdict on
Reddit's ~1,000 listing cap.

**The daily walk has no frontier any more.** #1664 stopped the walk at
one of the 25 most recently settled saves. An import settles saves in no
particular order, so a partly imported save could be a stop point with an
older unsettled save behind it, which no walk would then reach (found in
review of this PR). The walk now always runs to the end of the listing
(at most ~1,000 saves, ten pages) and leaves out every settled save
(`skip`); it takes the oldest unsettled ones. A save whose thread came
back malformed is rejected and simply walked again next run, so nothing
needs to "hold" any more.

**Followed subreddits** (`--source reddit --followed`, #1666). Run
weekly. Each subscribed subreddit's top 5 posts of the week become
`reddit/<fullname>-top.md`, same thread shape as a saved post; link
targets are not fetched. `select_weekly` re-validates the acquisition's
answer (posts only, at most 5 a subreddit, each once, none already
known). The `-top` key keeps followed threads apart from the post's own
key, so saving it later writes the save's own note.

**Retention** (`--source reddit --expire-followed [--cited FILE]`).
`retention::plan` lists every followed thread written more than 90 days
ago and keeps it when promoted: saved later (its own key is settled) or
cited (its key, or the post's, is in `--cited`, one key a line).
`--dry-run` only lists; otherwise each expiring note is deleted from
`<out>/reddit/` and recorded as a new ledger status `expired`, which is
settled (never fetched again) and gives up its URL and body hash, so a
later save of the same page is ingested afresh.

Known limits: remind-me has no export of keys its distilled memories
cite yet, so `--cited` is filled by hand until it does; a distilled
memory keeps its own copy in remind-me's artifact store either way. No
new dependencies.

## Knowledge pipeline: X post fetch path (Mill Board #1670)
**2026-12-04**

Raindrop batch 2 lost 16 bookmarks to x.com, and 1911641090
(share.google → x.com/DanKornas/status/2116646648952783046) still failed
after #1658: the live page and Raindrop's copy are the empty JS shell and
Wayback has no snapshot.

**Fetch** (`dbs_pipeline::fetch`). A fourth path, `x_oembed`, runs after
Wayback, and only when the saved link or where it landed is an x.com or
twitter.com status (`dbs_clip::x::status_url`, which also drops share
parameters and `/photo/1`). It asks `https://publish.x.com/oembed`
(`omit_script=1`, `dnt=true`; no credentials, verified answering on
2026-12-04) and passes the answer on as `Content::XPost`. Other links
never try it, so their failure reasons are unchanged. `Batch` and
`Fetcher::new` take the oEmbed base, like Wayback's, so tests point it
at a fake server.

**Renderer** (`dbs_clip::x`, pure). The embed's `<p>` is the body,
through the shared markdown walk; the author goes to `author:`, the date
link's text to `published:` (dropped if after the bookmark). The title
reads `Name on X: "first 80 characters…"`. The markup is parsed without
the boilerplate pruning (`twitter-tweet` reads as a share widget).
A short post is the whole content, so it is kept and flagged
`quality: thin`, never refused; an embed with no text is no content.
The note's `source:` is the post's canonical URL, not share.google.

**Limits.** oEmbed cuts long posts ("note tweets") with `…`; the note
keeps what oEmbed gives. Deleted or private posts fail with oEmbed's
error in the chain. Other SPAs stay out of scope.

---

## Knowledge pipeline: YouTube source (Mill Board #1667, #1668)
**2026-12-02**

The third knowledge-pipeline source, as designed in
`docs/design/knowledge-pipeline-reddit-youtube.md` §3.2 and built on
the generalised source port (#1663). Nano's scope answers of
2026-12-01 apply: transcripts only for allowlisted subscriptions, and
caption-less videos are skipped and recorded (no speech-to-text).

**Renderer** (`dbs_clip::youtube`, pure). `parse_json3` reads yt-dlp's
json3 caption files; `render(video, transcript, clipped)` writes one
note: frontmatter (`source_kind: youtube`, channel, channel_id,
duration, `lists:`, chapters, `transcript: manual | auto | none`,
language, `distill:`), the description, then the transcript in
paragraphs that each open with a `[mm:ss](https://youtu.be/<id>?t=<s>)`
anchor about once a minute, under a heading per chapter. Auto-captions
lose the words each line repeats from the one before (a run of at least
two words, or the whole line); manual captions are kept as written.

**Liked and Watch Later** (`dbs_pipeline::youtube::YouTubeSource`).
Lists come from `dbs-connector-youtube`'s flat extraction with the
account's cookies (its `dump_list` is now public). A video in both is
one note whose `lists:` names both. For each video the ledger has not
settled, yt-dlp reads the full metadata (mapped through `dbs-research`'s
`VideoMeta`), and the adapter picks a manual track in the video's
language, else the `<lang>-orig` auto track; translated tracks are never
used. A video with neither is written with `transcript: none` and
recorded as `skipped`, reason `no_captions`, with the new ledger flag
`incomplete`: incomplete entries are not settled, so the next run tries
again. A failed yt-dlp call (a 429 on a track) records nothing and is
reported, so it is never mistaken for "no captions".

**Subscriptions** (`--allowlist FILE`). The channel list comes from the
same flat extraction (`feed/channels`), each channel's latest uploads
from `feeds/videos.xml?channel_id=…` (no Data API quota). The allowlist
is one channel id a line, `#` comments, and every line is validated at
load. Allowlisted channels' uploads take the transcript path; the rest
are written once as metadata-only notes (`distill: false`, an incomplete
skip `metadata_only`) without any yt-dlp call. A metadata-only video
that later shows up in Liked or Watch Later gets its transcript then.

**CLI.** `dbs-pipeline --source youtube --out RAW --newest N
(--cookies FILE | --cookies-from-browser NAME) [--allowlist FILE]`
writes `RAW/youtube/<id>.md`, recorded in the shared ledger
(`RAW/raindrop/ledger.jsonl`, as for Reddit); `--ids` takes video ids
(a research run's picks). Raindrop and Reddit runs are unchanged.

Known limits: a settled note's `lists:` is not updated when the video is
later added to another list; a video without captions costs one yt-dlp
call a run until captions appear. No new third-party dependencies:
`roxmltree` (feeds) and `serde_json` (json3) were already in the lock.

### Added
- YouTube source for the knowledge pipeline: Liked, Watch Later and
  allowlisted subscriptions with transcripts; other subscriptions as
  metadata-only notes.
- Ledger entries can be `incomplete`, which keeps them retryable.

### Security
- Cookies stay in the file or browser profile yt-dlp reads; nothing is
  logged or written to notes or the ledger.

---

## Knowledge pipeline: Reddit saved items (Mill Board #1664)
**2026-12-02**

R1 of the Reddit/YouTube design (§3.1 of
`docs/design/knowledge-pipeline-reddit-youtube.md`), on the source port
from #1663.

**Renderer.** `dbs_clip::reddit::render` is pure, like `clip`: a saved
post becomes its text plus the top 10 top-level comments by score with
their best 2 replies each; a saved comment becomes the post as context,
its ancestor chain, the comment and its top 5 replies. Deleted, removed
and AutoModerator comments are left out of the selections. Frontmatter
keeps the clip's keys and adds `subreddit`, `reddit_kind`, `score`,
`flair` and `link`.

**Incremental walk.** `acquire.py` takes two optional arguments: a
`stop_at` list of fullnames already ingested (the walk ends at the first
one) and a thread count (the thread around each of the oldest N saves
walked is fetched in the same browser session). A thread Reddit will not serve (404, 403)
is per item; a 401, 429 or 5xx fails the run. The backup connector
passes neither and behaves as before.

**Adapter.** `dbs_pipeline::reddit::RedditSaved` validates the JSON with
the backup's own `record_from_child` and returns the saves just after
the ledger's frontier, oldest first, so a run cut short only ever leaves
newer saves behind for the next walk. The stop set is the 25 most
recently settled thread keys, so unsaving one does not force a full walk.
A walk that reached neither a known save nor the feed's end is refused
whole. A save whose thread may come back (malformed answer) holds the
frontier for the next run; one Reddit will not serve (404, or 403 for a
private subreddit) is rendered from the saved listing alone and settles
like any save. A malformed comment listing is refused, not read as no
comments. A link post's target is queued before its thread, so it is
always settled when the thread is; a target whose whole fetch chain
fails is recorded failed and not retried once the frontier passes it
(the thread note keeps its URL in `link:`).
A link post's target is a second item (`t3_…-link`) fetched and clipped
like a bookmark and deduped by URL against Raindrop; Reddit-hosted
targets are not fetched. `by_ids` waits for R2 (the data export).

**CLI.** `dbs-pipeline --source reddit --newest N --out RAW_ROOT` reads
the session from `REDDIT_SESSION_DIR` (`--session-env`, `--headed`). The
ledger stays `<out>/raindrop/ledger.jsonl` for every source, which is
what dedupes across them.

**Near copies (#304).** The near-copy check now applies only to fetched
pages. A rendered document is keyed by its source's own id, and a saved
Reddit comment repeats its saved post's text by design (J = 0.61 on a
long self post), so both are written. Link targets, Reddit's included,
are still checked within their source. The reloaded index follows the
same rule: only notes with a `fetch_path` (clipped pages) are sketched,
so the outcome does not depend on which run wrote a document.

No new third-party dependency: `dbs-pipeline` now depends on the
in-repo `dbs-connector-reddit`.

---

Older entries are in the [full release notes before pruning](https://github.com/baileyrd/rusty_dbs/blob/da5f37e5aa6994af7ab39cabf2a1f72b68a9d19e/RELEASE_NOTES.md).
See also `CHANGELOG.md` and the Git history.
