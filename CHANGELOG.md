# Changelog

All notable changes to this repo are documented here.
Format: Added / Changed / Deprecated / Removed / Fixed / Security, newest first.

This is a high-level, human-facing summary. For the detailed narrative of
individual PRs (rationale, alternatives considered, exact diffs), see
[RELEASE_NOTES.md](./RELEASE_NOTES.md). No versioned release has been cut
yet, so everything so far is under Unreleased.

## [Unreleased]

### Added
- **Sign in from inside the web app.** The capture browser can now run
  headless on the server and stream to the page (`POST
  /api/{connectors,sources}/:name/capture?remote=true`, `GET /api/capture/view`,
  `POST /api/capture/input`): click, type, scroll and paste in the panel, then
  Save login. Only the session cookies are kept, stored owner-only as before;
  frames live in memory and are dropped when the capture ends. Needs
  `--allow-setup` and Playwright's Chromium on the server (installed on first
  use); no new dependencies. The API keys page's session cards get a "Sign in
  here" button.
- **Session keys on the API keys page.** `*_SESSION_DIR` and `*_COOKIES_FILE`
  keys (Reddit, Skool, Udemy, YouTube) now show capture steps, an Import
  button (`POST /api/secrets/:name/import`, a `cookies.txt` or a `dbs capture`
  zip from your own machine) and a status (valid / expired / missing / invalid)
  instead of a bare text field. Imports are owner-only; status never exposes
  cookie contents or paths.

### Changed
- **Faster in-app sign-in.** Frames now arrive by long poll (`GET
  /api/capture/view?since=N&wait=S`) instead of a fixed 250 ms poll (about 4
  fps, plus up to 250 ms of delay on every change); input is batched
  (`POST /api/capture/input` also takes an array, max 64) so typing costs one
  round trip, not one per key; the capture loop runs every 20 ms, not 40
  (measured against real Chromium: ~23 fps ceiling to ~55 fps, up to 20 ms
  less input delay). Input is written by a dedicated thread through a bounded
  queue (a browser that is still starting gets HTTP 429, never a stalled
  request). In the panel, a refused or unconfirmed Save/Cancel is reported and
  can be pressed again; nothing queued behind a failed request is sent, and
  nothing is resent automatically. Mocked-UI tests live in `tests-js/`.
- A failed install step's error reports the step and exit status only (never
  the tool's output); a Python with no pip (Debian/Ubuntu) adds a fixed hint
  with steps for a venv on `PATH`. Session cards show "Sign in here" and its
  hint from one server-side condition (`capture_source` from `/api/secrets`).

### Security
- **`dbs serve` auth hardening.** `?token=` is no longer accepted in any
  URL: `POST /api/login` trades the bearer token for an `HttpOnly`,
  `SameSite=Strict` session cookie that authenticates `EventSource`,
  images and downloads (the UI now reads `#token=` from the URL
  fragment). Wrong credentials are rate-limited (10 per minute per
  client, then `429`). A non-loopback bind now needs `--insecure-http`
  as well as a token, since the server speaks plain HTTP. The token can
  come from `$DBS_TOKEN` or `--token-file` (`--token` shows in `ps`).
  Behind a TLS proxy, pass `--public-origin https://host`: cookie-
  authenticated writes must then come from exactly that origin (scheme,
  host, effective port) and the session cookie is `Secure`. Without it
  they must come from `http://<Host>`. Forwarded headers are never
  trusted.
- `dbs-web` no longer has any `unsafe` or `set_var`, and a panicked job
  thread no longer poisons job state for every later request.

### Changed
- **Default build is the backup path only.** Workspace `default-members`
  now cover core, CLI, web and the Raindrop/Reddit/YouTube connectors;
  other connectors, `dbs-pipeline` and `dbs-clip` build with `--workspace`
  or `-p`. `dbs research` and web `/api/research` sit behind the
  `research` feature (alias `extras`). Nothing was removed; CI runs
  default and `--workspace --all-features`.

### Added
- **Reddit backlog and followed subreddits** (`dbs-pipeline --source
  reddit`, #1665, #1666): `--export DIR` imports a Reddit data export's
  saves by id (its `--dry-run` measures the ~1,000 listing cap);
  `--followed` ingests each subscribed subreddit's top 5 posts of the
  week; `--expire-followed` deletes those raw notes after 90 days unless
  saved later or cited, recording each as `expired` in the ledger.
- **Raindrop YouTube bookmarks** (`dbs-pipeline`, #1677): a bookmark of
  a YouTube video (watch, `youtu.be`, Shorts) is written from its captions
  like a liked video, under the bookmark's key, instead of failing as a
  page with no article. A video also in Liked is written once.
  `--cookies` is optional for these.
- **X post fetch path** (`dbs-pipeline`, #1670): an x.com or
  twitter.com status that no page path can clip (the page, Raindrop's
  copy and Wayback are all the JS shell) is fetched from X's public
  oEmbed endpoint and rendered by `dbs_clip::x`; `fetch_path: x_oembed`.
  Short posts are kept and flagged thin. No credentials.
- **YouTube knowledge source** (`dbs-pipeline --source youtube`, #1667,
  #1668): Liked and Watch Later as one note per video with its caption
  transcript (manual, else original-language auto), and, with
  `--allowlist`, subscribed channels' uploads from their feeds:
  allowlisted channels get transcripts, the rest metadata-only notes.
  Videos without captions are recorded and retried.
- **Near-copy dedupe** (`dbs-pipeline`, #1661, D204): a page that copies
  another under a different URL (MinHash over word 5-shingles, estimated
  Jaccard >= 0.40) is skipped as `duplicate_of` the earlier note of the same source, like an
  identical body.
- **Source filter panel:** each source's page lists its playlists,
  subreddits, communities and tags with counts. Pick one to filter the
  tiles.
- **Reddit saved items in the knowledge pipeline** (#1664): thread
  renderer in `dbs-clip`, incremental daily walk (`--source reddit`).
- **Knowledge pipeline runner** (`dbs-pipeline`, #1308): Raindrop source,
  live/Raindrop-copy/Wayback fetch chain, resumable JSONL ledger.
- **Clip core** (`dbs-clip`, #1306): pure HTML-to-markdown clipper with
  Obsidian frontmatter, ported from url2obs, for the knowledge pipeline.
- **Core engine** (`dbs-core`): data model, error hierarchy, `Connector`
  contract/capabilities, cursor/checkpoint-safe engine with idempotent
  upsert + content-hash change classification, revision history,
  soft-delete sweep with a configurable safety fraction, crash-recovery
  reaper, least-privilege secrets scoping, a managed HTTP client
  (backoff/`Retry-After`/rate limiting), cooperative cancellation, and a
  `BackupService` façade shared by the CLI and web UI.
- **Dynamic plugin registry**: connectors run as separate
  `dbs-connector-<type>` subprocess binaries speaking a line-delimited
  JSON-IPC protocol (handshake → run → stream), not compiled into the
  host — see [ADR-0001](./docs/adr/0001-dynamic-plugin-registry.md).
  Per-source `[sources.NAME]` config crosses the same wire via
  `Connector::configure` — see
  [ADR-0002](./docs/adr/0002-per-source-connector-config.md).
- **14 connectors**, each a real subprocess binary with its own
  `configure()`: Raindrop, GitHub, Pinboard, Readwise, Mastodon, Bluesky,
  Spotify, Pocket Casts, generic Podcast (RSS/Atom + OPML), Vimeo, Udemy,
  Reddit, Skool, and YouTube. Reddit/Skool drive a Playwright-based
  browser-session helper for login capture and page scraping; Vimeo/Udemy
  optionally shell out to `yt-dlp` for video downloads.
- **SQLite storage**: schema/migrations, upsert/classify/revisions,
  browse/query with FTS5 full-text search, metrics aggregation, and
  maintenance (`VACUUM`, WAL checkpoint, `PRAGMA optimize`, snapshot).
- **Export formats**: JSON, NDJSON, CSV, Markdown, a zip archive bundle,
  Obsidian vault, and a cross-linked wiki — plus incremental per-item
  Markdown notes, passphrase-encrypted export/decrypt (scrypt +
  AES-256-GCM), and export-profile overrides per source.
- **`dbs` CLI**: `init`, `backup` (single source or `--all`, with
  `--parallel`, `--only-due`, `--force-full`, `--reconcile`, `--dry-run`),
  `status`, `history`, `items`, `stats`, `export`/`export-notes`/
  `export-profiles`/`export-wiki`, `verify`, `restore`, `decrypt`,
  `doctor`, `update-ytdlp`, `maintain`, `schedule`, `serve`, `capture`,
  `sources` (`list`/`add`/`check`), `connectors` (`list`/`describe`), and
  `research` (`youtube`/`youtube-backup`).
- **`dbs serve` web UI** (`dbs-web`, axum): a vanilla-JS SPA dashboard,
  a full `/api` surface (status, items/media browsing, sources,
  connectors, secrets management, backup trigger + SSE progress stream,
  export, in-UI setup and browser-login capture, research), a background
  scheduler (`--schedule`), and bearer-token auth for non-localhost binds.
- **`dbs research`** (`dbs-research`): ad-hoc NotebookLM pipelines over
  fresh YouTube searches or already-backed-up videos, rendering a
  Markdown research report.
- **Webhook notifications**: `[dbs] notify_url`/`notify_on` POSTs a
  Slack/Discord-compatible summary after each backup batch.
- **Source lifecycle management**: `dbs sources remove`/`enable`/`disable`
  (CLI) and matching `DELETE`/`PATCH /api/sources/:name` + Remove/Enable
  buttons (web UI) — previously only `add` existed, so removing or pausing
  a source required hand-editing `dbs.toml`.

### Changed
- **Knowledge pipeline source port** (`dbs-pipeline`, `dbs-clip`, #1663):
  items are keyed by source and id (`raindrop/<id>`, `reddit/t3_…`,
  `youtube/…`) and carry either a link to fetch and clip or a document
  already rendered. `--out` is now the raw root: notes go to
  `<out>/raindrop/<id>.md` and the ledger to `<out>/raindrop/ledger.jsonl`,
  where batch 1 left them. Old ledger lines still load. Notes gain
  `source_kind` and `source_id` in their frontmatter.
- The web UI's setup now happens on one guided **Add source** screen:
  pick a service, then install, paste its key, sign in and set the
  required options on a single form. Optional settings fold under
  **More options**. Connectors, API keys and Verify moved into a
  collapsed **Advanced** sidebar group. Dark-mode tertiary text now meets
  WCAG AA contrast, all UI text is at least 11px (sidebar group labels,
  tile labels, table headers and Library item details were 10–10.5px),
  and links default to the accent colour instead of the browser's blue.
- `[dbs] http_timeout`/`http_rate_limit_per_min` now reach the connector
  subprocess's real HTTP client instead of being parsed and unused.
- `[dbs] batch_max` now drives the engine's actual commit-flush cadence,
  replacing a previously hardcoded constant.
- Every connector whose `configure()` reads options from `[sources.NAME]`
  now declares a real `config_schema` (was always `null`), so the web UI's
  Add Source form renders typed guided fields with descriptions and
  defaults instead of requiring hand-written JSON in the Advanced textarea.

### Fixed
- Reloading the page during a login capture or install no longer shows a
  "Backing up undefined … undefined" toast; the job reattaches to the setup log.
- **Duplicates keep their annotations** (`dbs-pipeline`, #1684): an item
  that settles as a duplicate of another note (same URL, same content, a
  near copy, a Raindrop video bookmark Liked wrote first) no longer drops
  its tags and highlights: they are merged into the surviving note's
  frontmatter (`dbs_clip::annotate`), highlights under the usual cap. The
  body and `content_hash` stay as they are. A save of a URL whose first
  save is still fetching waits until that fetch settles, and a save of a
  duplicate's URL is merged into the note that survived. `Item` now
  carries `highlights`; `Link` no longer does.
- **Reddit export import** (`dbs-pipeline --source reddit --export`,
  #1665): saved posts are fetched from their own threads instead of
  `/api/info`, which answered Nano's first real import with HTTP 403.
- **Reddit run progress** (`dbs-pipeline --source reddit`, #1666): the
  pipeline's Reddit runs show live progress on stderr (saved pages, ids
  looked up, each followed subreddit, each thread, 429 waits) instead of
  nothing until the end. The backup's connector run stays quiet. They
  also wait 5 s between Reddit requests instead of 2 s, after the first
  live `--followed` run hit a rate limit that outlasted its retries.
- **Reddit rate limit** (`dbs-connector-reddit`, `dbs-pipeline`, #1666):
  every Reddit request now waits out an HTTP 429 (60, 120, 240 s) before
  failing, and a `--followed` run that still hits the limit keeps the
  threads it has, rejects the rest unsettled, and says where it stopped,
  instead of failing the whole run.
- **Batch 2 re-run fixes** (`dbs-pipeline`, `dbs-clip`, #1677, #1678):
  a Raindrop bookmark saved as a shortened link (share.google, t.co,
  bit.ly, goo.gl) to a YouTube video now takes the caption path. A
  Raindrop "copy" that only redirects back to the saved page is recorded
  as no stored copy, instead of being fetched again. Pages are fetched as
  `Mozilla/5.0 (compatible; rusty_dbs-pipeline/0.1)`, which Splunk's blog
  accepts. The clipper keeps the main `<article>` when a wrapper class
  looks like boilerplate (freeCodeCamp's `ad-layout`), and keeps a
  wrapper that holds most of the article (`post-and-sidebar`).
- **Wayback fallback** (`dbs-pipeline`, #1678): when the saved link has
  no snapshot, Wayback is also asked for where the link landed, since it
  files a shortened link's page (share.google, t.co) under the real URL.
- **Knowledge pipeline** (`dbs-pipeline`, #1658, #1659): a live page that
  clips to nothing (a JS-only x.com post) now falls back to Raindrop's
  stored copy, then Wayback. The ledger records where a redirected link
  landed (`resolved_url`, without `shem`/`utm_*`). When the live page
  itself was clipped, the note cites it and a second link that lands on
  the same page settles as a duplicate.
- **Reddit backup no longer soft-deletes old saves** (Mill Board #1662):
  a saved walk withholds its reconcile marker unless it reached the end of
  the listing (not stopped by `max_pages`) and returned fewer than 990
  items, since Reddit's ~1,000-item listing cap may have hidden older saves.
- **Clip quality from batch 1** (`dbs-clip`, #1660): in-article
  boilerplate (home link, job banner, "preferred source" line, author
  box) is dropped; highlights are capped with the cut marked `[…]`;
  code inside list items stays fenced; short bodies get `quality: thin`;
  a `published` date later than the bookmark is left empty.
- Browser login capture works. The YouTube, Reddit and Skool login
  buttons open a browser, save the session when you close it, and set
  the connector's key. `dbs capture` does the same on a desktop for
  importing into a headless server. Playwright is installed on first
  use.
- `dbs serve` on Windows no longer flashes console windows every
  minute while it checks connectors.
- Library tiles show thumbnails again. Remote cover images (such as
  Raindrop's) are downloaded once by the server and cached under the
  config directory.
- A relative `database` path in `dbs.toml` now resolves against the
  config file's directory, as documented, instead of the directory you
  run `dbs` from. Running from the config's directory is unchanged.
- Spotify no longer re-reads every liked track on each incremental run.
  The playlists phase was wiping the saved position.
- Skool no longer claims to download lesson videos and resource files,
  which aren't implemented yet, and no longer installs download-only
  tools.
- Backups now save as they go instead of collecting everything first.
  This covers Raindrop, Bluesky, GitHub, Mastodon, Readwise, Spotify,
  Vimeo, Udemy, Podcast, YouTube and Reddit; video and audio downloads
  also happen one item at a time. All backups report progress
  mid-run, and the web UI shows a ticking elapsed time, the current page
  and running counts, so a long first backup no longer looks stuck.
- Sources added, removed, enabled or disabled in the web UI now take
  effect immediately. Previously the server kept serving the config it
  started with, so a new source didn't appear and **Back up now** was
  refused with "no such source" until `dbs serve` restarted.
- The web UI's Install button appeared on every connector, including ones
  with nothing to install, because it read a `ready` field the API never
  sent. `/api/connectors` now reports `needs_install` and
  `install_requirements`.
- The web UI's empty-state "Add a source" link was nearly invisible in
  dark mode. It is now a primary button.
- The `dbs init` config template and the Research page no longer tell
  users to `pip install 'daily-backup-system[...]'`, which is the Python
  reference package's install command and not part of this port. They now
  name the real dependencies (Playwright, yt-dlp, nodejs-wheel) and point
  to the Connectors page's Install button.
- The Research page's "From my backups" mode now warns upfront (and
  disables "Run research") when no YouTube-type source is configured,
  instead of only failing after a wasted round trip through a job that
  starts and then errors.
- Several rounds of stale doc-comments describing already-landed wiring
  as still-open work, caught and corrected as later features shipped.
- Dead/orphaned helper code removed once its real caller landed instead
  of left unreachable.
- A duplicated event-listener block was making every sidebar/nav click
  fire the target tab's data loader twice — doubling every API call and
  visibly duplicating rendered content on the Connectors, Library,
  Research, and API-keys pages.
- The research feature's example topic (`"claude code skills"`,
  referencing an unrelated product) replaced with a neutral one,
  consistently across the web UI placeholder, `dbs research`'s `--help`
  text, and its own tests.
- The Library table's `MEDIA` count (and the CLI's `dbs items` `[N
  media]` suffix) now counts stored media only, matching the summary
  card and item detail panel — previously it counted every declared
  media entry even when nothing was actually downloaded.
- The web UI's sidebar is reachable again on mobile viewports (≤760px)
  via a new hamburger toggle — it was previously hidden with no way to
  reopen it, leaving every page but Overview unreachable on a phone.
- The web UI no longer shows Windows' raw `\\?\`-prefixed canonicalized
  path in the sidebar footer / API-keys page.
- The Connectors page now shows an explanatory empty state instead of
  silently rendering nothing when no connectors are discoverable; the
  API-keys page no longer claims "none required" when it actually
  couldn't resolve a configured source's connector type.
- A connector's `.env`-configured secret (`token_env`) now actually
  reaches the connector subprocess — it was previously resolved from
  the process environment only, so a token written via `dbs init`'s
  documented flow or the web UI's "API keys" page never worked despite
  `dbs doctor` reporting it as set.
- Test suite made deterministic on Windows: connector-discovery tests no
  longer depend on the host's ambient `PATH`/an unbuilt workspace, and
  Unix-only subprocess fixtures (`#!/bin/sh` scripts) are properly gated
  instead of failing outright.
- Add Source's Name/Advanced-options placeholders now reflect the
  selected connector Type instead of always showing Raindrop's example.
- `/api/export`/`/api/items` reject an inverted `since`/`until` range
  instead of silently returning an empty result.
- `dbs schedule --interval <typo>` now errors instead of silently
  falling back to the daily preset.
- The Library Table view is usable at tablet widths again — Title
  ellipsis-truncates instead of wrapping into 5+ lines per row, and the
  table now scrolls horizontally to reach every column instead of being
  squeezed unreadably narrow.
- "Back up all"/"Run" now disable synchronously on click instead of
  staying clickable through the network round-trip before the server
  marks a run in progress.
- `dbs doctor`'s VPN-guard warning is OS-aware instead of always
  suggesting Linux-only `sudo`/`systemctl` commands.
- `dbs backup --dry-run`'s result line no longer labels its intentional
  no-op `error: dry-run`.
- The web UI's `document.title` now reflects the current tab instead of
  staying `Daily Backup System` everywhere.
- The item detail drawer now renders a readable description block
  instead of requiring the field be found inside the raw JSON dump.

### Security
