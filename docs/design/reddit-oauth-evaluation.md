# Reddit: OAuth API vs. captured browser session

Status: evaluation, no code change. Mill Board #1771.

## Today
`dbs-connector-reddit` drives a Playwright persistent profile
(`REDDIT_SESSION_DIR`) and reads `https://www.reddit.com/user/<name>/saved.json`
with the logged-in cookies. The profile directory is a credential for the whole
Reddit account, and the approach depends on Reddit's web markup/anti-bot
behaviour (403s on `/api/info` were already hit; see RELEASE_NOTES #1665).

## OAuth alternative
- A personal "script" app (`client_id`/`secret` + username/password, or a
  refresh token) with scope `history` can call `GET /user/<name>/saved` on
  `oauth.reddit.com`. Tokens are revocable and scoped, unlike a full cookie jar.
- It does **not** lift the ~1,000-item listing cap, so the export-import path
  (#1665) is still needed for older saves. Incremental behaviour is unchanged
  (no server-side `since`).
- Rate limits are published per OAuth client, which also replaces the current
  guess-and-back-off pacing.
- Risk: Reddit has tightened API access (app registration review, commercial
  terms). I could not verify the current policy for a personal, read-only app
  from this environment; check it before committing to the work.

## Recommendation
Keep the browser-session path as the default for now, and add OAuth as an
**opt-in second auth mode** (`REDDIT_CLIENT_ID`/`REDDIT_CLIENT_SECRET`/
`REDDIT_REFRESH_TOKEN` in `secret_keys`, plain `reqwest`, no Python) once API
access for a personal app is confirmed. It removes the standing cookie jar, the
Playwright dependency and most scraping fragility for the live feed. Until then
the risk is reduced by: capture files/dirs created 0600/0700, and credential
values masked in connector stderr, job logs and stored run errors
(`dbs_core::redact`).
