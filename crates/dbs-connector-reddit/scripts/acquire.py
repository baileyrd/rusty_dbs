"""Reddit saved-feed acquisition — the one real Playwright-touching part
of the Rust `dbs-connector-reddit` crate (issue #187).

Rust owns everything else (config validation, the raw-listing -> record
mapping, the record -> BackupItem mapping, checkpointing, reconcile) --
this script's only job is to drive a real Chromium page against
reddit.com and hand back the raw JSON `children` the saved-listing API
returns, undecoded, so `record_from_child` in lib.rs (already written
and tested against fixture data) does the actual domain mapping. That
keeps the mapping logic in exactly one place instead of parallel-ported
in Python and Rust.

Invocation: `python3 acquire.py <session_dir> <headless: true|false>
<max_pages> <delay_seconds> [<stop_at> [<threads>]]`. The two optional
arguments serve the knowledge pipeline's incremental walk (Mill Board
#1664); the backup connector passes neither (or "" and 0):

  stop_at  comma-separated fullnames (`t3_…`, `t1_…`) already ingested;
           the walk ends at the first of them and leaves it out.
  threads  for the oldest N children walked, also fetch the thread
           around each one and attach it as `thread` (the raw two-listing
           JSON array) or, when Reddit has no such thread (404) or
           answers malformed JSON, `thread_error`.

Always emits exactly one line of JSON to
stdout and nothing else there (diagnostics go to stderr, where Rust
doesn't parse them) so the caller's line-oriented result parsing can't
be confused by, say, Playwright's own startup chatter:

  success: {"ok": true, "account": "<name>", "children": [...],
            "complete": true|false, "stopped": true|false}
  failure: {"ok": false, "kind": "config"|"auth"|"transient"|
            "rate_limited", "message": "..."}

Exit code mirrors `ok`: 0 on success, 1 on failure.

`complete` is true only when the walk reached the listing's end: a
well-formed Listing page with an explicitly null `after`. A walk that
stopped at `max_pages`, on a malformed page, or on a page with no
children but a cursor, is incomplete, and Rust then withholds its
reconcile marker so unseen saves are not soft-deleted. `stopped` is true
when the walk ended at a `stop_at` fullname.
"""

from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path
from typing import Any


def _fail(kind: str, message: str) -> None:
    print(json.dumps({"ok": False, "kind": kind, "message": message}))
    sys.exit(1)


def _launch_scrubbed_context(pw: Any, session_dir: Path, *, headless: bool) -> Any:
    """Launch the captured persistent profile, dressed as a regular Chrome.

    Headless Chromium advertises ``HeadlessChrome/<ver>`` in its user
    agent -- an instant bot signal to Reddit's anti-automation edge.
    Probe the launched browser's own UA and, if needed, relaunch once
    with the token scrubbed. Ported from the reference's
    ``_playwright.launch_scrubbed_context``.
    """
    kwargs: dict[str, Any] = dict(
        user_data_dir=str(session_dir),
        headless=headless,
        args=["--disable-blink-features=AutomationControlled"],
    )
    context = pw.chromium.launch_persistent_context(**kwargs)
    probe = context.pages[0] if context.pages else context.new_page()
    ua = probe.evaluate("() => navigator.userAgent")
    if "HeadlessChrome" in ua:
        context.close()
        kwargs["user_agent"] = ua.replace("HeadlessChrome", "Chrome")
        context = pw.chromium.launch_persistent_context(**kwargs)
    return context


# Evaluated inside a real reddit.com page: same-origin fetch with the
# page's cookies, returning {status, text}. Text-then-parse (not
# r.json()) so a 200 HTML block page surfaces as a JSON decode error
# instead of a confusing fetch-level exception.
_FETCH_JS = (
    "(u) => fetch(u, {credentials: 'same-origin', headers: {accept: 'application/json'}})"
    ".then(r => r.text().then(t => ({status: r.status, text: t})))"
)


# The www.reddit.com document the same-origin fetches run in. Reddit
# serves it behind a JavaScript bot check that redirects to
# `/?js_challenge=1&solution=...` just after load; passing it is what
# lets the fetches through, so the page must be the real home page, and a
# fetch that the redirect interrupts ("Execution context was destroyed")
# is retried once the page settles.
_ANCHOR_URL = "https://www.reddit.com/"
_NAVIGATION_RETRIES = 3
# Reddit's login cookie: without it the profile isn't signed in.
_LOGIN_COOKIE = "reddit_session"


def _page_get(page: Any, url: str) -> tuple[int, str]:
    """GET `url` from inside the page, retried if the page navigates mid-fetch."""
    for attempt in range(_NAVIGATION_RETRIES):
        try:
            payload = page.evaluate(_FETCH_JS, url)
            return int(payload["status"]), payload["text"]
        except Exception as exc:  # noqa: BLE001 - only navigation is retried
            if "Execution context was destroyed" not in str(exc):
                raise
            if attempt == _NAVIGATION_RETRIES - 1:
                raise
            # Let the navigation finish; then make sure the page is back
            # on reddit.com, where the session cookies apply.
            page.wait_for_load_state("load")
            if not page.url.startswith("https://www.reddit.com/"):
                page.goto(_ANCHOR_URL, wait_until="load")
    raise AssertionError("unreachable")


def _check_status(status: int, url: str) -> None:
    if 200 <= status < 300:
        return
    if status in (401, 403):
        _fail(
            "auth",
            f"reddit: {url} returned HTTP {status} -- Reddit refused the "
            "authenticated request. Either the session cookies were "
            "rejected (re-run the 'Reddit login' capture) or Reddit's bot "
            "protection is blocking the automated browser; if a fresh "
            "capture still fails, set headless = false for this source "
            "in dbs.toml and retry.",
        )
    if status == 429:
        _fail("rate_limited", f"reddit: rate-limited (HTTP 429) at {url}")
    _fail("transient", f"reddit: HTTP {status} from {url}")


def _require_login_cookie(context: Any) -> None:
    names = {c["name"] for c in context.cookies("https://www.reddit.com")}
    if _LOGIN_COOKIE not in names:
        _fail(
            "auth",
            "the captured Reddit session isn't signed in (no reddit_session "
            "cookie) -- re-run the 'Reddit login' capture, and make sure "
            "reddit.com shows you signed in BEFORE closing the window.",
        )


def _verify_login(page: Any) -> str:
    status, text = _page_get(page, "https://www.reddit.com/api/me.json")
    _check_status(status, "https://www.reddit.com/api/me.json")
    try:
        body = json.loads(text) or {}
    except ValueError:
        _fail("transient", "reddit: /api/me.json returned a non-JSON body")
    name = (body.get("data") or {}).get("name")
    if not name:
        _fail(
            "auth",
            "the captured Reddit session is not logged in -- re-run the "
            "'Reddit login' capture. If you sign in with Google, finish "
            "the SSO redirect and make sure reddit.com shows you logged "
            "in BEFORE closing the window, so the session cookie is "
            "persisted.",
        )
    return str(name)


def _parse_listing(text: str) -> tuple[list[dict[str, Any]], str | None] | None:
    """Parse one saved-listing page into (children, after), or None when
    the page is not a well-formed Listing: not JSON, no `data` object, no
    `children` list, no `after` key, an `after` that is neither null nor
    a non-empty string, or a child without a `data.name` fullname."""
    try:
        body = json.loads(text)
    except ValueError:
        return None
    if not isinstance(body, dict) or body.get("kind") != "Listing":
        return None
    data = body.get("data")
    if not isinstance(data, dict) or "after" not in data:
        return None
    children = data.get("children")
    after = data["after"]
    if not isinstance(children, list):
        return None
    if after is not None and not (isinstance(after, str) and after):
        return None
    for child in children:
        if not isinstance(child, dict) or not isinstance(child.get("data"), dict):
            return None
        name = child["data"].get("name")
        if not isinstance(name, str) or not name:
            return None
    return children, after


def _walk_saved_json(
    page: Any,
    name: str,
    max_pages: int,
    delay: float,
    stop_at: frozenset[str] = frozenset(),
) -> tuple[list[dict[str, Any]], bool, bool]:
    """Walk the saved listing; return its children, whether the walk
    reached the listing's end, and whether it stopped at a `stop_at`
    fullname (the saved feed is newest first, so everything after that
    one was walked by an earlier run).

    Completion needs positive evidence: a well-formed page whose `after`
    is explicitly null. A malformed page, a page with a cursor but no
    children, or running out of `max_pages` ends the walk as incomplete,
    keeping the children already seen.
    """
    seen_ids: set[str] = set()
    children: list[dict[str, Any]] = []
    after: str | None = None

    for _page_num in range(max_pages):
        url = f"https://www.reddit.com/user/{name}/saved.json?limit=100&raw_json=1"
        if after:
            url += f"&after={after}"
        status, text = _page_get(page, url)
        _check_status(status, url)
        listing = _parse_listing(text)
        if listing is None:
            print(f"reddit: {url} returned a malformed listing", file=sys.stderr)
            return children, False, False
        page_children, after = listing

        for child in page_children:
            fullname = child["data"]["name"]
            if fullname in stop_at:
                return children, False, True
            if fullname not in seen_ids:  # listings can repeat across pages
                seen_ids.add(fullname)
                children.append(child)

        if after is None:
            return children, True, False
        if not page_children:
            return children, False, False
        if delay:
            time.sleep(delay)

    return children, False, False


# Reddit ids are base-36; anything else is not put in a URL.
_ID = re.compile(r"[a-z0-9]+")


def _thread_url(child: dict[str, Any]) -> str | None:
    """The JSON URL of the thread around a saved post or comment, or
    None when the child lacks the ids to build it.

    A post: its top 10 top-level comments with two levels of replies. A
    comment: up to 8 ancestors (`context`), the comment and its replies.
    The renderer applies the exact selection.
    """
    data = child.get("data") or {}
    name = data.get("name") or ""
    kind, _, own = name.partition("_")
    if kind == "t3" and _ID.fullmatch(own):
        return (
            f"https://www.reddit.com/comments/{own}.json"
            "?sort=top&limit=10&depth=2&raw_json=1"
        )
    link = (data.get("link_id") or "").removeprefix("t3_")
    if kind == "t1" and _ID.fullmatch(own) and _ID.fullmatch(link):
        return (
            f"https://www.reddit.com/comments/{link}/_/{own}.json"
            "?context=8&sort=top&raw_json=1"
        )
    return None


def _attach_threads(
    page: Any, children: list[dict[str, Any]], count: int, delay: float
) -> None:
    """Attach `thread` (or `thread_error`) to the oldest `count` children.

    Per item: a thread Reddit will not serve (404, or 403 for a private or
    banned subreddit; the saved feed itself was readable) or a child with
    no ids, both marked `thread_gone`, and a malformed answer, which may be
    passing and is not marked. Any other failure (401, 429, 5xx) fails the
    run through _check_status, so nothing newer than it is ingested.
    """
    if count <= 0:
        return
    for child in children[len(children) - count :]:
        url = _thread_url(child)
        if url is None:
            child["thread_error"] = "no post or comment id to fetch the thread by"
            child["thread_gone"] = True
            continue
        status, text = _page_get(page, url)
        if status in (403, 404):
            child["thread_error"] = f"HTTP {status} from {url}"
            child["thread_gone"] = True
            continue
        _check_status(status, url)
        try:
            thread = json.loads(text)
        except ValueError:
            thread = None
        if isinstance(thread, list) and len(thread) == 2:
            child["thread"] = thread
        else:
            child["thread_error"] = f"malformed thread JSON from {url}"
        if delay:
            time.sleep(delay)


def main() -> None:
    if len(sys.argv) not in (5, 6, 7):
        _fail(
            "config",
            "usage: acquire.py <session_dir> <headless> <max_pages> <delay> "
            "[<stop_at> [<threads>]]",
        )

    # Chromium given a Windows `\\?\` verbatim path silently fails to
    # save or load the profile's cookies; older captures stored one.
    session_dir = Path(sys.argv[1].removeprefix("\\\\?\\"))
    headless = sys.argv[2].strip().lower() == "true"
    try:
        max_pages = int(sys.argv[3])
        delay = float(sys.argv[4])
        threads = int(sys.argv[6]) if len(sys.argv) > 6 else 0
    except ValueError as exc:
        _fail("config", f"acquire.py: bad numeric argument ({exc})")
    stop_at = frozenset(n for n in (sys.argv[5] if len(sys.argv) > 5 else "").split(",") if n)

    try:
        from playwright.sync_api import sync_playwright
    except ImportError as exc:
        _fail(
            "config",
            "the Reddit connector needs Playwright; install it with "
            "`pip install playwright` and run `playwright install chromium`. "
            f"({exc})",
        )

    try:
        with sync_playwright() as pw:
            context = _launch_scrubbed_context(pw, session_dir, headless=headless)
            try:
                page = context.new_page()
                # Establish a real www.reddit.com document for the
                # same-origin fetches below (see _ANCHOR_URL). Deliberately
                # not checking the navigation status: a blocked page
                # still sets the origin, and the me.json fetch produces
                # the real, actionable error.
                page.goto(_ANCHOR_URL, wait_until="load")
                _require_login_cookie(context)
                name = _verify_login(page)
                children, complete, stopped = _walk_saved_json(
                    page, name, max_pages, delay, stop_at
                )
                _attach_threads(page, children, min(threads, len(children)), delay)
            finally:
                context.close()
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - last-resort: never crash without JSON
        _fail("transient", f"reddit: acquisition failed: {exc}")

    print(
        json.dumps(
            {
                "ok": True,
                "account": name,
                "children": children,
                "complete": complete,
                "stopped": stopped,
            }
        )
    )
    sys.exit(0)


if __name__ == "__main__":
    main()
