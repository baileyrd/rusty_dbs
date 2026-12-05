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
<max_pages> <delay_seconds> [<request_file>]`. The backup connector
passes no request file and gets the whole saved feed. The knowledge
pipeline (Mill Board #1664, #1665, #1666) passes a JSON request file:

  {"mode": "saved", "skip": [...], "threads": N}
           walk the whole saved feed; leave out children named in `skip`
           (already ingested); fetch the thread around each of the oldest N children kept
           and attach it as `thread` (the raw two-listing JSON array) or,
           when Reddit has no such thread (404) or answers malformed
           JSON, `thread_error`.
  {"mode": "ids", "ids": [...]}
           fetch these fullnames, each with its thread: a post from its
           own thread, a comment through /api/info; ids Reddit does not
           serve are `missing`.
  {"mode": "followed", "per_subreddit": N, "skip": [...]}
           list the subscribed subreddits, take each one's top N posts
           of the week (`/r/<sub>/top.json?t=week`), leave out posts
           named in `skip`, and attach each kept post's thread. A rate
           limit that outlasts the retries ends the request early with
           what it has, and `stopped` says where.

Every request waits out an HTTP 429 (60, 120, then 240 s) before
treating it as a failure, up to 420 s of such waiting in one run.

Always emits exactly one line of JSON to
stdout and nothing else there (diagnostics go to stderr, where Rust
doesn't parse them) so the caller's line-oriented result parsing can't
be confused by, say, Playwright's own startup chatter:

  success: {"ok": true, "account": "<name>", "children": [...],
            "complete": true|false, "missing": [...],
            "subreddits": [...], "stopped": null|"<why>"}
  failure: {"ok": false, "kind": "config"|"auth"|"transient"|
            "rate_limited", "message": "..."}

Exit code mirrors `ok`: 0 on success, 1 on failure.

`complete` is true only when the walk reached the listing's end: a
well-formed Listing page with an explicitly null `after`. A walk that
stopped at `max_pages`, on a malformed page, or on a page with no
children but a cursor, is incomplete, and Rust then withholds its
reconcile marker so unseen saves are not soft-deleted.
"""

from __future__ import annotations

import json
import re
import sys
import time
from pathlib import Path
from typing import Any


def _progress(message: str) -> None:
    """One progress line on stderr, flushed so a caller echoing it shows
    it at once."""
    print(f"reddit: {message}", file=sys.stderr, flush=True)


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


# Waits (seconds) before each retry of a request Reddit answered 429.
_RATE_LIMIT_WAITS = (60, 120, 240)
# Seconds of 429 waiting allowed in one run, all requests together. The
# Rust watchdog adds the same (RATE_LIMIT_BUDGET in src/lib.rs), so the
# waits can never outlast it.
_RATE_LIMIT_BUDGET = 420
_rate_limit_waited = 0


def _get(page: Any, url: str) -> tuple[int, str]:
    """GET `url`, waiting out a 429 and retrying per _RATE_LIMIT_WAITS
    while the run's _RATE_LIMIT_BUDGET lasts; the last answer is
    returned, 429 included, for the caller to judge."""
    global _rate_limit_waited
    status, text = _page_get(page, url)
    for wait in _RATE_LIMIT_WAITS:
        if status != 429 or _rate_limit_waited + wait > _RATE_LIMIT_BUDGET:
            break
        _progress(f"HTTP 429 at {url}; retrying in {wait} s")
        time.sleep(wait)
        _rate_limit_waited += wait
        status, text = _page_get(page, url)
    return status, text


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
    status, text = _get(page, "https://www.reddit.com/api/me.json")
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
    skip: frozenset[str] = frozenset(),
) -> tuple[list[dict[str, Any]], bool]:
    """Walk the saved listing; return its children, leaving out those
    named in `skip` (already ingested), and whether the walk reached the
    listing's end.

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
        status, text = _get(page, url)
        _check_status(status, url)
        listing = _parse_listing(text)
        if listing is None:
            print(f"reddit: {url} returned a malformed listing", file=sys.stderr)
            return children, False
        page_children, after = listing
        _progress(f"saved page {_page_num + 1}: {len(page_children)} items")

        for child in page_children:
            fullname = child["data"]["name"]
            if fullname not in seen_ids:  # listings can repeat across pages
                seen_ids.add(fullname)
                if fullname not in skip:
                    children.append(child)

        if after is None:
            return children, True
        if not page_children:
            return children, False
        if delay:
            time.sleep(delay)

    return children, False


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
    page: Any,
    children: list[dict[str, Any]],
    count: int,
    delay: float,
    stop_on_rate_limit: bool = False,
) -> str | None:
    """Attach `thread` (or `thread_error`) to the oldest `count` children.

    Per item: a thread Reddit will not serve (404, or 403 for a private or
    banned subreddit; the saved feed itself was readable) or a child with
    no ids, both marked `thread_gone`, and a malformed answer, which may be
    passing and is not marked. Any other failure (401, 429, 5xx) fails the
    run through _check_status, so nothing newer than it is ingested.

    With `stop_on_rate_limit`, a 429 that outlasts _get's retries instead
    marks that child and the rest `thread_error` (not gone, so they stay
    unsettled) and returns why it stopped; otherwise None.
    """
    if count <= 0:
        return None
    pending = children[len(children) - count :]
    for done, child in enumerate(pending):
        _progress(f"thread {done + 1}/{len(pending)}")
        url = _thread_url(child)
        if url is None:
            child["thread_error"] = "no post or comment id to fetch the thread by"
            child["thread_gone"] = True
            continue
        status, text = _get(page, url)
        if status in (403, 404):
            child["thread_error"] = f"HTTP {status} from {url}"
            child["thread_gone"] = True
            continue
        if status == 429 and stop_on_rate_limit:
            for left in pending[done:]:
                left["thread_error"] = "not fetched: Reddit rate limit (HTTP 429)"
            left = len(pending) - done
            return f"Reddit rate limit (HTTP 429) at {url}; {left} threads not fetched"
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
    return None


# A fullname the script puts in a URL: a post or a comment, base-36 id.
_FULLNAME = re.compile(r"t[13]_[a-z0-9]+")
# A subreddit name as Reddit allows it.
_SUBREDDIT = re.compile(r"[A-Za-z0-9_]{2,21}")
# Subscriptions listed at most, against a runaway listing.
_MAX_SUBREDDITS = 200


def _fetch_by_ids(
    page: Any, ids: list[str], delay: float
) -> tuple[list[dict[str, Any]], list[str]]:
    """The children for `ids`, in the order asked, each post with its
    thread, and the ids Reddit did not serve (deleted, or in a private or
    banned subreddit).

    A post comes from its own thread (`/comments/<id>.json`), whose first
    listing holds the post: one request each, and the address the saved
    walk's threads already use. Reddit answered the export's first
    `/api/info` batch with 403 (#1665), so that is kept only for saved
    comments, whose thread URL needs the post id /api/info supplies; a 403
    or 404 there marks them missing instead of failing the run.
    """
    found: dict[str, dict[str, Any]] = {}
    wanted = [i for i in dict.fromkeys(ids) if _FULLNAME.fullmatch(i)]
    for n, name in enumerate(wanted):
        if name.startswith("t3_"):
            child = _post_by_id(page, name)
        else:
            child = _comment_by_id(page, name, delay)
        if child is not None:
            found[name] = child
        _progress(f"ids {n + 1}/{len(wanted)} fetched")
        if delay:
            time.sleep(delay)
    children = [found[i] for i in wanted if i in found]
    missing = [i for i in ids if i not in found]
    return children, missing


def _post_by_id(page: Any, name: str) -> dict[str, Any] | None:
    """Post `name` from its thread, with the thread attached; None when
    Reddit will not serve it or answers something else."""
    url = _thread_url({"data": {"name": name}})
    if url is None:
        return None
    status, text = _get(page, url)
    if status in (403, 404):
        return None
    _check_status(status, url)
    try:
        thread = json.loads(text)
    except ValueError:
        return None
    if not (isinstance(thread, list) and len(thread) == 2):
        return None
    listing = _parse_listing(json.dumps(thread[0]))
    if listing is None or not listing[0]:
        return None
    post = listing[0][0]
    if post.get("kind") != "t3" or post["data"].get("name") != name:
        return None
    post["thread"] = thread
    return post


def _comment_by_id(page: Any, name: str, delay: float) -> dict[str, Any] | None:
    """Comment `name` through /api/info, with its thread attached; None
    when Reddit will not serve it. Two requests, so `delay` spaces them
    as it spaces every other pair (the caller waits after the second)."""
    url = f"https://www.reddit.com/api/info.json?id={name}&raw_json=1"
    status, text = _get(page, url)
    if status in (403, 404):
        return None
    _check_status(status, url)
    listing = _parse_listing(text)
    if listing is None or not listing[0]:
        return None
    comment = listing[0][0]
    if comment["data"].get("name") != name:
        return None
    if delay:
        time.sleep(delay)
    _attach_threads(page, [comment], 1, 0)
    return comment


def _subscriptions(page: Any, max_pages: int, delay: float) -> list[str]:
    """The subscribed subreddits' names, as Reddit lists them."""
    names: list[str] = []
    after: str | None = None
    for _page_num in range(max_pages):
        url = "https://www.reddit.com/subreddits/mine/subscriber.json?limit=100&raw_json=1"
        if after:
            url += f"&after={after}"
        status, text = _get(page, url)
        _check_status(status, url)
        listing = _parse_listing(text)
        if listing is None:
            _fail("transient", f"reddit: {url} returned a malformed listing")
        children, after = listing
        for child in children:
            name = child["data"].get("display_name")
            if isinstance(name, str) and _SUBREDDIT.fullmatch(name) and name not in names:
                names.append(name)
        if after is None or not children or len(names) >= _MAX_SUBREDDITS:
            break
        if delay:
            time.sleep(delay)
    names = names[:_MAX_SUBREDDITS]
    _progress(f"{len(names)} subscribed subreddits")
    return names


def _followed_top(
    page: Any,
    subreddits: list[str],
    per_subreddit: int,
    skip: frozenset[str],
    delay: float,
) -> tuple[list[dict[str, Any]], str | None]:
    """Each subreddit's top `per_subreddit` posts of the week, posts in
    `skip` left out. A subreddit Reddit will not serve (403, 404: private,
    banned) is passed over; the pipeline validates the rest. A 429 that
    outlasts _get's retries ends the listing there, keeping what was
    taken, and is returned as why it stopped."""
    kept: list[dict[str, Any]] = []
    seen: set[str] = set()
    for done, sub in enumerate(subreddits):
        url = f"https://www.reddit.com/r/{sub}/top.json?t=week&limit={per_subreddit}&raw_json=1"
        status, text = _get(page, url)
        if status in (403, 404):
            _progress(f"r/{sub} answered HTTP {status}; passed over")
            continue
        if status == 429:
            left = len(subreddits) - done
            return kept, f"Reddit rate limit (HTTP 429) at r/{sub}; {left} subreddits not listed"
        _check_status(status, url)
        listing = _parse_listing(text)
        if listing is None:
            _fail("transient", f"reddit: {url} returned a malformed listing")
        taken = 0
        for child in listing[0][:per_subreddit]:
            name = child["data"]["name"]
            if child.get("kind") == "t3" and name not in skip and name not in seen:
                seen.add(name)
                kept.append(child)
                taken += 1
        _progress(f"r/{sub} ({done + 1}/{len(subreddits)}): {taken} new posts")
        if delay:
            time.sleep(delay)
    return kept, None


def _read_request(path: str) -> dict[str, Any]:
    """The pipeline's request (see the module docs); none is the backup's
    whole-feed walk."""
    if not path:
        return {"mode": "saved"}
    try:
        request = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _fail("config", f"acquire.py: unreadable request file ({exc})")
    if not isinstance(request, dict) or request.get("mode") not in ("saved", "ids", "followed"):
        _fail("config", "acquire.py: the request needs a mode of saved, ids or followed")
    return request


def _strings(request: dict[str, Any], key: str) -> list[str]:
    value = request.get(key) or []
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        _fail("config", f"acquire.py: request {key} must be a list of strings")
    return value


def _count(request: dict[str, Any], key: str) -> int:
    value = request.get(key, 0)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        _fail("config", f"acquire.py: request {key} must be a non-negative integer")
    return value


def _run(page: Any, name: str, request: dict[str, Any], max_pages: int, delay: float) -> dict[str, Any]:
    """Carries out one request in a logged-in page; returns the result's
    fields besides ok and account."""
    result: dict[str, Any] = {"complete": False, "missing": [], "subreddits": [], "stopped": None}
    mode = request["mode"]
    if mode == "ids":
        children, result["missing"] = _fetch_by_ids(page, _strings(request, "ids"), delay)
    elif mode == "followed":
        result["subreddits"] = _subscriptions(page, max_pages, delay)
        children, listing_stop = _followed_top(
            page,
            result["subreddits"],
            _count(request, "per_subreddit"),
            frozenset(_strings(request, "skip")),
            delay,
        )
        thread_stop = _attach_threads(page, children, len(children), delay, stop_on_rate_limit=True)
        result["stopped"] = listing_stop or thread_stop
    else:
        children, result["complete"] = _walk_saved_json(
            page, name, max_pages, delay, frozenset(_strings(request, "skip"))
        )
        threads = _count(request, "threads")
        _attach_threads(page, children, min(threads, len(children)), delay)
    result["children"] = children
    return result


def main() -> None:
    if len(sys.argv) not in (5, 6):
        _fail(
            "config",
            "usage: acquire.py <session_dir> <headless> <max_pages> <delay> [<request_file>]",
        )

    # Chromium given a Windows `\\?\` verbatim path silently fails to
    # save or load the profile's cookies; older captures stored one.
    session_dir = Path(sys.argv[1].removeprefix("\\\\?\\"))
    headless = sys.argv[2].strip().lower() == "true"
    try:
        max_pages = int(sys.argv[3])
        delay = float(sys.argv[4])
    except ValueError as exc:
        _fail("config", f"acquire.py: bad numeric argument ({exc})")
    request = _read_request(sys.argv[5] if len(sys.argv) > 5 else "")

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
                result = _run(page, name, request, max_pages, delay)
            finally:
                context.close()
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - last-resort: never crash without JSON
        _fail("transient", f"reddit: acquisition failed: {exc}")

    print(json.dumps({"ok": True, "account": name, **result}))
    sys.exit(0)


if __name__ == "__main__":
    main()
