"""Open a visible browser so a person can sign in, then save the session.

Run by `dbs-web`'s capture job as
`python -u -c <this source> <kind> <login_url> <out> <timeout_secs>`:

- `browser_session`: `out` is the persistent profile directory. The
  connector reopens it later with Playwright's own Chromium, so the
  login uses that same browser.
- `browser_cookies` / `browser_storage_state`: the login runs in a
  throwaway profile, preferring the installed Chrome or Edge (Google
  refuses sign-in from browsers it flags as automated). Its Playwright
  storage state (cookies plus local storage) is written to `out` as
  JSON. The caller turns it into the file the connector reads.

The person finishes by closing the browser window. The state is read
every second while the window is open, because nothing can be read
once it has closed. If `timeout_secs` passes first, the browser is
closed and the session saved as it was.

Exit codes: 0 saved; 1 failed (reason on stderr); 3 no browser could be
started (the caller installs Playwright's Chromium and tries again).
"""

import json
import shutil
import sys
import tempfile
import time
from pathlib import Path

LAUNCH_ARGS = ["--disable-blink-features=AutomationControlled"]
# Without this flag the browser shows the "controlled by automated
# software" bar and Google rejects the sign-in.
IGNORE_DEFAULT_ARGS = ["--enable-automation"]
NO_BROWSER_EXIT = 3


def launch(pw, profile: Path, channels: list, headless: bool = False):
    """The first browser in `channels` that starts (None = bundled)."""
    errors = []
    for channel in channels:
        kwargs = dict(
            user_data_dir=str(profile),
            headless=headless,
            no_viewport=True,
            args=LAUNCH_ARGS,
            ignore_default_args=IGNORE_DEFAULT_ARGS,
        )
        if channel:
            kwargs["channel"] = channel
        try:
            return pw.chromium.launch_persistent_context(**kwargs)
        except Exception as e:  # noqa: BLE001 - try the next browser
            first_line = (str(e).strip().splitlines() or ["?"])[0]
            errors.append(f"{channel or 'Playwright Chromium'}: {first_line}")
    print("could not start a browser: " + "; ".join(errors), file=sys.stderr)
    sys.exit(NO_BROWSER_EXIT)


def local_storage(page) -> "dict | None":
    """`{"origin", "localStorage"}` for an open page, in storageState's shape."""
    try:
        return page.evaluate(
            "() => ({origin: location.origin, localStorage:"
            " Object.keys(localStorage).map(k => ({name: k, value: localStorage.getItem(k)}))})"
        )
    except Exception:  # noqa: BLE001 - navigating, closed, or an opaque origin
        return None


def snapshot(context) -> dict:
    """The session in Playwright's storageState shape, without opening tabs.

    `context.storage_state()` is not used: to read local storage it opens
    a page for every origin that has some, which flashes a tab on screen
    each time it is called, once a second, so the person can't sign in.
    Cookies come from the browser directly; local storage only from the
    tabs the person already has open.
    """
    origins = {}
    for page in context.pages:
        entry = local_storage(page)
        if entry and entry["origin"].startswith("http"):
            origins[entry["origin"]] = entry
    return {"cookies": context.cookies(), "origins": list(origins.values())}


def wait_for_close(context, timeout: float):
    """The context's last session snapshot before the window closed."""
    state = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if not context.pages:
                break
            state = snapshot(context)
        except Exception:  # noqa: BLE001 - the browser was closed
            break
        time.sleep(1)
    else:
        print("Timed out waiting; saving the session as it is now.", flush=True)
    try:
        context.close()
    except Exception:  # noqa: BLE001 - already closed
        pass
    return state


# How long a cookie that had no expiry (a browser-session cookie) is kept
# when written into the saved profile. Chromium drops session cookies when
# it restarts, and the connector restarts it on every run.
SESSION_COOKIE_DAYS = 30


def persist_cookies(pw, profile: Path, cookies: list) -> int:
    """Write `cookies` into the profile and return how many it keeps.

    Chromium saves cookies to disk only every ~30s and on a clean
    shutdown. When the person closes the window, the browser is gone
    before it saves, so a login made just before closing never reached
    the profile. The script reads the cookies every second while the
    window is open, so this reopens the profile in the background, adds
    them, shuts it down cleanly (which saves them), and reopens it once
    more to count what was kept.
    """
    expires = time.time() + SESSION_COOKIE_DAYS * 86400
    fixed = []
    for cookie in cookies:
        cookie = dict(cookie)
        if cookie.get("expires", -1) <= 0:
            cookie["expires"] = expires
        fixed.append(cookie)
    context = launch(pw, profile, [None], headless=True)
    context.clear_cookies()
    context.add_cookies(fixed)
    context.close()
    context = launch(pw, profile, [None], headless=True)
    kept = len(context.cookies())
    context.close()
    return kept


def main() -> None:
    kind, login_url, out, timeout = sys.argv[1:5]
    # Chromium given a Windows `\\?\` verbatim profile path silently fails
    # to save cookies, so the login would be lost.
    out = Path(out.removeprefix("\\\\?\\"))
    from playwright.sync_api import sync_playwright

    session = kind == "browser_session"
    if session:
        out.mkdir(parents=True, exist_ok=True)
        profile, channels = out, [None]
    else:
        profile = Path(tempfile.mkdtemp(prefix="dbs-capture-"))
        channels = ["chrome", "msedge", None]
    try:
        with sync_playwright() as pw:
            context = launch(pw, profile, channels)
            page = context.pages[0] if context.pages else context.new_page()
            page.goto(login_url)
            print(
                "A browser window is open. Sign in there, then close the "
                "window to save the login.",
                flush=True,
            )
            state = wait_for_close(context, float(timeout))
            if session and state and state["cookies"]:
                kept = persist_cookies(pw, profile, state["cookies"])
                if kept == 0:
                    print("the browser profile didn't keep any cookies", file=sys.stderr)
                    sys.exit(1)
                print(f"Saved the browser profile with {kept} cookies.", flush=True)
    finally:
        if not session:
            shutil.rmtree(profile, ignore_errors=True)

    if session:
        if not (state and state["cookies"]):
            print("the browser closed before any cookies could be read", file=sys.stderr)
            sys.exit(1)
        return
    if state is None:
        print("the browser closed before the page could be read", file=sys.stderr)
        sys.exit(1)
    out.write_text(json.dumps(state), encoding="utf-8")
    print(f"Saved {len(state.get('cookies', []))} cookies.", flush=True)


if __name__ == "__main__":
    main()
