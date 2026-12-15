"""Checks the replay page in docs/ (a recorded real run) in Chrome or Chromium.

    python tools/check_replay.py                      serve docs/ here and check it
    python tools/check_replay.py --url https://...    check the published page
    python tools/check_replay.py --shots DIR          also save pictures of the page

The page must say near the top that it is a recording, step and play through the run, and show its pictures.
"""
from __future__ import annotations

import argparse
import functools
import http.server
import json
import sys
import threading
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url")
    parser.add_argument("--shots", type=Path)
    parser.add_argument("--channel", default=None)
    args = parser.parse_args()
    server = None
    url = args.url
    if not url:
        handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(ROOT / "docs"))
        handler.log_message = lambda *a: None
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_address[1]}/"
    run = json.loads((ROOT / "docs" / "recording" / "run.json").read_text(encoding="utf-8"))
    failures = []

    def check(ok: bool, what: str) -> None:
        print(("ok   " if ok else "FAIL ") + what)
        if not ok:
            failures.append(what)

    check(len(run["lines"]) > 0 and len(run["shots"]) >= 2, f"the recording has {len(run['lines'])} lines and {len(run['shots'])} pictures (2 or more)")
    with sync_playwright() as p:
        browser = p.chromium.launch(channel=args.channel) if args.channel else p.chromium.launch()
        page = browser.new_page(viewport={"width": 1366, "height": 1000})
        errors = []
        page.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)
        page.on("pageerror", lambda e: errors.append(str(e)))
        response = page.goto(url)
        check(response is not None and response.status == 200, f"page answers 200 ({url})")
        page.wait_for_function("window.replayReady", timeout=60_000)
        banner = page.inner_text("#banner")
        check(banner.startswith("This is a recording of a real run on " + run["date"]), "the top says it is a recording of a real run on " + run["date"])
        for _ in range(5):
            page.click("#next")
        shown = page.evaluate("window.replayState.linesShown")
        check(shown > 0, f"Step shows the run line by line ({shown} lines after 5 steps)")
        page.select_option("#speed", "100")
        page.click("#play")
        page.wait_for_timeout(2500)
        later = page.evaluate("window.replayState.linesShown")
        check(later > shown, f"Play moves on by itself ({later} lines after 2.5 s at 100x)")
        page.click("#last")
        state = page.evaluate("window.replayState")
        check(state["linesShown"] == len(run["lines"]) and state["picture"] == len(run["shots"]) - 1, "the end shows every line and the last picture")
        loaded = page.evaluate("document.querySelector('#shot').complete && document.querySelector('#shot').naturalWidth > 0")
        check(loaded, "the picture is loaded")
        if args.shots:
            args.shots.mkdir(parents=True, exist_ok=True)
            page.evaluate("window.scrollTo(0, 0)")
            page.screenshot(path=str(args.shots / "replay.png"))
        check(not errors, "no console errors" + ("" if not errors else ": " + " | ".join(errors[:3])))
        browser.close()
    if server:
        server.shutdown()
    print(f"{len(failures)} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
