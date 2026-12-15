"""Records a real run of a command for the replay page in docs/ (docs/index.html plays docs/recording/run.json).

    python tools/record_run.py [--out docs/recording] [--watch "docs/*.png"] -- <command and its arguments>

Every line the command prints (stdout and stderr together) is saved with the second it appeared. Every picture
that matches --watch, or is written into the folder in the environment variable RECORD_SHOTS (which this script
sets for the command), is copied into the output folder with the second it was written. Nothing is invented or
edited afterwards, except that the home folder in paths is shortened to ~ and ANSI colour codes are removed.
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\r")
HOME = str(Path.home())


def machine() -> str:
    cpu = platform.processor()
    if sys.platform == "win32":
        try:
            cpu = subprocess.run(["powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name"],
                                 capture_output=True, text=True, timeout=30).stdout.strip() or cpu
        except Exception:
            pass
    return f"{platform.system()} {platform.release()}, {cpu}"


def clean(text: str) -> str:
    text = ANSI.sub("", text)
    for home in {HOME, HOME.replace("\\", "/")}:
        text = text.replace(home, "~")
    return text


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="docs/recording")
    parser.add_argument("--watch", action="append", default=[])
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command and args.command[0] == "--" else args.command
    if not command:
        parser.error("give the command after --")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for old in list(out.glob("shot-*.png")) + list(out.glob("tmp-*.png")) + [out / "run.json"]:
        old.unlink(missing_ok=True)   # about.json, written by hand, stays
    raw = out / "raw"
    shutil.rmtree(raw, ignore_errors=True)
    raw.mkdir(parents=True)
    env = dict(os.environ, PYTHONUNBUFFERED="1", RECORD_SHOTS=str(raw.resolve()), FORCE_COLOR="0", NO_COLOR="1")

    def pictures() -> dict[str, float]:
        found = {}
        for pattern in args.watch + [str(raw / "*.png")]:
            for f in glob.glob(pattern):
                found[f] = os.path.getmtime(f)
        return found

    before = pictures()
    shots: list[dict] = []
    lines: list[dict] = []
    start = time.time()
    started = dt.datetime.now().astimezone()
    stop = threading.Event()

    def watch() -> None:
        seen = dict(before)
        while not stop.is_set():
            for f, mtime in pictures().items():
                if seen.get(f) != mtime:
                    time.sleep(0.3)   # let the writer finish
                    seen[f] = os.path.getmtime(f)
                    name = f"tmp-{len(shots) + 1:03d}.png"
                    shutil.copyfile(f, out / name)
                    # the time the picture was written, not the time it was noticed
                    shots.append({"t": round(max(0.0, seen[f] - start), 2), "file": name, "source": Path(f).name})
            stop.wait(0.25)

    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
    for raw_line in iter(process.stdout.readline, b""):
        text = clean(raw_line.decode("utf-8", "replace").rstrip("\n"))
        sys.stdout.write(text + "\n")
        sys.stdout.flush()
        lines.append({"t": round(time.time() - start, 2), "text": text})
    code = process.wait()
    time.sleep(1.0)
    stop.set()
    watcher.join()
    shutil.rmtree(raw, ignore_errors=True)
    shots.sort(key=lambda s: s["t"])
    for n, s in enumerate(shots, 1):
        final = f"shot-{n:02d}.png"
        (out / s["file"]).rename(out / final)
        s["file"] = final
    run = {
        "started": started.isoformat(timespec="seconds"),
        "date": started.date().isoformat(),
        "machine": machine(),
        "command": " ".join(command),
        "exit_code": code,
        "duration_s": round(time.time() - start, 1),
        "lines": lines,
        "shots": shots,
    }
    (out / "run.json").write_text(json.dumps(run, ensure_ascii=False, indent=0), encoding="utf-8")
    print(f"recorded {len(lines)} lines and {len(shots)} pictures in {run['duration_s']} s, exit code {code} -> {out}")
    return code


if __name__ == "__main__":
    sys.exit(main())
