"""Command line.

  python -m jobreport run [--date YYYY-MM-DD] [--source sample|file --input FILE]
  python -m jobreport backfill --start YYYY-MM-DD --end YYYY-MM-DD
  python -m jobreport check
  python -m jobreport report [--site DIR]

The warehouse lives in ./data (or the folder in the JOBREPORT_DATA environment variable).
Exit code 0 means success, 3 means a data-quality check failed.
"""
import argparse
import sys
import time
from datetime import date, timedelta

from . import pipeline, report


def _day(s):
    return date.fromisoformat(s)


def main(argv=None):
    ap = argparse.ArgumentParser(prog="jobreport", description="LatAm tech job pipeline and weekly report")
    ap.add_argument("--data", help="data folder (default ./data or $JOBREPORT_DATA)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="extract, load, transform and check one day")
    r.add_argument("--date", type=_day, default=date.today() - timedelta(days=1), help="default: yesterday")
    r.add_argument("--source", choices=["sample", "file"], default="sample")
    r.add_argument("--input", help="JSON Lines file of postings, for --source file")
    b = sub.add_parser("backfill", help="load every day in a range, then transform and check once")
    b.add_argument("--start", type=_day, required=True)
    b.add_argument("--end", type=_day, required=True)
    sub.add_parser("check", help="run the data-quality checks")
    p = sub.add_parser("report", help="write the weekly HTML pages")
    p.add_argument("--site", default="site")
    args = ap.parse_args(argv)

    t = time.perf_counter()
    try:
        if args.cmd == "run":
            if args.source == "file" and not args.input:
                ap.error("--source file needs --input")
            counts = pipeline.run_day(args.date, args.source, args.input, args.data)
            print(f"{args.date}: " + ", ".join(f"{k} {v}" for k, v in counts.items()))
        elif args.cmd == "backfill":
            if args.end < args.start:
                ap.error("--end is before --start")
            days, counts = pipeline.backfill(args.start, args.end, data_dir=args.data)
            print(f"loaded {days} days: " + ", ".join(f"{k} {v}" for k, v in counts.items()))
        elif args.cmd == "check":
            n = pipeline.check(args.data)
            print(f"all {n} checks passed")
        elif args.cmd == "report":
            weeks = report.build(args.site, args.data)
            print(f"wrote {len(weeks)} weekly pages to {args.site}")
    except pipeline.QualityError as err:
        print("data-quality checks failed:", file=sys.stderr)
        for name, n in err.failures:
            print(f"  {name}: {n} bad row(s)", file=sys.stderr)
        return 3
    print(f"took {time.perf_counter() - t:.2f} s", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
