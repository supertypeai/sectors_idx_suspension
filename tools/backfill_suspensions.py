"""Backfill the suspension table month by month through the normal pipeline.

The pipeline already accepts a window (`--start_date/--end_date`); this only drives it over a
series of months, collects what each window did, and fails when a window fails. Nothing here
talks to IDX itself, so the transport (proxy, fingerprints) is exactly the one the daily run
uses — no second code path to keep in sync.

Run from the repo root (needs SUPABASE_URL / SUPABASE_KEY, and PROXY in CI):
  python tools/backfill_suspensions.py --from 2026-01 --to 2026-08 --dry-run
  python tools/backfill_suspensions.py --months 2026-01,2026-07
"""
import argparse
import calendar
import re
import subprocess
import sys

PIPELINE = "pipeline.py"
UPSERTED = re.compile(r"Successfully upserted (\d+) records")
DRY = re.compile(r"dry run: (\d+) row\(s\) would be upserted")
KEPT = re.compile(r"L4 gate kept (\d+) of (\d+)")
FAILED = re.compile(r"exiting non-zero|Traceback|RuntimeError")


def month_windows(start: str, end: str) -> list[tuple[str, str, str]]:
    """[(label, start_date, end_date)] for every month in [start, end], inclusive."""
    def parse(text: str) -> tuple[int, int]:
        match = re.fullmatch(r"(\d{4})-(\d{2})", text or "")
        if not match or not 1 <= int(match.group(2)) <= 12:
            raise SystemExit(f"bad month {text!r}, expected YYYY-MM")
        return int(match.group(1)), int(match.group(2))

    first, last = parse(start), parse(end)
    if first > last:
        raise SystemExit(f"--from {start} is after --to {end}")
    out, year, month = [], first[0], first[1]
    while (year, month) <= last:
        last_day = calendar.monthrange(year, month)[1]
        out.append((f"{year}-{month:02d}", f"{year}{month:02d}01", f"{year}{month:02d}{last_day:02d}"))
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return out


def run_window(start: str, end: str, dry_run: bool) -> dict:
    command = [sys.executable, PIPELINE, "--start_date", start, "--end_date", end]
    if dry_run:
        command.append("--dry-run")
    result = subprocess.run(command, capture_output=True, text=True)
    output = (result.stdout or "") + (result.stderr or "")
    dry = DRY.search(output)
    upserted = UPSERTED.search(output)
    kept = KEPT.findall(output)
    return {
        "returncode": result.returncode,
        "rows": int(dry.group(1)) if dry else (int(upserted.group(1)) if upserted else 0),
        "kept": sum(int(k) for k, _ in kept),
        "candidates": sum(int(c) for _, c in kept),
        "failed": bool(FAILED.search(output)) or result.returncode != 0,
        "output": output,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Month-by-month suspension backfill")
    parser.add_argument("--from", dest="start", help="first month, YYYY-MM")
    parser.add_argument("--to", dest="end", help="last month, YYYY-MM (inclusive)")
    parser.add_argument("--months", help="explicit comma-separated months, e.g. 2026-01,2026-07")
    parser.add_argument("--dry-run", action="store_true", help="parse and gate, write nothing")
    args = parser.parse_args()

    if args.months:
        months = [m.strip() for m in args.months.split(",") if m.strip()]
        windows = [(m, *month_windows(m, m)[0][1:]) for m in months]
    elif args.start and args.end:
        windows = month_windows(args.start, args.end)
    else:
        raise SystemExit("pass --months, or both --from and --to")

    print(f"{'month':<8} {'rows':>6} {'kept':>6} {'candidates':>11}  status")
    failures = []
    for label, start, end in windows:
        result = run_window(start, end, args.dry_run)
        status = "FAILED" if result["failed"] else ("dry run" if args.dry_run else "written")
        print(f"{label:<8} {result['rows']:>6} {result['kept']:>6} {result['candidates']:>11}  {status}")
        if result["failed"]:
            failures.append(label)
            tail = [line for line in result["output"].splitlines() if line.strip()][-3:]
            for line in tail:
                print(f"    {line[:150]}")

    print(f"\n{len(windows) - len(failures)}/{len(windows)} window(s) ok"
          f"{' (dry run, nothing written)' if args.dry_run else ''}")
    if failures:
        print(f"failed windows: {', '.join(failures)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
