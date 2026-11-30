"""Decide whether unreadable suspension notices should fail the run.

One notice the parser cannot read is a data-quality note, not a broken source: it is written
to the quarantine ledger and the run stays green, so the day's good rows still land and the
job does not flap red for a notice layout nobody has taught the parser yet.

The run goes red only when the problem is systemic or persistent:
  * more than `max_per_run` unreadable notices in a single run, or
  * the same notice unreadable on `stale_runs` consecutive runs, or
  * the caller passes `failures` (a fetch/parse error that is not about one notice).

State is a tiny JSON file: {notice key: consecutive unreadable runs}. Keys that are no longer
unreadable drop out, so a fixed/gone notice clears itself without manual bookkeeping.
"""
import json
import os

STATE_PATH = "data_incomplete/idx_suspension_unreadable_state.json"
MAX_PER_RUN = 10
STALE_RUNS = 3


def notice_key(notice: dict) -> str:
    """Symbol + announcement date only: a notice whose failure mode changes (NO_DATE ->
    ERROR) is still the same unreadable notice, so its streak must keep counting."""
    symbol = notice.get("symbol") or notice.get("kode") or "?"
    return f"{symbol}|{notice.get('announcement_date', '')}"


def load_state(path: str = STATE_PATH) -> dict[str, int]:
    if not os.path.exists(path):
        return {}
    try:
        with open(path) as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return {}
    return {str(k): int(v) for k, v in (data or {}).items() if isinstance(v, (int, float, str))}


def save_state(state: dict[str, int], path: str = STATE_PATH) -> None:
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, "w") as handle:
        json.dump(state, handle, indent=1, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)          # a crash mid-write must not leave a half state file


def update(state: dict[str, int], notices: list[dict]) -> tuple[dict[str, int], list[str]]:
    """Bump this run's notices, drop the ones that are no longer unreadable."""
    current = {notice_key(n) for n in notices}
    fresh = {key: state.get(key, 0) + 1 for key in current}
    stale = sorted(key for key, runs in fresh.items() if runs >= STALE_RUNS)
    return fresh, stale


def evaluate(notices: list[dict], failures: list, state: dict[str, int],
             max_per_run: int = MAX_PER_RUN, stale_runs: int = STALE_RUNS) -> tuple[bool, str]:
    """(fatal, reason). `state` must already be the state produced by `update`."""
    if failures:
        return True, f"{len(failures)} unprocessed announcement(s)"
    if len(notices) > max_per_run:
        return True, f"{len(notices)} unreadable notices in one run (cap {max_per_run})"
    stale = sorted(key for key, runs in state.items() if runs >= stale_runs)
    if stale:
        return True, f"still unreadable after {stale_runs} runs: {', '.join(stale[:5])}"
    return False, ""
