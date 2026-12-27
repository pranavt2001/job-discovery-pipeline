"""Walk through a write timeout and recovery with entirely local data."""
import argparse
from collections import Counter
from contextlib import closing
from dataclasses import asdict
from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .boards import scan_board
from .history import History
from .model import UTC, iso
from .policy import CONFIRMED_FRESHNESS, POLICY_VERSION, UNVERIFIED_ORIGINAL, publication_priority
from .replica import LostResponse, MemorySheets

REFERENCE = datetime(2025, 12, 7, 21, 0, tzinfo=UTC)
FIXTURES = Path(__file__).with_name("fixtures.json")


class FixtureReader:
    """Feed prerecorded pages to the same adapters without an HTTP client."""

    def __init__(self, pages):
        self.pages = iter(pages)

    def get(self, url):
        return next(self.pages)


def collect(history, fixtures, queue):
    """A small deterministic version of the collector with a synthetic title allowlist."""
    registry = []
    selected = []
    counts = Counter()
    with history.db:
        for fixture in fixtures:
            board = {
                "name": fixture["company"], "ats": fixture["provider"],
                "board_slug": fixture["board"], "api_endpoint": "https://jobs.example.org/",
            }
            registry.append(board)
            result = scan_board(board, FixtureReader(fixture["pages"]), None)
            if result.status != "success":
                raise ValueError(f"Incomplete board {board['name']}. Publication withheld.")
            counts["raw"] += result.raw_count
            counts["listed"] += len(result.jobs)
            history.observe_board(board, result, REFERENCE, None, None, scan_start=REFERENCE)
            for job in result.jobs:
                counts[job.freshness] += 1
                if job.title not in {"Data Engineer", "Backend Engineer"}:
                    counts["excluded"] += 1
                elif queue.blocks_staging(job) or not history.consider(job, REFERENCE):
                    counts["known"] += 1
                else:
                    selected.append(job)
        size = len(registry)
        stamp = iso(REFERENCE)
        run = {
            "run_id": "demo-001", "policy_version": POLICY_VERSION,
            "started_at": stamp, "started_at_utc": stamp, "scan_finished_at_utc": stamp,
            "candidates": [asdict(job) for job in sorted(selected, key=publication_priority)],
            "employers": [{"company": b["name"], "status": "success"} for b in registry],
            "metrics": {
                "registered": size, "attempted": size, "successful": size,
                "failed": 0, "unsupported": 0, "partial": 0, "raw_postings": counts["raw"],
                "distinct_active_postings": counts["listed"],
                "confirmed_fresh": counts[CONFIRMED_FRESHNESS],
                "timestamp_unverified": counts[UNVERIFIED_ORIGINAL],
                "filter_exclusions": {"title": counts["excluded"]}, "duplicates": counts["known"],
                "scan_status": "success", "verified_boards": size,
                "board_scan_statuses": {"success": size},
            },
        }
        history.save_manifest(run)
    return registry, run, counts


def demo(timeout=True):
    sheets = MemorySheets(lose_response=timeout)
    sheets.queue.append({"company": "Cedar Signal", "applied": True,
                         "url": "https://jobs.example.org/cedar/102?utm_source=earlier"})
    fixtures = json.loads(FIXTURES.read_text(encoding="utf-8"))
    with TemporaryDirectory() as folder:
        path = Path(folder) / "demo.sqlite"
        with closing(History(path)) as db:
            registry, run, counts = collect(db, fixtures, sheets.read_queue([]))
            print(f"Read     {counts['raw']} records across {len(registry)} boards")
            print(f"Filter   {counts['raw'] - counts['listed']} unlisted, "
                  f"{counts['excluded']} outside scope, {counts['known']} already applied")
            print(f"Stage    {len(run['candidates'])} candidates in {run['run_id']}")
            db.start_publication(run["run_id"])
            try:
                result = sheets.publish(run, registry)
            except LostResponse:
                print(f"Timeout  {sheets.row_writes} rows stored, acknowledgment lost")
            else:
                db.finish_publication(run["run_id"], result["keys"], POLICY_VERSION)

        # Reopen SQLite to show that recovery uses saved work, not a new scan.
        with closing(History(path)) as db:
            for saved in db.interrupted():
                before = sheets.row_writes
                result = sheets.publish(saved, registry)
                db.finish_publication(saved["run_id"], result["keys"], POLICY_VERSION)
                print(f"Resume   {sheets.row_writes - before} new staging writes")
            saved = db.get_manifest(run["run_id"])
            before = sheets.row_writes
            replay = sheets.publish(saved, registry)
            committed = db.db.execute("SELECT COUNT(*) FROM published").fetchone()[0]
            if not replay["already_completed"] or committed != len(replay["keys"]):
                raise RuntimeError("Replay and local state disagree")
            print(f"Replay   {sheets.row_writes - before} new staging writes")
            print(f"Result   {committed} verified job keys, {len(sheets.stage) - 1} staging rows")
    return sheets


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clean", action="store_true", help="skip the simulated timeout")
    demo(timeout=not parser.parse_args().clean)
