"""Recover from an incomplete listing or a lost write response using local fixtures."""
import argparse
from collections import Counter
from contextlib import closing
from dataclasses import asdict, replace
from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .boards import scan_board
from .history import BoardJournal, History, ReviewLedger
from .model import BoardSpec, FormCheck, PostingOption, UTC, iso
from .policy import CONFIRMED_FRESHNESS, POLICY_VERSION, UNVERIFIED_ORIGINAL, publication_priority
from .publication import coverage_metrics
from .replica import LostResponse, MemorySheets

REFERENCE = datetime(2025, 12, 7, 21, 0, tzinfo=UTC)
FIXTURES = Path(__file__).with_name("fixtures.json")


class FixtureReader:
    """Feed prerecorded pages to the same adapters without an HTTP client."""

    def __init__(self, pages):
        self.pages = iter(pages)

    def get(self, url):
        return next(self.pages)


def collect(history, fixtures, queue, *, allow_partial=False, retry_of=None):
    """A small deterministic version of the collector with a synthetic title allowlist."""
    registry = []
    attempts = []
    selected = []
    counts = Counter()
    if retry_of is not None:
        previous = history.get_manifest(retry_of)
        due = {(b["provider"], b["board"]) for b in previous["coverage"]["boards"]
               if b["status"] != "success"}
    with history.db:
        for fixture in fixtures:
            board = {
                "name": fixture["company"], "ats": fixture["provider"],
                "board_slug": fixture["board"], "api_endpoint": "https://jobs.example.org/",
            }
            registry.append(board)
            if retry_of is not None and (fixture["provider"], fixture["board"]) not in due:
                continue
            result = scan_board(board, FixtureReader(fixture["pages"]), None)
            attempts.append({
                "company": board["name"], "provider": board["ats"], "board": board["board_slug"],
                "status": result.status, "complete": result.listing_complete,
                "errors": len(result.errors), "raw": result.raw_count,
                "ids": [job.posting_id for job in result.jobs] if result.status == "success" else [],
            })
            if result.status != "success":
                # Even individually valid records could bias matching on the other boards.
                if not allow_partial:
                    raise ValueError(f"Incomplete board {board['name']}. Publication withheld.")
                continue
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
        coverage = {"boards": attempts, "retry_of": retry_of}
        metrics = coverage_metrics(registry, coverage)
        if not metrics["successful"]:
            raise ValueError("No complete board to deliver")
        stamp = iso(REFERENCE)
        run = {
            "run_id": "demo-002" if retry_of is not None else "demo-001",
            "policy_version": POLICY_VERSION,
            "started_at": stamp, "started_at_utc": stamp, "scan_finished_at_utc": stamp,
            "candidates": [asdict(job) for job in sorted(selected, key=publication_priority)],
            "employers": [{"company": b["company"], "status": b["status"]} for b in attempts],
            "metrics": {
                **metrics,
                "confirmed_fresh": counts[CONFIRMED_FRESHNESS],
                "timestamp_unverified": counts[UNVERIFIED_ORIGINAL],
                "filter_exclusions": {"title": counts["excluded"]}, "duplicates": counts["known"],
            },
        }
        if metrics["scan_status"] == "partial":
            run["coverage"] = coverage
        history.save_manifest(run)
    return registry, run, counts


def receiver(timeout):
    sheets = MemorySheets(lose_response=timeout)
    sheets.queue.append({"company": "Cedar Signal", "applied": True,
                         "url": "https://jobs.example.org/cedar/102?utm_source=earlier"})
    return sheets


def partial_demo():
    sheets = receiver(False)
    fixtures = json.loads(FIXTURES.read_text(encoding="utf-8"))
    # Keep the original total. A page with two valid jobs is still incomplete.
    page = fixtures[0]["pages"][0]
    short_page = dict(page, jobs=page["jobs"][:-1])
    first = [dict(fixtures[0], pages=[short_page]), *fixtures[1:]]
    with closing(History(":memory:")) as db:
        def deliver(pages, retry_of=None):
            registry, run, _ = collect(db, pages, sheets.read_queue([]),
                                       allow_partial=True, retry_of=retry_of)
            db.start_publication(run["run_id"])
            result = sheets.publish(run, registry)
            db.finish_publication(run["run_id"], result["keys"], POLICY_VERSION)
            return registry, run, len(result["keys"])

        registry, initial, staged = deliver(first)
        print(f"Hold     {first[0]['company']} returned {len(short_page['jobs'])} of "
              f"{page['meta']['total']} records")
        print(f"Stage    {staged} candidates from {initial['metrics']['successful']} complete boards")
        _, retry, added = deliver(fixtures, initial["run_id"])
        print(f"Retry    {retry['employers'][0]['company']} only, {added} more candidate")
        before = sheets.row_writes
        covered = set()
        for batch in (initial, retry):
            saved = db.get_manifest(batch["run_id"])
            if not sheets.publish(saved, registry)["already_completed"]:
                raise RuntimeError("Replay failed to verify a saved batch")
            covered.update((b["provider"], b["board"]) for b in saved["coverage"]["boards"]
                           if b["status"] == "success")
        committed = {row[0] for row in db.db.execute("SELECT job_key FROM published")}
        if committed != {row[2] for row in sheets.stage[1:]} or sheets.row_writes != before:
            raise RuntimeError("Replay and local state disagree")
        print(f"Coverage {len(covered)} of {len(registry)} boards across 2 partial batches")
        print(f"Replay   {sheets.row_writes - before} new staging writes")
        print(f"Result   {len(committed)} verified job keys, {len(sheets.stage) - 1} staging rows")
    return sheets


def demo(timeout=True):
    sheets = receiver(timeout)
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


def review_demo():
    """Resume an interrupted review of two postings for one fictional role."""
    east = PostingOption("radio", "east", 1, "East Point", "desk-E", "Catalog radio signals")
    west = PostingOption("radio", "west", 1, "West Bay", "desk-W", "Repair radio receivers")
    options = (east, west)
    with TemporaryDirectory() as folder:
        path = Path(folder) / "review.sqlite"
        with closing(ReviewLedger(path, capacity=4)) as book:
            book.finish(book.reserve(options, east.code), east, 3)
            print(f"East     {book.plan(options)[0]}")
            book.finish(book.reserve(options, west.code), west, 1)
            lost = book.reserve(options, west.code)
            print("West     recheck interrupted")
        with closing(ReviewLedger(path, capacity=4)) as book:
            # The fictional worker has stopped. Its lost attempt still counts.
            book.finish(lost, west, None)
            book.finish(book.reserve(options, west.code), west, 0)
            plan = book.plan(options)
            status, winner, _ = plan
            print(f"Resume   {status} {winner.location} {winner.target}")
            print(f"Handoff  {book.record(plan, options)}")
            print(f"Replay   {book.record(plan, tuple(reversed(options)))}")
            count = book.db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]
            print(f"Result   {count} role receipt")


def handoff_demo():
    """Recheck a revised board and resolve a lost reply without sending twice."""
    fixture = json.loads(FIXTURES.read_text(encoding="utf-8"))[1]
    page = fixture["pages"][0]
    board = BoardSpec(fixture["company"], fixture["provider"], fixture["board"], "feed-A", 1)
    revised = replace(board, policy=2)
    with TemporaryDirectory() as folder:
        path = Path(folder) / "board.sqlite"
        with closing(BoardJournal(path)) as book:
            first, jobs = book.observe(board, board.endpoint, page)
            job, = jobs
            form = FormCheck(job.source_key, job.apply_url, first, 10, True, True)
            print(f"Refresh  {len(book.due([revised]))} board after a policy change")
            scan, jobs = book.observe(revised, revised.endpoint, page)
            job, = jobs
            print(f"Old form {book.reserve(revised, job, form, 'draft-2', 15)}")
            current = replace(form, scan=scan, checked=16)
            print(f"Handoff  {book.reserve(revised, job, current, 'draft-2', 17)}")
            # A fictional receiver saved the packet. Its reply never arrived.
            receipt = (job.source_key, scan, "draft-2", "sample-7")
        with closing(BoardJournal(path)) as book:
            print(f"Restart  {book.status(job.source_key)}")
            print(f"Retry    {book.reserve(revised, job, current, 'draft-2', 18)}")
            book.confirm(*receipt)
            book.confirm(*receipt)
            print(f"Receipt  {book.status(job.source_key)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    scenario = parser.add_mutually_exclusive_group()
    scenario.add_argument("--clean", action="store_true", help="skip the simulated timeout")
    scenario.add_argument("--partial", action="store_true", help="retry one incomplete board")
    scenario.add_argument("--review", action="store_true", help="recover a fictional role review")
    scenario.add_argument("--handoff", action="store_true", help="verify a revised board and lost reply")
    args = parser.parse_args()
    if args.handoff:
        handoff_demo()
    elif args.review:
        review_demo()
    elif args.partial:
        partial_demo()
    else:
        demo(timeout=not args.clean)
