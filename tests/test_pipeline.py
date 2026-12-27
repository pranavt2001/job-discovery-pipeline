from dataclasses import asdict
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pipeline.history import History, QueueIndex, freshness
from pipeline.model import Job, UTC, add_date, canonical_url, iso, plain_html
from pipeline.policy import CONFIRMED_FRESHNESS, POLICY_VERSION
from pipeline.replica import MemorySheets
from pipeline.publication import (RUN_HEADERS, STAGE_HEADERS, SheetsError,
                                  publication_plan, queue_index, run_row, stage_rows)
from pipeline.boards import SourceError, Scan, scan_board, listing_pages

NOW = datetime(2025, 12, 7, 21, 0, tzinfo=UTC)
CUTOFF = NOW - timedelta(hours=24)
GREENHOUSE = {"name": "Example Co", "ats": "greenhouse", "board_slug": "example",
              "api_endpoint": "https://boards-api.greenhouse.io/v1/boards/example/jobs?content=true",
              "aliases": ["Example Inc."]}
ASHBY = {**GREENHOUSE, "ats": "ashby",
         "api_endpoint": "https://api.ashbyhq.com/posting-api/job-board/example?includeCompensation=true"}


def job(**extra):
    values = {"company": "Example Co", "title": "Senior Data Engineer", "provider": "greenhouse",
              "board": "example", "posting_id": "101", "location": "Madison, WI",
              "posting_url": "https://job-boards.greenhouse.io/example/jobs/101",
              "description": "Design data pipelines using Apache Spark and Kafka."}
    return Job(**(values | extra))


def verified_job(when=NOW, **extra):
    result = job(**extra)
    add_date(result, "original_published_at", iso(when), "greenhouse.first_published")
    return result


class FakeHTTP:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.urls = []

    def get(self, url):
        self.urls.append(url)
        value = self.responses.pop(0)
        if isinstance(value, Exception):
            raise value
        return value


class AdapterTests(unittest.TestCase):
    def test_greenhouse_complete_list(self):
        http = FakeHTTP({"meta": {"total": 1}, "jobs": [{
            "id": 101, "title": "Senior Data Engineer", "location": {"name": "Madison, WI"},
            "absolute_url": job().posting_url, "content": "&lt;p&gt;Learn Spark&lt;/p&gt;",
            "requisition_id": "REQ-101", "first_published": "2025-12-07T14:00:00-08:00",
            "updated_at": "2025-12-07T13:00:00-08:00", "departments": [{"name": "Engineering"}],
        }]})
        scan = scan_board(GREENHOUSE, http, CUTOFF)
        self.assertEqual(scan.status, "success")
        self.assertEqual(len(http.urls), 1)
        actual, = scan.jobs
        self.assertEqual(actual.requisition_id, "REQ-101")
        self.assertEqual(actual.description, "Learn Spark")
        self.assertEqual(actual.department, "Engineering")
        self.assertEqual(actual.original_published_at, "2025-12-07T22:00:00.000000+00:00")
        self.assertIsNone(actual.latest_published_at)

    def test_greenhouse_detail_first_published_and_updated_are_distinct(self):
        modified = "2025-12-07T14:15:00Z"
        first = "2025-11-30T08:00:00Z"
        http = FakeHTTP({"jobs": [{
            "id": "101", "title": "Data Engineer", "absolute_url": job().posting_url,
            "updated_at": modified,
        }]}, {"id": "101", "first_published": first, "content": "<p>Data pipelines</p>"})
        scan = scan_board(GREENHOUSE, http, CUTOFF)
        self.assertTrue(http.urls[1].endswith("/jobs/101?pay_transparency=true"))
        self.assertEqual(scan.status, "success")
        actual, = scan.jobs
        self.assertEqual(actual.original_published_at, iso(datetime.fromisoformat(first[:-1] + "+00:00")))
        self.assertEqual(freshness(actual, None, None, NOW, CUTOFF, 24),
                         "confirmed_original_older_than_24h")

    def test_greenhouse_unknown_date_retains_listing_description(self):
        http = FakeHTTP({"jobs": [{"id": "101", "title": "Data Engineer",
                                   "absolute_url": job().posting_url, "content": "<p>Build ETL</p>",
                                   "updated_at": "2025-12-07T14:15:00Z"}]},
                        SourceError("HTTP 503"))
        scan = scan_board(GREENHOUSE, http, CUTOFF)
        self.assertEqual(scan.status, "success")
        self.assertEqual(len(http.urls), 1)
        self.assertEqual(scan.jobs[0].description, "Build ETL")
        self.assertIsNone(scan.jobs[0].original_published_at)
        self.assertEqual(freshness(scan.jobs[0], None, None, NOW, CUTOFF, 24),
                         "original_publication_unverified")

    def test_ashby_uses_recent_publication_without_inventing_original(self):
        url = "https://jobs.ashbyhq.com/example/351a9d1c-a3cc-498f-a6ec-fcb3af0a3d12"
        record = {"jobUrl": url, "applyUrl": url + "/application", "title": "Data Engineer",
                  "isListed": True, "isRemote": True, "workplaceType": "Hybrid",
                  "descriptionPlain": "Build ETL", "location": "Madison",
                  "secondaryLocations": [{"location": "Milwaukee"}],
                  "publishedAt": "2025-12-07T10:00:01.123Z", "employmentType": "FullTime"}
        http = FakeHTTP({"jobs": [record, {**record, "isListed": False}]})
        result = scan_board(ASHBY, http, CUTOFF)
        self.assertEqual(result.raw_count, 2)
        actual, = result.jobs
        self.assertEqual(actual.work_mode, "hybrid")
        self.assertEqual(actual.secondary_locations, ["Milwaukee"])
        self.assertEqual(actual.posting_id, url.rsplit("/", 1)[1])
        self.assertEqual(actual.latest_published_at, "2025-12-07T10:00:01.123000+00:00")
        self.assertEqual(freshness(actual, None, None, NOW, CUTOFF, 24),
                         "original_publication_unverified")

    def test_lever_reads_all_pages_and_requirements(self):
        url = "https://jobs.lever.co/example/351a9d1c-a3cc-498f-a6ec-fcb3af0a3d12"
        second = "https://jobs.lever.co/example/651a9d1c-a3cc-498f-a6ec-fcb3af0a3d12"
        http = FakeHTTP([{"id": url.rsplit("/", 1)[-1], "text": "Engineer", "hostedUrl": url,
                          "descriptionPlain": "Build pipelines", "lists": [
                              {"text": "Required", "content": "<li>Apache Spark</li>"}]}],
                        [{"id": second.rsplit("/", 1)[-1], "text": "Engineer II", "hostedUrl": second,
                          "descriptionPlain": "Deploy ML"}], [])
        scan = scan_board({**GREENHOUSE, "ats": "lever"}, http, CUTOFF)
        self.assertEqual(scan.status, "success")
        self.assertEqual(scan.raw_count, 2)
        self.assertIn("Apache Spark", scan.jobs[0].description)
        self.assertIn("skip=2", http.urls[2])

    def test_failed_or_incomplete_listing_isolated(self):
        failed = scan_board(GREENHOUSE, FakeHTTP(SourceError("timeout")), CUTOFF)
        self.assertEqual(failed.status, "failed")
        reg = {**GREENHOUSE, "ats": "lever"}
        with self.assertRaisesRegex(SourceError, "Overlapping"):
            list(listing_pages(reg, FakeHTTP([{"id": "a"}], [{"id": "a"}])))

    def test_html_keeps_job_content_links(self):
        text = plain_html('<p>Read <a href="https://example.com/states">eligible states</a>.</p>'
                          '<ul><li>Apache Spark</li></ul><script>alert(1)</script>')
        self.assertIn("eligible states [https://example.com/states]", text)
        self.assertIn("Apache Spark", text)
        self.assertNotIn("alert", text)


class TimestampTests(unittest.TestCase):
    def test_missing_and_boundary_timestamps(self):
        self.assertEqual(freshness(job(), None, None, NOW, CUTOFF, 24),
                         "original_publication_unverified")
        prior = NOW - timedelta(hours=24)
        self.assertEqual(freshness(job(), None, prior, NOW, CUTOFF, 24),
                         "original_publication_unverified")
        start = datetime.fromisoformat("2026-11-01T01:15:00-07:00")
        anchor = datetime.fromisoformat("2026-11-01T01:15:00-08:00").astimezone(UTC)
        nonidentical = verified_job(start)
        self.assertEqual(freshness(nonidentical, None, None, anchor, anchor - timedelta(hours=48), 72),
                         CONFIRMED_FRESHNESS)
        self.assertEqual(freshness(nonidentical, None, None, anchor + timedelta(hours=47, seconds=1),
                                   anchor - timedelta(hours=1) + timedelta(seconds=1), 48),
                         "confirmed_original_older_than_24h")

    def test_catchup_and_republished(self):
        actual = job(latest_published_at=iso(NOW - timedelta(hours=28)))
        snapshot = NOW - timedelta(hours=49)
        self.assertEqual(freshness(actual, None, snapshot, NOW, CUTOFF, 72),
                         "original_publication_unverified")
        self.assertEqual(freshness(actual, None, snapshot, NOW, CUTOFF, 24),
                         "original_publication_unverified")
        prev = asdict(actual)
        actual.latest_published_at = iso(NOW)
        self.assertEqual(freshness(actual, prev, snapshot, NOW, CUTOFF, 72), "original_publication_unverified")


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.path = Path(self.temp.name) / "jobs.db"
        self.history = History(self.path)

    def tearDown(self):
        self.history.close()
        self.temp.cleanup()

    def observe(self, items, now=NOW, errors=None):
        with self.history.db:
            self.history.observe_board(GREENHOUSE, Scan(items, len(items), errors or [], not errors),
                                       now, now - timedelta(hours=24), 72)

    def test_only_complete_scans_can_close_a_missing_posting(self):
        self.observe([job()])
        self.observe([], NOW + timedelta(days=1), ["HTTP 503"])
        def state():
            return self.history.db.execute("SELECT status FROM postings").fetchone()[0]

        self.assertEqual(state(), "open")
        self.observe([], NOW + timedelta(days=2))
        self.assertEqual(state(), "closed")

    def test_persistent_pending_and_idempotent_identity(self):
        first = verified_job()
        self.observe([first])
        with self.history.db:
            self.assertTrue(self.history.consider(first, NOW))
        self.history.close()
        self.history = History(self.path)
        following = verified_job()
        self.observe([following], NOW + timedelta(days=1))
        self.assertEqual(following.freshness, CONFIRMED_FRESHNESS)
        self.assertEqual(following.first_observed_at, first.first_observed_at)
        with self.history.db:
            self.assertTrue(self.history.consider(following, NOW + timedelta(days=1)))
            self.history.save_manifest({"run_id": "r"})
        self.history.start_publication("r")
        self.assertEqual(len(self.history.interrupted()), 1)
        self.history.finish_publication("r", [first.job_key])
        self.assertFalse(self.history.consider(following, NOW + timedelta(days=1)))
        self.assertEqual(len(self.history.interrupted()), 0)

    def test_cross_platform_duplicate_keeps_different_genuine_requisition(self):
        first = job(requisition_id="REQ-1")
        self.observe([first])
        other = job(provider="ashby", posting_id="guid", requisition_id="req-1")
        with self.history.db:
            self.history.identify(other)
        self.assertEqual(other.job_key, first.job_key)
        distinct = job(provider="ashby", posting_id="guid-2", requisition_id="REQ-2")
        with self.history.db:
            self.history.identify(distinct)
        self.assertNotEqual(distinct.job_key, first.job_key)

    def test_existing_applied_checkbox_and_status(self):
        history = queue_index([GREENHOUSE], [
            [["Company", "Role"], ["Example Inc.", "Data Engineer"], ["Example Co", "Data Engineer"]],
            [["Applied", "Status", "Job posting"],
             [True, "Open", "https://boards.greenhouse.io/example/jobs/101?gh_src=x"],
             [False, "Skipped", "https://example.org/careers?gh_jid=102"]],
            [["Source", "Board + job ID"], ["Greenhouse", "example:101"], ["Greenhouse", "example:102"]],
        ])
        self.assertEqual(history.match(job()), "applied_checkbox")
        self.assertEqual(history.match(job(posting_id="102", posting_url="https://example.com/x")),
                         "queue_skipped")
        self.assertIsNone(history.match(job(posting_id="103", posting_url="https://example.com/y")))
        self.assertEqual(canonical_url("https://jobs.ashbyhq.com/e/id/application?utm_source=x"),
                         "https://jobs.ashbyhq.com/e/id")


def manifest(actual):
    actual.job_key = actual.source_key
    actual.freshness = CONFIRMED_FRESHNESS
    add_date(actual, "original_published_at", iso(NOW), "greenhouse.first_published")
    return {"run_id": "example-run", "policy_version": POLICY_VERSION, "started_at": iso(NOW),
            "started_at_utc": iso(NOW), "scan_finished_at_utc": iso(NOW),
            "employers": [], "candidates": [asdict(actual)],
            "metrics": {"registered": 1, "attempted": 1, "successful": 1, "partial": 0,
                        "failed": 0, "unsupported": 0, "raw_postings": 1, "confirmed_fresh": 1,
                        "timestamp_unverified": 0, "duplicates": 0, "scan_status": "success",
                        "board_scan_statuses": {"success": 1}, "verified_boards": 1,
                        "filter_exclusions": {}}}


class SheetsTests(unittest.TestCase):
    def test_long_literal_description_round_trips(self):
        desc = "=1+1" + "👋requirements" * 6000
        run = manifest(job(description=desc))
        rows = stage_rows(run["run_id"], run["candidates"][0])
        self.assertGreater(len(rows), 1)
        self.assertEqual("".join(row[-1] for row in rows), desc)
        api = MemorySheets()
        api.publish(run, [GREENHOUSE])
        self.assertEqual(api.stage[1][-1], rows[0][-1])
        self.assertEqual(api.runs[-1][18], len(rows))

    def test_failed_publish_remains_incomplete_and_retry_is_idempotent(self):
        run = manifest(job())
        api = MemorySheets(fail=True)
        with self.assertRaisesRegex(SheetsError, "Simulated"):
            api.publish(run, [GREENHOUSE])
        self.assertEqual(api.states, ["PUBLISHING"])
        api.publish(run, [GREENHOUSE])
        self.assertEqual(api.states, ["PUBLISHING", "PUBLISHING", "COMPLETED"])
        self.assertEqual(len(api.stage), 2)
        api.publish(run, [GREENHOUSE])
        self.assertEqual(len(api.stage), 2)
        self.assertEqual(api.states.count("COMPLETED"), 1)

    def test_retry_after_one_part_written_and_skip_existing_queue(self):
        run = manifest(job(description="full job description " * 3000))
        stage = stage_rows(run["run_id"], run["candidates"][0])
        plan = publication_plan(run, [GREENHOUSE], QueueIndex([GREENHOUSE]),
                                [STAGE_HEADERS, stage[0]], [RUN_HEADERS, run_row(run, "PUBLISHING")])
        self.assertEqual(plan["rows"], stage[1:])
        queue = QueueIndex([GREENHOUSE])
        queue.add("Example Co", "Data Engineer", True, "Open", job().posting_url)
        plan = publication_plan(run, [GREENHOUSE], queue, [STAGE_HEADERS], [RUN_HEADERS])
        self.assertEqual(plan["rows"], [])
        self.assertEqual(plan["duplicates"], 1)
