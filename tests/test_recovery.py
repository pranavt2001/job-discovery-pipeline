"""Integration and fault-injection checks for the offline portfolio snapshot."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from unittest import TestCase
from unittest.mock import patch

from pipeline.__main__ import FIXTURES, collect, demo, partial_demo
from pipeline.history import History
from pipeline.publication import SheetsError, cell, committed_staging
from pipeline.replica import LostResponse, MemorySheets
from tests.test_pipeline import GREENHOUSE, job, manifest


class RecoveryTests(TestCase):
    def test_timeout_reopens_sqlite_without_network_or_duplicate_rows(self):
        with patch("socket.socket", side_effect=AssertionError("Unexpected network access")):
            with redirect_stdout(StringIO()) as output:
                workbook = demo()
        self.assertIn("Resume   0 new staging writes", output.getvalue())
        self.assertEqual(workbook.row_writes, 3)
        self.assertEqual(len({row[2] for row in workbook.stage[1:]}), 3)
        self.assertEqual(workbook.runs[1][17:19], [3, 3])
        self.assertEqual(workbook.states, ["PUBLISHING", "PUBLISHING", "COMPLETED"])

    def test_clean_and_interrupted_runs_publish_the_same_content(self):
        with redirect_stdout(StringIO()):
            clean = demo(timeout=False)
            interrupted = demo()
        self.assertEqual(clean.stage, interrupted.stage)
        self.assertEqual(clean.states, ["PUBLISHING", "COMPLETED"])

    def test_corrupt_row_prevents_completion(self):
        workbook = MemorySheets(lose_response=True)
        run = manifest(job())
        with self.assertRaises(LostResponse):
            workbook.publish(run, [GREENHOUSE])
        workbook.stage[1][-1] = "Changed by another writer"
        with self.assertRaisesRegex(SheetsError, "differs"):
            workbook.publish(run, [GREENHOUSE])
        self.assertEqual(workbook.states, ["PUBLISHING"])
        self.assertEqual(workbook.row_writes, 1)

    def test_replay_rejects_missing_timestamp_or_wrong_counts(self):
        for column, bad_value in [(3, ""), (17, 200), (18, 0)]:
            with self.subTest(column=column):
                workbook = MemorySheets()
                run = manifest(job())
                workbook.publish(run, [GREENHOUSE])
                workbook.runs[1][column] = bad_value
                with self.assertRaises(SheetsError):
                    workbook.publish(run, [GREENHOUSE])
                self.assertEqual(workbook.row_writes, 1)

    def test_duplicate_commit_record_blocks_new_work(self):
        workbook = MemorySheets()
        workbook.publish(manifest(job()), [GREENHOUSE])
        workbook.runs.append(workbook.runs[1].copy())
        with self.assertRaisesRegex(SheetsError, "Duplicate"):
            committed_staging([GREENHOUSE], workbook.stage, workbook.runs)

    def test_completed_zero_differs_from_an_incomplete_scan(self):
        workbook = MemorySheets()
        run = manifest(job())
        run["candidates"] = []
        workbook.publish(run, [GREENHOUSE])
        self.assertEqual(workbook.runs[1][17:19], [0, 0])
        run["run_id"] = "failed"
        run["metrics"].update(scan_status="partial", successful=0, partial=1,
                              board_scan_statuses={"partial": 1})
        with self.assertRaisesRegex(SheetsError, "incomplete"):
            workbook.publish(run, [GREENHOUSE])
        self.assertEqual(len(workbook.runs), 2)

    def test_unrecognized_decision_blocks_publication(self):
        workbook = MemorySheets()
        workbook.log.append([""] * 7 + ["DISCOVERY_V2 greenhouse:example:101 unexpected"])
        with self.assertRaisesRegex(SheetsError, "unrecognized"):
            workbook.publish(manifest(job()), [GREENHOUSE])
        self.assertEqual(workbook.states, [])

    def test_formula_like_text_is_encoded_as_a_string(self):
        text = "=SUM(A1:A100)"
        self.assertEqual(cell(text), {"userEnteredValue": {"stringValue": text}})


class CoverageTests(TestCase):
    def setUp(self):
        self.history = History(":memory:")
        self.addCleanup(self.history.close)
        self.book = MemorySheets()
        self.pages = json.loads(FIXTURES.read_text(encoding="utf-8"))
        self.short = deepcopy(self.pages)
        self.short[0]["pages"][0]["jobs"].pop()

    def collect(self, pages, **options):
        registry, run, _ = collect(self.history, pages, self.book.read_queue([]),
                                   allow_partial=True, **options)
        return registry, run

    def test_two_partial_receipts_cover_the_same_keys_as_a_clean_run(self):
        with redirect_stdout(StringIO()):
            recovered = partial_demo()
            clean = demo(timeout=False)
        self.assertEqual(recovered.row_writes, 3)
        # Only the run and part identifiers should differ.
        self.assertEqual(sorted(r[2:] for r in recovered.stage[1:]), sorted(r[2:] for r in clean.stage[1:]))
        self.assertEqual([r[4:9] for r in recovered.runs[1:]],
                         [["COMPLETED", "partial", 3, 3, 2], ["COMPLETED", "partial", 3, 1, 1]])
        self.assertEqual([r[17:19] for r in recovered.runs[1:]], [[2, 2], [1, 1]])

    def test_short_page_cannot_seed_history_and_only_the_missing_board_is_retried(self):
        registry, run = self.collect(self.short)
        self.assertEqual(len(run["candidates"]), 2)
        for query in ("SELECT source_key FROM postings", "SELECT job_key FROM identities",
                      "SELECT job_key FROM pending", "SELECT board_key FROM snapshots"):
            rows = [row[0] for row in self.history.db.execute(query)]
            self.assertTrue(rows)
            self.assertFalse(any("cedar-demo" in key for key in rows))
        self.book.publish(run, registry)
        # Attempting either healthy board again would exhaust its fixture reader.
        for page in self.pages[1:]:
            page["pages"] = []
        _, retry = self.collect(self.pages, retry_of=run["run_id"])
        self.assertEqual([b["board"] for b in retry["coverage"]["boards"]], ["cedar-demo"])

    def test_failed_only_attempt_cannot_become_a_verified_zero(self):
        failed = deepcopy(self.pages[0])
        failed["pages"] = [{}]
        for board in (self.short[0], failed):
            with self.assertRaisesRegex(ValueError, "No complete board"):
                self.collect([board])
        self.assertIsNone(self.history.db.execute("SELECT 1 FROM runs").fetchone())

    def test_partial_scope_rejects_inconsistent_evidence_before_writing(self):
        registry, initial = self.collect(self.short)
        for change in (
            lambda r: r["coverage"]["boards"].pop(),
            lambda r: r["coverage"]["boards"].append(r["coverage"]["boards"][0]),
            lambda r: r["coverage"]["boards"][1].update(complete=False),
            lambda r: r["coverage"]["boards"][0].update(ids=["101"]),
            lambda r: r["metrics"].update(attempted=1),
            lambda r: r["metrics"].update(scan_status="success"),
            lambda r: r["candidates"].append(r["candidates"][0]),
            lambda r: r["candidates"][0].update(posting_id="other"),
            lambda r: r["candidates"][0].update(company="Cedar Signal", provider="greenhouse",
                                               board="cedar-demo", posting_id="101"),
        ):
            run = deepcopy(initial)
            change(run)
            with self.assertRaises(SheetsError):
                self.book.publish(run, registry)
        self.assertEqual(self.book.states, [])

    def test_retry_requires_matching_completed_parent(self):
        registry, initial = self.collect(self.short)
        _, retry = self.collect(self.pages, retry_of=initial["run_id"])
        with self.assertRaises(SheetsError):
            self.book.publish(retry, registry)
        self.book.publish(initial, registry)
        self.book.runs[1][5] = "success"
        with self.assertRaises(SheetsError):
            self.book.publish(retry, registry)
        self.assertEqual(self.book.row_writes, 2)

    def test_partial_replay_rejects_changed_marker_or_row(self):
        registry, run = self.collect(self.short)
        self.book.publish(run, registry)
        for row, column, value in ((self.book.runs[1], 19, "[]"), (self.book.runs[1], 7, 1),
                                   (self.book.stage[1], 8, "cedar-demo"),
                                   (self.book.stage[1], -1, "Edited after delivery")):
            with patch.object(self.book, "batch", side_effect=AssertionError("Unexpected write")):
                previous = row[column]
                row[column] = value
                with self.assertRaises(SheetsError):
                    self.book.publish(run, registry)
                row[column] = previous
