"""Integration and fault-injection checks for the offline portfolio snapshot."""
from contextlib import redirect_stdout
from io import StringIO
from unittest import TestCase
from unittest.mock import patch

from pipeline.__main__ import demo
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
