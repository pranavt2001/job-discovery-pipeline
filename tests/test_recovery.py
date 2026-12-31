"""Integration and fault-injection checks for the offline portfolio snapshot."""
from contextlib import closing, redirect_stdout
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from io import StringIO
import json
from unittest import TestCase
from unittest.mock import patch

from pipeline.__main__ import FIXTURES, collect, demo, handoff_demo, partial_demo, review_demo
from pipeline.boards import SourceError
from pipeline.history import BoardJournal, History, ReviewLedger
from pipeline.model import BoardSpec, FormCheck, PostingOption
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


class ReviewTests(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "review.sqlite"
        self.book = ReviewLedger(self.path, capacity=4)
        self.addCleanup(self.book.close)
        self.a = PostingOption("atlas", "A", 1, "Hill", "desk-A", "Index maps")
        self.b = PostingOption("atlas", "B", 1, "Lake", "desk-B", "Survey lakes")
        self.pair = (self.a, self.b)

    def grade(self, option, *values):
        for value in values:
            ticket = self.book.reserve(self.pair, option.code)
            self.assertIsNotNone(ticket)
            self.book.finish(ticket, option, value)

    def test_demo_restarts_and_replays_once(self):
        with redirect_stdout(StringIO()) as out:
            review_demo()
        self.assertEqual(out.getvalue().splitlines(), [
            "East     match pending", "West     recheck interrupted",
            "Resume   selected East Point desk-E", "Handoff  recorded",
            "Replay   replayed", "Result   1 role receipt"])

    def test_no_early_rejection_and_no_mixed_terms(self):
        self.grade(self.a, 0)
        self.assertEqual(self.book.plan(self.pair)[:2], ("waiting", None))
        self.grade(self.b, 2)
        self.assertEqual(self.book.plan(self.pair)[0], "waiting")
        self.grade(self.b, 3)
        plan = self.book.plan(self.pair)
        self.assertEqual(plan[:2], ("selected", self.b))
        self.assertEqual(self.book.record(plan, self.pair), "recorded")
        self.assertEqual(self.book.record(plan, reversed(self.pair)), "replayed")
        self.assertIsNone(self.book.reserve((replace(self.b, edition=2),), "B"))

    def test_tie_uses_stable_code_and_first_grade(self):
        self.grade(self.b, 2, 3)
        self.grade(self.a, 2, 2)
        self.assertEqual(self.book.plan(reversed(self.pair))[1], self.a)

    def test_disagreement_blocks_even_a_known_match(self):
        self.grade(self.a, 3)
        self.grade(self.b, 1, 2)
        plan = self.book.plan(self.pair)
        self.assertEqual(plan[:2], ("disputed", None))
        self.assertIsNone(self.book.reserve(self.pair, "B"))
        self.assertEqual(self.book.record(plan, self.pair), "withheld")

    def test_miss_requires_complete_evidence(self):
        self.grade(self.a, 1, 0)
        self.grade(self.b, 0)
        self.assertEqual(self.book.plan(self.pair)[0], "miss")
        closed = replace(self.a, availability="closed")
        self.assertEqual(self.book.plan((closed,))[0], "closed")
        unknown = replace(self.b, availability="unknown")
        self.assertEqual(self.book.plan((closed, unknown))[0], "waiting")

    def test_outage_preserves_prior_work_until_a_fresh_check(self):
        self.grade(self.a, 3)
        self.grade(self.b, 0)
        plan = self.book.plan(self.pair)
        stale = (self.a, replace(self.b, availability="unknown"))
        self.assertEqual(self.book.plan(stale)[0], "match pending")
        self.assertEqual(self.book.record(plan, stale), "withheld")
        self.assertEqual(self.book.plan(self.pair), plan)
        self.assertIsNone(self.book.reserve(self.pair, "A"))

    def test_changed_alternative_invalidates_plan_only(self):
        self.grade(self.a, 3)
        self.grade(self.b, 0)
        plan = self.book.plan(self.pair)
        for update in (dict(target="other"), dict(edition=2), dict(duties="Map trails")):
            changed = replace(self.b, **update)
            self.assertEqual(self.book.record(plan, (self.a, changed)), "withheld")
            self.assertEqual(self.book.readings(changed), ())
        self.assertEqual(self.book.record(plan, (self.a,)), "withheld")
        self.assertEqual(self.book.readings(self.a), (3,))
        self.assertEqual(self.book.db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0], 0)

    def test_applied_alternative_remains_protected_after_restart(self):
        self.grade(self.a, 3)
        self.grade(self.b, 0)
        changed = (self.a, replace(self.b, applied=True, availability="closed"))
        self.assertEqual(self.book.record(self.book.plan(self.pair), changed), "withheld")
        self.book.close()
        other = ReviewLedger(self.path, capacity=4)
        self.addCleanup(other.close)
        self.assertEqual(other.plan((self.a,))[0], "protected")
        self.assertIsNone(other.reserve((self.a,), "A"))
        self.assertEqual(other.plan((replace(self.a, role="another"),))[0], "waiting")

    def test_badge_requires_specific_evidence(self):
        gated = replace(self.a, required_badge="Map survey", cited_badge="Map design")
        self.assertIsNone(self.book.reserve((gated,), "A"))
        self.assertEqual(self.book.plan((gated,))[0], "waiting")
        supported = replace(gated, cited_badge="Map survey")
        self.assertIsNotNone(self.book.reserve((supported,), "A"))

    def test_workers_share_capacity_and_ambiguous_attempts(self):
        second = ReviewLedger(self.path, capacity=4)
        self.addCleanup(second.close)
        ticket = self.book.reserve(self.pair, "A")
        with self.assertRaises(RuntimeError):
            second.reserve(self.pair, "B")
        second.finish(ticket, self.a, None)
        self.grade(self.a, 1, 0)
        self.grade(self.b, 2)
        self.assertIsNone(second.reserve(self.pair, "B"))
        self.assertEqual(second.plan(self.pair)[0], "waiting")
        with self.assertRaises(ValueError):
            ReviewLedger(self.path, capacity=8)

    def test_ticket_cannot_be_reused_or_redirected(self):
        ticket = self.book.reserve(self.pair, "A")
        for option, grade in ((self.b, 3), (replace(self.a, edition=2), 3),
                              (self.a, True), (self.a, 9)):
            with self.assertRaises(ValueError):
                self.book.finish(ticket, option, grade)
        self.book.finish(ticket, self.a, 2)
        with self.assertRaises(ValueError):
            self.book.finish(ticket, self.a, 3)

    def test_empty_duplicate_or_mixed_roles_fail_closed(self):
        for invalid in ((), (self.a, self.a), (self.a, replace(self.b, role="other"))):
            with self.assertRaises(ValueError):
                self.book.plan(invalid)
        with self.assertRaises(ValueError):
            replace(self.a, availability="missing")

    def test_missing_reply_blocks_a_stale_handoff(self):
        self.grade(self.a, 3)
        plan = self.book.plan((self.a,))
        ticket = self.book.reserve(self.pair, "B")
        self.assertEqual(self.book.record(plan, (self.a,)), "withheld")
        self.book.finish(ticket, self.b, 0)
        self.assertEqual(self.book.record(plan, self.pair), "withheld")
        self.assertEqual(self.book.record(self.book.plan(self.pair), self.pair), "recorded")


class HandoffTests(TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "journal.sqlite"
        self.restart()
        fixture = json.loads(FIXTURES.read_text(encoding="utf-8"))[1]
        self.board = BoardSpec(fixture["company"], fixture["provider"], fixture["board"], "A", 1)
        self.page = fixture["pages"][0]
        self.scan, jobs = self.book.observe(self.board, "A", self.page)
        self.job, = jobs
        self.key = self.job.source_key
        self.proof = FormCheck(self.key, self.job.apply_url, self.scan, 10, True, True)

    def restart(self):
        self.book = BoardJournal(self.path)
        self.addCleanup(self.book.close)

    def submit_sample(self, **updates):
        args = dict(board=self.board, job=self.job, form=self.proof, package="v1", now=10)
        return self.book.reserve(**{**args, **updates})

    def test_expansion_leaves_existing_board_current(self):
        new = replace(self.board, slug="second", endpoint="B")
        self.assertEqual(self.book.due([new, self.board]), [new])
        self.book.observe(new, "B", {"jobs": []})
        self.assertEqual(self.book.due([self.board, new]), [])
        self.assertEqual(self.book.due([replace(new, endpoint="C")]), [replace(new, endpoint="C")])

    def test_duplicate_or_empty_roster_fails(self):
        for bad in ([], [self.board, replace(self.board, policy=2)]):
            with self.assertRaises(ValueError):
                self.book.due(bad)

    def test_rollback_does_not_restore_old_success(self):
        changed = replace(self.board, policy=2)
        self.book.observe(changed, "A", self.page)
        self.book.close()
        self.restart()
        self.assertEqual(self.book.due([self.board]), [self.board])
        self.assertEqual(self.submit_sample(), "withheld")

    def test_redirect_invalidates_previous_scan(self):
        with self.assertRaises(SourceError):
            self.book.observe(self.board, "B", self.page)
        self.assertEqual(self.book.due([self.board]), [self.board])
        self.assertEqual(self.submit_sample(), "withheld")

    def test_bad_input_holds_the_board(self):
        for key, value in (("isListed", 1), ("id", ""), ("applyUrl", None),
                           ("applyUrl", self.job.apply_url + "2"), ("descriptionPlain", "")):
            page = deepcopy(self.page)
            page["jobs"][0][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(SourceError):
                self.book.observe(self.board, "A", page)
            self.assertEqual(self.book.due([self.board]), [self.board])

    def test_incomplete_or_repeated_page_cannot_certify_coverage(self):
        page = deepcopy(self.page)
        page["jobs"].append(page["jobs"][0])
        first = json.loads(FIXTURES.read_text(encoding="utf-8"))[0]["pages"][0]
        short = dict(first, jobs=self.page["jobs"])
        for bad in (page, short):
            with self.assertRaises(SourceError):
                self.book.observe(self.board, "A", bad)
            self.assertEqual(self.book.due([self.board]), [self.board])

    def test_suppressed_record_does_not_reach_handoff(self):
        self.assertEqual(len(self.page["jobs"]), 2)
        self.assertEqual(self.submit_sample(job=replace(self.job, posting_id="a2")), "withheld")

    def test_form_requires_current_identity_and_controls(self):
        for edit in (dict(upload_enabled=1), dict(accepting=False), dict(source="other"),
                     dict(route=self.job.posting_url), dict(scan=True), dict(checked=11)):
            with self.subTest(edit=edit):
                self.assertEqual(self.submit_sample(form=replace(self.proof, **edit)), "withheld")
        self.assertEqual(self.book.status(self.key), "unstarted")

    def test_expiry_is_exclusive(self):
        self.assertEqual(self.submit_sample(now=70), "withheld")
        self.assertEqual(self.submit_sample(now=69), "reserved")

    def test_new_scan_or_edited_terms_require_fresh_check(self):
        self.assertEqual(self.submit_sample(job=replace(self.job, title="Other")), "withheld")
        scan, _ = self.book.observe(self.board, "A", self.page)
        self.assertEqual(self.submit_sample(), "withheld")
        self.assertEqual(self.submit_sample(form=replace(self.proof, scan=scan)), "reserved")

    def test_second_connection_cannot_issue_another_attempt(self):
        with closing(BoardJournal(self.path)) as other:
            self.assertEqual(self.submit_sample(), "reserved")
            self.assertEqual(other.reserve(self.board, self.job, self.proof, "v2", 10), "blocked")
            self.assertEqual(other.status(self.key), "uncertain")

    def test_only_matching_receipt_can_resolve_an_interruption(self):
        confirm = self.book.confirm
        with self.assertRaises(ValueError):
            confirm(self.key, self.scan, "v1", "ok")
        self.assertEqual(self.submit_sample(), "reserved")
        self.book.close()
        self.restart()
        for args in (("other", self.scan, "v1", "ok"), (self.key, self.scan + 1, "v1", "ok"),
                     (self.key, self.scan, "v2", "ok"), (self.key, self.scan, "v1", " ")):
            with self.assertRaises(ValueError):
                self.book.confirm(*args)
            self.assertEqual(self.book.status(self.key), "uncertain")
        for _ in range(2):
            self.book.confirm(self.key, self.scan, "v1", "ok")
        with self.assertRaises(ValueError):
            self.book.confirm(self.key, self.scan, "v1", "conflict")
        self.assertEqual(self.book.status(self.key), "confirmed")
        self.assertEqual(self.submit_sample(), "blocked")

    def test_demo_runs_without_a_network(self):
        with patch("socket.socket", side_effect=AssertionError("Unexpected network access")):
            with redirect_stdout(StringIO()) as out:
                handoff_demo()
        self.assertEqual(out.getvalue().splitlines(), [
            "Refresh  1 board after a policy change", "Old form withheld", "Handoff  reserved",
            "Restart  uncertain", "Retry    blocked", "Receipt  confirmed"])
