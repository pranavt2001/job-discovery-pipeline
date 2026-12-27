"""Publication planning and verified writes, with the network transport removed."""
from abc import ABC, abstractmethod
from collections import Counter
import json
import re

from .history import AMBIGUOUS_QUEUE_IDENTITY, QueueIndex, consumer_disposition
from .model import Job, UTC, timestamp
from .policy import POLICY_VERSION, publication_label


class SheetsError(RuntimeError):
    """An input or readback failed a publication invariant."""


STAGING = "Discovery Staging"
RUNS = "Discovery Runs"
QUEUE = "Application Queue"
RUN_LOG = "Run Log"
LOG_HEADERS = ["Run started (UTC)", "Run completed (UTC)", "Boards checked", "New postings",
               "Qualified", "Ready packages", "Pending / errors", "Notes"]
OUTCOME_MARKER = re.compile(r"\bDISCOVERY_V([12])\b")
OUTCOME_LINE = re.compile(r"DISCOVERY_V([12])\s+([a-z][a-z0-9_-]*:[^:\n]+?:[\w.-]+)"
                          r"\s+(\w+)(?:\s+(.*))?$", re.I)
OUTCOMES = {"rejected", "queued_verified", "duplicate_terminal", "skipped_terminal",
            "hold_retry", "hold_review", "queued", "duplicate", "hold", "ready"}
QUEUE_HEADERS = [("Company", "Role"), ("Applied", "Status", "Job posting"),
                 ("Source", "Board + job ID")]
PACKAGE_HEADERS = [("Resume Doc", "Cover letter Doc"), ("QA / notes",)]
QUEUE_JOB_KEY = re.compile(r"\b(?:greenhouse|ashby|lever):[\w.-]+:[\w.-]+\b", re.I)
QUEUE_REQUISITION = re.compile(r"\b(?:requisition(?:[ _-]+id)?|req\s+id)\s*[:=#]\s*([\w.-]+)", re.I)
LITERAL_HYPERLINK = re.compile(r'^\s*=\s*(?:_xlfn\.)?HYPERLINK\s*\(\s*"((?:""|[^"])*)"', re.I)

STAGE_HEADERS = [
    "run_id", "stage_id", "job_key", "part_index", "part_count", "company", "title",
    "provider", "board", "posting_id", "requisition_id", "posting_url", "apply_url",
    "department", "location", "secondary_locations", "work_mode", "employment_type",
    "salary_min", "salary_max", "currency", "compensation", "original_published_at",
    "latest_published_at", "updated_at", "first_observed_at", "last_observed_at",
    "timestamp_sources", "status", "freshness", "eligibility_flags", "exclusion_reasons",
    "review_reasons", "description",
]
RUN_HEADERS = [
    "run_id", "started_at_utc", "scan_finished_at_utc", "completed_at_utc", "publication_status",
    "scan_status", "registered", "attempted", "successful", "partial", "failed", "unsupported",
    "raw_postings", "confirmed_fresh", "timestamp_unverified", "filter_exclusions", "duplicates",
    "candidates_published", "staging_rows", "source_details",
]
CELL_LIMIT = 44_000
BATCH_BYTES = 750_000


def a1(sheet, cells):
    return f"'{sheet}'!{cells}"


def encoded(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def queue_link_targets(cell):
    value = cell.get("userEnteredValue") or {}
    targets = [cell.get("hyperlink"), value.get("stringValue")]
    if match := LITERAL_HYPERLINK.match(value.get("formulaValue", "")):
        targets.append(match.group(1).replace('""', '"'))
    cell_format = (cell.get("userEnteredFormat") or {}).get("textFormat") or {}
    targets.append((cell_format.get("link") or {}).get("uri"))
    for run in cell.get("textFormatRuns") or ():
        targets.append(((run.get("format") or {}).get("link") or {}).get("uri"))
    return tuple(dict.fromkeys(target for target in targets if target))


def queue_index(registry, groups, link_targets=None):
    if len(groups) not in (3, 5):
        raise SheetsError("Application Queue response did not contain the requested ranges")
    for rows, headers in zip(groups, QUEUE_HEADERS + PACKAGE_HEADERS):
        if not rows or tuple(rows[0]) != headers:
            raise SheetsError(f"Application Queue schema mismatch at {headers[0]}")
    result = QueueIndex(registry)
    final_row = max(max(len(rows) for rows in groups), max(link_targets or {-1: None}) + 1)
    for index in range(1, final_row):
        def take(group, width):
            row = groups[group][index] if index < len(groups[group]) else []
            return (row + [None] * width)[:width]

        company, title = take(0, 2)
        applied, status, url = take(1, 3)
        provider, board_id = take(2, 2)
        package = [*take(3, 2), *take(4, 1)] if len(groups) == 5 else None
        notes = package[2] if package else None
        job_keys = set(QUEUE_JOB_KEY.findall(notes)) if isinstance(notes, str) else set()
        requisitions = set(QUEUE_REQUISITION.findall(notes)) if isinstance(notes, str) else set()
        result.add(company, title, applied, status, url, board_id, package=package,
                   extra_urls=(link_targets or {}).get(index, ()), provider=provider,
                   requisition=next(iter(requisitions)) if len(requisitions) == 1 else None,
                   source_key=next(iter(job_keys)) if len(job_keys) == 1 else None)
    return result


def consumer_outcomes(rows):
    if not rows or rows[0] != LOG_HEADERS:
        raise SheetsError("Run Log headers or history are unavailable")
    outcomes = set()
    for row in rows[1:]:
        notes = row[7] if len(row) > 7 else None
        if not isinstance(notes, str):
            continue
        for line in notes.splitlines():
            marker = OUTCOME_MARKER.search(line)
            if not marker:
                continue
            match = OUTCOME_LINE.fullmatch(line[marker.start():].strip())
            if not match or match[3] not in OUTCOMES:
                raise SheetsError("Run Log contains an unrecognized discovery outcome")
            # A downstream ready marker protects the identity even when the
            # queue record or package verification is temporarily unavailable.
            outcome = "hold_review" if match[3] == "ready" else match[3]
            outcomes.add((match[2].casefold(), int(match[1]), outcome, match[4] or ""))
    return outcomes


def coverage_metrics(registry, coverage):
    """In this fixture each company owns one board. A retry has its own scope."""
    boards = coverage["boards"]
    statuses = Counter(b["status"] for b in boards)
    full = coverage["retry_of"] is None and statuses["success"] == len(registry)
    return {
        "registered": len(registry), "attempted": len(boards),
        "successful": statuses["success"], "partial": statuses["partial"],
        "failed": statuses["failed"], "unsupported": 0,
        "raw_postings": sum(b["raw"] for b in boards),
        "distinct_active_postings": sum(len(b["ids"]) for b in boards),
        "scan_status": "success" if full else "partial",
        "verified_boards": statuses["success"], "board_scan_statuses": dict(statuses),
    }


def validate_coverage(registry, coverage, metrics, unresolved):
    """Reconcile an attempt with the roster or the preceding receipt's missing boards."""
    invalid = SheetsError("Invalid partial coverage evidence")
    try:
        roster = {(b["ats"], b["board_slug"]): b["name"] for b in registry}
        retry = coverage["retry_of"]
        expected = set(roster) if retry is None else unresolved.get(retry)
        attempted, missing, allowed = set(), set(), set()
        for item in coverage["boards"]:
            key = item["provider"], item["board"]
            raw, errors, ids = item["raw"], item["errors"], item["ids"]
            if (key in attempted or roster[key] != item["company"] or
                    type(raw) is not int or raw < 0 or type(errors) is not int or errors < 0 or
                    type(item["complete"]) is not bool or not isinstance(ids, list)):
                raise invalid
            attempted.add(key)
            if item["status"] == "success":
                if (not item["complete"] or errors or len(ids) > raw or len(ids) != len(set(ids))
                        or any(not isinstance(i, str) or not i for i in ids)):
                    raise invalid
                allowed.update((item["company"], *key, posting) for posting in ids)
            else:
                status = "partial" if raw or item["complete"] else "failed"
                if item["status"] != status or not errors or ids:
                    raise invalid
                missing.add(key)
        counts = coverage_metrics(registry, coverage)
        if (len(roster) != len(registry) or attempted != expected or not (attempted - missing) or
                counts["scan_status"] != "partial" or
                any(type(metrics[k]) is not type(v) or metrics[k] != v for k, v in counts.items())):
            raise invalid
        return allowed, missing
    except (KeyError, TypeError, AttributeError):
        raise invalid from None


def committed_staging(registry, stage, runs, *, unresolved=None):
    if not runs or runs[0] != RUN_HEADERS:
        raise SheetsError("Discovery Runs history is unavailable")
    if unresolved is None:
        unresolved = {}
    completed, allowed, current_policy = {}, {}, set()
    for row in runs[1:]:
        if not row:
            continue
        if len(row) < 6 or not row[0] or row[4] not in {"PUBLISHING", "COMPLETED"}:
            raise SheetsError("Invalid run marker")
        if row[4] == "COMPLETED":
            if row[0] in completed:
                raise SheetsError("Duplicate completed marker")
            try:
                details = json.loads(row[19]) if len(row) > 19 and row[19] else []
                if not isinstance(details, list):
                    raise ValueError
                policies = [d for d in details
                            if isinstance(d, dict) and d.get("policy_version") == POLICY_VERSION]
                if policies:
                    current_policy.add(row[0])
                if row[5] != "success" or any("coverage" in d for d in policies):
                    policy, = policies
                    coverage = policy["coverage"]
                    if (policy["status"] != row[5] or policy["distinct_candidates"] != row[17] or
                            policy["physical_staging_rows"] != row[18] or not timestamp(row[3])):
                        raise ValueError
                    metrics = coverage_metrics(registry, coverage)
                    metrics.update(zip(RUN_HEADERS, row))
                    metrics["distinct_active_postings"] = policy["active_postings"]
                    allowed[row[0]], unresolved[row[0]] = validate_coverage(
                        registry, coverage, metrics, unresolved)
            except (ValueError, KeyError, TypeError, RecursionError):
                raise SheetsError("Discovery Runs contains invalid source details") from None
            completed[row[0]] = row
    all_staged, v4_staged = QueueIndex(registry), QueueIndex(registry)
    seen = {}
    for row in stage[1:]:
        if not row or row[0] not in completed:
            continue
        if len(row) < 5 or not row[1] or not row[2]:
            raise SheetsError("Incomplete committed staging identity")
        parts = seen.setdefault(row[0], {}).setdefault(row[2], {})
        if row[3] in parts:
            raise SheetsError("Duplicate committed staging part")
        parts[row[3]] = row[4]
        if row[3] != 1:
            continue
        if len(row) < 12 or not all(row[i] for i in (2, 5, 7, 8, 9, 11)):
            raise SheetsError("An earlier staging record lacks its primary identity")
        if row[0] in allowed and (row[5], row[7], row[8], row[9]) not in allowed[row[0]]:
            raise SheetsError("Staged posting outside verified coverage")
        indexes = [all_staged]
        if row[0] in current_policy:
            indexes.append(v4_staged)
        for index in indexes:
            index.add(row[5], url=row[11], requisition=row[10], source_key=row[2], extra_urls=row[12:13])
            index.add(row[5], source_key=f"{row[7]}:{row[8].casefold()}:{row[9]}")
    for run_id, marker in completed.items():
        groups = seen.get(run_id, {})
        if (len(marker) < 19 or not marker[3] or marker[17:19] !=
                [len(groups), sum(map(len, groups.values()))] or
                any(set(parts) != set(range(1, len(parts) + 1)) or
                    set(parts.values()) != {len(parts)} for parts in groups.values())):
            raise SheetsError("Committed Discovery Runs counts do not match staging")
    return all_staged, v4_staged


def split_cell(value):
    # Conservatively count Unicode supplementary code points as two UTF-16 units.
    text = "" if value is None else str(value)
    return [text[i:i + CELL_LIMIT // 2] for i in range(0, len(text), CELL_LIMIT // 2)] or [""]


def stage_rows(run_id, job):
    desc = split_cell(job["description"])
    pay = split_cell(encoded(job["compensation"]))
    count = max(len(desc), len(pay))
    rows = []
    for part in range(count):
        job_values = [job.get(column) for column in STAGE_HEADERS[5:]] if part == 0 else []
        row = [run_id, f"{run_id}:{job['job_key']}:{part + 1}", job["job_key"], part + 1, count]
        row.extend(job_values)
        row.extend([""] * (len(STAGE_HEADERS) - len(row)))
        for field, parts in (("description", desc), ("compensation", pay)):
            row[STAGE_HEADERS.index(field)] = parts[part] if part < len(parts) else ""
        if part == 0:
            for field in ("secondary_locations", "timestamp_sources", "eligibility_flags",
                          "exclusion_reasons", "review_reasons"):
                row[STAGE_HEADERS.index(field)] = encoded(job[field])
        row = ["" if value is None else value for value in row]
        if any(isinstance(value, str) and len(value.encode("utf-16-le")) // 2 > 50_000
               for value in row):
            raise SheetsError("Other staging field exceeds a Sheets cell")
        rows.append(row)
    return rows


def run_row(run, state, candidate_count=0, stage_count=0, duplicates=0, now=None):
    metrics = run["metrics"]
    # Keep status and an error example per non-success employer in Sheets.
    # The manifest contains all per-source errors.
    details = [{"company": item["company"], "status": item["status"],
                "detail": (item.get("errors") or [item.get("limitation") or ""])[0][:250]}
               for item in run["employers"] if item["status"] != "success"]
    if run.get("policy_version") == POLICY_VERSION:
        details.append({
            "company": "", "status": metrics["scan_status"], "detail": "Policy v4 all-active discovery",
            "policy_version": POLICY_VERSION, "eligibility_scope": "all_active",
            "confirmed_fresh_semantics": "first_observed_verified_original_within_24h",
            "timestamp_unverified_semantics": "no_valid_verified_original_at_scan_start",
            "active_postings": metrics.get("distinct_active_postings"),
            "freshness_counts": metrics.get("brand_new_counts"),
            "overlapping_exclusion_counts": True,
            "distinct_candidates": candidate_count,
            "physical_staging_rows": stage_count,
            "backlog_remaining": metrics.get("backlog_remaining", 0),
        })
        if "coverage" in run:
            details[-1]["coverage"] = run["coverage"]
    return [
        run["run_id"], run["started_at_utc"], run["scan_finished_at_utc"],
        now.astimezone(UTC).isoformat(timespec="seconds") if now else "", state,
        metrics["scan_status"], metrics["registered"], metrics["attempted"],
        metrics["successful"], metrics["partial"], metrics["failed"], metrics["unsupported"],
        metrics["raw_postings"], metrics["confirmed_fresh"], metrics["timestamp_unverified"],
        encoded(metrics["filter_exclusions"]), metrics["duplicates"] + duplicates,
        candidate_count, stage_count, encoded(details),
    ]


def validate_new_manifest(run, registry, unresolved):
    metrics = run.get("metrics") or {}
    count = metrics.get("registered")
    boards = metrics.get("verified_boards")
    if run.get("policy_version") != POLICY_VERSION:
        raise SheetsError("Only a policy v4 manifest can publish new staging rows")
    if "coverage" in run:
        allowed, _ = validate_coverage(registry, run["coverage"], metrics, unresolved)
        if run["employers"] != [{"company": b["company"], "status": b["status"]}
                                for b in run["coverage"]["boards"]]:
            raise SheetsError("Board summaries differ from coverage")
        selected = set()
        for job in run["candidates"]:
            identity = job["company"], job["provider"], job["board"], job["posting_id"]
            if identity not in allowed or identity in selected:
                raise SheetsError("Candidate repeated or outside verified coverage")
            selected.add(identity)
    elif (metrics.get("scan_status") != "success" or not count or not boards or
            metrics.get("attempted") != count or metrics.get("successful") != count or
            metrics.get("board_scan_statuses") != {"success": boards} or
            any(metrics.get(key) for key in ("partial", "failed", "unsupported"))):
        raise SheetsError("An incomplete discovery scan cannot be published as COMPLETED")
    reference = timestamp(run.get("started_at_utc"))
    if not reference or reference != timestamp(run.get("started_at")):
        raise SheetsError("Discovery scan start and Discovery Runs B must denote the same instant")
    for data in run["candidates"]:
        job = Job(**data)
        if (job.status != "open" or job.exclusion_reasons or
                "historical_identity_ambiguous" in job.eligibility_flags or job.freshness != publication_label(job, reference)):
            raise SheetsError("Candidate fails the manifest publication policy")


def publication_plan(run, registry, queue, existing_stage, existing_runs):
    if (not existing_stage or not existing_runs or
            existing_stage[0] != STAGE_HEADERS or existing_runs[0] != RUN_HEADERS):
        raise SheetsError("Discovery headers do not match this publisher")
    run_id = run["run_id"]
    run_positions = [(index + 1, row) for index, row in enumerate(existing_runs[1:], 1)
                     if row and row[0] == run_id]
    if len(run_positions) > 1:
        raise SheetsError("Duplicate run ID")
    run_position, existing = (run_positions[0] if run_positions else
                              (len(existing_runs) + 1, []))
    completed = len(existing) >= 5 and existing[4] == "COMPLETED"
    unresolved = {}
    staged, v4_staged = committed_staging(registry, existing_stage, existing_runs, unresolved=unresolved)
    if not completed or "coverage" in run:
        validate_new_manifest(run, registry, unresolved)
    if existing and not completed and existing != run_row(run, "PUBLISHING"):
        raise SheetsError("In-progress marker differs from saved manifest")
    consumer_by_key = {}
    for outcome in queue.consumer_outcomes:
        consumer_by_key.setdefault(outcome[0], []).append(outcome)
    own_stage = {}
    for row in existing_stage[1:]:
        if len(row) < 5:
            if any(row):
                raise SheetsError("Incomplete staging row identity")
            continue
        if row[0] == run_id:
            if row[1] in own_stage:
                raise SheetsError("Duplicate stage ID")
            own_stage[row[1]] = row
    rows = []
    keys = []
    duplicate_keys = []
    duplicate_evidence = []
    current = QueueIndex(registry)
    for data in run["candidates"]:
        job = Job(**data)
        planned = stage_rows(run_id, data)
        existing_parts = [row[1] for row in planned if row[1] in own_stage]
        evidence = queue.blocking_evidence(job)
        if not completed and not evidence:
            keys_for_job = {job.source_key.casefold(), job.job_key.casefold()}
            consumer = consumer_disposition([item for key in keys_for_job
                                             for item in consumer_by_key.get(key, ())])
            if consumer in {"consumer_terminal", "consumer_review_hold"}:
                evidence = consumer, job.job_key
            else:
                index = v4_staged if consumer == "freshness_reconsideration" else staged
                if previous := index.match_evidence(job):
                    evidence = "existing_staging_identity", previous[1]
        if not evidence and (previous := current.match_evidence(job)):
            evidence = "same_requisition_or_url_in_batch", previous[1]
        if not existing_parts and (completed or evidence):
            duplicate_keys.append(job.job_key)
            if evidence and not completed:
                duplicate_evidence.append({"job_key": job.job_key, "source_key": job.source_key,
                                           "reason": evidence[0], "matching_identity": evidence[1]})
            continue
        if existing_parts and not completed and evidence:
            raise SheetsError("Saved staging now overlaps a blocked identity")
        keys.append(job.job_key)
        current.add(job.company, requisition=job.requisition_id, source_key=job.job_key,
                    url=job.posting_url, extra_urls=(job.apply_url,))
        for row in planned:
            observed = own_stage.pop(row[1], None)
            if observed is None:
                rows.append(row)
            elif (observed + [""] * len(row))[:len(row)] != row:
                raise SheetsError("Staging content differs from saved manifest")
    if own_stage:
        raise SheetsError("Staging contains unexpected rows for this run")
    total_parts = sum(1 for row in existing_stage[1:] if row and row[0] == run_id) + len(rows)
    if completed:
        if rows or not existing[3] or existing[17:19] != [len(keys), total_parts]:
            raise SheetsError("Completed run does not match its saved staging rows")
        if "coverage" in run or existing[5] == "partial":
            expected = run_row(run, "COMPLETED", len(keys), total_parts, len(duplicate_keys),
                               timestamp(existing[3]))
            if expected != existing:
                raise SheetsError("Completed marker differs from saved coverage")
        return {"already_completed": True, "keys": keys, "duplicate_keys": duplicate_keys,
                "duplicate_evidence": [],
                "row_count": total_parts}
    return {
        "already_completed": False, "keys": keys, "rows": rows, "row_count": total_parts,
        "next_staging_row": len(existing_stage) + 1, "run_position": run_position,
        "duplicates": sum(row["reason"] != AMBIGUOUS_QUEUE_IDENTITY for row in duplicate_evidence),
        "duplicate_keys": duplicate_keys,
        "duplicate_evidence": duplicate_evidence,
    }


def chunks(rows):
    chunk, size = [], 0
    for row in rows:
        row_size = len(encoded(row).encode("utf-8"))
        if chunk and size + row_size > BATCH_BYTES:
            yield chunk
            chunk, size = [], 0
        chunk.append(row)
        size += row_size
    if chunk:
        yield chunk


def cell(value):
    if isinstance(value, bool):
        return {"userEnteredValue": {"boolValue": value}}
    if isinstance(value, (float, int)):
        return {"userEnteredValue": {"numberValue": value}}
    return {"userEnteredValue": {"stringValue": value}}


def update_cells(sheet_id, start_row, rows):
    return {"updateCells": {
        "start": {"sheetId": sheet_id, "rowIndex": start_row - 1, "columnIndex": 0},
        "fields": "userEnteredValue",
        "rows": [{"values": [cell(value) for value in row]} for row in rows],
    }}


class Publisher(ABC):
    """Shared publication protocol. Subclasses supply workbook I/O."""

    @abstractmethod
    def now(self):
        """Return a timezone-aware completion time."""

    @abstractmethod
    def metadata(self):
        """Resolve table names, numeric identifiers and row limits."""

    @abstractmethod
    def read_queue(self, registry):
        """Return the current application identity index."""

    @abstractmethod
    def values(self, ranges):
        """Return rows in the same order as the requested ranges."""

    @abstractmethod
    def batch(self, requests):
        """Apply a group of typed writes."""

    def staging_rows(self, indices):
        rows = []
        for first in range(0, len(indices), 40):
            group = indices[first:first + 40]
            values = self.values([a1(STAGING, f"A{i}:AH{i}") for i in group])
            if len(values) != len(group) or any(len(value) != 1 for value in values):
                raise SheetsError("Could not read back every requested staging row")
            rows.extend(value[0] for value in values)
        return rows

    def publish(self, run, registry, *, prior_outcomes=()):
        tabs = self.metadata()
        if not all(name in tabs for name in (STAGING, RUNS)):
            raise SheetsError("Missing discovery tables")
        queue = self.read_queue(registry)
        log, status = self.values([a1(RUN_LOG, "A:H"), a1(QUEUE, "R1")])
        if status != [["Brand new?"]]:
            raise SheetsError("Policy v4 Application Queue column R is unavailable")
        queue.consumer_outcomes = consumer_outcomes(log).union(prior_outcomes)
        # Load the first 13 identity columns, then exact payloads for this run on retry.
        stage, runs = self.values([a1(STAGING, "A:M"), a1(RUNS, "A:T")])
        if stage and stage[0] == STAGE_HEADERS[:13]:
            stage[0] = STAGE_HEADERS
        else:
            raise SheetsError("Discovery Staging identity headers do not match")
        header, = self.values([a1(STAGING, "A1:AH1")])
        if header != [STAGE_HEADERS]:
            raise SheetsError("Discovery Staging full headers do not match")
        own_indices = [i for i, row in enumerate(stage[1:], 2) if row and row[0] == run["run_id"]]
        for index, row in zip(own_indices, self.staging_rows(own_indices)):
            stage[index - 1] = row
        plan = publication_plan(run, registry, queue, stage, runs)
        if plan["already_completed"]:
            return plan
        start = plan["next_staging_row"]
        run_index = plan["run_position"]
        for name, end in ((STAGING, start + len(plan["rows"]) - 1), (RUNS, run_index)):
            tab = tabs[name]
            size = tab["gridProperties"]["rowCount"]
            if end > size:
                self.batch([{"appendDimension": {"sheetId": tab["sheetId"], "dimension": "ROWS",
                                                 "length": max(100, end - size)}}])
        staging_id, runs_id = tabs[STAGING]["sheetId"], tabs[RUNS]["sheetId"]
        self.batch([update_cells(runs_id, run_index, [run_row(run, "PUBLISHING")])])
        for part in chunks(plan["rows"]):
            self.batch([update_cells(staging_id, start, part)])
            values = self.staging_rows(list(range(start, start + len(part))))
            if any((actual + [""] * len(expected))[:len(expected)] != expected
                   for actual, expected in zip(values, part)):
                raise SheetsError("Staging readback did not match the publication payload")
            start += len(part)
        result = run_row(run, "COMPLETED", len(plan["keys"]), plan["row_count"],
                         plan["duplicates"], self.now())
        self.batch([update_cells(runs_id, run_index, [result])])
        end_range = a1(RUNS, f"A{run_index}:T{run_index}")
        if self.values([end_range]) != [[result]]:
            raise SheetsError("Could not read back the completed run marker")
        return plan
