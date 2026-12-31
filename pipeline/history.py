"""SQLite observations, durable manifests and matching against prior decisions."""
from dataclasses import asdict
import json
import re
import sqlite3
import unicodedata
from urllib.parse import parse_qs, urlsplit

from .boards import checked_listing
from .model import Job, identity_url, iso, source_id_from_url
from .policy import (POLICY_VERSION, publication_label, reading_state, resolve_role,
                     review_set, verified_original)


def normalized(value):
    return re.sub(r"[^\w]+", " ", unicodedata.normalize("NFKC", str(value or "")).
                  casefold()).strip()


def req_id(value):
    return str(value or "").strip().casefold()


def freshness(job, previous, prior_scan, now, cutoff, catchup_hours):
    return publication_label(job, now)


AMBIGUOUS_QUEUE_IDENTITY = "queue_identity_ambiguous"

QUEUE_STATES = ("applied_checkbox", "queue_applied", "queue_skipped", "queue_closed",
                "queue_rejected", "queue_existing", "queue_review_hold", "queue_recoverable")
GENERATION_PROBLEM = re.compile(
    r"\b(?:pending (?:generation|package)|(?:generation|document creation|connector) "
    r"(?:failed|error|interrupted)|failed (?:document )?(?:qa|quality checks?)|"
    r"missing (?:resume|cover letter|document|links?)|retry (?:generation|package))\b")


def queue_state(applied, status, package):
    if applied is True or isinstance(applied, str) and applied.strip().casefold() == "true":
        return "applied_checkbox"
    if status in {"applied", "skipped", "closed", "rejected"}:
        return f"queue_{status}"
    if package is None:
        return "queue_existing"
    resume, cover, notes = package
    generation_problem = GENERATION_PROBLEM.search(status + " " + normalized(notes))
    if status in {"needs review", "review", "on hold"} and not generation_problem:
        return "queue_review_hold"
    if generation_problem or not resume or not cover:
        return "queue_recoverable"
    return "queue_existing"


class QueueIndex:
    def __init__(self, registry):
        self.companies = {
            normalized(alias): normalized(c["name"]) for c in registry
            for alias in [c["name"], *c.get("aliases", [])]
        }
        self.urls = {}
        self.source_keys = {}
        self.req_keys = {}
        self.greenhouse_ids = {}
        self.board_ids = {}
        self.legacy_titles = {}
        self.consumer_outcomes = set()
        self.committed_staging = None
        self.v4_staging = None

    def add(self, company, title=None, applied=False, status=None, url=None, board_id=None,
            requisition=None, source_key=None, package=None, extra_urls=(), provider=None):
        company_key = self.companies.get(normalized(company), normalized(company))
        state = queue_state(applied, normalized(status), package)
        identified = False

        def index(mapping, key, evidence):
            nonlocal identified
            identified = True
            known = mapping.get(key)
            if not known or QUEUE_STATES.index(state) < QUEUE_STATES.index(known[0]):
                mapping[key] = (state, evidence)

        for candidate_url in (url, *extra_urls):
            if target := identity_url(candidate_url):
                index(self.urls, target, target)
                if url_id := source_id_from_url(target):
                    index(self.source_keys, url_id, url_id)
                query = parse_qs(urlsplit(target).query)
                for field in ("gh_jid", "gh_job"):
                    for value in query.get(field, []):
                        if company_key and value.isdigit():
                            index(self.greenhouse_ids, (company_key, value),
                                  f"{company_key}:greenhouse-posting:{value}")
        if source_key:
            index(self.source_keys, source_key.casefold(), source_key)
        if requisition and company_key:
            key = req_id(requisition)
            index(self.req_keys, (company_key, key), f"{company_key}:requisition:{key}")
        if isinstance(board_id, str) and board_id.strip() and company_key:
            key = re.sub(r"\s*[/|+:·]\s*|\s+", ":", board_id.strip().casefold())
            parts = key.split(":")
            ats = {name for name in ("greenhouse", "ashby", "lever")
                   if name in normalized(provider).split()}
            if len(parts) == 3 and parts[0] in {"greenhouse", "ashby", "lever"} and all(parts):
                index(self.source_keys, key, key)
            elif len(parts) == 2 and all(parts):
                if len(ats) == 1:
                    stable = f"{next(iter(ats))}:{key}"
                    index(self.source_keys, stable, stable)
                else:
                    index(self.board_ids, (company_key, *parts), f"{company_key}:{key}")
            elif len(parts) == 1 and re.search(r"\d", key):
                # A legacy bare value might be a requisition or a posting ID.
                index(self.req_keys, (company_key, key), f"{company_key}:requisition:{key}")
                if key.isdigit() and ats == {"greenhouse"}:
                    index(self.greenhouse_ids, (company_key, key),
                          f"{company_key}:greenhouse-posting:{key}")
        if not identified and company_key and title:
            # Company and title alone are ambiguity evidence, never a duplicate key.
            index(self.legacy_titles, (company_key, normalized(title)), f"{company_key}:{normalized(title)}")

    def match_evidence(self, job):
        company = self.companies.get(normalized(job.company), normalized(job.company))
        matches = [
            self.source_keys.get((job.job_key or job.source_key).casefold()),
            self.source_keys.get(job.source_key.casefold()),
            self.board_ids.get((company, job.board.casefold(), job.posting_id.casefold())),
            self.req_keys.get((company, req_id(job.requisition_id))),
            self.greenhouse_ids.get((company, job.posting_id)) if job.provider == "greenhouse" else None,
            *(self.urls.get(url) for url in sorted(job.urls)),
        ]
        return min((match for match in matches if match),
                   key=lambda item: QUEUE_STATES.index(item[0]), default=None)

    def match(self, job):
        evidence = self.match_evidence(job)
        return evidence[0] if evidence else None

    def blocking_evidence(self, job):
        if evidence := self.match_evidence(job):
            return evidence
        company = self.companies.get(normalized(job.company), normalized(job.company))
        legacy = self.legacy_titles.get((company, normalized(job.title)))
        return (AMBIGUOUS_QUEUE_IDENTITY, legacy[1]) if legacy else None

    def blocks_staging(self, job):
        evidence = self.blocking_evidence(job)
        return evidence[0] if evidence else None

    def needs_identity_review(self, job):
        return self.blocks_staging(job) == AMBIGUOUS_QUEUE_IDENTITY


class History:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS postings(
              source_key TEXT PRIMARY KEY, board_key TEXT NOT NULL, job_key TEXT NOT NULL,
              status TEXT NOT NULL, last_seen TEXT NOT NULL, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS by_board ON postings(board_key, status);
            CREATE TABLE IF NOT EXISTS identities(
              identity TEXT NOT NULL, job_key TEXT NOT NULL, PRIMARY KEY(identity, job_key));
            CREATE INDEX IF NOT EXISTS identities_by_job ON identities(job_key);
            CREATE TABLE IF NOT EXISTS snapshots(board_key TEXT PRIMARY KEY, completed TEXT);
            CREATE TABLE IF NOT EXISTS pending(
              job_key TEXT PRIMARY KEY, freshness TEXT NOT NULL, discovered TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS published(job_key TEXT PRIMARY KEY, run_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS suppressions(
              job_key TEXT PRIMARY KEY, reason TEXT NOT NULL, matched_identity TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS job_decisions(
              run_id TEXT NOT NULL, source_key TEXT NOT NULL, job_key TEXT NOT NULL,
              disposition TEXT NOT NULL, details TEXT NOT NULL, PRIMARY KEY(run_id, source_key));
            CREATE TABLE IF NOT EXISTS policy_migrations(
              version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS consumer_outcomes(
              job_key TEXT NOT NULL, version INTEGER NOT NULL, outcome TEXT NOT NULL,
              reason TEXT NOT NULL, PRIMARY KEY(job_key, version, outcome, reason));
            CREATE TABLE IF NOT EXISTS v4_migration_holds(
              job_key TEXT PRIMARY KEY);
            CREATE INDEX IF NOT EXISTS by_posting_job_key ON postings(job_key);
            CREATE TABLE IF NOT EXISTS v4_publications(
              job_key TEXT PRIMARY KEY, run_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS runs(
              run_id TEXT PRIMARY KEY, manifest TEXT NOT NULL, state TEXT NOT NULL);
        """)

    def close(self):
        self.db.close()

    def observe_board(self, company, result, now, cutoff, catchup_hours, *, scan_start=None):
        board_key = f"{company['name']}:{company['ats']}:{company['board_slug'].casefold()}"
        stamp = iso(now)
        for job in result.jobs:
            row = self.db.execute("SELECT payload,status FROM postings WHERE source_key=?",
                                  (job.source_key,)).fetchone()
            previous = dict(json.loads(row["payload"]), status=row["status"]) if row else None
            if previous and verified_original(prior := Job(**previous)):
                current_date = verified_original(job)
                prior_date = verified_original(prior)
                if prior_date <= (scan_start or now) and (current_date is None or prior_date < current_date):
                    job.original_published_at = prior.original_published_at
                    job.timestamp_sources["original_published_at"] = prior.timestamp_sources["original_published_at"]
            job.freshness = publication_label(job, scan_start or now)
            job.first_observed_at = previous["first_observed_at"] if previous else stamp
            job.last_observed_at = stamp
            job.timestamp_sources["first_observed_at"] = {
                "source": "local_snapshot", "confidence": "observation"}
            job.timestamp_sources["last_observed_at"] = job.timestamp_sources["first_observed_at"]
            self.identify(job)
            self.db.execute("""
                INSERT INTO postings VALUES(?,?,?,?,?,?)
                ON CONFLICT(source_key) DO UPDATE SET job_key=excluded.job_key,
                  status=excluded.status,last_seen=excluded.last_seen,payload=excluded.payload
            """, (job.source_key, board_key, job.job_key, job.status, stamp, json.dumps(asdict(job))))
        if result.status == "success":
            self.db.execute("""
                UPDATE postings SET status='closed'
                WHERE board_key=? AND status='open' AND last_seen<>?
            """, (board_key, stamp))
            self.db.execute("INSERT OR REPLACE INTO snapshots VALUES(?,?)", (board_key, stamp))

    def save_payload(self, job):
        self.db.execute("UPDATE postings SET payload=? WHERE source_key=?",
                        (json.dumps(asdict(job)), job.source_key))

    def identify(self, job):
        company = normalized(job.company)
        req = req_id(job.requisition_id)
        variants = [f"url:{company}:{u}" for u in sorted(job.urls)]
        if req:
            variants.insert(0, f"req:{company}:{req}")
        previous = self.db.execute("SELECT job_key FROM postings WHERE source_key=?",
                                   (job.source_key,)).fetchone()
        keys = set()
        for variant in variants:
            for row in self.db.execute("SELECT job_key FROM identities WHERE identity=?", (variant,)):
                key = row["job_key"]
                known_reqs = {member["identity"] for member in self.db.execute(
                    "SELECT identity FROM identities WHERE job_key=? AND identity LIKE 'req:%'", (key,))}
                if not req or not known_reqs or variants[0] in known_reqs:
                    keys.add(key)
        # Resolve only unambiguous evidence and preserve an existing stable identity.
        job.job_key = previous["job_key"] if previous else (
            next(iter(keys)) if len(keys) == 1 else job.source_key)
        if len(keys) > 1:
            job.eligibility_flags.append("historical_identity_ambiguous")
            return
        self.db.executemany("INSERT OR IGNORE INTO identities VALUES(?,?)",
                            [(variant, job.job_key) for variant in variants])

    def migrate(self, outcomes, stamp):
        with self.db:
            new = self.db.execute("INSERT OR IGNORE INTO policy_migrations VALUES(?,?)",
                                  (POLICY_VERSION, stamp)).rowcount
            if new:
                for row in self.db.execute("""SELECT job_key, details FROM job_decisions
                        WHERE disposition='excluded' AND
                        details LIKE '%original_publication_%'"""):
                    reasons = set(json.loads(row["details"]).get("exclusion_reasons", []))
                    if reasons & FRESHNESS_ONLY_REASONS and reasons - FRESHNESS_ONLY_REASONS:
                        self.db.execute("INSERT OR IGNORE INTO v4_migration_holds VALUES(?)", (row["job_key"],))
            # Keep only explicit reason codes needed for reconciliation. Run Log notes
            # can contain application-document links and other private commentary.
            self.db.executemany("INSERT OR IGNORE INTO consumer_outcomes VALUES(?,?,?,?)",
                                [(key, version, outcome, code if code in FRESHNESS_ONLY_REASONS else "")
                                 for key, version, outcome, reason in outcomes
                                 for code in [reason.casefold().strip(" .")]])

    def consumer_evidence(self, job):
        keys = {job.job_key.casefold(), job.source_key.casefold()}
        keys.update(row[0].casefold() for row in self.db.execute(
            "SELECT source_key FROM postings WHERE job_key=?", (job.job_key,)))
        outcomes = [tuple(row) for key in keys for row in self.db.execute(
            "SELECT * FROM consumer_outcomes WHERE job_key=?", (key,))]
        disposition = consumer_disposition(outcomes)
        if self.db.execute("SELECT 1 FROM v4_migration_holds WHERE job_key=?", (job.job_key,)).fetchone():
            return "mixed_legacy_exclusion_hold", job.job_key
        if disposition:
            return disposition, job.job_key
        return None

    def already_published_v4(self, job):
        return bool(self.db.execute("SELECT 1 FROM v4_publications WHERE job_key=?",
                                    (job.job_key,)).fetchone())

    def consider(self, job, reference):
        if job.status != "open" or job.exclusion_reasons or self.is_accounted_for(job):
            return False
        self.db.execute("INSERT OR IGNORE INTO pending VALUES(?,?,?)",
                        (job.job_key, job.freshness or publication_label(job, reference), job.last_observed_at))
        return True

    def accounted_for_evidence(self, job):
        row = self.db.execute("SELECT run_id FROM published WHERE job_key=?", (job.job_key,)).fetchone()
        suppression = self.db.execute("SELECT reason, matched_identity FROM suppressions WHERE job_key=?",
                                      (job.job_key,)).fetchone()
        if suppression:
            return tuple(suppression)
        if row and ("v4_freshness_reconsideration" not in job.eligibility_flags or
                    self.already_published_v4(job)):
            return ("already_accounted_for_in_history", f"{job.job_key} ({row['run_id']})")
        return None

    def is_accounted_for(self, job):
        return self.accounted_for_evidence(job) is not None

    def suppress(self, job_key, reason, matched_identity=None):
        self.db.execute("INSERT OR IGNORE INTO suppressions VALUES(?,?,?)",
                        (job_key, reason, matched_identity or job_key))
        self.db.execute("DELETE FROM pending WHERE job_key=?", (job_key,))

    def record_decision(self, run_id, job, disposition, evidence=None, holds=()):
        details = {
            "evaluation_policy_version": POLICY_VERSION,
            "freshness": job.freshness,
            "original_published_at": job.original_published_at,
            "latest_published_at": job.latest_published_at,
            "updated_at": job.updated_at,
            "timestamp_sources": job.timestamp_sources,
            "exclusion_reasons": job.exclusion_reasons,
            "review_reasons": job.review_reasons,
            "experience_evidence": job.experience_evidence,
            "holds": list(holds),
        }
        if evidence:
            details["duplicate_or_ambiguous"] = {"reason": evidence[0], "matching_identity": evidence[1]}
        self.db.execute("INSERT OR REPLACE INTO job_decisions VALUES(?,?,?,?,?)",
                        (run_id, job.source_key, job.job_key, disposition, json.dumps(details)))

    def save_manifest(self, run):
        self.db.execute("INSERT INTO runs VALUES(?,?,'scanned')",
                        (run["run_id"], json.dumps(run)))

    def get_manifest(self, run_id):
        row = self.db.execute("SELECT manifest FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return json.loads(row["manifest"]) if row else None

    def interrupted(self):
        return [json.loads(row["manifest"]) for row in self.db.execute(
            "SELECT manifest FROM runs WHERE state='publishing' ORDER BY rowid")]

    def start_publication(self, run_id):
        with self.db:
            self.db.execute("UPDATE runs SET state='publishing' WHERE run_id=? AND state<>'published'",
                            (run_id,))

    def finish_publication(self, run_id, keys, policy_version=None):
        with self.db:
            self.db.executemany("INSERT OR IGNORE INTO published VALUES(?,?)",
                                [(key, run_id) for key in keys])
            self.db.executemany("DELETE FROM pending WHERE job_key=?", [(key,) for key in keys])
            if policy_version == POLICY_VERSION:
                self.db.executemany("INSERT OR IGNORE INTO v4_publications VALUES(?,?)",
                                    [(key, run_id) for key in keys])
            self.db.execute("UPDATE runs SET state='published' WHERE run_id=?", (run_id,))


# Deliberately require an explicit freshness-only reason. Free-form mixed or
# unclear rejection notes retain their terminal status until reconciled.
FRESHNESS_ONLY_REASONS = {
    "original_publication_outside_window", "original_publication_unverified",
    "original_publication_invalid", "original_publication_in_future",
    "freshness_only", "outside_48h_window", "older_than_48_hours",
    "original_timestamp_unverified", "original_timestamp_missing",
    "older than 48 hours", "outside the 48-hour window",
    "original publication could not be verified", "original timestamp unavailable",
}
TERMINAL_OUTCOMES = {"rejected", "skipped_terminal", "queued_verified", "duplicate_terminal"}


def consumer_disposition(outcomes):
    freshness_only = False
    for _, version, outcome, reason in outcomes:
        if outcome == "hold_review":
            return "consumer_review_hold"
        if outcome in TERMINAL_OUTCOMES:
            if outcome == "rejected" and reason.casefold().strip(" .") in FRESHNESS_ONLY_REASONS:
                freshness_only = True
            else:
                return "consumer_terminal"
    return "freshness_reconsideration" if freshness_only else None


class ReviewLedger:
    """A disposable downstream store, independent of discovery and its receipts."""

    def __init__(self, path, capacity):
        if type(capacity) is not int or capacity < 0:
            raise ValueError("Invalid review capacity")
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS budget (
                id INTEGER PRIMARY KEY CHECK (id = 1), capacity INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS attempts (
                ticket INTEGER PRIMARY KEY, posting TEXT NOT NULL,
                state TEXT NOT NULL, grade INTEGER CHECK (grade BETWEEN 0 AND 3));
            CREATE UNIQUE INDEX IF NOT EXISTS one_outstanding
                ON attempts(state) WHERE state = 'reserved';
            CREATE TABLE IF NOT EXISTS protections (role TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS receipts (role TEXT PRIMARY KEY, plan TEXT NOT NULL);
        """)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO budget VALUES (1, ?)", (capacity,))
        if self.db.execute("SELECT capacity FROM budget").fetchone()[0] != capacity:
            self.close()
            raise ValueError("Cannot change the capacity of an existing review")

    def close(self):
        self.db.close()

    @staticmethod
    def _key(option):
        return json.dumps(asdict(option), sort_keys=True)

    def readings(self, option):
        rows = self.db.execute(
            "SELECT grade FROM attempts WHERE posting=? AND state='complete' ORDER BY ticket",
            (self._key(option),))
        return tuple(row[0] for row in rows)

    def _observe(self, options):
        options = review_set(options)
        role = options[0].role
        if any(item.applied for item in options):
            self.db.execute("INSERT OR IGNORE INTO protections VALUES (?)", (role,))
        protected = self.db.execute("SELECT 1 FROM protections WHERE role=?", (role,)).fetchone()
        return options, bool(protected)

    def _outstanding(self):
        return self.db.execute("SELECT 1 FROM attempts WHERE state='reserved'").fetchone() is not None

    def reserve(self, options, code):
        """Commit a slot before work starts. Uncertain attempts still consume capacity."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            options, protected = self._observe(options)
            item = next((o for o in options if o.code == code), None)
            if (protected or item is None or
                    reading_state(item, self.readings(item)) not in ("unread", "recheck")):
                return None
            if self.db.execute("SELECT 1 FROM receipts WHERE role=?", (item.role,)).fetchone():
                return None
            if self._outstanding():
                raise RuntimeError("Reconcile the outstanding attempt first")
            remaining = self.db.execute("SELECT capacity - (SELECT COUNT(*) FROM attempts) FROM budget")
            if remaining.fetchone()[0] <= 0:
                return None
            return self.db.execute("INSERT INTO attempts(posting, state) VALUES (?, 'reserved')",
                                   (self._key(item),)).lastrowid

    def finish(self, ticket, option, grade):
        """Use None only after confirming the worker stopped without a usable reply."""
        if type(ticket) is not int or (grade is not None and
                                       (type(grade) is not int or grade not in range(4))):
            raise ValueError("Invalid reading")
        state = "abandoned" if grade is None else "complete"
        with self.db:
            changed = self.db.execute(
                "UPDATE attempts SET state=?, grade=? WHERE ticket=? AND posting=? AND state='reserved'",
                (state, grade, ticket, self._key(option)))
            if not changed.rowcount:
                raise ValueError("Unknown, mismatched or spent reservation")

    def _plan(self, options):
        options, protected = self._observe(options)
        readings = {o: self.readings(o) for o in options}
        status, winner = ("protected", None) if protected else resolve_role(options, readings)
        evidence = [(self._key(o), readings[o]) for o in options]
        return status, winner, json.dumps([evidence, status, winner.code if winner else None])

    def plan(self, options):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            return self._plan(options)

    def record(self, plan, current):
        """Recheck all alternatives and deduplicate the local handoff by role."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            observed = self._plan(current)
            if observed != plan or observed[0] != "selected" or self._outstanding():
                return "withheld"
            _, winner, evidence = observed
            prior = self.db.execute("SELECT plan FROM receipts WHERE role=?", (winner.role,)).fetchone()
            if prior:
                return "replayed" if prior[0] == evidence else "withheld"
            self.db.execute("INSERT INTO receipts VALUES (?, ?)", (winner.role, evidence))
            return "recorded"


class BoardJournal:
    """One collection window. An interrupted scan supersedes any older success."""

    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS scans (
                seq INTEGER PRIMARY KEY, provider TEXT NOT NULL, slug TEXT NOT NULL,
                spec TEXT NOT NULL, listings TEXT);
            CREATE INDEX IF NOT EXISTS board_scans ON scans(provider, slug, seq);
            CREATE TABLE IF NOT EXISTS transfers (
                source TEXT PRIMARY KEY, scan INTEGER NOT NULL, package TEXT NOT NULL,
                confirmation TEXT);
        """)

    def close(self):
        self.db.close()

    @staticmethod
    def _freeze(record):
        return json.dumps(asdict(record), sort_keys=True)

    def observe(self, board, endpoint, payload):
        # Persist the attempt first. A failed parse leaves a visible coverage gap.
        with self.db:
            scan = self.db.execute(
                "INSERT INTO scans(provider, slug, spec) VALUES (?, ?, ?)",
                (*board.key, self._freeze(board))).lastrowid
        jobs = checked_listing(board, endpoint, payload)
        listings = {job.source_key: self._freeze(job) for job in jobs}
        with self.db:
            self.db.execute("UPDATE scans SET listings=? WHERE seq=?",
                            (json.dumps(listings, sort_keys=True), scan))
        return scan, jobs

    def _latest(self, board):
        row = self.db.execute(
            "SELECT seq, spec, listings FROM scans WHERE provider=? AND slug=? "
            "ORDER BY seq DESC LIMIT 1", board.key).fetchone()
        if not row or row[1] != self._freeze(board) or row[2] is None:
            return None, {}
        return row[0], json.loads(row[2])

    def due(self, roster):
        roster = tuple(roster)
        if not roster or len({b.key for b in roster}) != len(roster):
            raise ValueError("Expected a nonempty roster with unique boards")
        return [board for board in roster if self._latest(board)[0] is None]

    def reserve(self, board, job, form, package, now):
        """Return permission for one fictional handoff, even across restarts."""
        if not isinstance(package, str) or not package.strip():
            raise ValueError("Missing package revision")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            scan, listings = self._latest(board)
            if (listings.get(job.source_key) != self._freeze(job)
                    or not form.ready(job, scan, now)):
                return "withheld"
            inserted = self.db.execute(
                "INSERT INTO transfers(source, scan, package) VALUES (?, ?, ?) "
                "ON CONFLICT(source) DO NOTHING", (job.source_key, scan, package))
            return "reserved" if inserted.rowcount else "blocked"

    def confirm(self, source, scan, package, reference):
        """Only the matching receiver receipt can resolve an uncertain transfer."""
        if (type(scan) is not int or not isinstance(reference, str) or not reference.strip()
                or not isinstance(package, str)):
            raise ValueError("Invalid receipt")
        with self.db:
            result = self.db.execute(
                "UPDATE transfers SET confirmation=? WHERE source=? AND scan=? AND package=? "
                "AND (confirmation IS NULL OR confirmation=?)",
                (reference, source, scan, package, reference))
            if result.rowcount != 1:
                raise ValueError("Receipt conflicts with the reserved handoff")

    def status(self, source):
        row = self.db.execute("SELECT confirmation FROM transfers WHERE source=?", (source,)).fetchone()
        if row is None:
            return "unstarted"
        return "confirmed" if row[0] else "uncertain"
