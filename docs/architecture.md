# Architecture and data contracts

[Overview](../README.md) · [Case study](case-study.md) · [Demo entry point](../pipeline/__main__.py)

The collector records what it observed and publishes verified batches for review. A separate tracker reconciles delivery with downstream work. Screening, document preparation and the applicant’s decision to submit each require their own evidence.

![Collector, publication and the downstream human review workflow](pipeline.svg)

## Following a single role

The [fixture](../pipeline/fixtures.json) contains two Cedar Signal jobs with the same title. Their posting IDs are 101 and 102. One was already applied to through a link containing a tracking parameter.

1. The Greenhouse adapter turns both records into [Job](../pipeline/model.py) objects. The provider, board and posting ID form a source key.
2. [QueueIndex](../pipeline/history.py) removes known tracking parameters when comparing links. It matches the prior application to 102. The shared title alone cannot identify 101 as a duplicate.
3. The collector stages 101 with its original publication evidence. The application for 102 stays untouched.
4. The publisher reads the queue again when it prepares the write. A role already accounted for since collection can be suppressed before its first row is written. A conflict involving an already staged part stops the write for inspection.

The demo uses an in-memory queue. The deployed publisher also inspects hyperlink targets, notes, prior run decisions and committed discovery rows.

## Two kinds of completion

A write receipt answers “Did the receiver store this batch?” Coverage answers “Which boards supplied complete evidence?” A successful write can cover just part of the roster.

In the [partial demo](../README.md#what-if-a-feed-is-incomplete), Cedar Signal returns postings 101 and 102 but promises a third. The collector keeps the failure in its coverage record and skips that board before updating SQLite identities. The previous complete snapshot stays authoritative. The other two boards can proceed.

| Attempt | Boards read | New keys | Receipt | Boards covered so far |
| --- | --- | ---: | --- | ---: |
| First pass | All three | 2 | Completed, partial | 2 of 3 |
| Retry | Cedar Signal | 1 | Completed, partial | 3 of 3 |
| Replay | None | 0 | Reuse both receipts | 3 of 3 |

The [publisher](../pipeline/publication.py) checks the attempted boards against the roster or the preceding receipt’s missing boards. It checks each selected posting against successful boards in that attempt. A board with a complete empty list can support a verified zero. A failed-only attempt cannot. Inconsistent evidence stops the write.

This example uses one board per fictional company and one retry. It omits production scheduling, cross-board identity corrections and live access. The [recovery tests](../tests/test_recovery.py) exercise the boundary between coverage and delivery.

## Board revisions and handoff receipts

The [handoff example](../README.md#when-a-board-changes) has its own SQLite journal for one collection window. It uses the single-page fixture and a stricter intake contract. Existing connector defaults stay unchanged.

| Question | Required evidence | What breaks the match |
| --- | --- | --- |
| Is the board covered? | The latest attempt completed under the current company, provider, board, endpoint and policy. | A missing attempt, changed settings or a newer failure |
| Is this posting current? | The normalized record matches the saved listing field for field. | A change to the title, route or any other stored field |
| Can the worker reserve a handoff? | A matching form check for this scan with an enabled upload and an accepting form | A future check, a check at least 60 simulated seconds old or an existing reservation |
| Is delivery confirmed? | A receipt for the same source key, scan and package revision | A missing, conflicting or unrelated receipt |

A new board starts uncovered. Adding it leaves earlier observations for unchanged boards usable. A complete empty response counts as coverage. The [journal](../pipeline/history.py) records each attempt before parsing, so even a failed refresh supersedes the previous success. Looking up the latest attempt before comparing settings prevents an old success from resurfacing after a rollback.

The [listing check](../pipeline/boards.py) compares the reported endpoint with the configured one and checks the advertised count when supplied. It requires a Boolean listing status and explicit, unique IDs for visible jobs. In this fixture both routes end in the posting ID. These checks model a single feed contract. They do not establish website ownership or inspect real redirects.

The reservation transaction checks the saved listing and form together, then inserts a row keyed by the posting. SQLite serializes competing reservations. A confirmation can arrive later, even after a new scan. The receiver reference can be read again but cannot be replaced. No expiry automatically frees an uncertain reservation.

## Reviewing alternatives

The [review simulation](../README.md#one-role-two-postings) begins after discovery. Its fixture supplies a verified group of postings for one role. The two same-title jobs in the earlier example are deliberately separate. A title cannot establish that two listings represent one opening.

The [posting model](../pipeline/model.py) keeps each location, application reference, description and edition together. The caller marks availability unknown when source evidence is incomplete or stale and increments the edition when a posting reopens. A required fictional badge needs an exact citation. Another badge with a similar name leaves the option unresolved.

The simulation uses a separate temporary database. These are its four tables.

| Table | Invariant |
| --- | --- |
| `attempts` | Each reservation counts once, including lost work. A reply must name the reserved posting version and an unused ticket. |
| `budget` | Workers share a fixed allowance across restarts. A different limit cannot reopen the same database. |
| `protections` | Seeing an application on any alternative protects the role even if that posting disappears. |
| `receipts` | A role can record one local handoff. Replaying the same evidence returns the saved result. |

A short SQLite transaction reserves an attempt. The worker runs outside that transaction. One outstanding request blocks further reservations and handoffs until the result arrives or the caller confirms that work stopped. Losing a response never replenishes the allowance.

The [fictional rubric](../pipeline/policy.py) uses grades zero through three. Two or three count as a match. A first grade of one or two requires a separate reading. Both readings must agree on the outcome. The first grade determines rank, and posting code breaks ties. A dispute, missing evidence or unfinished alternative keeps the decision open.

The ledger stores readings against the full posting version and binds a handoff plan to the entire sorted set. It rechecks the caller’s current set immediately before recording a receipt. A changed alternative invalidates the plan, while an unchanged posting keeps its readings. The caller is responsible for supplying current, complete membership. The demo cannot detect a change absent from its inputs.

These receipts demonstrate local replay safety only. The [write recovery trace](replay.svg) describes the separate discovery publisher. Neither receipt authorizes document preparation or submission.

## What SQLite remembers

| Table | Identity | Question answered |
| --- | --- | --- |
| `postings` | Provider + board + posting ID | When was this source record seen and what did it contain? |
| `identities` | Identity evidence + job key | Do an employer-scoped requisition or canonical URL connect two observations? |
| `snapshots` | Board | When did this board last return a complete listing? |
| `job_decisions` | Run + source key | Which evidence led to a decision? |
| `pending` | Job key | Which keys have been selected for later publication? |
| `runs` | Run ID | Which exact payload was selected, and where did publication stop? |
| `published` | Job key | Which committed run first accounted for this job? |

A source key identifies a provider record. A job key can persist across multiple source records when the evidence supports a common identity. The schema permits conflicting identity mappings so the collector can flag ambiguity instead of silently choosing a match. Only a complete observation of a board can close an older posting by absence.

The deployed scanner uses concurrent retrieval and a single SQLite writer. The demo consumes fixture pages sequentially so that failure cases can be reproduced without external timing dependencies.

## How publication survives a lost response

SQLite and the remote workbook commit independently. The publisher saves the batch payload locally before it attempts any external write. It uses a run ID and a stable part ID for every row. The run record counts distinct job keys separately from physical rows, because long job descriptions and compensation data can span multiple rows.

![Recovery trace showing a lost response, the publisher reopening a saved batch, comparing stored rows and completing without duplicating them](replay.svg)

| Evidence on retry | Action |
| --- | --- |
| Missing part, unchanged identity | Write only the missing part. |
| Matching part already present | Reuse the stored part. |
| Content changed, duplicate part, or conflicting identity | Stop and leave the run unresolved. |
| Previously completed run with matching payload and counts | Return a replay receipt without rewriting it. |

The deployment stores job text as literal strings. A description beginning with an equals sign should remain data. The [publication layer](../pipeline/publication.py) uses typed cell values and reads back the payload before the final marker. The local history advances after the marker is verified.

### Boundaries of the guarantee

The protocol assumes a coordinated publisher. It cannot prevent an independent spreadsheet editor from racing a read and a write. A completion marker proves a discovery handoff, while a separate record is needed to demonstrate screening or a completed document pair.

The [simulator](../pipeline/replica.py) implements the ranges and write operations exercised by this snapshot. It preserves the receiver in memory across a SQLite connection restart. This tests application recovery logic without claiming to emulate network timing, permissions, concurrent editors or Google API quotas.

## Timestamp semantics

- **Original publication** can support a freshness claim when the provider supplies an appropriate field. The 24-hour window includes both boundaries.
- **Last publication or modification** may reflect a refresh to an existing role.
- **First observation** records when this installation first encountered the posting.
- **Unknown** preserves uncertainty. The demo still considers the role.

The offline snapshot uses UTC fields and a fixed scan reference for fixture classification. The deployment presents run times in Pacific time. [Regression tests](../tests/test_pipeline.py) cover boundary timestamps, URL aliases, incomplete listings and multipart writes.
