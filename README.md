# Job discovery pipeline

A Python pipeline that reconciles job postings from Greenhouse, Ashby and Lever against a history of jobs already seen, reviewed or applied to. It stages a shortlist for human review and can recover from both incomplete feeds and lost write responses.

**[Run the offline demo](#run-the-offline-demo) · [Review alternatives](#one-role-two-postings) · [Verify a handoff](#when-a-board-changes) · [Architecture](docs/architecture.md) · [Engineering case study](docs/case-study.md) · [Recovery tests](tests/test_recovery.py)**

![System overview showing three job boards feeding normalization, SQLite reconciliation, verified publication to Sheets, and a separate workflow for screening and review.](docs/pipeline.svg)

## Why this exists

A job can appear under several URLs, get edited long after it opened, or disappear from an incomplete feed. A spreadsheet can accept a write while its caller sees a timeout. Any of these can make yesterday’s work look new again.

The pipeline keeps a history of the evidence behind each decision. Its most useful question is **“What can the next run safely do?”**

**Configured coverage** grew from 200 employers on 208 boards to **296 employers on 304 boards**. The registry kept all existing assignments and added 96 boards. The measurements below come from a full run before that expansion.

| Earlier full discovery run | Result |
| --- | ---: |
| Employers / boards checked | 200 / 208 |
| Source postings scanned | 25,670 |
| Collection and classification time | 159.3 s |
| Distinct candidates staged for screening | 519 |
| Additional staging rows on replay | 0 |

These are aggregate observations from the original deployment. The [case study](docs/case-study.md) accounts for every record and examines a separate run where three unreliable boards blocked 73 candidates. Staging counts do not measure job fit or applications submitted.

## Run the offline demo

From the repository root, use Python 3.9 or newer. The demo uses the standard library, six fictional records, a temporary SQLite database and an in-memory workbook. It needs no account, credentials, package install or network access.

```bash
python3 -m pipeline
```

The receiver saves the rows, then loses its response. The program closes the local database connection and reopens it to recover the interrupted batch.

```text
Read     6 records across 3 boards
Filter   1 unlisted, 1 outside scope, 1 already applied
Stage    3 candidates in demo-001
Timeout  3 rows stored, acknowledgment lost
Resume   0 new staging writes
Replay   0 new staging writes
Result   3 verified job keys, 3 staging rows
```

Compare the same data without a timeout and run the regression suite.

```bash
python3 -m pipeline --clean
python3 -m unittest discover -s tests -v
```

Both paths should produce the same staged content. The [fault-injection tests](tests/test_recovery.py) also change a row between attempts and verify that the publisher stops before marking the batch complete.

## What if a feed is incomplete?

```bash
python3 -m pipeline --partial
```

Cedar Signal promises three postings but returns two. Both records look valid. Using either one could change which jobs from other boards look like duplicates. The collector sets the whole page aside before matching identities.

The two complete boards contribute two jobs. The retry reads only Cedar Signal and adds one more. Each receipt says **partial** because each batch covers only part of the roster. Together they cover all three boards. Replaying both writes zero additional rows.

The [case study](docs/case-study.md) explains the original failure and why a completed write can still mean incomplete coverage.

## One role, two postings

A radio archive lists one opening at two sites. East Point gets a strong recommendation. West Bay still needs a second reading when the worker stops. Is the role ready to hand off?

```bash
python3 -m pipeline --review
```

```text
East     match pending
West     recheck interrupted
Resume   selected East Point desk-E
Handoff  recorded
Replay   replayed
Result   1 role receipt
```

The [review ledger](pipeline/history.py) saves the East Point result and reserves each attempt before work starts. After reopening SQLite, the demo accounts for the interrupted attempt and retries only the missing reading. West Bay can now be ruled out. The choice keeps East Point’s duties, location and application reference together.

The example uses scripted grades. A disagreement holds the role for review. Changing either posting invalidates an earlier handoff plan. The [case study](docs/case-study.md#4-one-role-two-postings) explains why the extra check matters.

## When a board changes

A board changes its review policy while a package is ready for delivery. The posting still has the same ID and URL. Can the worker reuse its earlier form check? What if the receiver saves the package and the worker crashes before recording the reply?

```bash
python3 -m pipeline --handoff
```

```text
Refresh  1 board after a policy change
Old form withheld
Handoff  reserved
Restart  uncertain
Retry    blocked
Receipt  confirmed
```

The first check belongs to the earlier scan. After a fresh check, the worker records one reservation in SQLite. On restart it waits for a matching receipt. Replaying that receipt is safe. Sending another package could duplicate the first one.

The [walkthrough](docs/case-study.md#5-a-missing-reply) explains why this recovery rule differs from replaying staging rows. The form, package revision and receipt are fictional inputs. The demo never opens a browser or sends a file.

## Where to start reading the code

| Question | Implementation |
| --- | --- |
| How do three APIs produce one record type? | [Feed adapters](pipeline/boards.py) and [job model](pipeline/model.py) |
| Does an edit make an old job new? | [Timestamp provenance](pipeline/policy.py) |
| How does the system recognize a repeat? | [Queue matching and SQLite history](pipeline/history.py) |
| What happens after a timeout? | [Publication planner](pipeline/publication.py) and [workbook simulator](pipeline/replica.py) |
| When can several postings produce one decision? | [Review rules](pipeline/policy.py), [posting model](pipeline/model.py) and [restart tests](tests/test_recovery.py) |
| Which boards need another scan? | [Listing checks](pipeline/boards.py) and [board journal](pipeline/history.py) |
| What can release an uncertain handoff? | [Receipt and restart tests](tests/test_recovery.py) |
| How does the example fit together? | [Demo orchestration](pipeline/__main__.py) and [fixtures](pipeline/fixtures.json) |

## Scope of the public snapshot

This repository contains adapted production code for parsing, identity matching, observation history, batch planning and publication verification. A small title filter replaces personal search criteria. Local fixtures replace live HTTP calls, and an in-memory workbook replaces the authenticated Google transport.

The diagram separates discovery from downstream screening and document preparation. The discovery demos stop at delivery. The separate review simulation records a local decision using fictional inputs. It never calls a model, evaluates a real person, prepares documents or submits applications. The applicant reviews the materials and decides whether to apply.
