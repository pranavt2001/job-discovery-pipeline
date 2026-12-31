# What a zero-result run actually means

[Overview](../README.md) · [Architecture](architecture.md) · [Recovery tests](../tests/test_recovery.py)

A morning dashboard can stay empty for very different reasons. The job filters may have excluded everything, an employer feed may have failed, or the publisher may have lost a response. The project separates those outcomes so that the next action follows from evidence.

## 1. A freshness filter hid relevant coverage

An early version required a verified original publication time within 48 hours. One scan retrieved 25,699 records. Only 823 passed the time gate, and the remaining checks left zero candidates. Some providers expose a last-published or creation time without establishing when a posting first opened.

The revised policy considers all active postings and labels the strength of the timestamp evidence separately. In the first full deployment run with that policy, the decision counts reconciled as follows.

| Disposition | Source postings |
| --- | ---: |
| Excluded by eligibility checks | 24,652 |
| Held for uncertain evidence | 339 |
| Duplicates | 160 |
| Selected and staged for review | 519 |
| **Total** | **25,670** |

All 208 configured boards responded successfully. Collection and classification took 159.296 seconds and publication took 9.935 seconds. Of the 519 selected jobs, 342 had verified original publication dates older than 24 hours and 177 had unknown original dates. None qualified for a verified “new in 24 hours” label.

A subsequent full scan identified 11 candidates among 25,707 records. The first batch included previously overlooked inventory. Treating 519 as a daily arrival rate would substantially overstate throughput demand.

These observations come from separate runs with changing inputs. They illustrate behavior rather than a controlled benchmark. The public fixture is deliberately small and cannot reproduce the deployment timings or estimate how many roles led to interviews.

## 2. A timeout left the result uncertain

If the workbook accepts a request but its response never reaches the client, blindly appending the same rows can duplicate work. Marking the batch complete without checking could lose work instead.

The publisher saves a manifest, compares actual stored parts with the expected payload, and reads the final completion marker back. A replay of the 519-key deployment batch added zero rows. The [offline walkthrough](../README.md#run-the-offline-demo) demonstrates the more specific lost-response scenario with synthetic data. The [recovery diagram](replay.svg) follows a single attempt through that failure.

## 3. A local source failure blocked unrelated results

In a later incident, 205 boards succeeded, two returned HTTP 404 and one returned inconsistent posting identities. Three successive scans found the same 73 candidate keys across 40 employers. Every candidate came from a successful board. The strict completeness rule withheld all three publications.

The original rule made missing sources visible at the cost of delaying unrelated results. The deployed collector now isolates incomplete boards before identity matching. It can deliver work from complete boards with a partial coverage marker and retry unresolved boards separately. A verified partial delivery and a targeted retry have both occurred in the deployment. An attempted retry alone says nothing about whether a board recovered.

**What changed for readers?** Consumers must check two facts independently. They can use verified rows from a completed batch. They still need the coverage record before concluding that the entire roster was checked. A broken shared history or a conflicting write still stops delivery.

The [offline example](../README.md#what-if-a-feed-is-incomplete) drops one record from a fictional response. It tests the isolation rule, shows the second batch filling the gap and replays both receipts. The example uses a successful retry to illustrate recovery. It makes no estimate of how often a real board will recover.

## 4. One role, two postings

**Offline scenario.** Suppose the first posting for an opening gets a negative reading and a second posting has different duties. Rejecting the entire role now would make the result depend on feed order. Taking the location from one posting and the application reference from the other could produce an option that never existed.

The [review example](../README.md#one-role-two-postings) keeps both alternatives until the evidence is complete. One location already has a match when the other needs another reading. The interruption costs a slot. Restarting preserves the first location’s result and the outstanding reservation. Once the worker is confirmed stopped, a new attempt can finish the second location.

Waiting for every alternative increases latency. It also makes a stale proposal detectable. One [regression test](../tests/test_recovery.py) changes the losing posting’s application reference while keeping the winner intact. The ledger refuses the old proposal but keeps the winner’s evidence. Another test reverses the input order and confirms that the handoff still has one receipt.

This simulation tests recovery and decision consistency. Its scripted readings provide no evidence about the accuracy of a live evaluator.

## 5. A missing reply

**Offline scenario.** A receiver accepts a handoff, but the worker stops before saving the response. A second worker sees the same posting in the next scan. The item still looks eligible. Should it try again?

For staging rows the publisher can compare stored values and fill in missing parts. The fictional receiver in the [handoff demo](../README.md#when-a-board-changes) offers no equivalent lookup for missing parts. The worker reserves one attempt before delivery. After a restart the journal shows uncertainty until a receipt matches the source, scan and package revision. A second attempt remains blocked even if the worker presents a newer package.

The cost is a possible delay. If the worker stopped just before sending, the reservation still exists. A person would need to investigate an unresolved case. The demo shows duplicate prevention and receipt matching. It cannot guarantee that a receiver performed an action exactly once.

The [tests](../tests/test_recovery.py) exercise two database connections, a changed listing, a disabled upload, a policy rollback and a conflicting receipt. The example treats a form observation as supplied evidence and keeps the final application decision with the applicant.

## 6. How far does an earlier scan reach?

The deployed registry grew from 208 to 304 boards. Rewriting the expected total in a report would leave 96 boards with no observations. Scanning every source again would repeat work on unchanged boards. The collector compares the latest observation for each board with the settings used to collect it. A newly added board needs its own evidence. A revised board also needs another scan, even when its posting count stays the same.

The [board journal](../pipeline/history.py) demonstrates the rule on a single collection window. The [tests](../tests/test_recovery.py) add a board, switch a policy and reverse that switch. A new board starts uncovered. An older successful scan cannot override a more recent failed attempt.

## Evidence and scope

The two roster sizes come from separate configuration snapshots. They measure configured scope. Successful retrieval requires a separate receipt for each board. The historical figures in sections 1 through 3 are aggregate deployment observations from run manifests, publication receipts and local decision records. Source-level dispositions are mutually exclusive in the table. A posting can still have multiple exclusion reasons. Private logs and application history are intentionally omitted. The included tests establish the behavior of this public snapshot independently of those measurements.
