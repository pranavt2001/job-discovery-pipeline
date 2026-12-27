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

The original rule protected consumers from treating missing sources as an empty market. Its cost was availability. It also caused repeated collection of healthy boards. The snapshot retains that strict rule so the behavior is explicit and testable.

**Proposed next iteration.** Track coverage by board and delivery by batch. Quarantine incomplete boards before they contribute identities. Deliver validated results from independent boards with an explicit partial-coverage flag, then retry only unresolved sources. Keep the global stop for invalid shared history, unavailable credentials or a failed verification. Validate consumer compatibility before enabling that policy.

## Evidence and scope

The counts above are aggregate deployment observations from run manifests, publication receipts and local decision records. Source-level dispositions are mutually exclusive in the table. A posting can still have multiple exclusion reasons. Private logs and application history are intentionally omitted. The included tests establish the behavior of this public snapshot independently of those measurements.
