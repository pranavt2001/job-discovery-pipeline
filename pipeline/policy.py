"""Publication labels and a separate fictional review policy."""
from datetime import timedelta

from .model import timestamp

POLICY_VERSION = 4
FRESHNESS_LABEL_HOURS = 24
CONFIRMED_FRESHNESS = "confirmed_published_24h"
OLDER_ORIGINAL = "confirmed_original_older_than_24h"
UNVERIFIED_ORIGINAL = "original_publication_unverified"
ORIGINAL_PUBLICATION_SOURCES = {"greenhouse": {"greenhouse.first_published"}}
FRESHNESS_PRIORITY = {CONFIRMED_FRESHNESS: 0, OLDER_ORIGINAL: 1, UNVERIFIED_ORIGINAL: 2}


def verified_original(job):
    evidence = job.timestamp_sources.get("original_published_at") or {}
    if (evidence.get("confidence") == "provider" and
            evidence.get("source") in ORIGINAL_PUBLICATION_SOURCES.get(job.provider, ())):
        return timestamp(job.original_published_at)
    return None


def publication_label(job, reference):
    if reference is None or reference.utcoffset() is None:
        raise ValueError("Publication classification requires a timezone-aware scan start")
    published = verified_original(job)
    if published is None or published > reference:
        return UNVERIFIED_ORIGINAL
    if reference - published <= timedelta(hours=FRESHNESS_LABEL_HOURS):
        return CONFIRMED_FRESHNESS
    return OLDER_ORIGINAL


def publication_priority(job):
    age_order = -verified_original(job).timestamp() if job.freshness == OLDER_ORIGINAL else 0
    return FRESHNESS_PRIORITY[job.freshness], age_order, "package_hold" in job.eligibility_flags, job.source_key


def review_set(options):
    """The caller supplies proven membership. Equal titles alone never merge roles."""
    options = tuple(sorted(options, key=lambda item: item.code))
    if (len({item.role for item in options}) != 1 or
            len({item.code for item in options}) != len(options)):
        raise ValueError("Expected one role with distinct postings")
    return options


def reading_state(option, grades):
    """Fictional four-point rubric. Borderline grades need a separate reading."""
    if option.availability != "open":
        return option.availability
    if option.required_badge and option.required_badge != option.cited_badge:
        return "evidence needed"
    if not grades:
        return "unread"
    if grades[0] in (1, 2):
        if len(grades) == 1:
            return "recheck"
        if (grades[0] >= 2) != (grades[1] >= 2):
            return "disputed"
    return "match" if grades[0] >= 2 else "miss"


def resolve_role(options, readings):
    """Return a whole posting only when every alternative is accounted for."""
    options = review_set(options)
    if any(item.applied for item in options):
        return "protected", None
    states = {item: reading_state(item, readings.get(item, ())) for item in options}
    if "disputed" in states.values():
        return "disputed", None
    winners = [item for item, state in states.items() if state == "match"]
    if any(state not in ("match", "miss", "closed") for state in states.values()):
        return ("match pending" if winners else "waiting"), None
    if winners:
        # A second reading confirms the decision. It never replaces the first grade.
        return "selected", min(winners, key=lambda item: (-readings[item][0], item.code))
    return ("miss" if "miss" in states.values() else "closed"), None
